// Mochi server: Shell isolation unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// load_shell reads a shell asset from apps/menu/web/public/, which a concurrent
// build may be rewriting. It retries briefly and t.Skip()s the calling test if
// still unreadable, so a transient miss skips these tests instead of the
// package.
func load_shell(t *testing.T, name string) string {
	t.Helper()
	path := "../../apps/menu/web/public/" + name
	for attempt := 0; attempt < 5; attempt++ {
		if b, err := os.ReadFile(path); err == nil {
			return string(b)
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Skipf("%s unavailable (apps/menu source absent or being rewritten)", name)
	return ""
}

// Test web_should_serve_shell rejects explicit non-document Sec-Fetch-Dest values.
// Missing Sec-Fetch-Dest is allowed (older browsers, privacy-strict browsers,
// reverse proxies that strip the header) — see other tests for the auth gate.
func TestShellRejectsNonDocumentDest(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/feeds/", nil)
	c.Request.Header.Set("Accept", "text/html")

	c.Request.Header.Set("Sec-Fetch-Dest", "iframe")
	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false for Sec-Fetch-Dest: iframe")
	}

	c.Request.Header.Set("Sec-Fetch-Dest", "script")
	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false for Sec-Fetch-Dest: script")
	}

	c.Request.Header.Set("Sec-Fetch-Dest", "image")
	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false for Sec-Fetch-Dest: image")
	}

	c.Request.Header.Set("Sec-Fetch-Dest", "empty")
	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false for Sec-Fetch-Dest: empty (fetch/XHR)")
	}
}

// Test web_should_serve_shell honours _shell=1 only when the browser did not
// classify the request. An explicit "document" is a top-level navigation, where
// serving raw app HTML hands an un-sandboxed popup a cookie-bearing origin.
func TestShellRejectsIframeLoads(t *testing.T) {
	gin.SetMode(gin.TestMode)

	// shell_wrap_candidate rather than web_should_serve_shell: the latter also
	// requires an authenticated user with an identity, which would mask the
	// classification this test is about.
	shell_for := func(dest string) bool {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/feeds/?_shell=1", nil)
		c.Request.Header.Set("Accept", "text/html")
		if dest != "" {
			c.Request.Header.Set("Sec-Fetch-Dest", dest)
		}
		return shell_wrap_candidate(c)
	}

	// Header stripped by an older browser or a proxy: _shell=1 is the only
	// signal that this is the shell's own iframe, so honour it.
	if shell_for("") {
		t.Error("shell_wrap_candidate should return false for _shell=1 with no Sec-Fetch-Dest")
	}

	// A real iframe load is already rejected by the Sec-Fetch-Dest check.
	if shell_for("iframe") {
		t.Error("shell_wrap_candidate should return false for Sec-Fetch-Dest: iframe")
	}

	// The escape: a top-level navigation must be wrapped even carrying _shell=1.
	if !shell_for("document") {
		t.Error("shell_wrap_candidate must wrap a Sec-Fetch-Dest: document request even with _shell=1")
	}
}

// Test web_should_serve_shell rejects non-GET methods (top-level navigations are GET)
func TestShellRejectsNonGet(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "/feeds/", nil)
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	c.Request.Header.Set("Accept", "text/html")

	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false for POST")
	}
}

// Test web_should_serve_shell requires Accept: text/html
func TestShellRequiresHtmlAccept(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/feeds/", nil)
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	c.Request.Header.Set("Accept", "application/json")

	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false for Accept: application/json")
	}
}

// Test web_should_serve_shell skips /_/ system endpoints
func TestShellSkipsSystemEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/_/ping", nil)
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	c.Request.Header.Set("Accept", "text/html")

	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false for /_/ paths")
	}
}

// Test web_should_serve_shell rejects resource routes. Browsers send Accept:
// text/html on target=_blank clicks even for a PDF, so without this bypass the
// response would be wrapped and Chrome's viewer would fail.
func TestShellRejectsResourceRoutes(t *testing.T) {
	gin.SetMode(gin.TestMode)

	new_context := func(url string) *gin.Context {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", url, nil)
		c.Request.Header.Set("Sec-Fetch-Dest", "document")
		c.Request.Header.Set("Accept", "text/html")
		return c
	}

	paths := []string{
		"/wikis/WFKQdHnpx/-/attachments/019d9bf047e67774965b11777b67aba5",
		"/wikis/WFKQdHnpx/-/attachments/019d9bf047e67774965b11777b67aba5?token=xyz",
		"/feeds/abc/-/attachments/def/thumbnail",
		"/comptroller/-/attachments/abc",
		"/repositories/myrepo/git/info/refs",
		// An app's one-shot redirector: the action only ever answers a 302 to a
		// server-vetted off-origin URL, which the sandboxed iframe cannot follow
		// (Stripe refuses to be framed), so the hop has to stay top-level.
		"/market/-/redirect?id=019d9bf047e67774965b11777b67aba5",
	}
	// Assert on shell_wrap_candidate, which holds the path rule: the
	// web_should_serve_shell wrapper also refuses every request without a
	// session, so it returns false for any path in this unauthenticated context.
	for _, p := range paths {
		c := new_context(p)
		if shell_wrap_candidate(c) {
			t.Errorf("shell_wrap_candidate should return false for resource route %q", p)
		}
	}

	// The redirect exemption is the exact action, not a prefix: a sibling
	// action that merely starts with the word still takes the shell.
	for _, p := range []string{"/market/-/redirector", "/market/-/redirect/extra", "/market/-/redirected?id=1"} {
		c := new_context(p)
		if !shell_wrap_candidate(c) {
			t.Errorf("shell_wrap_candidate should return true for %q; the redirect exemption must match only /-/redirect itself", p)
		}
	}
}

// Test web_should_serve_shell requires authenticated user
func TestShellRequiresAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/feeds/", nil)
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	c.Request.Header.Set("Accept", "text/html")
	// No session cookie

	if web_should_serve_shell(c) {
		t.Error("web_should_serve_shell should return false without session cookie")
	}
}

// Test web_is_iframe_request
// A frame's page runs the shim before anything of its own: the shim offers the
// page's channel with the shell's secret (iframe-shim.js), and a script the
// page put ahead of its <head> would otherwise run first.
func TestWebInsertFirst(t *testing.T) {
	cases := []struct{ page, want string }{
		{"<!doctype html><html><head></head></html>", "<!doctype html>X<html><head></head></html>"},
		{"\ufeff\n  <!DOCTYPE html SYSTEM \"about:legacy-compat\"><head>", "\ufeff\n  <!DOCTYPE html SYSTEM \"about:legacy-compat\">X<head>"},
		{"<!doctype html><script>early()</script><head></head>", "<!doctype html>X<script>early()</script><head></head>"},
		{"<script>early()</script><head></head>", "X<script>early()</script><head></head>"},
		{"\n<!-- note --><!doctype html><head>", "\n<!-- note --><!doctype html>X<head>"},
		{"<?xml version=\"1.0\"?>\n<!DOCTYPE html><html>", "<?xml version=\"1.0\"?>\n<!DOCTYPE html>X<html>"},
		{"<!-- note --><script>early()</script><!doctype html>", "<!-- note -->X<script>early()</script><!doctype html>"},
		{"<!-- unclosed <script>early()</script>", "X<!-- unclosed <script>early()</script>"},
		{"<!doctype html", "X<!doctype html"},
		{"", "X"},
	}
	for _, test := range cases {
		if got := web_insert_first(test.page, "X"); got != test.want {
			t.Errorf("web_insert_first(%q) = %q, want %q", test.page, got, test.want)
		}
	}
}

// A frame's address carries the shell's secret (_frame), and a page the frame
// navigates to, on this server too, must not read it from its referrer.
func TestFramePageSendsNoAddressAsReferrer(t *testing.T) {
	create_web_test_env(t)
	gin.SetMode(gin.TestMode)
	file := filepath.Join(t.TempDir(), "index.html")
	if err := os.WriteFile(file, []byte("<!doctype html><html><head></head><body></body></html>"), 0o600); err != nil {
		t.Fatal(err)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "/feeds/?_shell=1&_frame=secret", nil)
	c.Request.Header.Set("Sec-Fetch-Dest", "iframe")
	web_serve_html(c, &App{}, &AppVersion{}, &AppAction{File: "index.html"}, nil, file)
	if got := w.Header().Get("Referrer-Policy"); got != "strict-origin" {
		t.Errorf("THE POINT: a frame's page sends its origin alone as a referrer, got Referrer-Policy %q", got)
	}
}

// A frame made for /app without its slash is redirected to /app/ with its
// address's query: the shell's secret (_frame) is what lets that page be
// handed its token, and a redirect that dropped it left the page without.
func TestSlashRedirectKeepsTheFrameMarkers(t *testing.T) {
	create_web_test_env(t)
	version := &AppVersion{Version: "1.0", base: t.TempDir(), Paths: []string{"slashtest"}}
	version.Architecture.Engine = "starlark"
	app := &App{id: "slashtest", internal: version}
	version.app = app
	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{app.id: app}
	apps_lock.Unlock()
	resolution_invalidate()
	ready := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
		resolution_invalidate()
		apps_bootstrap_ready.Store(ready)
	})

	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.NoRoute(web_path)
	for path, want := range map[string]string{
		"/slashtest?_shell=1&_frame=abc": "/slashtest/?_shell=1&_frame=abc",
		"/slashtest":                     "/slashtest/",
	} {
		request := httptest.NewRequest("GET", path, nil)
		request.Header.Set("Accept", "text/html")
		request.Header.Set("Sec-Fetch-Dest", "iframe")
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusMovedPermanently {
			t.Fatalf("%s: status %d, want 301", path, recorder.Code)
		}
		if got := recorder.Header().Get("Location"); got != want {
			t.Errorf("THE POINT: %s redirects to %q, want %q", path, got, want)
		}
	}
}

func TestIsIframeRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)

	new_context := func(url string) *gin.Context {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", url, nil)
		return c
	}

	// Case 1: shell sets iframe.src → Sec-Fetch-Dest: iframe
	c := new_context("/feeds/")
	c.Request.Header.Set("Sec-Fetch-Dest", "iframe")
	if !web_is_iframe_request(c) {
		t.Error("web_is_iframe_request should return true for Sec-Fetch-Dest: iframe")
	}

	// Case 2: navigation within shell iframe, header stripped by an older
	// browser or a proxy → _shell=1 is the only signal left, so honour it.
	c = new_context("/feeds/?_shell=1")
	if !web_is_iframe_request(c) {
		t.Error("web_is_iframe_request should return true for _shell=1 with no Sec-Fetch-Dest")
	}

	// Case 2b: an explicit "document" is a top-level navigation whatever the
	// query string claims — honouring _shell=1 here skips the login redirect
	// and serves app HTML outside the sandbox the parameter marks.
	c = new_context("/feeds/?_shell=1")
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	if web_is_iframe_request(c) {
		t.Error("web_is_iframe_request must return false for Sec-Fetch-Dest: document even with _shell=1")
	}

	// Case 3: cross-site top-level navigation (e.g., link from Reddit) → NOT iframe
	c = new_context("/")
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	c.Request.Header.Set("Sec-Fetch-Site", "cross-site")
	if web_is_iframe_request(c) {
		t.Error("web_is_iframe_request should return false for cross-site top-level navigation")
	}

	// Case 4: normal top-level navigation → document + same-origin
	c = new_context("/")
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	c.Request.Header.Set("Sec-Fetch-Site", "same-origin")
	if web_is_iframe_request(c) {
		t.Error("web_is_iframe_request should return false for document + same-origin")
	}

	// Case 5: document without Sec-Fetch-Site or _shell
	c = new_context("/")
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	if web_is_iframe_request(c) {
		t.Error("web_is_iframe_request should return false for document without Sec-Fetch-Site or _shell")
	}
}

// Test security headers
func TestSecurityHeaders(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(web_security_headers)
	r.GET("/test", func(c *gin.Context) {
		c.String(200, "ok")
	})

	req := httptest.NewRequest("GET", "/test", nil)
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	xfo := w.Header().Get("X-Frame-Options")
	if xfo != "SAMEORIGIN" {
		t.Errorf("Expected X-Frame-Options SAMEORIGIN, got %q", xfo)
	}

	acao := w.Header().Get("Access-Control-Allow-Origin")
	if acao != "*" {
		t.Errorf("Expected Access-Control-Allow-Origin *, got %q", acao)
	}
}

// Test CORS preflight handling
func TestCorsPreflightHandling(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(web_security_headers)
	r.OPTIONS("/test", func(c *gin.Context) {
		c.String(200, "should not reach here")
	})

	// A preflight names its origin; an OPTIONS without one is a DAV probe
	// and reaches its route (TestWebOptionsProbeReachesTheRoute).
	req := httptest.NewRequest("OPTIONS", "/test", nil)
	req.Header.Set("Origin", "null")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != 204 {
		t.Errorf("Expected 204 for OPTIONS preflight, got %d", w.Code)
	}

	methods := w.Header().Get("Access-Control-Allow-Methods")
	if !strings.Contains(methods, "GET") || !strings.Contains(methods, "POST") {
		t.Errorf("Expected Allow-Methods to include GET and POST, got %q", methods)
	}

	headers := w.Header().Get("Access-Control-Allow-Headers")
	if !strings.Contains(headers, "Authorization") {
		t.Errorf("Expected Allow-Headers to include Authorization, got %q", headers)
	}
}

// TestWebPreflightAllowsAskedHeaders: a preflight is allowed the headers it
// asks for, as the networks' servers allow them - Voyager's User-Agent, a
// Bluesky client's DPoP - and anything that is no header name is left out.
func TestWebPreflightAllowsAskedHeaders(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(web_security_headers)
	r.Any("/api/v3/site", func(c *gin.Context) { c.String(200, "should not reach here") })
	preflight := func(asked string) string {
		request := httptest.NewRequest("OPTIONS", "/api/v3/site", nil)
		request.Header.Set("Origin", "https://vger.app")
		request.Header.Set("Access-Control-Request-Method", "GET")
		if asked != "" {
			request.Header.Set("Access-Control-Request-Headers", asked)
		}
		w := httptest.NewRecorder()
		r.ServeHTTP(w, request)
		if w.Code != 204 {
			t.Fatalf("preflight for %q: %d", asked, w.Code)
		}
		return w.Header().Get("Access-Control-Allow-Headers")
	}
	allowed := strings.ToLower(preflight("user-agent,authorization,cache-control,dpop"))
	for _, name := range []string{"user-agent", "authorization", "cache-control", "dpop"} {
		if !strings.Contains(allowed, name) {
			t.Errorf("THE POINT: %s asked for and not allowed: %q", name, allowed)
		}
	}
	if allowed := preflight("user-agent, bad header;x, ok-name"); allowed != "user-agent, ok-name" {
		t.Errorf("a name that is no token was allowed: %q", allowed)
	}
	if allowed := preflight(""); !strings.Contains(allowed, "Authorization") {
		t.Errorf("a preflight asking for no headers: %q", allowed)
	}
}

// Test /_/token endpoint requires authentication
func TestShellTokenRequiresAuth(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/_/token", web_shell_token)

	body := `{"app":"feeds"}`
	req := httptest.NewRequest("POST", "/_/token", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Errorf("Expected 401 without auth, got %d", w.Code)
	}
}

// Test /_/token endpoint requires app parameter
func TestShellTokenRequiresApp(t *testing.T) {
	create_web_test_env(t)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/_/token", web_shell_token)

	// Empty body
	req := httptest.NewRequest("POST", "/_/token", strings.NewReader(`{}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != http.StatusBadRequest && w.Code != http.StatusUnauthorized {
		t.Errorf("Expected 400 or 401 without app param, got %d", w.Code)
	}
}

// A menu that loads shell.js as its own hashed file has no {{SHELL_JS}}
// placeholder, and its page is built without reading the script at all; one
// built before that still has the script inlined.
func TestShellScriptOnlyWhenInlined(t *testing.T) {
	base := t.TempDir()
	dist := filepath.Join(base, "web", "dist")
	if err := os.MkdirAll(dist, 0o755); err != nil {
		t.Fatal(err)
	}
	external := `<script nonce="{{NONCE}}" src="/menu/assets/shell-AbCd1234.js"></script>`
	if script, err := shell_script(base, external); err != nil || script != "" {
		t.Fatalf("a page loading the script itself: %q, %v; want nothing read", script, err)
	}
	inline := `<script nonce="{{NONCE}}">{{SHELL_JS}}</script>`
	if _, err := shell_script(base, inline); err == nil {
		t.Fatal("an inlining page with no shell.js was not refused")
	}
	if err := os.WriteFile(filepath.Join(dist, "shell.js"), []byte("console.log('shell')"), 0o644); err != nil {
		t.Fatal(err)
	}
	if script, err := shell_script(base, inline); err != nil || script != "console.log('shell')" {
		t.Fatalf("an inlining page: %q, %v; want the script", script, err)
	}
}

// Test shell HTML template has expected placeholders
func TestShellHtmlTemplate(t *testing.T) {
	shell_html := load_shell(t, "shell.html")
	required_placeholders := []string{
		"{{HTML_CLASS}}",
		"{{THEME_STYLE}}",
		"{{APPEARANCE_SCRIPT}}",
		"{{NONCE}}",
		"{{SHELL_JS}}",
		"{{MENU_JS}}",
		"{{MENU_CSS}}",
	}

	for _, placeholder := range required_placeholders {
		if !strings.Contains(shell_html, placeholder) {
			t.Errorf("shell_html missing required placeholder %q", placeholder)
		}
	}
}

// Test shell JS creates sandboxed iframes with correct attributes
func TestShellHtmlSandboxedIframe(t *testing.T) {
	shell_js := load_shell(t, "shell.js")
	if !strings.Contains(shell_js, `'sandbox', 'allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads'`) {
		t.Error("shell_js should set iframe sandbox to allow-scripts allow-forms allow-popups allow-popups-to-escape-sandbox allow-downloads")
	}

	// No sandbox attribute may grant allow-same-origin (that would defeat the
	// purpose). Check the actual setAttribute('sandbox', ...) values rather than
	// the whole file, so a comment mentioning allow-same-origin doesn't trip it.
	for _, line := range strings.Split(shell_js, "\n") {
		if strings.Contains(line, "setAttribute('sandbox'") && strings.Contains(line, "allow-same-origin") {
			t.Errorf("shell_js sandbox attribute MUST NOT contain allow-same-origin (defeats iframe isolation): %s", strings.TrimSpace(line))
		}
	}
}

// Test shell HTML does not allow top navigation
func TestShellHtmlNoTopNavigation(t *testing.T) {
	shell_html := load_shell(t, "shell.html")
	shell_js := load_shell(t, "shell.js")
	if strings.Contains(shell_html, "allow-top-navigation") || strings.Contains(shell_js, "allow-top-navigation") {
		t.Error("shell MUST NOT contain allow-top-navigation (iframe could escape)")
	}
}

// Test shell JS contains required postMessage handlers
func TestShellJsPostMessageHandlers(t *testing.T) {
	shell_js := load_shell(t, "shell.js")
	required_handlers := []string{
		"'ready'",
		"'navigate'",
		"'navigate-external'",
		"'title'",
		"'storage.get'",
		"'storage.set'",
		"'storage.remove'",
		"'init'",
		"'token-refresh'",
	}

	for _, handler := range required_handlers {
		if !strings.Contains(shell_js, handler) {
			t.Errorf("shell_js missing handler for message type %s", handler)
		}
	}
}

// Test shell JS validates message source
func TestShellJsValidatesMessageSource(t *testing.T) {
	shell_js := load_shell(t, "shell.js")
	if !strings.Contains(shell_js, "event.source !== iframe.contentWindow") {
		t.Error("shell_js must validate event.source === iframe.contentWindow")
	}
}

// Test shell JS registers service worker
func TestShellJsRegistersServiceWorker(t *testing.T) {
	shell_js := load_shell(t, "shell.js")
	if !strings.Contains(shell_js, "serviceWorker.register") {
		t.Error("shell_js should register the service worker")
	}
}

// Test shell JS namespaces localStorage keys
func TestShellJsNamespacesStorage(t *testing.T) {
	shell_js := load_shell(t, "shell.js")
	if !strings.Contains(shell_js, "storagePrefix") {
		t.Error("shell_js should namespace localStorage keys with storagePrefix")
	}
	if !strings.Contains(shell_js, "'app:'") {
		t.Error("shell_js storage prefix should start with 'app:'")
	}
}

// Test escape_attribute properly escapes HTML attributes
func TestEscapeAttr(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"hello", "hello"},
		{`say "hi"`, `say &quot;hi&quot;`},
		{"a & b", "a &amp; b"},
		{"<script>", "&lt;script&gt;"},
		{`"<&>"`, `&quot;&lt;&amp;&gt;&quot;`},
		{"", ""},
	}

	for _, tt := range tests {
		result := escape_attribute(tt.input)
		if result != tt.expected {
			t.Errorf("escape_attribute(%q) = %q, want %q", tt.input, result, tt.expected)
		}
	}
}

// Test JWT token includes app claim
func TestJwtAppClaim(t *testing.T) {
	create_web_test_env(t)

	// Create a session with a secret
	db := db_open("db/sessions.db")
	db.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	db.exec("create unique index if not exists sessions_code on sessions(code)")
	n := now()
	db.exec("insert into sessions (user, code, secret, expires, created, address, agent) values (?, ?, 'test-secret-1234567890123456', ?, ?, '127.0.0.1', 'test')", "u1", "test-session-code", n+86400, n)

	token := auth_create_app_token("u1", "test-session-code", "feeds")
	if token == "" {
		t.Fatal("auth_create_app_token returned empty token")
	}

	// Verify the token has the app claim
	uid, app, err := jwt_verify(token)
	if err != nil {
		t.Fatalf("jwt_verify failed: %v", err)
	}
	if uid != "u1" {
		t.Errorf("jwt_verify user = %q, want u1", uid)
	}
	if app != "feeds" {
		t.Errorf("jwt_verify app = %q, want %q", app, "feeds")
	}
}

// Test JWT token with different app claims
func TestJwtAppClaimDifferentApps(t *testing.T) {
	create_web_test_env(t)

	db := db_open("db/sessions.db")
	db.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	db.exec("create unique index if not exists sessions_code on sessions(code)")
	n := now()
	db.exec("insert into sessions (user, code, secret, expires, created, address, agent) values (?, ?, 'test-secret-app-claim-diff-1234', ?, ?, '127.0.0.1', 'test')", "u1", "session-app-test", n+86400, n)

	apps_to_test := []string{"feeds", "wikis", "notifications", "chat", ""}
	for _, appName := range apps_to_test {
		token := auth_create_app_token("u1", "session-app-test", appName)
		if token == "" {
			t.Fatalf("auth_create_app_token returned empty for app %q", appName)
		}

		_, app, err := jwt_verify(token)
		if err != nil {
			t.Fatalf("jwt_verify failed for app %q: %v", appName, err)
		}
		if app != appName {
			t.Errorf("jwt_verify app = %q, want %q", app, appName)
		}
	}
}

// shell_token_test_env sets up a signed-in user u1 with session
// "token-test-session", an app "feeds" bound to the path "feeds", and an app
// "wikis" bound to the class "wiki" with one wiki entity, "wiki1", whose
// fingerprint is "wkfp12345".
func shell_token_test_env(t *testing.T) {
	create_web_test_env(t)

	// Fix table schemas to match production (create_web_test_env uses simplified schemas)
	db_users := db_open("db/users.db")
	db_users.exec("alter table users add column methods text not null default ''")
	db_users.exec("alter table users add column disabled text not null default ''")
	db_users.exec("alter table users add column status text not null default 'active'")
	db_users.exec("alter table users add column suspended integer not null default 0")
	// Recreate entities table without created/updated (Entity struct doesn't have those fields)
	db_users.exec("drop table entities")
	db_users.exec("create table entities (id text not null primary key, private text not null default '', fingerprint text not null, user text not null default '', parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	n := now()
	db_users.exec("insert into users (uid, username, role, created, updated) values (?, ?, ?, ?, ?)", "u1", "test@example.com", "user", n, n)
	db_users.exec("insert into entities (id, fingerprint, user, class, name, privacy) values (?, ?, ?, ?, ?, ?)", "identity1", "abcde1234", "u1", "person", "Test User", "private")
	db_users.exec("insert into entities (id, fingerprint, user, class, name, privacy) values (?, ?, ?, ?, ?, ?)", "wiki1", "wkfp12345", "u1", "wiki", "Notes", "private")

	db_sessions := db_open("db/sessions.db")
	db_sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	db_sessions.exec("create unique index if not exists sessions_code on sessions(code)")
	db_sessions.exec("insert into sessions (user, code, secret, expires, created, address, agent) values (?, ?, 'secret-for-token-test-12345678', ?, ?, '127.0.0.1', 'test')", "u1", session_hash("token-test-session"), n+86400, n)

	apps_lock.Lock()
	apps["feeds"] = &App{id: "feeds"}
	apps["wikis"] = &App{id: "wikis"}
	apps_lock.Unlock()
	apps_path_set("feeds", "feeds")
	apps_class_set("wiki", "wikis")
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "feeds")
		delete(apps, "wikis")
		apps_lock.Unlock()
		resolution_invalidate()
	})
}

// shell_token_request posts {"app": app} to /_/token as u1.
func shell_token_request(app string) *httptest.ResponseRecorder {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/_/token", web_shell_token)

	body, _ := json.Marshal(map[string]string{"app": app})
	req := httptest.NewRequest("POST", "/_/token", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.AddCookie(&http.Cookie{Name: "session", Value: "token-test-session"})
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w
}

// Each mint names who is signed in, for the frame it is minted for: id and
// name, nothing an app's own token could not read at /_/identity, and current
// for the session rather than for whenever the shell page loaded.
func TestShellTokenCarriesIdentity(t *testing.T) {
	shell_token_test_env(t)
	w := shell_token_request("feeds")
	if w.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
	}
	var resp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatal(err)
	}
	identity, ok := resp["identity"].(map[string]interface{})
	if !ok {
		t.Fatalf("THE POINT: the mint names who is signed in: %s", w.Body.String())
	}
	if identity["id"] != "identity1" || identity["name"] != "Test User" || len(identity) != 2 {
		t.Errorf("identity = %v, want only id identity1 and name Test User", identity)
	}
}

// Test /_/token endpoint JSON response format
func TestShellTokenResponseFormat(t *testing.T) {
	shell_token_test_env(t)
	w := shell_token_request("feeds")

	if w.Code != http.StatusOK {
		t.Fatalf("Expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response JSON: %v", err)
	}

	token, ok := resp["token"].(string)
	if !ok || token == "" {
		t.Error("Response should contain non-empty 'token' field")
	}

	// Verify the returned token is valid
	uid, app, err := jwt_verify(token)
	if err != nil {
		t.Fatalf("Returned token failed verification: %v", err)
	}
	if uid != "u1" {
		t.Errorf("Token user = %q, want u1", uid)
	}
	if app != "feeds" {
		t.Errorf("Token app = %q, want 'feeds'", app)
	}
}

// A session that has not yet made its identity is given no menu token: one
// minted now would last its year and start working the moment the identity
// exists, as web_shell_token's refusal says. The login app that makes the
// identity runs in the top window and needs none.
func TestShellInitMintsNoMenuTokenWithoutIdentity(t *testing.T) {
	shell_token_test_env(t)
	n := now()
	db_open("db/users.db").exec("insert into users (uid, username, role, created, updated) values ('u2', 'new@example.com', 'user', ?, ?)", n, n)
	db_open("db/sessions.db").exec("insert into sessions (user, code, secret, expires, created, address, agent) values ('u2', ?, 'secret-for-new-account-12345678', ?, ?, '127.0.0.1', 'test')", session_hash("new-account-session"), n+86400, n)
	apps_lock.Lock()
	apps["menu"] = &App{id: "menu"}
	apps_lock.Unlock()
	apps_path_set("menu", "menu")
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "menu")
		apps_lock.Unlock()
		resolution_invalidate()
	})

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/_/shell", web_shell_init)
	menu := func(session string) string {
		req := httptest.NewRequest("POST", "/_/shell", nil)
		req.AddCookie(&http.Cookie{Name: "session", Value: session})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d: %s", session, w.Code, w.Body.String())
		}
		var resp map[string]interface{}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: failed to parse response JSON: %v", session, err)
		}
		token, _ := resp["menuToken"].(string)
		return token
	}

	// The control: a session with an identity gets the menu's token.
	token := menu("token-test-session")
	if _, app, err := jwt_verify(token); err != nil || app != "menu" {
		t.Fatalf("a session with an identity gets the menu token: got %q (%v)", app, err)
	}
	if token := menu("new-account-session"); token != "" {
		t.Errorf("THE POINT: a session with no identity is given no menu token, got %q", token)
	}
}

// The shell init says which way the user's language is written, so the shell
// and the apps keep no list of right-to-left languages of their own (#1074):
// theirs had Kurmanji, written in Latin script, as right to left.
func TestShellInitSaysTheDirection(t *testing.T) {
	shell_token_test_env(t)
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/_/shell", web_shell_init)
	for accept, want := range map[string]string{"ar": "rtl", "ku": "ltr", "ckb": "rtl", "en": "ltr"} {
		req := httptest.NewRequest("POST", "/_/shell", nil)
		req.AddCookie(&http.Cookie{Name: "session", Value: "token-test-session"})
		req.AddCookie(&http.Cookie{Name: "mochi_language", Value: accept})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		var resp map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || w.Code != http.StatusOK {
			t.Fatalf("%s: %d %v", accept, w.Code, err)
		}
		if resp["language"] != accept || resp["direction"] != want {
			t.Errorf("THE POINT: language %v is written %v, want %s %s", resp["language"], resp["direction"], accept, want)
		}
	}
}

// The token a frame is minted with carries the domain route serving the
// frame's own address (#2263): a shell loaded under a routed subpath told every
// frame it showed later it was routed, from the one address /_/shell read.
// Where no route serves the address it is null; a shell naming no address is
// told nothing, and keeps the domain /_/shell gave it.
func TestShellTokenCarriesTheFramesDomainRoute(t *testing.T) {
	session := shell_routed(t)
	if _, err := domain_register("part.test"); err != nil {
		t.Fatal(err)
	}
	db_open("db/domains.db").exec("update domains set verified=1 where domain='part.test'")
	if _, err := route_create("part.test", "/feed", "app", "bearertest", "", "", 0); err != nil {
		t.Fatal(err)
	}
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.POST("/_/token", web_shell_token)
	token := func(body string) map[string]any {
		request := httptest.NewRequest("POST", "/_/token", strings.NewReader(body))
		request.Host = "part.test"
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		recorder := httptest.NewRecorder()
		r.ServeHTTP(recorder, request)
		answer := map[string]any{}
		_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
		return answer
	}
	routed := token(`{"app":"feed","address":"/feed/post"}`)
	if domain, _ := routed["domain"].(map[string]any); domain["method"] != "app" {
		t.Errorf("THE POINT: a frame at the routed /feed/post was told domain %v", routed["domain"])
	}
	// The route's path, as the page's mochi:domain meta names it outside the
	// shell: the frame carries no metas, so its requests and its own
	// resources are placed under the route from this alone.
	if domain, _ := routed["domain"].(map[string]any); domain["path"] != "/feed/" {
		t.Errorf("THE POINT: a frame at the routed /feed/post was told the route's path %v, want /feed/", domain["path"])
	}
	plain := token(`{"app":"bearertest","address":"/bearertest/"}`)
	if domain, found := plain["domain"]; !found || domain != nil {
		t.Errorf("THE POINT: a frame at /bearertest/, which no route serves, was told domain %v (present %t)", domain, found)
	}
	// The path is read as a request's target is: escaped, so a percent sign
	// and an encoded slash stay in their segments, and a path beginning //
	// names no host.
	escaped := token(`{"app":"feed","address":"/feed/100%25"}`)
	if domain, _ := escaped["domain"].(map[string]any); domain["method"] != "app" {
		t.Errorf("a frame at the routed /feed/100%%25 was told domain %v", escaped["domain"])
	}
	// The route is matched on the whole address, so neither is the /feed
	// route's: the token is the app's the frame was stamped for, which here
	// is one that exists, so that an answer carries a domain to judge.
	for _, path := range []string{"/feed%2Fpost", "//elsewhere/feed/post"} {
		answer := token(`{"app":"bearertest","address":"` + path + `"}`)
		if domain, found := answer["domain"]; !found || domain != nil {
			t.Errorf("THE POINT: a frame at %s, which the /feed route does not serve, was told domain %v (present %t)", path, domain, found)
		}
	}
	if _, found := token(`{"app":"bearertest"}`)["domain"]; found {
		t.Error("a shell naming no address was told a domain")
	}
	// The frame's decoded path is not read: it cannot tell an encoded slash
	// from a separator, so a shell naming only that is told no domain.
	if domain, found := token(`{"app":"feed","path":"/feed/post"}`)["domain"]; found {
		t.Errorf("a shell naming only the decoded /feed/post was told domain %v", domain)
	}
}

// A direct entity URL, /<fingerprint>, names no app in its path: the shell
// asks for the token by the fingerprint, and the page there is served by the
// app for the entity's class. Without this the page runs signed out.
func TestShellTokenResolvesAnEntityToItsClassApp(t *testing.T) {
	shell_token_test_env(t)

	for _, segment := range []string{"wkfp12345", "wiki1"} {
		w := shell_token_request(segment)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: expected 200, got %d: %s", segment, w.Code, w.Body.String())
		}
		var resp map[string]interface{}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatalf("%s: failed to parse response JSON: %v", segment, err)
		}
		if resp["app"] != "wikis" {
			t.Errorf("%s: app = %v, want wikis", segment, resp["app"])
		}
		_, app, err := jwt_verify(resp["token"].(string))
		if err != nil || app != "wikis" {
			t.Errorf("%s: token app = %q (%v), want wikis", segment, app, err)
		}
	}

	if w := shell_token_request("zzzzz9999"); w.Code != http.StatusNotFound {
		t.Errorf("unknown segment: expected 404, got %d", w.Code)
	}
}

// The shell installs the theme this endpoint returns onto the trusted root,
// which is what stops an app supplying those values itself. If the field goes
// missing the shell silently keeps whatever the page loaded with, and a theme
// change stops reaching the chrome — a failure with no error anywhere.
func TestShellInitReturnsTheme(t *testing.T) {
	create_web_test_env(t)

	db_users := db_open("db/users.db")
	db_users.exec("alter table users add column methods text not null default ''")
	db_users.exec("alter table users add column disabled text not null default ''")
	db_users.exec("alter table users add column status text not null default 'active'")
	db_users.exec("alter table users add column suspended integer not null default 0")
	n := now()
	db_users.exec("insert into users (uid, username, role, created, updated) values (?, ?, ?, ?, ?)", "u1", "test@example.com", "user", n, n)

	db_sessions := db_open("db/sessions.db")
	db_sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	db_sessions.exec("create unique index if not exists sessions_code on sessions(code)")
	db_sessions.exec("insert into sessions (user, code, secret, expires, created, address, agent) values (?, ?, 'secret-for-theme-test-12345678', ?, ?, '127.0.0.1', 'test')", "u1", session_hash("theme-test-session"), n+86400, n)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/_/shell", web_shell_init)

	req := httptest.NewRequest("POST", "/_/shell", nil)
	req.AddCookie(&http.Cookie{Name: "session", Value: "theme-test-session"})
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("Expected 200, got %d: %s", w.Code, w.Body.String())
	}

	var resp map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response JSON: %v", err)
	}

	theme, ok := resp["theme"]
	if !ok {
		t.Fatal("Response should carry a 'theme' field; without it the shell can never refresh the trusted root from the server")
	}
	if _, ok := theme.(string); !ok {
		t.Errorf("theme should be a CSS declaration string, got %T", theme)
	}

	// It goes to setProperty, not into HTML, so the attribute form would be
	// installed verbatim and silently dropped by the browser.
	if strings.Contains(theme.(string), `style="`) {
		t.Errorf("theme should be bare declarations, not an attribute: %q", theme)
	}

	// The PREFERENCE, not the light/dark it resolved to. The shell needs to
	// know "follow the system" to keep re-resolving when the system moves; a
	// resolved value would freeze the chrome until the next reload.
	wanted, ok := resp["appearance"]
	if !ok {
		t.Fatal("Response should carry an 'appearance' field")
	}
	if wanted != "auto" {
		t.Errorf("appearance for a user with no preference should default to auto, got %v", wanted)
	}
}

// The menu draws, and the shell hands each frame, the identity /_/shell
// reports, so neither waits on /_/identity: the id and name it carries must be
// the signed-in person's, and nothing an app's token could not read there -
// the account e-mail goes to the login app alone.
func TestShellInitReturnsIdentity(t *testing.T) {
	create_web_test_env(t)

	db_users := db_open("db/users.db")
	db_users.exec("alter table users add column methods text not null default ''")
	db_users.exec("alter table users add column disabled text not null default ''")
	db_users.exec("alter table users add column status text not null default 'active'")
	db_users.exec("alter table users add column suspended integer not null default 0")
	n := now()
	db_users.exec("insert into users (uid, username, role, created, updated) values (?, ?, ?, ?, ?)", "u1", "test@example.com", "user", n, n)
	db_users.exec("insert into users (uid, username, role, created, updated) values (?, ?, ?, ?, ?)", "u2", "none@example.com", "user", n, n)
	// The shape identity() reads; the test environment's older one has columns
	// an Entity cannot hold.
	db_users.exec("drop table entities")
	db_users.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	db_users.exec("insert into entities (id, private, fingerprint, user, class, name, privacy) values (?, 'secret', ?, 'u1', 'person', 'Alice', 'public')", "identity-alice", "alicefp12")

	db_sessions := db_open("db/sessions.db")
	db_sessions.exec("create table if not exists sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	db_sessions.exec("create unique index if not exists sessions_code on sessions(code)")
	db_sessions.exec("insert into sessions (user, code, secret, expires, created, address, agent) values ('u1', ?, 'secret-for-identity-test-1234', ?, ?, '127.0.0.1', 'test')", session_hash("identity-session"), n+86400, n)
	db_sessions.exec("insert into sessions (user, code, secret, expires, created, address, agent) values ('u2', ?, 'secret-for-nobody-test-123456', ?, ?, '127.0.0.1', 'test')", session_hash("nobody-session"), n+86400, n)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.POST("/_/shell", web_shell_init)
	request := func(session string) map[string]interface{} {
		req := httptest.NewRequest("POST", "/_/shell", nil)
		req.AddCookie(&http.Cookie{Name: "session", Value: session})
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d: %s", w.Code, w.Body.String())
		}
		if strings.Contains(w.Body.String(), "example.com") {
			t.Errorf("/_/shell names the account e-mail: %s", w.Body.String())
		}
		var resp map[string]interface{}
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			t.Fatalf("failed to parse response JSON: %v", err)
		}
		return resp
	}

	identity, ok := request("identity-session")["identity"].(map[string]interface{})
	if !ok {
		t.Fatal("THE POINT: /_/shell carries the signed-in identity")
	}
	want := map[string]interface{}{"id": "identity-alice", "fingerprint": "alicefp12", "name": "Alice", "privacy": "public"}
	for key, value := range want {
		if identity[key] != value {
			t.Errorf("identity %s = %v, want %v", key, identity[key], value)
		}
	}
	if len(identity) != len(want) {
		t.Errorf("identity carries more than %v: %v", want, identity)
	}

	if _, ok := request("nobody-session")["identity"]; ok {
		t.Error("an account with no identity yet is given one")
	}
}

// shell_block returns the source between a marker and the next end marker.
func shell_block(t *testing.T, source, start, end string) string {
	t.Helper()
	a := strings.Index(source, start)
	if a < 0 {
		t.Fatalf("shell.js has no %q", start)
	}
	rest := source[a+len(start):]
	b := strings.Index(rest, end)
	if b < 0 {
		t.Fatalf("shell.js block %q has no end %q", start, end)
	}
	return rest[:b]
}

// locale-set must never store the app's object: the shell re-sources the
// server's copy, as it does for the theme. The overlay is heartbeat-cleared
// like immersive and dropped on navigation, so no app can cover the menu for
// longer than it keeps asking. Pinned at source level: nothing runs shell.js.
func TestShellJsLocaleAndOverlayHandlers(t *testing.T) {
	shell_js := load_shell(t, "shell.js")

	locale := shell_block(t, shell_js, "case 'locale-set':", "case '")
	if strings.Contains(locale, "data.locale") {
		t.Error("locale-set still uses the app-supplied locale object")
	}
	if !strings.Contains(locale, "refreshLocale()") {
		t.Error("locale-set does not re-source the locale from the server")
	}
	refresh := shell_block(t, shell_js, "function refreshLocale()", "\n    }")
	if !strings.Contains(refresh, "'/_/shell'") || !strings.Contains(refresh, "currentLocale = data.locale") {
		t.Error("refreshLocale does not store the server's locale")
	}

	overlay := shell_block(t, shell_js, "case 'overlay':", "case '")
	if !strings.Contains(overlay, "setOverlay(") {
		t.Error("the overlay handler bypasses setOverlay")
	}
	setter := shell_block(t, shell_js, "function setOverlay(on)", "\n    }")
	if !strings.Contains(setter, "setTimeout") || !strings.Contains(setter, "setOverlay(false)") {
		t.Error("setOverlay has no watchdog")
	}
	swap := shell_block(t, shell_js, "function swapIframe(", "\n    }")
	if !strings.Contains(swap, "setOverlay(false)") {
		t.Error("swapIframe does not clear the overlay")
	}
	if !strings.Contains(swap, "setImmersive(false)") {
		t.Error("swapIframe no longer clears immersive")
	}
}

// The post-restore banner state names the e-mail address at each linked
// provider; it must not ride in init to every app frame. The app that renders
// the banner asks a.user.restore() under its own grant instead.
func TestShellJsInitCarriesNoRestoreState(t *testing.T) {
	shell_js := load_shell(t, "shell.js")
	for _, field := range []string{"restoreSource", "relinks", "restorePasskeys"} {
		if strings.Contains(shell_js, field) {
			t.Errorf("shell.js still references %s", field)
		}
	}
}

// TestShellMenuEntry: the shell loads the menu's entry as its built page names
// it, not the first asset whose name looks like one - the key component's
// worker brought chunks of its own called index-*.js, which sorted ahead
// of the entry.
func TestShellMenuEntry(t *testing.T) {
	base := t.TempDir()
	assets := base + "/web/dist/assets"
	if err := os.MkdirAll(assets, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"index-AAAA.js", "index-ZZZZ.js", "index-BBBB.css", "worker-CCCC.js"} {
		os.WriteFile(assets+"/"+name, []byte("x"), 0o644)
	}
	page := `<!doctype html><html><head><script type="module" crossorigin src="./assets/index-ZZZZ.js"></script>` +
		`<link rel="modulepreload" crossorigin href="./assets/index-AAAA.js"><link rel="stylesheet" crossorigin href="./assets/index-BBBB.css"></head></html>`
	os.WriteFile(base+"/web/dist/index.html", []byte(page), 0o644)

	js, css := shell_menu_entry(base)
	if js != `<script type="module" src="/menu/assets/index-ZZZZ.js"></script>` {
		t.Errorf("THE POINT: the entry the page names, not the first index chunk: %q", js)
	}
	if css != `<link rel="stylesheet" href="/menu/assets/index-BBBB.css">` {
		t.Errorf("the stylesheet the page names: %q", css)
	}
	if js, css := shell_menu_entry(t.TempDir()); js != "" || css != "" {
		t.Errorf("an unbuilt menu has no entry: %q %q", js, css)
	}
}

// shell_routed serves the bearer tests' app as a hosted domain's whole site,
// beside a second domain whose route redirects to another site, for a user
// signed in with the session it answers.
func shell_routed(t *testing.T) string {
	t.Helper()
	app, session := web_bearer_caller(t)
	// Declares its own path too, so a token asked for by that name would be
	// minted for it wherever no route says otherwise.
	app.internal.Paths = []string{app.id}
	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{app.id: app}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
		resolution_invalidate()
	})
	for _, name := range []string{"site.test", "away.test"} {
		if _, err := domain_register(name); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
		db_open("db/domains.db").exec("update domains set verified=1 where domain=?", name)
	}
	if _, err := route_create("site.test", "/", "app", app.id, "", "", 0); err != nil {
		t.Fatalf("route site.test: %v", err)
	}
	if _, err := route_create("away.test", "/", "redirect", "https://elsewhere.example", "", "", 0); err != nil {
		t.Fatalf("route away.test: %v", err)
	}
	return session
}

// TestShellTokenFollowsTheDomainRoute: on a hosted domain whose route covers
// a page, the page is the route target's, and the shell asks for a token by
// the page's first segment - "" at /, the root app's. That app's token was
// minted and handed to the target's page; now it is the target's, and a page
// on a host that redirects, which is none of ours, gets none.
func TestShellTokenFollowsTheDomainRoute(t *testing.T) {
	session := shell_routed(t)
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.POST("/_/token", web_shell_token)
	token := func(host string, app string) (int, map[string]any) {
		request := httptest.NewRequest("POST", "/_/token", strings.NewReader(`{"app":"`+app+`"}`))
		request.Host = host
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		recorder := httptest.NewRecorder()
		r.ServeHTTP(recorder, request)
		answer := map[string]any{}
		_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
		return recorder.Code, answer
	}

	for _, app := range []string{"", "feeds"} {
		if code, answer := token("site.test", app); code != http.StatusOK || answer["app"] != "bearertest" {
			t.Errorf("THE POINT: a token for the page at /%s of a domain routed to bearertest: %d %v, want bearertest's", app, code, answer["app"])
		}
	}
	for _, app := range []string{"", "bearertest"} {
		if code, answer := token("away.test", app); code != http.StatusNotFound {
			t.Errorf("THE POINT: a token for the page at /%s on a host that redirects: %d %v, want none: its pages are not ours", app, code, answer["app"])
		}
	}
	// Control: off any routed host the app's own path is minted its token.
	if code, answer := token("localhost", "bearertest"); code != http.StatusOK || answer["app"] != "bearertest" {
		t.Errorf("a token for /bearertest off any routed host: %d %v, want bearertest's", code, answer["app"])
	}
}

// TestShellTokenFollowsATwoSegmentRoute: a hosted domain may route a longer
// path than one segment to another app than its root. The page at
// /feeds/x/post is the nested route's target's, so the token the shell asks
// for that frame is too: matched on the first segment alone it was the root
// route's, one app's token in another app's page.
func TestShellTokenFollowsATwoSegmentRoute(t *testing.T) {
	session := shell_routed(t)
	version := &AppVersion{Version: "1.0", Paths: []string{"nestedapp"}}
	nested := &App{id: "nestedapp", internal: version}
	version.app = nested
	apps_lock.Lock()
	apps[nested.id] = nested
	apps_lock.Unlock()
	resolution_invalidate()
	if _, err := route_create("site.test", "/feeds/x", "app", nested.id, "", "", 0); err != nil {
		t.Fatalf("route site.test/feeds/x: %v", err)
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.POST("/_/token", web_shell_token)
	token := func(body string) (int, map[string]any) {
		request := httptest.NewRequest("POST", "/_/token", strings.NewReader(body))
		request.Host = "site.test"
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		recorder := httptest.NewRecorder()
		r.ServeHTTP(recorder, request)
		answer := map[string]any{}
		_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
		return recorder.Code, answer
	}

	for _, path := range []string{"/feeds/x", "/feeds/x/post"} {
		if code, answer := token(`{"app":"feeds","address":"` + path + `"}`); code != http.StatusOK || answer["app"] != nested.id {
			t.Errorf("THE POINT: a token for the frame at %s, under the nested route: %d %v, want %s's", path, code, answer["app"], nested.id)
		}
	}
	// Controls: beside the nested route the root route's target serves the
	// page, and a shell that names no address is answered by the segment.
	if code, answer := token(`{"app":"feeds","address":"/feeds/y"}`); code != http.StatusOK || answer["app"] != "bearertest" {
		t.Errorf("a token for the frame at /feeds/y: %d %v, want bearertest's", code, answer["app"])
	}
	if code, answer := token(`{"app":"feeds"}`); code != http.StatusOK || answer["app"] != "bearertest" {
		t.Errorf("a token asked for by the segment alone: %d %v, want bearertest's", code, answer["app"])
	}
	// The decoded path cannot tell an encoded slash from a separator: the page
	// at /feeds%2Fx/post is the root route's, and its decoded path
	// /feeds/x/post would mint it the nested route's token. It is not read,
	// so the token is answered on the segment.
	if code, answer := token(`{"app":"feeds%2Fx","path":"/feeds/x/post"}`); code != http.StatusOK || answer["app"] != "bearertest" {
		t.Errorf("THE POINT: a token for the frame at /feeds%%2Fx/post asked by its decoded path: %d %v, want bearertest's", code, answer["app"])
	}
	// An address that cannot be read is refused, not answered on the segment,
	// which would mint the token for whatever a route there serves.
	for _, address := range []string{"feeds/x", "/feeds/%zz"} {
		if code, answer := token(`{"app":"feeds","address":"` + address + `"}`); code != http.StatusBadRequest {
			t.Errorf("THE POINT: a token for the unreadable address %.40q: %d %v, want a refusal", address, code, answer["app"])
		}
	}
	// A long address is a page's like any other: net/http serves a request
	// line of up to a megabyte, so the page at it is given its token.
	long := "/feeds/x/" + strings.Repeat("%E6%96%87", 2000)
	if code, answer := token(`{"app":"feeds","address":"` + long + `"}`); code != http.StatusOK || answer["app"] != nested.id {
		t.Errorf("THE POINT: a token for the frame at an address of %d bytes: %d %v, want %s's", len(long), code, answer["app"], nested.id)
	}
}

// TestShellTokenForAServiceIgnoresTheDomainRoute: a client that wants one
// app's token, not a page's - the Android client's push channel, the menu's
// bell - asks for it by service and is given that app's, on a domain whose
// route covers /notifications as anywhere else. Asked for by the path, it is
// the route target's, as the page at that path is.
func TestShellTokenForAServiceIgnoresTheDomainRoute(t *testing.T) {
	session := shell_routed(t)
	version := &AppVersion{Version: "1.0", Paths: []string{"notifications"}, Services: []string{"notifications"}}
	notifications := &App{id: "notifications-app", internal: version}
	version.app = notifications
	apps_lock.Lock()
	apps[notifications.id] = notifications
	apps_lock.Unlock()
	resolution_invalidate()

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.POST("/_/token", web_shell_token)
	token := func(host string, body string) (int, map[string]any) {
		request := httptest.NewRequest("POST", "/_/token", strings.NewReader(body))
		request.Host = host
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		recorder := httptest.NewRecorder()
		r.ServeHTTP(recorder, request)
		answer := map[string]any{}
		_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
		return recorder.Code, answer
	}

	if code, answer := token("site.test", `{"app":"notifications"}`); code != http.StatusOK || answer["app"] != "bearertest" {
		t.Errorf("CONTROL: the page at /notifications of a routed domain: %d %v, want the route target's", code, answer["app"])
	}
	for _, host := range []string{"site.test", "localhost"} {
		if code, answer := token(host, `{"service":"notifications"}`); code != http.StatusOK || answer["app"] != notifications.id {
			t.Errorf("THE POINT: the notifications service's token on %s: %d %v, want %s's", host, code, answer["app"], notifications.id)
		}
	}
	if code, _ := token("site.test", `{"service":"nothing-provides-this"}`); code != http.StatusNotFound {
		t.Errorf("a service no app provides answered %d, want 404", code)
	}
}

// TestShellNotServedWhereTheDomainRedirects: a signed-in visit to a host whose
// route redirects is answered with the redirect. Wrapped in the shell, its
// frame followed the redirect to whatever site the route names, and a page
// there could ask the shell for the user's tokens.
func TestShellNotServedWhereTheDomainRedirects(t *testing.T) {
	session := shell_routed(t)
	original := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	t.Cleanup(func() { apps_bootstrap_ready.Store(original) })
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(web_path)

	request := httptest.NewRequest("GET", "/", nil)
	request.Host = "away.test"
	request.Header.Set("Accept", "text/html")
	request.Header.Set("Sec-Fetch-Dest", "document")
	request.AddCookie(&http.Cookie{Name: "session", Value: session})
	recorder := httptest.NewRecorder()
	r.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusFound || !strings.HasPrefix(recorder.Header().Get("Location"), "https://elsewhere.example") {
		t.Errorf("THE POINT: a signed-in visit to a redirecting host answered %d %q, want the redirect itself", recorder.Code, recorder.Header().Get("Location"))
	}
}

// TestShellNeitherWrapsNorTokensASite: a page a "site" action serves is the
// route owner's, script and all. Wrapped in the shell, its frame's handshake
// handed that script the visitor's token for the app, their identity and the
// shell's services; so it is served at the top, and a shell asked for its
// frame's token answers none.
func TestShellNeitherWrapsNorTokensASite(t *testing.T) {
	session := shell_routed(t)
	version := &AppVersion{Version: "1.0", Paths: []string{"siteapp"}, Actions: map[string]AppAction{
		"": {Function: "action_serve", Public: true, Site: true, Read: true},
	}}
	site := &App{id: "siteapp", internal: version}
	version.app = site
	apps_lock.Lock()
	apps[site.id] = site
	apps_lock.Unlock()
	resolution_invalidate()
	if _, err := route_create("site.test", "/docs", "app", site.id, "", "", 0); err != nil {
		t.Fatalf("route site.test/docs: %v", err)
	}
	gin.SetMode(gin.TestMode)

	wrapped := gin.New()
	wrapped.Use(domains_middleware())
	wrapped.NoRoute(func(c *gin.Context) {
		if web_should_serve_shell(c) {
			c.String(http.StatusOK, "shell")
			return
		}
		c.String(http.StatusOK, "page")
	})
	navigate := func(path string) string {
		request := httptest.NewRequest("GET", path, nil)
		request.Host = "site.test"
		request.Header.Set("Accept", "text/html")
		request.Header.Set("Sec-Fetch-Dest", "document")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		recorder := httptest.NewRecorder()
		wrapped.ServeHTTP(recorder, request)
		return recorder.Body.String()
	}
	if got := navigate("/feeds/"); got != "shell" {
		t.Fatalf("CONTROL: an app's page on the routed host was not wrapped: %q", got)
	}
	for _, path := range []string{"/docs/", "/docs/index.html"} {
		if got := navigate(path); got != "page" {
			t.Errorf("THE POINT: the site's page at %s was wrapped in the shell", path)
		}
	}

	tokens := gin.New()
	tokens.Use(domains_middleware())
	tokens.POST("/_/token", web_shell_token)
	token := func(body string) (int, map[string]any) {
		request := httptest.NewRequest("POST", "/_/token", strings.NewReader(body))
		request.Host = "site.test"
		request.Header.Set("Content-Type", "application/json")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		recorder := httptest.NewRecorder()
		tokens.ServeHTTP(recorder, request)
		answer := map[string]any{}
		_ = json.Unmarshal(recorder.Body.Bytes(), &answer)
		return recorder.Code, answer
	}
	if code, answer := token(`{"app":"feeds","address":"/feeds/"}`); code != http.StatusOK || answer["app"] != "bearertest" {
		t.Fatalf("CONTROL: a token for an app's frame on the routed host: %d %v", code, answer)
	}
	for _, body := range []string{`{"app":"docs","address":"/docs/index.html"}`, `{"app":"docs"}`} {
		if code, answer := token(body); code != http.StatusNotFound || answer["token"] != nil {
			t.Errorf("THE POINT: a token for the site's frame, asked as %s: %d %v", body, code, answer)
		}
	}
}
