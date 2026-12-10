// Mochi server: the shell's login exemption follows the login_app setting.
//
// A literal "/login" is wrong in both directions - a renamed login app gets
// wrapped and loops, and an app that binds the path `login` stops being wrapped
// and gets its bundle running top-level, same-origin and cookie-bearing.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/gin-gonic/gin"
)

// shell_wraps reports whether a top-level GET for path would be shell-wrapped.
// The headers are a plain browser navigation, so the only thing under test is
// the path decision.
func shell_wraps(path string) bool {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", path, nil)
	c.Request.Header.Set("Sec-Fetch-Dest", "document")
	c.Request.Header.Set("Accept", "text/html")
	return shell_wrap_candidate(c)
}

// shell_login_app_set points the login_app setting at a path, as an
// administrator would. Mirrors the override the app_login_owns tests use.
func shell_login_app_set(t *testing.T, path string) {
	t.Helper()
	db := db_open("db/settings.db")
	db.exec("create table if not exists settings (name text primary key, value text not null)")
	db.exec("replace into settings (name, value) values ('login_app', ?)", path)
}

// TestShellExemptsTheDefaultLoginPath is the control: with the setting at its
// default the behaviour is unchanged, so the two tests below are measuring the
// setting rather than a blanket change.
func TestShellExemptsTheDefaultLoginPath(t *testing.T) {
	create_test_routing_env(t)
	shell_login_app_set(t, "login")

	if shell_wraps("/login") {
		t.Error("/login must not be shell-wrapped: its interstitials need their cookies")
	}
	if shell_wraps("/login/identity") {
		t.Error("/login/identity must not be shell-wrapped")
	}
	if !shell_wraps("/feeds") {
		t.Error("an ordinary app must still be shell-wrapped")
	}
}

// TestShellExemptionFollowsARenamedLoginApp is the first failure direction. An
// operator who repoints login_app must not have the new login app wrapped.
func TestShellExemptionFollowsARenamedLoginApp(t *testing.T) {
	create_test_routing_env(t)
	shell_login_app_set(t, "welcome")

	if shell_wraps("/welcome") {
		t.Error("the renamed login app is shell-wrapped: its interstitials load in the sandboxed iframe with cookies stripped, and loop")
	}
	if shell_wraps("/welcome/identity") {
		t.Error("the renamed login app's sub-paths are shell-wrapped")
	}
}

// TestShellWrapsAnAppMerelyBoundToLogin is the second, sharper direction. Once
// login_app points elsewhere, an app sitting on the path `login` is an
// ordinary app and must be wrapped like any other - the literal let it opt out
// of the sandbox by choosing its path.
func TestShellWrapsAnAppMerelyBoundToLogin(t *testing.T) {
	create_test_routing_env(t)
	shell_login_app_set(t, "welcome")

	if !shell_wraps("/login") {
		t.Error("an app on the path `login` escaped the shell after login_app moved away: its bundle would run top-level, same-origin and cookie-bearing")
	}
	if !shell_wraps("/login/anything") {
		t.Error("sub-paths of a non-login app on `login` escaped the shell")
	}
}

// TestShellAndClosingGateAgreeOnTheLoginApp. Two shell-level gates ask which
// paths belong to the login app; asking it the same way is what stops them
// disagreeing, the same argument shell_wrap_candidate already makes for
// sharing shell_resource_path with web_resource_guard.
func TestShellAndClosingGateAgreeOnTheLoginApp(t *testing.T) {
	create_test_routing_env(t)

	for _, bound := range []string{"login", "welcome"} {
		shell_login_app_set(t, bound)
		for _, path := range []string{"/login", "/login/identity", "/welcome", "/welcome/identity", "/feeds"} {
			owned := app_login_owns(web_segments(httptest.NewRequest("GET", path, nil).URL))
			if shell_wraps(path) == owned {
				t.Errorf("login_app=%q path=%q: shell wrap and login ownership disagree (owned=%v)", bound, path, owned)
			}
		}
	}
}

// TestLoginExemptionReadsTheRoutedSegment: routing splits the escaped path, so
// "/login%2Fx" names one segment, "login/x", and is served by the root app,
// not by login. The exemptions judged the decoded path, "/login/x", and
// exempted it as login's: the root app's page was served top-level, outside
// the shell, and no account gate sent a closing or identity-less account on.
func TestLoginExemptionReadsTheRoutedSegment(t *testing.T) {
	create_test_routing_env(t)
	shell_login_app_set(t, "login")

	for _, path := range []string{"/login%2Fx", "/login%2fx", "/login%2F"} {
		if !shell_wraps(path) {
			t.Errorf("THE POINT: %s is routed to the root app, yet escaped the shell as the login app's", path)
		}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", path, nil)
		c.Request.Header.Set("Accept", "text/html")
		if !web_navigation(c) {
			t.Errorf("THE POINT: %s is routed to the root app, yet the account gates passed it as the login app's", path)
		}
	}
	// Control: the login app's own pages, escaped or not, stay exempt.
	for _, path := range []string{"/login", "/login/", "/login/identity", "/login/a%2Fb"} {
		if shell_wraps(path) {
			t.Errorf("%s is the login app's and was shell-wrapped", path)
		}
	}
}

// TestCoreExemptionReadsTheRoutedSegment: "/_%2Fx" decodes to "/_/x" but is one
// routed segment, "_/x", which core does not own and routing hands to the root
// app. Judged on the decoded path, the page was served outside the shell and
// past the account gates.
func TestCoreExemptionReadsTheRoutedSegment(t *testing.T) {
	create_test_routing_env(t)

	navigation := func(path string) bool {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", path, nil)
		c.Request.Header.Set("Accept", "text/html")
		return web_navigation(c)
	}
	for _, path := range []string{"/_%2Fx", "/_%2fx", "/_%2F"} {
		if !shell_wraps(path) {
			t.Errorf("THE POINT: %s is routed to the root app, yet escaped the shell as core's own", path)
		}
		if !navigation(path) {
			t.Errorf("THE POINT: %s is routed to the root app, yet the account gates passed it as core's own", path)
		}
	}
	// Control: core's own paths stay exempt.
	for _, path := range []string{"/_/x", "/_/health", "/_", "/_/"} {
		if shell_wraps(path) {
			t.Errorf("%s is core's and was shell-wrapped", path)
		}
		if navigation(path) {
			t.Errorf("%s is core's and was taken for a page navigation", path)
		}
	}
}

// TestCorePathsAreNotServedByTheRootApp: a path under "/_/" the router has no
// route for is core's, and not found. Handed on, the root app served it as a
// page with the shell and the account gates exempt.
func TestCorePathsAreNotServedByTheRootApp(t *testing.T) {
	create_test_routing_env(t)
	apps["root-app"] = &App{id: "root-app", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Paths: []string{""}}}}
	apps_path_set("", "root-app")
	resolution_invalidate()
	ready := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	t.Cleanup(func() { apps_bootstrap_ready.Store(ready) })
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.NoRoute(web_path)

	answer := func(path string) (int, string) {
		request := httptest.NewRequest("GET", path, nil)
		request.Header.Set("Accept", "application/json")
		recorder := httptest.NewRecorder()
		r.ServeHTTP(recorder, request)
		var body struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(recorder.Body.Bytes(), &body)
		return recorder.Code, body.Error
	}
	for _, path := range []string{"/_/x", "/_/x/y", "/_", "/_/"} {
		if code, error := answer(path); code != http.StatusNotFound || error != "not_found" {
			t.Errorf("THE POINT: %s answered %d %q, want core's 404 not_found, not the root app", path, code, error)
		}
	}
	// Control: a path core does not own reaches the root app, whose miss is
	// action_not_found, so the assertion above tells the two apart.
	for _, path := range []string{"/nothing", "/_%2Fx"} {
		if code, error := answer(path); code != http.StatusNotFound || error != "action_not_found" {
			t.Errorf("%s answered %d %q, want the root app's action_not_found", path, code, error)
		}
	}
}

// shell_login_routed is shell_routed with a login app on the login path and a
// third host, login.test, routed to it: site.test serves bearertest at every
// path, /login included, and login.test serves the login app at every path.
func shell_login_routed(t *testing.T) string {
	t.Helper()
	session := shell_routed(t)
	shell_login_app_set(t, "login")
	login := &App{id: "loginapp", fingerprint: fingerprint("loginapp"), internal: &AppVersion{Paths: []string{"login"}}, development: true}
	apps_lock.Lock()
	apps[login.id] = login
	apps_lock.Unlock()
	resolution_invalidate()
	if _, err := domain_register("login.test"); err != nil {
		t.Fatalf("register login.test: %v", err)
	}
	db_open("db/domains.db").exec("update domains set verified=1 where domain=?", "login.test")
	if _, err := route_create("login.test", "/", "app", login.id, "", "", 0); err != nil {
		t.Fatalf("route login.test: %v", err)
	}
	return session
}

// shell_login_probe runs a signed-in top-level GET for path on host through
// domain routing, and reports what the shell's wrap gate and the account gates
// make of it.
func shell_login_probe(session string, host string, path string) (wrap bool, navigation bool) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(func(c *gin.Context) {
		wrap = shell_wrap_candidate(c)
		navigation = web_navigation(c)
		c.Status(http.StatusNoContent)
	})
	request := httptest.NewRequest("GET", path, nil)
	request.Host = host
	request.Header.Set("Accept", "text/html")
	request.Header.Set("Sec-Fetch-Dest", "document")
	request.AddCookie(&http.Cookie{Name: "session", Value: session})
	r.ServeHTTP(httptest.NewRecorder(), request)
	return wrap, navigation
}

// TestLoginServesFollowsTheDomainRoute: whether the login app answers a path
// is the route's to say where a route covers it. A route to another app serves
// that app's page at /login, and a route to the login app serves the login app
// at every path.
func TestLoginServesFollowsTheDomainRoute(t *testing.T) {
	shell_login_routed(t)
	cases := []struct {
		name  string
		path  string
		match *route_match
		want  bool
	}{
		{"no route, login path", "/login/identity", nil, true},
		{"no route, another path", "/feeds", nil, false},
		{"route to another app, login path", "/login", &route_match{route: &route{Method: "app", Target: "bearertest"}}, false},
		{"route to the login app, any path", "/anything", &route_match{route: &route{Method: "app", Target: "loginapp"}}, true},
		{"redirecting route, login path", "/login", &route_match{route: &route{Method: "redirect", Target: "https://elsewhere.example"}}, false},
		{"entity route, login path", "/login", &route_match{route: &route{Method: "entity", Target: test_entity_id('e')}}, false},
	}
	for _, c := range cases {
		address, _ := url.Parse(c.path)
		if got := web_login_serves(nil, address, c.match); got != c.want {
			t.Errorf("%s: web_login_serves(%s) = %v, want %v", c.name, c.path, got, c.want)
		}
	}
}

// TestLoginExemptionFollowsTheDomainRoute: on a host routed to an app, /login
// is that app's page. Exempted as the login app's, it was served top-level,
// beside the session cookie, and past the account gates.
func TestLoginExemptionFollowsTheDomainRoute(t *testing.T) {
	session := shell_login_routed(t)

	for _, path := range []string{"/login", "/login/identity"} {
		wrap, navigation := shell_login_probe(session, "site.test", path)
		if !wrap {
			t.Errorf("THE POINT: %s on a host routed to bearertest is bearertest's page, yet escaped the shell as the login app's", path)
		}
		if !navigation {
			t.Errorf("THE POINT: %s on a host routed to bearertest is bearertest's page, yet the account gates passed it as the login app's", path)
		}
	}
	// A host routed to the login app serves it at every path.
	for _, path := range []string{"/", "/identity", "/anything"} {
		wrap, navigation := shell_login_probe(session, "login.test", path)
		if wrap || navigation {
			t.Errorf("%s on a host routed to the login app: wrap=%v navigation=%v, want both false", path, wrap, navigation)
		}
	}
	// Control: where no route covers the request, the login path is exempt
	// and another path is not.
	for _, path := range []string{"/login", "/login/identity"} {
		if wrap, navigation := shell_login_probe(session, "localhost", path); wrap || navigation {
			t.Errorf("%s with no route: wrap=%v navigation=%v, want both false", path, wrap, navigation)
		}
	}
	if wrap, navigation := shell_login_probe(session, "localhost", "/feeds"); !wrap || !navigation {
		t.Errorf("/feeds with no route: wrap=%v navigation=%v, want both true", wrap, navigation)
	}
}

// TestLoginDetourOnARoutedHost: an account that may load only the login app's
// pages was redirected to /login/<page> on a host whose route serves another
// app there, which the same gate redirected again, for ever. It is told why
// instead, in the words web_action uses for a client that is not a browser.
func TestLoginDetourOnARoutedHost(t *testing.T) {
	session := shell_login_routed(t)
	ready := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	t.Cleanup(func() { apps_bootstrap_ready.Store(ready) })
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(web_path)
	visit := func(host string, path string) (int, string, string) {
		request := httptest.NewRequest("GET", path, nil)
		request.Host = host
		request.Header.Set("Accept", "text/html")
		request.Header.Set("Sec-Fetch-Dest", "document")
		request.AddCookie(&http.Cookie{Name: "session", Value: session})
		recorder := httptest.NewRecorder()
		r.ServeHTTP(recorder, request)
		var body struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(recorder.Body.Bytes(), &body)
		return recorder.Code, body.Error, recorder.Header().Get("Location")
	}
	users := db_open("db/users.db")

	cases := []struct {
		name   string
		setup  string
		status int
		code   string
		page   string
	}{
		{"identity", "delete from entities where user='bearer-user'", http.StatusForbidden, "identity_required", "/login/identity"},
		{"closing", "update users set status='closing' where uid='bearer-user'", http.StatusForbidden, "account_closing", "/login/closing"},
		{"restore", "update users set status='pending-restore' where uid='bearer-user'", http.StatusServiceUnavailable, "restore_in_progress", "/login/restore"},
	}
	for _, c := range cases {
		users.exec(c.setup)
		for _, path := range []string{"/", c.page} {
			if status, code, location := visit("site.test", path); status != c.status || code != c.code {
				t.Errorf("THE POINT: %s account at %s on a host routed to bearertest answered %d %q %q, want %d %q", c.name, path, status, code, location, c.status, c.code)
			}
		}
		// Control: where the login app serves its own path, the account is
		// sent there.
		if status, _, location := visit("localhost", "/"); status != http.StatusFound || location != c.page {
			t.Errorf("%s account with no route answered %d %q, want a redirect to %s", c.name, status, location, c.page)
		}
		users.exec("update users set status='active' where uid='bearer-user'")
	}
}
