// Mochi server: Web routing unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"github.com/gin-gonic/gin"
	"net/http"
	"net/http/httptest"
	"testing"
)

// create_web_test_env sets up a test environment for web routing tests
func create_web_test_env(t *testing.T) {
	t.Helper()
	test_data_directory(t)

	// Create settings database
	settings_db := db_open("db/settings.db")
	settings_db.exec("create table if not exists settings (name text primary key, value text not null)")

	// Create domains database
	domains := db_open("db/domains.db")
	domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null)")
	domains.exec("create table if not exists routes (domain text not null, path text not null default '', method text not null default 'app', target text not null, context text not null default '', owner integer not null default 0, priority integer not null default 0, enabled integer not null default 1, created integer not null, updated integer not null, primary key (domain, path), foreign key (domain) references domains(domain) on delete cascade)")
	domains.exec("create index if not exists routes_domain on routes(domain)")
	domains.exec("create table if not exists delegations (id integer primary key, domain text not null, path text not null, owner integer not null, created integer not null, updated integer not null, unique(domain, path, owner), foreign key (domain) references domains(domain) on delete cascade)")
	domains.exec("create index if not exists delegations_domain on delegations(domain)")
	domains.exec("create index if not exists delegations_owner on delegations(owner)")

	// Create users database for entities. uid and user_uid mirror the v51
	// schema so user_by_uid and entity loads don't fail in tests.
	users := db_open("db/users.db")
	users.exec("create table if not exists users (id integer primary key, uid text not null default '', username text unique not null, role text not null default 'user', timezone text not null default 'UTC', created integer not null, updated integer not null)")
	users.exec(`create trigger if not exists users_uid_insert after insert on users
		when new.uid is null or new.uid = ''
		begin
			update users set uid = lower(hex(randomblob(16))) where id = new.id;
		end`)
	users.exec("create table if not exists entities (id text primary key, user text not null, user_uid text not null default '', class text not null, name text not null, privacy text not null default 'private', data text not null default '', fingerprint text not null, created integer not null, updated integer not null)")

}

// Test domains_middleware sets context values
func TestDomainsMiddleware(t *testing.T) {
	create_web_test_env(t)

	// Set up domain and route
	domain_register("test.example.com")
	route_create("test.example.com", "/blog", "app", "myapp", "", "", 10)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.GET("/*path", func(c *gin.Context) {
		method, _ := c.Get("domain_method")
		target := c.GetString("domain_target")
		remaining := c.GetString("domain_remaining")

		c.JSON(200, gin.H{
			"method":    method,
			"target":    target,
			"remaining": remaining,
		})
	})

	req := httptest.NewRequest("GET", "/blog/123", nil)
	req.Host = "test.example.com"
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("Expected status 200, got %d", w.Code)
	}

	body := w.Body.String()
	if body == "" {
		t.Fatal("Expected response body")
	}

	// Check that context values were set
	if w.Body.String() == "" {
		t.Error("Expected response body with context values")
	}
}

// Test domains_middleware with no matching domain
func TestDomainsMiddlewareNoMatch(t *testing.T) {
	create_web_test_env(t)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.GET("/*path", func(c *gin.Context) {
		_, exists := c.Get("domain_method")
		c.JSON(200, gin.H{"has_domain": exists})
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Host = "unknown.example.com"
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("Expected status 200, got %d", w.Code)
	}
}

// Test domains_middleware with path-based route
func TestDomainsMiddlewarePathRoute(t *testing.T) {
	create_web_test_env(t)

	domain_register("example.com")
	route_create("example.com", "/api", "app", "api", "", "", 0)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.GET("/*path", func(c *gin.Context) {
		method, exists := c.Get("domain_method")
		target := c.GetString("domain_target")
		remaining := c.GetString("domain_remaining")

		if !exists {
			c.JSON(200, gin.H{"matched": false})
			return
		}
		c.JSON(200, gin.H{
			"matched":   true,
			"method":    method,
			"target":    target,
			"remaining": remaining,
		})
	})

	req := httptest.NewRequest("GET", "/api/users/123", nil)
	req.Host = "example.com"
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("Expected status 200, got %d", w.Code)
	}
}

// Test web_path with domain routing
func TestWebPathDomainRouting(t *testing.T) {
	create_web_test_env(t)

	// Create a test entity
	db := db_open("db/users.db")
	n := now()
	db.exec("insert into users (uid, username, role, created, updated) values ('u1', 'test@example.com', 'user', ?, ?)", n, n)
	db.exec("insert into entities (id, user, class, name, privacy, fingerprint, created, updated) values ('entity123', 1, 'person', 'Test', 'public', 'abc123', ?, ?)", n, n)

	// Set up domain and route
	domain_register("blog.example.com")
	route_create("blog.example.com", "", "entity", "entity123", "", "", 0)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(func(c *gin.Context) {
		// Simplified web_path for testing - just check domain routing triggers
		if method, exists := c.Get("domain_method"); exists && method.(string) != "" {
			target := c.GetString("domain_target")
			action := c.GetString("domain_remaining")
			c.JSON(200, gin.H{
				"routed_via": "domain",
				"method":     method,
				"target":     target,
				"action":     action,
			})
			return
		}
		c.JSON(200, gin.H{"routed_via": "path"})
	})

	req := httptest.NewRequest("GET", "/posts/123", nil)
	req.Host = "blog.example.com"
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("Expected status 200, got %d: %s", w.Code, w.Body.String())
	}
}

// Test web_path falls back to normal routing without domain match
func TestWebPathFallbackRouting(t *testing.T) {
	create_web_test_env(t)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(func(c *gin.Context) {
		if method, exists := c.Get("domain_method"); exists && method.(string) != "" {
			c.JSON(200, gin.H{"routed_via": "domain"})
			return
		}
		c.JSON(200, gin.H{"routed_via": "path"})
	})

	req := httptest.NewRequest("GET", "/chat/messages", nil)
	req.Host = "localhost"
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("Expected status 200, got %d", w.Code)
	}
}

// Test domain routing with wildcard domain
func TestWebPathWildcardDomain(t *testing.T) {
	create_web_test_env(t)

	domain_register("*.example.com")
	route_create("*.example.com", "", "app", "wildcard", "", "", 0)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(func(c *gin.Context) {
		if method, exists := c.Get("domain_method"); exists && method.(string) != "" {
			target := c.GetString("domain_target")
			c.JSON(200, gin.H{
				"routed_via": "domain",
				"method":     method,
				"target":     target,
			})
			return
		}
		c.JSON(200, gin.H{"routed_via": "path"})
	})

	req := httptest.NewRequest("GET", "/test", nil)
	req.Host = "subdomain.example.com"
	w := httptest.NewRecorder()

	r.ServeHTTP(w, req)

	if w.Code != 200 {
		t.Fatalf("Expected status 200, got %d", w.Code)
	}
}

// Test domain routing extracts correct remaining path
func TestWebPathRemainingPath(t *testing.T) {
	create_web_test_env(t)

	domain_register("api.example.com")
	// Verification is on by default, and an unverified domain never matches:
	// without this the middleware set nothing and the table was never reached.
	domain_update("api.example.com", map[string]any{"verified": 1})
	route_create("api.example.com", "/v1", "app", "api", "", "", 0)

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(func(c *gin.Context) {
		remaining := c.GetString("domain_remaining")
		c.JSON(200, gin.H{"remaining": remaining})
	})

	tests := []struct {
		path     string
		expected string
	}{
		{"/v1/users", "/users"},
		{"/v1/users/123", "/users/123"},
		{"/v1", ""},
		{"/v1/", "/"},
		// The rest of the path as the client escaped it: an escaped "?", "#"
		// or "/" stays escaped, and a byte Go will not keep in an escaped
		// path is percent-encoded.
		{"/v1/a%3Fb%23c%2Fd", "/a%3Fb%23c%2Fd"},
		{"/v1/a|b%2Fc", "/a%7Cb%2Fc"},
		{"/v1//x", "//x"},
	}

	for _, tt := range tests {
		req := httptest.NewRequest("GET", tt.path, nil)
		req.Host = "api.example.com"
		w := httptest.NewRecorder()

		r.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Errorf("Path %s: expected status 200, got %d", tt.path, w.Code)
			continue
		}
		var body struct {
			Remaining string `json:"remaining"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &body); err != nil {
			t.Fatalf("Path %s: %v", tt.path, err)
		}
		if body.Remaining != tt.expected {
			t.Errorf("Path %s: remaining %q, want %q", tt.path, body.Remaining, tt.expected)
		}
	}
}

// TestRedirectRouteKeepsTheEscapedRemainder: a redirect route appends the rest
// of the path to its target as the client escaped it, and the query after it.
// Appending the decoded rest turned an escaped "?" into the target's query, an
// escaped "#" into its fragment and an escaped "/" into another segment, and
// the request's own query was dropped.
func TestRedirectRouteKeepsTheEscapedRemainder(t *testing.T) {
	create_web_test_env(t)
	original := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	t.Cleanup(func() { apps_bootstrap_ready.Store(original) })
	for _, name := range []string{"go.test", "away.test"} {
		if _, err := domain_register(name); err != nil {
			t.Fatalf("register %s: %v", name, err)
		}
		domain_update(name, map[string]any{"verified": 1})
	}
	if _, err := route_create("go.test", "/go", "redirect", "https://elsewhere.example", "", "", 0); err != nil {
		t.Fatalf("route go.test: %v", err)
	}
	if _, err := route_create("away.test", "/", "redirect", "https://elsewhere.example", "", "", 0); err != nil {
		t.Fatalf("route away.test: %v", err)
	}

	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(domains_middleware())
	r.NoRoute(web_path)

	tests := []struct {
		host     string
		path     string
		location string
	}{
		{"go.test", "/go/a%3Fb%23c%2Fd", "https://elsewhere.example/a%3Fb%23c%2Fd"},
		{"go.test", "/go/a%3Fb?x=1&y=2", "https://elsewhere.example/a%3Fb?x=1&y=2"},
		{"go.test", "/go/a|b%2Fc", "https://elsewhere.example/a%7Cb%2Fc"},
		{"go.test", "/go?x=1", "https://elsewhere.example?x=1"},
		{"away.test", "/x%2Fy?q=1", "https://elsewhere.example/x%2Fy?q=1"},
	}
	for _, tt := range tests {
		request := httptest.NewRequest("GET", tt.path, nil)
		request.Host = tt.host
		recorder := httptest.NewRecorder()
		r.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusFound {
			t.Errorf("%s%s: answered %d, want 302", tt.host, tt.path, recorder.Code)
			continue
		}
		if location := recorder.Header().Get("Location"); location != tt.location {
			t.Errorf("THE POINT: %s%s redirected to %q, want %q", tt.host, tt.path, location, tt.location)
		}
	}
}

// web_is_localhost decides cookie Secure and the OAuth callback scheme, so a
// request merely claiming 127.0.0.1 must not qualify. Asserts the behaviour, so
// it also fails if the decision is ever routed back through ClientIP.
func TestLocalhostIgnoresForwardedFor(t *testing.T) {
	gin.SetMode(gin.TestMode)

	tests := []struct {
		name      string
		remote    string
		forwarded string
		want      bool
	}{
		{"remote localhost", "127.0.0.1:5000", "", true},
		{"remote localhost IPv6", "[::1]:5000", "", true},
		{"remote external", "203.0.113.9:5000", "", false},
		// The attack: an external caller claiming to be local.
		{"forwarded localhost from outside", "203.0.113.9:5000", "127.0.0.1", false},
		{"forwarded localhost IPv6 from outside", "203.0.113.9:5000", "::1", false},
		// And the reverse, so a genuinely local caller is not talked out of it.
		{"forwarded external from localhost", "127.0.0.1:5000", "203.0.113.9", true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			request := httptest.NewRequest("GET", "/", nil)
			request.RemoteAddr = test.remote
			if test.forwarded != "" {
				request.Header.Set("X-Forwarded-For", test.forwarded)
			}

			engine := gin.New()
			if err := engine.SetTrustedProxies(nil); err != nil {
				t.Fatalf("SetTrustedProxies: %v", err)
			}
			var got bool
			engine.GET("/", func(c *gin.Context) { got = web_is_localhost(c) })
			engine.ServeHTTP(httptest.NewRecorder(), request)

			if got != test.want {
				t.Errorf("web_is_localhost() = %v, want %v (remote %s, X-Forwarded-For %q)",
					got, test.want, test.remote, test.forwarded)
			}
		})
	}
}

func Test_web_log_redact(t *testing.T) {
	cases := []struct {
		path string
		want string
	}{
		{"/_/websocket?token=abc.def.ghi", "/_/websocket?token=redacted"},
		{"/feeds/x/-/file?token=eyJhbGci&thumbnail=1", "/feeds/x/-/file?token=redacted&thumbnail=1"},
		{"/feeds/x/-/file?thumbnail=1&token=eyJhbGci", "/feeds/x/-/file?thumbnail=1&token=redacted"},
		{"/feeds/x/-/list?cursor=10", "/feeds/x/-/list?cursor=10"},
		{"/_/health", "/_/health"},
	}
	for _, c := range cases {
		if got := web_log_redact(c.path); got != c.want {
			t.Errorf("web_log_redact(%q) = %q, want %q", c.path, got, c.want)
		}
	}
}
