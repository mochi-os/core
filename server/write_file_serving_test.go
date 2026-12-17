// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Tests of what a.write.file sends: the type it judged, a directory named with
// its trailing slash, and a site's pages sandboxed unless their route gives
// them the whole host.

package main

import (
	"bytes"
	"compress/gzip"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// write_file_request serves path through a.write.file for a request to url.
// site declares the action a site's; route, when not nil, is the domain route
// the request matched; prepare runs on the context first, as the action's own
// code would.
func write_file_request(t *testing.T, base string, url string, path string, site bool, route *route, prepare func(*gin.Context)) *httptest.ResponseRecorder {
	t.Helper()
	user := &User{UID: "testuser"}
	app := &App{id: "files"}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", url, nil)
	c.Request.Header.Set("Accept-Encoding", "gzip")
	a := &Action{web: c}
	if site {
		a.definition = &AppAction{Site: true}
	}
	if route != nil {
		a.domain = &DomainInfo{route: &DomainRouteInfo{owner: user}}
		c.Set("domain_route", route)
	}
	if prepare != nil {
		prepare(c)
	}
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("owner", user)
	thread.SetLocal("app", app)
	if _, err := a.sl_write_file(thread, sl.NewBuiltin("write.file", nil), sl.Tuple{sl.String(path)}, nil); err != nil {
		t.Fatalf("sl_write_file(%q) returned %v", path, err)
	}
	return w
}

// write_file_base makes the files directory write_file_request serves from.
func write_file_base(t *testing.T) string {
	t.Helper()
	test_data_directory(t)
	base := api_file_base(&User{UID: "testuser"}, &App{id: "files"})
	if err := os.MkdirAll(base, 0755); err != nil {
		t.Fatalf("creating files directory: %v", err)
	}
	return base
}

// TestWriteFileSendsTheJudgedType: the plain answer is typed from core's table,
// not by the host's MIME database or by sniffing, so a page under a name with
// no known type is sent as the download it was judged to be.
func TestWriteFileSendsTheJudgedType(t *testing.T) {
	base := write_file_base(t)
	page := []byte("<html><script>alert(1)</script></html>")
	for _, name := range []string{"clip.mp4", "notes", "song.opus"} {
		if err := os.WriteFile(filepath.Join(base, name), page, 0600); err != nil {
			t.Fatal(err)
		}
	}
	for name, want := range map[string]string{"clip.mp4": "video/mp4", "notes": "application/octet-stream", "song.opus": "audio/opus"} {
		w := write_file_request(t, base, "/files/"+name, name, false, nil, nil)
		if kind := w.Header().Get("Content-Type"); kind != want {
			t.Errorf("%s: Content-Type = %q, want %q, the type it was judged on", name, kind, want)
		}
	}
	if disposition := write_file_request(t, base, "/files/notes", "notes", false, nil, nil).Header().Get("Content-Disposition"); disposition != "attachment" {
		t.Errorf("an untyped page's disposition = %q, want attachment", disposition)
	}
}

// TestWriteFileJudgesTheActionsType: a type the action set is the one sent, so
// it is the one judged; a page cannot pass as the image its name says.
func TestWriteFileJudgesTheActionsType(t *testing.T) {
	base := write_file_base(t)
	if err := os.WriteFile(filepath.Join(base, "photo.png"), []byte("<html><script>alert(1)</script></html>"), 0600); err != nil {
		t.Fatal(err)
	}
	w := write_file_request(t, base, "/files/photo.png", "photo.png", false, nil, func(c *gin.Context) {
		c.Header("Content-Type", "text/html")
	})
	if kind := w.Header().Get("Content-Type"); kind != "text/html" {
		t.Fatalf("Content-Type = %q, want the action's text/html", kind)
	}
	if disposition := w.Header().Get("Content-Disposition"); disposition != "attachment" {
		t.Errorf("Content-Disposition = %q, want attachment: the page was judged as the image its name says", disposition)
	}
}

// TestWriteFilePackedSendsTheJudgedType: the gzipped copy is sent under the
// same type as the plain answer, not the extension's registered one.
func TestWriteFilePackedSendsTheJudgedType(t *testing.T) {
	base := write_file_base(t)
	script := bytes.Repeat([]byte("console.log('a long enough script to pack');\n"), 64)
	if err := os.WriteFile(filepath.Join(base, "app.js"), script, 0600); err != nil {
		t.Fatal(err)
	}
	var packed bytes.Buffer
	writer := gzip.NewWriter(&packed)
	writer.Write(script)
	writer.Close()
	if err := os.WriteFile(filepath.Join(base, "app.js.gz"), packed.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	stamp := time.Now().Add(-time.Hour)
	os.Chtimes(filepath.Join(base, "app.js"), stamp, stamp)
	os.Chtimes(filepath.Join(base, "app.js.gz"), stamp, stamp)

	w := write_file_request(t, base, "/files/app.js", "app.js", false, nil, nil)
	if w.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("CONTROL: the packed copy was not sent: %v", w.Header())
	}
	if kind := w.Header().Get("Content-Type"); kind != "text/javascript" {
		t.Errorf("Content-Type = %q, want text/javascript, the type the plain answer is judged and sent as", kind)
	}
}

// TestWriteFileServesADirectoryNamedWithItsSlash: a route hands on a directory
// request's remainder with its trailing slash, which is answered from the
// index; a file named with one is not a directory.
func TestWriteFileServesADirectoryNamedWithItsSlash(t *testing.T) {
	base := write_file_base(t)
	if err := os.MkdirAll(filepath.Join(base, "site", "docs"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "site", "docs", "index.html"), []byte("<h1>DOCS</h1>"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "site", "page.html"), []byte("<h1>PAGE</h1>"), 0600); err != nil {
		t.Fatal(err)
	}
	whole := &route{Path: "/"}

	w := write_file_request(t, base, "/docs/", "site/docs/", true, whole, nil)
	if w.Code != 200 || !strings.Contains(w.Body.String(), "DOCS") {
		t.Errorf("a directory below the root = %d %q, want its index", w.Code, w.Body.String())
	}
	if w := write_file_request(t, base, "/docs", "site/docs", true, whole, nil); w.Code != 301 || w.Header().Get("Location") != "/docs/" {
		t.Errorf("a directory without its slash = %d %q, want a redirect to /docs/", w.Code, w.Header().Get("Location"))
	}
	if w := write_file_request(t, base, "/page.html/", "site/page.html/", true, whole, nil); w.Code != 404 {
		t.Errorf("a file named as a directory = %d, want 404", w.Code)
	}
	if w := write_file_request(t, base, "/docs//", "site/docs//", true, whole, nil); w.Code != 400 {
		t.Errorf("a path ending in two slashes = %d, want 400", w.Code)
	}
}

// TestWriteFileSandboxesASiteSharingItsHost: a site's page renders in an origin
// of its own only on a route that gives it the whole host; on a narrower route
// or none it shares the host's cookies and core's endpoints, so it runs in a
// sandbox.
func TestWriteFileSandboxesASiteSharingItsHost(t *testing.T) {
	base := write_file_base(t)
	if err := os.WriteFile(filepath.Join(base, "page.html"), []byte("<script>fetch('/_/token',{method:'POST'})</script>"), 0600); err != nil {
		t.Fatal(err)
	}
	// site.example is its owner's; mochi.example is routed whole by a route
	// naming nobody, so anyone with an account may sign in there and hold its
	// sessions, and a site over it is sandboxed like one sharing its host.
	site_rows(t, map[string]string{"site.example": "u-owner", "mochi.example": "-"})
	owned, nobody := &route{Path: "/", Owner: "u-owner"}, &route{Path: "/"}
	cases := []struct {
		name   string
		host   string
		route  *route
		policy string
	}{
		{"the whole host", "site.example", owned, ""},
		{"a root stored before routes were normalised", "site.example", &route{Path: "", Owner: "u-owner"}, ""},
		{"the whole of a domain nobody runs", "mochi.example", nobody, site_policy},
		{"a domain nobody runs, named with a port and in capitals", "Mochi.Example:443", nobody, site_policy},
		{"a path route", "site.example", &route{Path: "/blog", Owner: "u-owner"}, site_policy},
		{"no route", "site.example", nil, site_policy},
	}
	for _, test := range cases {
		host := test.host
		w := write_file_request(t, base, "/blog/page.html", "page.html", true, test.route, func(c *gin.Context) { c.Request.Host = host })
		if w.Code != 200 || w.Header().Get("Content-Disposition") != "" {
			t.Fatalf("%s: served = %d %q, want the page rendered", test.name, w.Code, w.Header().Get("Content-Disposition"))
		}
		if policy := w.Header().Get("Content-Security-Policy"); policy != test.policy {
			t.Errorf("%s: Content-Security-Policy = %q, want %q", test.name, policy, test.policy)
		}
	}
}

// site_rows replaces the domains and their whole-domain routes: each domain
// run by the user named, by a route naming nobody for "-", or by no route at
// all for "". The handle registry and the sessions are emptied.
func site_rows(t *testing.T, rows map[string]string) {
	t.Helper()
	users := db_open("db/users.db")
	users.exec("create table if not exists handles (domain text not null, name text not null, user text not null, parent text not null default '', kind text not null default 'handle', created integer not null, primary key (domain, name))")
	users.exec("delete from handles")
	db_create("sessions")
	db_open("db/sessions.db").exec("delete from sessions")
	site_sessions_forget()
	domains := setup_domains_test_schema()
	domains.exec("delete from routes")
	domains.exec("delete from domains")
	for name, owner := range rows {
		domains.exec("insert into domains (domain, verified, created, updated) values (?, 1, 1, 1)", name)
		switch owner {
		case "":
		case "-":
			domains.exec("insert into routes (domain, path, method, target, owner, created, updated) values (?, '/', 'app', 'files', '', 1, 1)", name)
		default:
			domains.exec("insert into routes (domain, path, method, target, owner, created, updated) values (?, '/', 'app', 'files', ?, 1, 1)", name, owner)
		}
	}
}

// TestWriteFileSandboxesASiteOfTheServersSite: a host sharing its registrable
// domain with a domain of the server's where someone other than the route's
// owner may sign in - one nobody runs, or one another user runs - is the same
// site to a browser, so its pages would send that domain's SameSite session
// cookie with their requests and could set cookies for it; a site routed over
// the whole of one is sandboxed. One beside the route owner's own domains
// alone is a whole site. An address is a site of its own.
func TestWriteFileSandboxesASiteOfTheServersSite(t *testing.T) {
	base := write_file_base(t)
	if err := os.WriteFile(filepath.Join(base, "page.html"), []byte("<script>document.cookie='session=x; Domain=example.com'</script>"), 0600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		rows   map[string]string
		host   string
		policy string
	}{
		{"a subdomain of a domain nobody runs", map[string]string{"example.com": "", "blog.example.com": "u-owner"}, "blog.example.com", site_policy},
		{"a subdomain, named with a port and in capitals", map[string]string{"example.com": "", "blog.example.com": "u-owner"}, "Blog.Example.COM:8443", site_policy},
		{"a sibling of a domain another user runs", map[string]string{"social.example.com": "u-other", "blog.example.com": "u-owner"}, "blog.example.com", site_policy},
		{"the parent of a domain nobody runs", map[string]string{"social.example.com": "", "example.com": "u-owner"}, "example.com", site_policy},
		{"beside a wildcard nobody runs", map[string]string{"*.example.com": "", "blog.example.com": "u-owner"}, "blog.example.com", site_policy},
		{"a sibling of the route owner's own domain", map[string]string{"social.example.com": "u-owner", "blog.example.com": "u-owner"}, "blog.example.com", ""},
		{"another site", map[string]string{"example.com": "", "example.org": "u-owner"}, "example.org", ""},
		{"a name ending like a domain nobody runs", map[string]string{"example.com": "", "myexample.com": "u-owner"}, "myexample.com", ""},
		{"an address", map[string]string{"192.168.0.1": ""}, "10.0.0.1", ""},
	}
	for _, test := range cases {
		site_rows(t, test.rows)
		host := test.host
		w := write_file_request(t, base, "/page.html", "page.html", true, &route{Path: "/", Owner: "u-owner"}, func(c *gin.Context) { c.Request.Host = host })
		if w.Code != 200 || w.Header().Get("Content-Disposition") != "" {
			t.Fatalf("%s: served = %d %q, want the page rendered", test.name, w.Code, w.Header().Get("Content-Disposition"))
		}
		if policy := w.Header().Get("Content-Security-Policy"); policy != test.policy {
			t.Errorf("THE POINT: %s (%s beside %v): Content-Security-Policy = %q, want %q", test.name, test.host, test.rows, policy, test.policy)
		}
	}
}

// TestWriteFileSandboxesASiteBesideAnothersHandle: a domain the route's owner
// runs is not theirs alone to sign in on where someone else holds a handle on
// it, or on another domain of the same site - one an administrator gave, or
// one reserved before the route was made - so a site routed over the whole
// of it is sandboxed. The owner's own handles, and another's on another site,
// leave it whole.
func TestWriteFileSandboxesASiteBesideAnothersHandle(t *testing.T) {
	base := write_file_base(t)
	if err := os.WriteFile(filepath.Join(base, "page.html"), []byte("<script>fetch('/_/token',{method:'POST'})</script>"), 0600); err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		holder string
		domain string
		policy string
	}{
		{"another's handle on the owner's domain", "u-other", "example.com", site_policy},
		{"another's handle on a sibling the owner runs", "u-other", "social.example.com", site_policy},
		{"the owner's own handle", "u-owner", "example.com", ""},
		{"another's handle on another site", "u-other", "example.org", ""},
		{"another's handle on a name ending like the site", "u-other", "myexample.com", ""},
	}
	for _, test := range cases {
		site_rows(t, map[string]string{"example.com": "u-owner", "social.example.com": "u-owner", "example.org": "u-third", "myexample.com": "u-third"})
		db_open("db/users.db").exec("insert into handles (domain, name, user, created) values (?, 'zelda', ?, 1)", test.domain, test.holder)
		w := write_file_request(t, base, "/page.html", "page.html", true, &route{Path: "/", Owner: "u-owner"}, func(c *gin.Context) { c.Request.Host = "example.com" })
		if w.Code != 200 || w.Header().Get("Content-Disposition") != "" {
			t.Fatalf("%s: served = %d %q, want the page rendered", test.name, w.Code, w.Header().Get("Content-Disposition"))
		}
		if policy := w.Header().Get("Content-Security-Policy"); policy != test.policy {
			t.Errorf("THE POINT: %s: Content-Security-Policy = %q, want %q", test.name, policy, test.policy)
		}
	}
}

// TestWriteFileSandboxesASiteBesideASignInHost: a host of the same site where
// a live session was issued is a host people sign in on, though the server
// holds no domain for it (Mochi behind a proxy that ends TLS for it), so a
// site routed over the whole of another host of the site is sandboxed. A
// session that has expired, one on another site, one on the site's own host
// and one issued on no host count for nothing; one on a domain or under a
// wildcard the route's owner runs is judged as that domain is. A session
// counts from the moment it is issued.
func TestWriteFileSandboxesASiteBesideASignInHost(t *testing.T) {
	base := write_file_base(t)
	if err := os.WriteFile(filepath.Join(base, "page.html"), []byte("<script>fetch('/_/token',{method:'POST'})</script>"), 0600); err != nil {
		t.Fatal(err)
	}
	serve := func() string {
		t.Helper()
		w := write_file_request(t, base, "/page.html", "page.html", true, &route{Path: "/", Owner: "u-owner"}, func(c *gin.Context) { c.Request.Host = "blog.example.com" })
		if w.Code != 200 || w.Header().Get("Content-Disposition") != "" {
			t.Fatalf("served = %d %q, want the page rendered", w.Code, w.Header().Get("Content-Disposition"))
		}
		return w.Header().Get("Content-Security-Policy")
	}
	owned := map[string]string{"blog.example.com": "u-owner", "social.example.com": "u-owner"}
	cases := []struct {
		name    string
		rows    map[string]string
		host    string
		expired bool
		policy  string
	}{
		{"a session on a host with no domain", owned, "mochi.example.com", false, site_policy},
		{"an expired session there", owned, "mochi.example.com", true, ""},
		{"a session on another site", owned, "mochi.example.org", false, ""},
		{"a session on the site's own host", owned, "blog.example.com", false, ""},
		{"a session issued on no host", owned, "", false, ""},
		{"a session on a domain the owner runs", owned, "social.example.com", false, ""},
		{"a session under a wildcard the owner runs", map[string]string{"blog.example.com": "u-owner", "*.example.com": "u-owner"}, "mochi.example.com", false, ""},
	}
	for _, test := range cases {
		site_rows(t, test.rows)
		login_create("u-other", "", "", test.host)
		if test.expired {
			db_open("db/sessions.db").exec("update sessions set expires=? where user='u-other'", now()-1)
		}
		if policy := serve(); policy != test.policy {
			t.Errorf("THE POINT: %s (%q beside blog.example.com): Content-Security-Policy = %q, want %q", test.name, test.host, policy, test.policy)
		}
	}

	// Read once with no session on the host, the site is whole; the first
	// session issued there sandboxes it at once, not when the hosts are
	// next read.
	site_rows(t, owned)
	if policy := serve(); policy != "" {
		t.Fatalf("CONTROL: with no session the site's policy = %q", policy)
	}
	login_create("u-other", "", "", "mochi.example.com")
	if policy := serve(); policy != site_policy {
		t.Errorf("THE POINT: the site after a session was issued on mochi.example.com: Content-Security-Policy = %q, want %q", policy, site_policy)
	}
}
