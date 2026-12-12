// Mochi server: a page on a domain routed whole to an app describes what the
// same page describes on the app's own path, and no more.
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
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

// opengraph_route_source is the app's Starlark: a post is described to whoever
// asks as a stranger sees it, so a private one is described to nobody, with a
// picture named from the host's root at the path the app answers at there,
// and a page naming no entity reads the title of the site whose storage it is
// given. An action answers the path the app answers at on the request's host
// and the request's origin, and the attachment route answers the picture's id.
const opengraph_route_source = `
def database_create():
    mochi.db.execute("create table posts (id text not null primary key, feed text not null, title text not null, body text not null, public integer not null)")
    mochi.db.execute("create table site (title text not null)")

def opengraph_post(params):
    og = {"title": "Nothing here"}
    post = mochi.db.row("select * from posts where id=? and feed=?", params.get("post", ""), params.get("entity", ""))
    if post and post["public"]:
        og["title"] = post["title"]
        og["description"] = post["body"]
        og["type"] = "article"
        og["entry"] = {"content": "<p>" + post["body"] + "</p>", "author": "News"}
        og["image"] = params["base"] + "/" + params["fingerprint"] + "/-/attachments/picture"
    return og

def action_base(a):
    a.json({"base": a.base, "origin": a.origin})

def action_attachment(a):
    a.json({"attachment": a.input("id")})

def opengraph_site(params):
    row = mochi.db.row("select title from site")
    return {"title": row["title"] if row else "Nothing here"}

def opengraph_root(params):
    return {"title": "Root of " + params.get("fingerprint", "")}

def opengraph_server(params):
    return {"title": mochi.server.url() or "No address"}
`

const opengraph_route_page = `<!doctype html>
<html lang="en">
  <head>
    <title>Original</title>
    <meta property="og:title" content="Original" />
    <meta property="og:description" content="Original" />
    <meta property="og:type" content="website" />
  </head>
  <body>
    <div id="root"></div>
  </body>
</html>
`

// opengraph_route_env holds one account's feed, with a public post and a
// private one in that account's storage, served by an app with a database at
// /routetest/ and on site.example, a domain routed whole to the app and owned
// by a second account, whose storage holds a site title and no posts. Returns
// the router and the feed.
func opengraph_route_env(t *testing.T) (*gin.Engine, *Entity) {
	t.Helper()
	create_web_test_env(t)
	request_starlark()
	users := db_open("db/users.db")
	users.exec("drop table if exists users")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default '', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")
	users.exec("insert into users (uid, username) values ('feed-owner', 'owner@example.com'), ('site-owner', 'site@example.com')")
	users.exec("drop table if exists entities")
	users.exec("create table entities (id text not null primary key, private text not null default '', fingerprint text not null default '', user text not null, parent text not null default '', class text not null default '', name text not null default '', privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	owner, site, feed := test_entity_id('p'), test_entity_id('s'), test_entity_id('f')
	users.exec("insert into entities (id, fingerprint, user, class, name) values (?, ?, 'feed-owner', 'person', 'Owner')", owner, fingerprint(owner))
	users.exec("insert into entities (id, fingerprint, user, class, name) values (?, ?, 'site-owner', 'person', 'Site')", site, fingerprint(site))
	users.exec("insert into entities (id, fingerprint, user, class, name) values (?, ?, 'feed-owner', 'feed', 'News')", feed, fingerprint(feed))

	base := t.TempDir()
	star := filepath.Join(base, "routetest.star")
	if err := os.WriteFile(star, []byte(opengraph_route_source), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "index.html"), []byte(opengraph_route_page), 0o600); err != nil {
		t.Fatal(err)
	}
	version := &AppVersion{Version: "1.0", base: base, Execute: []string{star}, Paths: []string{"routetest"}, Classes: []string{"feed"},
		Actions: map[string]AppAction{
			":feed":                   {File: "index.html", Public: true, OpenGraph: "opengraph_root"},
			":feed/:post":             {File: "index.html", Public: true, OpenGraph: "opengraph_post"},
			"about":                   {File: "index.html", Public: true, OpenGraph: "opengraph_site"},
			"server":                  {File: "index.html", Public: true, OpenGraph: "opengraph_server"},
			"-/base":                  {Function: "action_base", Public: true, Read: true},
			":feed/-/base":            {Function: "action_base", Public: true, Read: true},
			":feed/-/attachments/:id": {Function: "action_attachment", Public: true, Read: true, Asset: true},
		}}
	version.Architecture.Engine = "starlark"
	version.Database.File = "routetest.db"
	version.Database.Schema = 1
	version.Database.Create.Function = "database_create"
	app := &App{id: "routetest", internal: version}
	version.app = app

	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{app.id: app}
	apps_lock.Unlock()
	resolution_invalidate()
	ready := apps_bootstrap_ready.Load()
	apps_bootstrap_ready.Store(true)
	t.Cleanup(func() {
		db_purge_prefix("users")
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
		resolution_invalidate()
		apps_bootstrap_ready.Store(ready)
	})

	e := entity_by_any(feed)
	if e == nil {
		t.Fatal("the feed did not load")
	}
	opengraph_route_seed(t, app, user_owning_entity(feed), "insert into posts (id, feed, title, body, public) values ('open', ?, 'Open post title', 'Open post body', 1)", feed)
	opengraph_route_seed(t, app, user_owning_entity(feed), "insert into posts (id, feed, title, body, public) values ('closed', ?, 'Closed post title', 'Closed post body', 0)", feed)
	opengraph_route_seed(t, app, user_by_uid("site-owner"), "insert into site (title) values ('Route owner site')")

	if _, err := domain_register("site.example"); err != nil {
		t.Fatal(err)
	}
	domain_update("site.example", map[string]any{"verified": 1})
	if _, err := route_create("site.example", "", "app", app.id, "", "site-owner", 0); err != nil {
		t.Fatal(err)
	}

	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(domains_middleware())
	router.NoRoute(web_path)
	return router, e
}

// opengraph_route_seed runs a statement in an account's database for the app.
func opengraph_route_seed(t *testing.T, app *App, u *User, statement string, arguments ...any) {
	t.Helper()
	if u == nil {
		t.Fatal("the account to seed did not load")
	}
	db := db_app(u, app)
	if db == nil {
		t.Fatalf("no database for %s", u.UID)
	}
	defer db.close()
	db.exec(statement, arguments...)
}

// opengraph_route_get fetches a page as a crawler does: anonymously, asking for
// HTML.
func opengraph_route_get(t *testing.T, router *gin.Engine, host string, path string) string {
	t.Helper()
	request := httptest.NewRequest("GET", path, nil)
	request.Host = host
	request.Header.Set("Accept", "text/html")
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("%s%s answered %d: %.300s", host, path, recorder.Code, recorder.Body.String())
	}
	return recorder.Body.String()
}

var opengraph_route_tag = regexp.MustCompile(`<meta property="og:(?:title|description|type)" content="[^"]*" />|<div hidden>.*?</div><div id="root">`)

// opengraph_route_described is what a page tells those that read it without
// running it: its og:title, og:description and og:type, and its entry. Its
// og:url and base differ by address, so are left out.
func opengraph_route_described(body string) string {
	return strings.Join(opengraph_route_tag.FindAllString(body, -1), "\n")
}

// TestOpenGraphOnAWholeSiteRouteMatchesTheAppsOwnPath is the finding: a post's
// page on a domain routed whole to its app reached the app with no entity, so
// the Open Graph path found no owner, declined, and the page went out with the
// app's static tags and no entry, where /<app>/<feed>/<post> describes the
// post. The feed's owner is not the route's, so reading the route owner's
// storage finds no post either.
func TestOpenGraphOnAWholeSiteRouteMatchesTheAppsOwnPath(t *testing.T) {
	load_core_labels()
	router, feed := opengraph_route_env(t)

	own := opengraph_route_get(t, router, "localhost", "/routetest/"+feed.Fingerprint+"/open")
	if !strings.Contains(own, `<meta property="og:title" content="Open post title" />`) || !strings.Contains(own, "Open post body</p>") {
		t.Fatalf("the app's own path does not describe the post, so there is nothing to compare with:\n%s", own)
	}

	routed := opengraph_route_get(t, router, "site.example", "/"+feed.Fingerprint+"/open")
	if !strings.Contains(routed, `<meta property="og:title" content="Open post title" />`) || !strings.Contains(routed, `<article class="h-entry">`) {
		t.Errorf("THE POINT: the post's page on the routed domain does not describe the post:\n%s", routed)
	}
	if got, want := opengraph_route_described(routed), opengraph_route_described(own); got != want {
		t.Errorf("the routed page describes\n%s\nwhere the app's own path describes\n%s", got, want)
	}
}

// TestOpenGraphOnAWholeSiteRouteDescribesNoPrivatePost: the routed page asks
// the same function in the same storage, so a post it describes to nobody
// stays undescribed there too. The function's own answer is on both pages,
// so it ran on both.
func TestOpenGraphOnAWholeSiteRouteDescribesNoPrivatePost(t *testing.T) {
	load_core_labels()
	router, feed := opengraph_route_env(t)

	for _, page := range []struct{ host, path string }{
		{"localhost", "/routetest/" + feed.Fingerprint + "/closed"},
		{"site.example", "/" + feed.Fingerprint + "/closed"},
	} {
		body := opengraph_route_get(t, router, page.host, page.path)
		if strings.Contains(body, "Closed post") {
			t.Errorf("THE POINT: %s%s describes a private post to an anonymous visitor:\n%s", page.host, page.path, body)
		}
		if !strings.Contains(body, `<meta property="og:title" content="Nothing here" />`) {
			t.Errorf("%s%s was not described by the app's function:\n%s", page.host, page.path, body)
		}
	}
}

// TestOpenGraphOnAWholeSiteRouteNamesNoUnknownEntity: a first segment of an
// entity's shape that names none here is described by nobody on the app's own
// path, so not by the route owner's storage either.
func TestOpenGraphOnAWholeSiteRouteNamesNoUnknownEntity(t *testing.T) {
	load_core_labels()
	router, _ := opengraph_route_env(t)
	unknown := fingerprint(test_entity_id('u'))
	if !is_entity_segment(unknown) || entity_by_any(unknown) != nil {
		t.Fatalf("%q is not an unknown entity's fingerprint", unknown)
	}

	own := opengraph_route_get(t, router, "localhost", "/routetest/"+unknown+"/open")
	routed := opengraph_route_get(t, router, "site.example", "/"+unknown+"/open")
	if !strings.Contains(own, `<meta property="og:title" content="Original" />`) {
		t.Fatalf("the app's own path described a page naming an unknown entity:\n%s", own)
	}
	if got, want := opengraph_route_described(routed), opengraph_route_described(own); got != want {
		t.Errorf("THE POINT: the routed page describes\n%s\nwhere the app's own path describes\n%s", got, want)
	}
}

// TestOpenGraphOnAWholeSiteRouteReadsTheRouteOwnerForAPageNamingNoEntity: a
// page whose path names no entity is described from the route owner's
// storage, which the route's own actions read for an anonymous caller.
func TestOpenGraphOnAWholeSiteRouteReadsTheRouteOwnerForAPageNamingNoEntity(t *testing.T) {
	load_core_labels()
	router, _ := opengraph_route_env(t)

	routed := opengraph_route_get(t, router, "site.example", "/about")
	if !strings.Contains(routed, `<meta property="og:title" content="Route owner site" />`) {
		t.Errorf("THE POINT: the routed page naming no entity is not described from the route owner's storage:\n%s", routed)
	}
}

// opengraph_route_more serves the app on four more domains: news.example,
// whose route at /news hands the app the paths beneath it, paper.example,
// whose route does so at a path an address must escape, journal.example,
// whose route at /journal serves the feed itself, and blog.example, routed
// whole to the feed, the usual blog setup.
func opengraph_route_more(t *testing.T, feed *Entity) {
	t.Helper()
	for _, more := range []struct{ domain, path, method, target string }{
		{"news.example", "/news", "app", "routetest"},
		{"paper.example", "/our news", "app", "routetest"},
		{"journal.example", "/journal", "entity", feed.ID},
		{"blog.example", "", "entity", feed.ID},
	} {
		if _, err := domain_register(more.domain); err != nil {
			t.Fatal(err)
		}
		domain_update(more.domain, map[string]any{"verified": 1})
		if _, err := route_create(more.domain, more.path, more.method, more.target, "", "site-owner", 0); err != nil {
			t.Fatal(err)
		}
	}
}

// opengraph_route_fetch fetches an absolute address on its own host,
// anonymously, asking for what accept names.
func opengraph_route_fetch(router *gin.Engine, address string, accept string) *httptest.ResponseRecorder {
	recorder := httptest.NewRecorder()
	parsed, err := url.Parse(address)
	if err != nil || parsed.Host == "" {
		recorder.Code = 0
		recorder.Body.WriteString("not an absolute address")
		return recorder
	}
	request := httptest.NewRequest("GET", parsed.RequestURI(), nil)
	request.Host = parsed.Host
	if accept != "" {
		request.Header.Set("Accept", accept)
	}
	router.ServeHTTP(recorder, request)
	return recorder
}

// TestActionBaseIsWhereTheAppAnswers: a.base is the path the app answers at
// on the host the request came by, which a link to one of its pages there is
// built on: the app's own path where no route served the request, whichever
// way the path named the app; nothing under a route over the whole host, to
// the app or to one of its entities, which hands the app every path there;
// and a route's own path under a route beneath one, to the app or to one
// entity, escaped as it goes in an address. A post's address built on it as
// feeds' web feed builds one, a.origin + a.base + "/<fingerprint>/<post>",
// opens the post's page.
func TestActionBaseIsWhereTheAppAnswers(t *testing.T) {
	load_core_labels()
	router, feed := opengraph_route_env(t)
	opengraph_route_more(t, feed)

	for _, c := range []struct{ when, host, path, want string }{
		{"the app's own path", "localhost", "/routetest/-/base", "/routetest"},
		{"a feed on the app's own path", "localhost", "/routetest/" + feed.Fingerprint + "/-/base", "/routetest"},
		{"a feed's own path", "localhost", "/" + feed.Fingerprint + "/-/base", "/routetest"},
		{"a route over the whole host to the app", "site.example", "/-/base", ""},
		{"a route at /news to the app", "news.example", "/news/-/base", "/news"},
		{"a route at /our news to the app", "paper.example", "/our%20news/-/base", "/our%20news"},
		{"a route at /journal to the feed", "journal.example", "/journal/-/base", "/journal"},
		{"a route over the whole host to the feed", "blog.example", "/-/base", ""},
	} {
		request := httptest.NewRequest("GET", c.path, nil)
		request.Host = c.host
		recorder := httptest.NewRecorder()
		router.ServeHTTP(recorder, request)
		var answer struct{ Base, Origin string }
		if recorder.Code != http.StatusOK || json.Unmarshal(recorder.Body.Bytes(), &answer) != nil {
			t.Errorf("on %s, %s%s answered %d %s", c.when, c.host, c.path, recorder.Code, recorder.Body.String())
			continue
		}
		if answer.Base != c.want {
			t.Errorf("THE POINT: on %s, %s%s answered a.base %q, want %q", c.when, c.host, c.path, answer.Base, c.want)
		}
		link := answer.Origin + answer.Base + "/" + feed.Fingerprint + "/open"
		page := opengraph_route_fetch(router, link, "text/html")
		if page.Code != http.StatusOK || !strings.Contains(page.Body.String(), `<meta property="og:title" content="Open post title" />`) {
			t.Errorf("THE POINT: on %s, the post's address on a.base, %s, answered %d %.300s, want the post's page", c.when, link, page.Code, page.Body.String())
		}
	}
}

// TestEntityRouteServesNoOtherEntity: under a route to one feed, a path
// beginning with another of the owner's entities answers not found, where the
// class's pattern took it for its parameter and served the other feed's page
// under the route; the routed feed's own fingerprint or id still reaches its
// post, as a.base links and the app's own navigation build them, and a
// segment of a fingerprint's shape naming no entity still reaches its page.
func TestEntityRouteServesNoOtherEntity(t *testing.T) {
	load_core_labels()
	router, feed := opengraph_route_env(t)
	opengraph_route_more(t, feed)
	other := test_entity_id('o')
	db_open("db/users.db").exec("insert into entities (id, fingerprint, user, class, name) values (?, ?, 'feed-owner', 'feed', 'Elsewhere')", other, fingerprint(other))
	app := app_by_id("routetest")
	opengraph_route_seed(t, app, user_owning_entity(feed.ID), "insert into posts (id, feed, title, body, public) values ('elsewhere', ?, 'Elsewhere post title', 'Elsewhere post body', 1)", other)
	opengraph_route_seed(t, app, user_owning_entity(feed.ID), "insert into posts (id, feed, title, body, public) values ('Something', ?, 'Something post title', 'Something post body', 1)", feed.ID)
	person, _ := db_open("db/users.db").row("select fingerprint from entities where user='feed-owner' and class='person'")
	// A feed on another server, which the directory knows and the class's
	// patterns would take for their parameter as they would a local one.
	remote := test_entity_id('r')
	directory := db_open("db/directory.db")
	directory.exec("create table if not exists entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, primary key ( entity, peer ) )")
	directory.exec("insert into entries (entity, peer, name, class, fingerprint, created, seen) values (?, 'peer-remote', 'Remote', 'feed', ?, 1, 1)", remote, fingerprint(remote))
	if entity_by_any(remote) != nil {
		t.Fatal("CONTROL: the remote feed is an entity here")
	}
	if !is_entity_segment("Something") || entity_by_any("Something") != nil {
		t.Fatal("CONTROL: Something is not a segment of a fingerprint's shape naming no entity")
	}
	if page := opengraph_route_fetch(router, "http://localhost/routetest/"+fingerprint(other)+"/elsewhere", "text/html"); page.Code != http.StatusOK {
		t.Fatalf("CONTROL: the other feed's post on the app's own path answered %d", page.Code)
	}

	for _, c := range []struct{ when, address string }{
		{"another feed's post under a route at /journal", "http://journal.example/journal/" + fingerprint(other) + "/elsewhere"},
		{"another feed's post under a route over the whole host", "http://blog.example/" + fingerprint(other) + "/elsewhere"},
		{"another feed's post by its id", "http://blog.example/" + other + "/elsewhere"},
		{"another feed's root", "http://blog.example/" + fingerprint(other)},
		{"another feed's action", "http://blog.example/" + fingerprint(other) + "/-/base"},
		{"the owner's person", "http://blog.example/" + row_string(person, "fingerprint") + "/elsewhere"},
		{"a remote feed's post by its fingerprint", "http://blog.example/" + fingerprint(remote) + "/elsewhere"},
		{"a remote feed's post by its id", "http://blog.example/" + remote + "/elsewhere"},
		{"a remote feed's action", "http://blog.example/" + fingerprint(remote) + "/-/base"},
	} {
		if page := opengraph_route_fetch(router, c.address, "text/html"); page.Code != http.StatusNotFound || strings.Contains(page.Body.String(), "Elsewhere") {
			t.Errorf("THE POINT: %s, %s, answered %d %.300s, want not found", c.when, c.address, page.Code, page.Body.String())
		}
	}

	for _, c := range []struct{ when, address, want string }{
		{"the routed feed's post by its fingerprint under /journal", "http://journal.example/journal/" + feed.Fingerprint + "/open", "Open post title"},
		{"the routed feed's post by its fingerprint over the whole host", "http://blog.example/" + feed.Fingerprint + "/open", "Open post title"},
		{"the routed feed's post by its id", "http://blog.example/" + feed.ID + "/open", "Open post title"},
		{"a page of a fingerprint's shape naming no entity under /journal", "http://journal.example/journal/Something", "Something post title"},
		{"a page of a fingerprint's shape naming no entity over the whole host", "http://blog.example/Something", "Something post title"},
	} {
		page := opengraph_route_fetch(router, c.address, "text/html")
		if page.Code != http.StatusOK || !strings.Contains(page.Body.String(), `<meta property="og:title" content="`+c.want+`" />`) {
			t.Errorf("THE POINT: %s, %s, answered %d %.300s, want the page describing %q", c.when, c.address, page.Code, page.Body.String(), c.want)
		}
	}

	// The routed feed's bare id is its root, as its fingerprint is, never a
	// post the class's ":feed/:post" names by the id.
	root := `<meta property="og:title" content="Root of ` + feed.Fingerprint + `" />`
	by_fingerprint := opengraph_route_fetch(router, "http://blog.example/"+feed.Fingerprint, "text/html")
	if by_fingerprint.Code != http.StatusOK || !strings.Contains(by_fingerprint.Body.String(), root) {
		t.Fatalf("CONTROL: the routed feed by its fingerprint answered %d %.300s, want its root", by_fingerprint.Code, by_fingerprint.Body.String())
	}
	by_id := opengraph_route_fetch(router, "http://blog.example/"+feed.ID, "text/html")
	if by_id.Code != http.StatusOK || !strings.Contains(by_id.Body.String(), root) {
		t.Errorf("THE POINT: the routed feed by its id answered %d %.300s, where by its fingerprint %d %.300s", by_id.Code, by_id.Body.String(), by_fingerprint.Code, by_fingerprint.Body.String())
	}
}

// TestOpenGraphImageIsRootedAtTheBase: an OpenGraph function is given the
// path the app answers at on the page's host, as a.base, so a picture it
// names from the host's root is the address the app serves it at there,
// where one named relative to a post's page is joined under the post. The
// address it names serves the picture.
func TestOpenGraphImageIsRootedAtTheBase(t *testing.T) {
	load_core_labels()
	router, feed := opengraph_route_env(t)
	opengraph_route_more(t, feed)
	scheme := "https"
	if !web_https {
		scheme = "http"
	}

	for _, c := range []struct{ when, host, path, want string }{
		{"the app's own path", "localhost", "/routetest/" + feed.Fingerprint + "/open", "/routetest/" + feed.Fingerprint},
		{"a route over the whole host to the app", "site.example", "/" + feed.Fingerprint + "/open", "/" + feed.Fingerprint},
		{"a route at /news to the app", "news.example", "/news/" + feed.Fingerprint + "/open", "/news/" + feed.Fingerprint},
		{"a route at /journal to the feed", "journal.example", "/journal/open", "/journal/" + feed.Fingerprint},
		{"a route at /journal to the feed, by the feed's fingerprint", "journal.example", "/journal/" + feed.Fingerprint + "/open", "/journal/" + feed.Fingerprint},
		{"a route over the whole host to the feed", "blog.example", "/open", "/" + feed.Fingerprint},
		{"a route over the whole host to the feed, by the feed's fingerprint", "blog.example", "/" + feed.Fingerprint + "/open", "/" + feed.Fingerprint},
	} {
		body := opengraph_route_get(t, router, c.host, c.path)
		image := scheme + "://" + c.host + c.want + "/-/attachments/picture"
		if want := `<meta property="og:image" content="` + image + `" />`; !strings.Contains(body, want) {
			t.Errorf("THE POINT: on %s, the post's page names its picture otherwise than\n%s\n%s", c.when, want, body)
			continue
		}
		served := opengraph_route_fetch(router, image, "")
		if served.Code != http.StatusOK || !strings.Contains(served.Body.String(), `"attachment":"picture"`) {
			t.Errorf("THE POINT: on %s, the picture's address %s answered %d %.300s, want the picture", c.when, image, served.Code, served.Body.String())
		}
	}
}

// TestOpenGraphServerAddressIsTheServedHost: a page's OpenGraph function
// names the host the page is served on with mochi.server.url(), as an action
// there does, so a link it builds (a post's h-entry url) leads to where the
// page answers, not to the public URL the owner set, which may be another
// domain or none.
func TestOpenGraphServerAddressIsTheServedHost(t *testing.T) {
	load_core_labels()
	router, _ := opengraph_route_env(t)
	t.Cleanup(func() { setting_set("oauth_public_url", "") })

	routed := opengraph_route_get(t, router, "site.example", "/server")
	if !strings.Contains(routed, `<meta property="og:title" content="https://site.example" />`) {
		t.Errorf("THE POINT: on a served domain, the function names another address than the domain's:\n%s", routed)
	}
	setting_set("oauth_public_url", "https://public.example")
	routed = opengraph_route_get(t, router, "site.example", "/server")
	if !strings.Contains(routed, `<meta property="og:title" content="https://site.example" />`) {
		t.Errorf("THE POINT: on a served domain, with a public URL on another host, the function names another address than the domain's:\n%s", routed)
	}
}
