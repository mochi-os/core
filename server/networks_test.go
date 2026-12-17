// Mochi server: Network state tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"golang.org/x/crypto/acme/autocert"
)

// networks_states calls mochi.server.networks as a user and returns the
// networks by name.
func networks_states(t *testing.T, thread *sl.Thread) map[string]map[string]any {
	t.Helper()
	fn := sl.NewBuiltin("mochi.server.networks", api_server_networks)
	value, err := api_server_networks(thread, fn, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	answer := sl_decode(value).(map[string]any)
	states := map[string]map[string]any{}
	for name, state := range answer["networks"].(map[string]any) {
		states[name] = state.(map[string]any)
	}
	return states
}

// TestServerNetworksStates: an enabled network is working while the server
// has a domain, unavailable as "domain" without one, and disabled when its
// setting is off; Bluesky carries the week's certificate count against the
// authority's allowance; the call needs server/read.
func TestServerNetworksStates(t *testing.T) {
	alice, root := create_handles_test_env(t)
	app := create_external_app("app1")
	thread := create_test_thread(root, app)
	fn := sl.NewBuiltin("mochi.server.networks", api_server_networks)
	if _, err := api_server_networks(create_test_thread(alice, app), fn, nil, nil); err == nil {
		t.Error("mochi.server.networks answered without server/read")
	}
	permission_grant(root, app.id, "server/read")

	states := networks_states(t, thread)
	for _, n := range network_names {
		if states[n]["state"] != "working" || states[n]["reason"] != "" {
			t.Errorf("%s with a domain = %v, want working", n, states[n])
		}
	}
	certificates := states["bluesky"]["certificates"].(map[string]any)
	if fmt.Sprint(certificates["issued"]) != "0" || fmt.Sprint(certificates["limit"]) != "50" {
		t.Errorf("bluesky certificates = %v, want 0 of 50", certificates)
	}
	if _, has := states["xmpp"]["certificates"]; has {
		t.Error("only Bluesky carries the certificate count")
	}

	setting_set("xmpp", "false")
	states = networks_states(t, thread)
	if states["xmpp"]["state"] != "disabled" || states["fediverse"]["state"] != "working" {
		t.Errorf("after switching XMPP off: xmpp %v, fediverse %v", states["xmpp"], states["fediverse"])
	}
	setting_set("xmpp", "true")

	db_open("db/domains.db").exec("delete from domains")
	states = networks_states(t, thread)
	if states["fediverse"]["state"] != "unavailable" || states["fediverse"]["reason"] != "domain" {
		t.Errorf("THE POINT: with no domain rows = %v, want unavailable/domain", states["fediverse"])
	}
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.com', 1, 1, 1)")

	// The settings app and the Android client of the release before hide their
	// network sections without "development", so it is always sent.
	value, err := api_server_networks(thread, fn, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if answer, _ := sl_decode(value).(map[string]any); answer["development"] != true {
		t.Errorf("THE POINT: development = %v, want true", answer["development"])
	}
}

// TestCertificateCacheRecordsNewNames: the certificate cache counts a
// certificate stored for a new host name, and not a renewal of one it holds,
// the account key or a challenge entry.
func TestCertificateCacheRecordsNewNames(t *testing.T) {
	create_handles_test_env(t)
	// The names' row: the cache stores a certificate only for a name a row
	// covers.
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('*.example.com', 1, 1, 1)")
	cache := domains_cache{autocert.DirCache(t.TempDir())}
	ctx := context.Background()
	put := func(name string) {
		if err := cache.Put(ctx, name, []byte("pem")); err != nil {
			t.Fatal(err)
		}
	}
	put("alice.example.com")
	if n := certificates_recent(); n != 1 {
		t.Fatalf("after one certificate: %d, want 1", n)
	}
	put("alice.example.com")
	put("alice.example.com+rsa")
	put("bob.example.com+token")
	put("acme_account+key")
	if n := certificates_recent(); n != 1 {
		t.Errorf("a renewal, an RSA twin, a challenge token and the account key counted: %d, want 1", n)
	}
	put("bob.example.com")
	if n := certificates_recent(); n != 2 {
		t.Errorf("after a second name: %d, want 2", n)
	}
	// What the cache wrote is what autocert reads back.
	if data, err := cache.Get(ctx, "bob.example.com"); err != nil || string(data) != "pem" {
		t.Errorf("Get after Put = %q, %v", data, err)
	}
}

// TestNetworksSettingsListed: the handle limit, the protocol switches and the
// server description are listed for the owner.
func TestNetworksSettingsListed(t *testing.T) {
	_, root := create_handles_test_env(t)
	thread := create_test_thread(root, create_external_app("app1"))
	fn := sl.NewBuiltin("mochi.setting.list", api_setting_list)
	listed := func() map[string]bool {
		value, err := api_setting_list(thread, fn, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		names := map[string]bool{}
		for _, s := range sl_decode(value).([]any) {
			names[s.(map[string]any)["name"].(string)] = true
		}
		return names
	}
	names := listed()
	for _, name := range []string{"handles", "description", "fediverse", "bluesky", "matrix", "xmpp", "operator_name"} {
		if !names[name] {
			t.Errorf("THE POINT: %s not listed", name)
		}
	}
}

// TestServerURLInACallForADomain: a function core calls for something on a
// domain the server serves - an account's actor document, a topic's document
// - has mochi.server.url() answer https on that domain, as a request by it
// would; for a domain the server does not serve, or a call for none, it
// answers nothing. The domain is not an argument the function is given.
func TestServerURLInACallForADomain(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	saved_timeout := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = saved_timeout })
	star := filepath.Join(t.TempDir(), "url.star")
	if err := os.WriteFile(star, []byte("def function_url(context, account):\n    return mochi.server.url()\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	av := &AppVersion{Version: "1.0", Execute: []string{star}, Functions: map[string]AppFunction{"url": {Function: "function_url"}}}
	av.Architecture.Engine = "starlark"
	av.Architecture.Version = 4
	a := &App{id: "urls", internal: av}
	av.app = a
	call := func(domain string) string {
		t.Helper()
		answer, err := app_call_as_server(alice, a, "url", app_call_on(domain, Map{"account": "f1"}))
		if err != nil {
			t.Fatalf("the call for %q failed: %v", domain, err)
		}
		text, _ := answer.(string)
		return text
	}
	if got := call("Example.com"); got != "https://example.com" {
		t.Errorf("THE POINT: mochi.server.url() in a call for a served domain = %q", got)
	}
	for _, domain := range []string{"", "elsewhere.example"} {
		if got := call(domain); got != "" {
			t.Errorf("THE POINT: mochi.server.url() in a call for %q = %q, want none", domain, got)
		}
	}
	// The public URL the owner set stands for the one domain it names.
	setting_set("oauth_public_url", "https://public.example")
	if got := call("example.com"); got != "https://example.com" {
		t.Errorf("THE POINT: the public URL the owner set for another domain answered for the call's: %q", got)
	}
	setting_set("oauth_public_url", "https://Example.com:8443/")
	if got := call("example.com"); got != "https://Example.com:8443" {
		t.Errorf("the public URL the owner set for the call's domain gave way to https on it: %q", got)
	}
}

// TestServerPublicURL: the address links back to this server are built from
// - https on the domain at hand, or the configured public URL where it names
// that domain, else with no domain the configured public URL, else nothing.
// The public URL stands for its own host alone: answered for every domain, it
// linked each of them to that host. mochi.server.url takes the domain the
// calling request came by where the server serves it, and none otherwise: no
// domain is the server's own.
func TestServerPublicURL(t *testing.T) {
	create_handles_test_env(t)
	if url := server_public_url("Example.com"); url != "https://example.com" {
		t.Errorf("with a domain = %q", url)
	}
	if url := server_public_url(""); url != "" {
		t.Errorf("THE POINT: with no domain at hand = %q", url)
	}
	// A port and a path the host is reached by through a proxy, so the
	// setting's own answer differs from https on its host.
	setting_set("oauth_public_url", "https://a.example:8443/mochi/")
	if url := server_public_url("a.example"); url != "https://a.example:8443/mochi" {
		t.Errorf("THE POINT: on the domain the public URL names = %q, want the public URL", url)
	}
	if url := server_public_url("A.Example."); url != "https://a.example:8443/mochi" {
		t.Errorf("on that domain written another way = %q, want the public URL", url)
	}
	if url := server_public_url("b.example"); url != "https://b.example" {
		t.Errorf("THE POINT: on another domain = %q, want https on it", url)
	}
	if url := server_public_url(""); url != "https://a.example:8443/mochi" {
		t.Errorf("THE POINT: with no domain at hand = %q, want the public URL", url)
	}
	setting_set("oauth_public_url", "")
	fn := sl.NewBuiltin("mochi.server.url", api_server_url)
	asked := func(address string) string {
		thread := &sl.Thread{}
		if address != "" {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", address, nil)
			thread.SetLocal("action", &Action{web: c})
		}
		value, err := api_server_url(thread, fn, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		text, _ := sl.AsString(value)
		return text
	}
	if text := asked("https://example.com/feeds/"); text != "https://example.com" {
		t.Errorf("THE POINT: mochi.server.url asked by a served domain = %q", text)
	}
	for _, address := range []string{"", "https://elsewhere.example/feeds/", "http://localhost:8081/feeds/"} {
		if text := asked(address); text != "" {
			t.Errorf("THE POINT: mochi.server.url asked at %q = %q, want none", address, text)
		}
	}
}

// TestOAuthRedirectPublicURL: a sign-in ceremony's callback is on the public
// URL the owner set where the request came by that URL's host, or with no
// request at hand, and is none with neither. Otherwise an ordinary provider's
// is on the host the request came by, whatever it is, so one begun on another
// domain comes back to that domain, not to the setting's host: the provider
// refuses a redirect not registered with it. A network provider's - one whose
// redirect the server itself registers or publishes - is only ever on a host
// the server answers for: a domain it serves, or plain HTTP on a loopback name
// asked from the machine itself, as a development instance is reached. Any
// other host has none: the client writes the Host header, and Mastodon would
// register a callback on it and hand the code to whoever wrote it - behind a
// proxy on the same machine too, where every request comes from the machine
// itself.
func TestOAuthRedirectPublicURL(t *testing.T) {
	create_handles_test_env(t)
	saved := web_https
	web_https = true
	t.Cleanup(func() { web_https = saved })
	t.Setenv("MOCHI_WEB_PORTS", "443,8081")
	from := func(host string, peer string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = oauth_reached(httptest.NewRequest("GET", "http://"+host+"/_/auth/oauth/github/begin", nil), "8081")
		if peer != "" {
			c.Request.RemoteAddr = peer
		}
		return c
	}
	at := func(host string) *gin.Context { return from(host, "") }
	for _, provider := range []string{"github", "mastodon"} {
		if got := oauth_redirect(at("example.com"), provider); got != "https://example.com/_/auth/oauth/"+provider+"/callback" {
			t.Errorf("THE POINT: %s begun on a served domain with no public URL = %q, want that domain", provider, got)
		}
		if got := oauth_redirect(nil, provider); got != "" {
			t.Errorf("%s with no request at hand and no public URL = %q, want none", provider, got)
		}
	}
	if got := oauth_redirect(at("b.example"), "github"); got != "https://b.example/_/auth/oauth/github/callback" {
		t.Errorf("THE POINT: an ordinary provider begun on a host the server does not serve = %q, want that host", got)
	}
	if got := oauth_redirect(at("b.example"), "mastodon"); got != "" {
		t.Errorf("THE POINT: a network provider begun on a host the server does not serve = %q, want none", got)
	}
	setting_set("oauth_public_url", "https://a.example:8443/")
	t.Cleanup(func() { setting_set("oauth_public_url", "") })
	for _, provider := range []string{"github", "mastodon"} {
		if got := oauth_redirect(at("a.example"), provider); got != "https://a.example:8443/_/auth/oauth/"+provider+"/callback" {
			t.Errorf("THE POINT: %s begun on the public URL's host = %q, want the public URL", provider, got)
		}
		if got := oauth_redirect(nil, provider); got != "https://a.example:8443/_/auth/oauth/"+provider+"/callback" {
			t.Errorf("%s with no request at hand = %q, want the public URL", provider, got)
		}
	}
	if got := oauth_redirect(at("example.com:80"), "github"); got != "https://example.com:80/_/auth/oauth/github/callback" {
		t.Errorf("THE POINT: an ordinary provider begun on another domain the server serves = %q, want that domain as asked", got)
	}
	if got := oauth_redirect(at("example.com:80"), "mastodon"); got != "https://example.com/_/auth/oauth/mastodon/callback" {
		t.Errorf("THE POINT: a network provider begun on another domain the server serves = %q, want that domain on the server's own port", got)
	}
	if got := oauth_redirect(at("b.example:80"), "github"); got != "https://b.example:80/_/auth/oauth/github/callback" {
		t.Errorf("THE POINT: an ordinary provider begun on another domain = %q, want that domain", got)
	}
	if got := oauth_redirect(at("b.example:80"), "mastodon"); got != "" {
		t.Errorf("THE POINT: a network provider begun on another domain the server does not serve = %q, want none", got)
	}

	// A development instance reached from the machine itself, over plain
	// HTTP on a loopback name.
	setting_set("oauth_public_url", "")
	for host, want := range map[string]string{
		"localhost:8081":       "http://localhost:8081/_/auth/oauth/mastodon/callback",
		"127.0.0.1:8081":       "http://127.0.0.1:8081/_/auth/oauth/mastodon/callback",
		"[::1]:8081":           "http://[::1]:8081/_/auth/oauth/mastodon/callback",
		"mochi.localhost:8081": "http://mochi.localhost:8081/_/auth/oauth/mastodon/callback",
	} {
		if got := oauth_redirect(from(host, "127.0.0.1:50000"), "mastodon"); got != want {
			t.Errorf("THE POINT: a network provider begun from the machine itself on %s = %q, want %q", host, got, want)
		}
	}
	if got := oauth_redirect(from("localhost:8081", "[::1]:50000"), "mastodon"); got != "http://localhost:8081/_/auth/oauth/mastodon/callback" {
		t.Errorf("begun from the machine itself by IPv6 = %q", got)
	}
	if got := oauth_redirect(from("localhost:8081", "127.0.0.1:50000"), "github"); got != "http://localhost:8081/_/auth/oauth/github/callback" {
		t.Errorf("an ordinary provider begun from the machine itself = %q", got)
	}
	if got := oauth_redirect(from("evil.example", "127.0.0.1:50000"), "mastodon"); got != "" {
		t.Errorf("THE POINT: a network provider on a host the server does not serve, through a proxy on the machine itself = %q, want none", got)
	}
	if got := oauth_redirect(from("localhost:8081", "192.0.2.1:50000"), "mastodon"); got != "" {
		t.Errorf("THE POINT: a network provider on a loopback name asked from elsewhere = %q, want none", got)
	}
}

// oauth_reached is a request as it reaches the server on a port of its own,
// which the server, not the client, gives its context.
func oauth_reached(request *http.Request, port string) *http.Request {
	address, _ := net.ResolveTCPAddr("tcp", net.JoinHostPort("127.0.0.1", port))
	return request.WithContext(context.WithValue(request.Context(), http.LocalAddrContextKey, address))
}

// TestOAuthRedirectOneForEachHost: a network provider's callback is written
// one way for each host the server serves and port it serves plain HTTP on -
// the name as domain_normalise writes it, with the Host header's port where
// the configuration serves the application on it and none otherwise or over
// HTTPS - whatever letter case, trailing dot or other port the Host header
// carries, since Mastodon keeps a registration for each callback the server
// registers; a name only a wildcard row matches has none, as Bluesky's
// client document has none there. An ordinary provider's stays the host as
// asked, which the provider checks against its own registration.
func TestOAuthRedirectOneForEachHost(t *testing.T) {
	create_handles_test_env(t)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('*.wild.example', 1, 1, 1)")
	saved := web_https
	t.Cleanup(func() { web_https = saved })
	setting_set("oauth_public_url", "")
	at := func(host string, port string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = oauth_reached(httptest.NewRequest("GET", "http://example.com/_/auth/oauth/mastodon/begin", nil), port)
		c.Request.Host = host
		return c
	}
	variants := []string{"example.com", "EXAMPLE.COM", "Example.Com.", "example.com.:443", "example.com:9999", "example.com:any", "example.com:"}

	web_https = true
	for _, host := range variants {
		if got := oauth_redirect(at(host, "443"), "mastodon"); got != "https://example.com/_/auth/oauth/mastodon/callback" {
			t.Errorf("THE POINT: a network provider begun over HTTPS by Host %q = %q, want the one callback on example.com", host, got)
		}
	}
	for _, host := range []string{"x.wild.example", "X.Wild.Example.:8443"} {
		if got := oauth_redirect(at(host, "443"), "mastodon"); got != "" {
			t.Errorf("THE POINT: a network provider begun by %q, which only a wildcard row matches = %q, want none", host, got)
		}
	}
	if got := oauth_redirect(at("example.com:9999", "443"), "github"); got != "https://example.com:9999/_/auth/oauth/github/callback" {
		t.Errorf("an ordinary provider = %q, want the host as asked", got)
	}

	web_https = false
	t.Setenv("MOCHI_WEB_PORTS", "80,8080")
	for _, host := range variants {
		if got := oauth_redirect(at(host, "8080"), "mastodon"); got != "http://example.com/_/auth/oauth/mastodon/callback" {
			t.Errorf("THE POINT: a network provider begun over HTTP by Host %q, naming no port the server serves on = %q, want the one callback with no port", host, got)
		}
	}
	for _, host := range []string{"example.com:8080", "EXAMPLE.COM.:8080"} {
		if got := oauth_redirect(at(host, "8080"), "mastodon"); got != "http://example.com:8080/_/auth/oauth/mastodon/callback" {
			t.Errorf("THE POINT: a network provider begun over HTTP on port 8080 by Host %q = %q, want the one callback on that port", host, got)
		}
		if got := oauth_redirect(at(host, "80"), "mastodon"); got != "http://example.com:8080/_/auth/oauth/mastodon/callback" {
			t.Errorf("THE POINT: a network provider begun by Host %q whatever socket it reached = %q, want the one callback on the port named", host, got)
		}
	}
	for host, want := range map[string]string{"LOCALHOST:9999": "http://localhost/", "localhost.": "http://localhost/", "localhost": "http://localhost/", "LOCALHOST.:8080": "http://localhost:8080/", "localhost:80": "http://localhost/"} {
		c := at(host, "8081")
		c.Request.RemoteAddr = "127.0.0.1:50000"
		if got := oauth_redirect(c, "mastodon"); got != want+"_/auth/oauth/mastodon/callback" {
			t.Errorf("THE POINT: a network provider begun from the machine itself by Host %q = %q, want the one loopback callback for that port, %s", host, got, want)
		}
	}
}

// TestOAuthRedirectBehindAProxy: behind a proxy on the same machine, which
// reaches the server's own port and passes on the Host its client asked by,
// a network provider's callback on a domain the server serves is on the
// proxy's authority, the one the browser reaches, not the server's own port:
// the configuration does not serve plain HTTP on the port the Host names,
// so the callback names none.
func TestOAuthRedirectBehindAProxy(t *testing.T) {
	create_handles_test_env(t)
	saved := web_https
	web_https = false
	t.Cleanup(func() { web_https = saved })
	t.Setenv("MOCHI_WEB_PORTS", "8081")
	setting_set("oauth_public_url", "")
	proxied := func(host string) *gin.Context {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = oauth_reached(httptest.NewRequest("GET", "http://example.com/_/auth/oauth/mastodon/begin", nil), "8081")
		c.Request.Host = host
		c.Request.RemoteAddr = "127.0.0.1:50000"
		return c
	}
	for _, host := range []string{"example.com", "example.com:443", "example.com:80"} {
		if got := oauth_redirect(proxied(host), "mastodon"); got != "http://example.com/_/auth/oauth/mastodon/callback" {
			t.Errorf("THE POINT: a network provider begun through a proxy by Host %q = %q, want the callback on the proxy's authority, with no port", host, got)
		}
	}
	if got := oauth_redirect(proxied("example.com:8081"), "mastodon"); got != "http://example.com:8081/_/auth/oauth/mastodon/callback" {
		t.Errorf("a network provider begun by Host naming the port the server serves on = %q, want that port", got)
	}
}

// TestAppAddress: mochi.app.address(domain) is where the calling app answers
// on a domain, as a request to the app's own path there is routed: the
// server's address on the domain and the app's path where no route takes the
// path; the route's own path where a route to the app takes it, none for a
// route over the whole domain, as there the app is handed the rest of the
// path; nothing where a route sends the path to another app, a redirect or an
// entity - even one of the app's own, whose route serves that entity's pages
// alone, where the address is built on for a link to any of the app's - or
// where the server does not serve the domain. The server's address is the
// public URL the owner set on the domain it names. Given an entity, by id or
// fingerprint, a route to that entity, served with the app, answers its path
// as a route to the app does; a route to another entity, or to the entity
// where another app serves it, still answers nothing, and the rest answers as
// with no entity.
func TestAppAddress(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	feeds := &App{id: "feedsapp", internal: &AppVersion{Paths: []string{"feeds"}, Classes: []string{"feed"}}}
	people := &App{id: "peopleapp", internal: &AppVersion{Paths: []string{"people"}, Classes: []string{"person"}}}
	apps_lock.Lock()
	apps["feedsapp"], apps["peopleapp"] = feeds, people
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "feedsapp")
		delete(apps, "peopleapp")
		apps_lock.Unlock()
		resolution_invalidate()
		setting_set("oauth_public_url", "")
	})
	db_open("db/users.db").exec("insert into entities (id, fingerprint, user, class, name) values ('e-feed', 'fp-feed12', 'u-alice', 'feed', 'News'), ('e-other', 'fp-other1', 'u-alice', 'feed', 'Other')")
	if a := class_app_for(alice, "feed"); a != feeds {
		t.Fatalf("CONTROL: alice's feed class is served by %v", a)
	}
	thread := create_test_thread(alice, feeds)
	fn := sl.NewBuiltin("mochi.app.address", api_app_address)
	addressed := func(domain string, entity string) string {
		t.Helper()
		var kwargs []sl.Tuple
		if entity != "" {
			kwargs = []sl.Tuple{{sl.String("entity"), sl.String(entity)}}
		}
		value, err := api_app_address(thread, fn, sl.Tuple{sl.String(domain)}, kwargs)
		if err != nil {
			t.Fatal(err)
		}
		text, _ := sl.AsString(value)
		return text
	}
	address := func(domain string) string {
		t.Helper()
		return addressed(domain, "")
	}
	// entities checks the address given each entity, against want.
	entities := func(when string, want map[string]string) {
		t.Helper()
		for _, entity := range []string{"e-feed", "fp-feed12", "e-other", "e-alice"} {
			if got := addressed("example.com", entity); got != want[entity] {
				t.Errorf("THE POINT: %s, given %s = %q, want %q", when, entity, got, want[entity])
			}
		}
	}
	every := func(address string) map[string]string {
		return map[string]string{"e-feed": address, "fp-feed12": address, "e-other": address, "e-alice": address}
	}
	update := func(path string, updates map[string]any) {
		t.Helper()
		if err := route_update("example.com", path, updates); err != nil {
			t.Fatal(err)
		}
	}
	if got := address("Example.com"); got != "https://example.com/feeds" {
		t.Errorf("with no route = %q", got)
	}
	if got := address("example.com:8443"); got != "https://example.com/feeds" {
		t.Errorf("THE POINT: a served domain given with a port = %q, want the domain's address", got)
	}
	entities("with no route", every("https://example.com/feeds"))
	if _, err := route_create("example.com", "/blog", "app", "peopleapp", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	if got := address("example.com"); got != "https://example.com/feeds" {
		t.Errorf("with a route over another path = %q", got)
	}
	if _, err := route_create("example.com", "/feeds", "app", "feeds", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	if got := address("example.com"); got != "https://example.com/feeds" {
		t.Errorf("THE POINT: with a route over /feeds to the app, named by its path = %q", got)
	}
	entities("with a route over /feeds to the app", every("https://example.com/feeds"))
	update("/feeds", map[string]any{"target": "peopleapp"})
	if got := address("example.com"); got != "" {
		t.Errorf("THE POINT: with a route over /feeds to another app = %q, want none", got)
	}
	entities("with a route over /feeds to another app", every(""))
	update("/feeds", map[string]any{"method": "entity", "target": "e-feed"})
	if got := address("example.com"); got != "" {
		t.Errorf("THE POINT: with a route over /feeds to one of the app's entities = %q, want none: a link to another of its entities would land on that one's page", got)
	}
	entities("with a route over /feeds to one of the app's entities", map[string]string{"e-feed": "https://example.com/feeds", "fp-feed12": "https://example.com/feeds"})
	update("/feeds", map[string]any{"target": "e-alice"})
	if got := address("example.com"); got != "" {
		t.Errorf("THE POINT: with a route over /feeds to another app's entity = %q, want none", got)
	}
	entities("with a route over /feeds to another app's entity", every(""))
	if err := route_delete("example.com", "/feeds"); err != nil {
		t.Fatal(err)
	}
	if _, err := route_create("example.com", "/", "app", "feedsapp", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	if got := address("example.com"); got != "https://example.com" {
		t.Errorf("THE POINT: with a route over the whole domain to the app = %q, want the domain's root", got)
	}
	entities("with a route over the whole domain to the app", every("https://example.com"))
	update("/", map[string]any{"target": "peopleapp"})
	if got := address("example.com"); got != "" {
		t.Errorf("THE POINT: with a route over the whole domain to another app = %q, want none", got)
	}
	entities("with a route over the whole domain to another app", every(""))
	update("/", map[string]any{"method": "entity", "target": "e-feed"})
	if got := address("example.com"); got != "" {
		t.Errorf("THE POINT: with a route over the whole domain to one of the app's entities = %q, want none: a link to another of its entities would land on that one's page", got)
	}
	entities("with a route over the whole domain to one of the app's entities", map[string]string{"e-feed": "https://example.com", "fp-feed12": "https://example.com"})
	update("/", map[string]any{"target": "e-alice"})
	if got := address("example.com"); got != "" {
		t.Errorf("THE POINT: with a route over the whole domain to another app's entity = %q, want none", got)
	}
	entities("with a route over the whole domain to another app's entity", every(""))
	update("/", map[string]any{"method": "redirect", "target": "https://elsewhere.example"})
	if got := address("example.com"); got != "" {
		t.Errorf("with a route over the whole domain redirecting = %q, want none", got)
	}
	entities("with a route over the whole domain redirecting", every(""))
	update("/", map[string]any{"enabled": 0})
	if got := address("example.com"); got != "https://example.com/feeds" {
		t.Errorf("with the route over the whole domain disabled = %q", got)
	}
	entities("with the route over the whole domain disabled", every("https://example.com/feeds"))
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('unverified.example', 0, 1, 1), ('a.example', 1, 1, 1)")
	for _, domain := range []string{"elsewhere.example", "unverified.example", ""} {
		if got := address(domain); got != "" {
			t.Errorf("THE POINT: on %q, which the server does not serve = %q, want none", domain, got)
		}
	}
	// Where the owner has switched verification off, routing serves a merely
	// registered domain, so the app answers there as on a verified one.
	setting_set("domains_verification", "false")
	if got := address("unverified.example"); got != "https://unverified.example/feeds" {
		t.Errorf("THE POINT: on an unverified domain with verification off = %q, want the app's path there", got)
	}
	if got := address("elsewhere.example"); got != "" {
		t.Errorf("on a domain with no row, verification off = %q, want none", got)
	}
	setting_set("domains_verification", "true")
	setting_set("oauth_public_url", "https://a.example:8443/")
	if got := address("a.example"); got != "https://a.example:8443/feeds" {
		t.Errorf("THE POINT: on the domain the public URL names = %q, want the public URL's", got)
	}
	if got := address("example.com"); got != "https://example.com/feeds" {
		t.Errorf("on another domain with a public URL set = %q", got)
	}
	// A server with a public address and no domain row for its host serves
	// every path there as its own, so the app answers on it, and on no other
	// host without a row.
	setting_set("oauth_public_url", "http://own.example:8081")
	if got := address("own.example"); got != "http://own.example:8081/feeds" {
		t.Errorf("THE POINT: on the public URL's host, which has no row = %q, want the public URL's", got)
	}
	if got := addressed("own.example", "e-feed"); got != "http://own.example:8081/feeds" {
		t.Errorf("THE POINT: on the public URL's host, given a feed = %q, want the public URL's", got)
	}
	if got := address("own.example:8081"); got != "http://own.example:8081/feeds" {
		t.Errorf("THE POINT: on the public URL's host given with its port = %q, want the public URL's", got)
	}
	setting_set("oauth_public_url", "http://[2001:db8::1]:8081")
	for _, host := range []string{"2001:db8::1", "[2001:db8::1]:8081", "[2001:db8::1]"} {
		if got := address(host); got != "http://[2001:db8::1]:8081/feeds" {
			t.Errorf("on the public URL's address %s, an IPv6 one = %q, want the public URL's", host, got)
		}
	}
	setting_set("oauth_public_url", "http://own.example:8081")
	if got := address("elsewhere.example"); got != "" {
		t.Errorf("on another host with no row, a public URL set = %q, want none", got)
	}

	if _, err := api_app_address(&sl.Thread{}, fn, sl.Tuple{sl.String("example.com")}, nil); err == nil {
		t.Error("a call with no app answered")
	}
}

// TestAccountProfile: an account on another network is shown on the profile
// page once update(profile=True) has been called for it, listed by
// mochi.account.profile with its page, and hidden again by profile=False; an
// account of another kind is never listed.
func TestAccountProfile(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	db := db_user(alice, "user")
	db.exec("create table if not exists accounts (id text not null primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null, verified integer not null default 0, enabled integer not null default 1, \"default\" text not null default '', last_delivered integer not null default 0, device text not null default '')")
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('acc1', 'mastodon', 'Alice', '@alice@mastodon.social', '{\"url\":\"https://mastodon.social/@alice\",\"name\":\"Alice\"}', 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('acc2', 'google', 'Mail', 'alice@gmail.com', '{\"profile\":true}', 1)")
	app := create_external_app("app1")
	for _, permission := range []string{"accounts/read", "accounts/write"} {
		permission_grant(alice, app.id, permission)
	}
	thread := create_test_thread(alice, app)
	profile := func() []any {
		value, err := api_account_profile(thread, sl.NewBuiltin("mochi.account.profile", api_account_profile), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return sl_decode(value).([]any)
	}
	if shown := profile(); len(shown) != 0 {
		t.Errorf("nothing shown yet, got %v", shown)
	}
	update := sl.NewBuiltin("mochi.account.update", api_account_update)
	if _, err := api_account_update(thread, update, sl.Tuple{sl.String("acc1")}, []sl.Tuple{{sl.String("profile"), sl.True}}); err != nil {
		t.Fatal(err)
	}
	shown := profile()
	if len(shown) != 1 {
		t.Fatalf("shown = %v, want the Mastodon account alone", shown)
	}
	if entry := shown[0].(map[string]any); entry["type"] != "mastodon" || entry["identifier"] != "@alice@mastodon.social" || entry["name"] != "Alice" || entry["url"] != "https://mastodon.social/@alice" {
		t.Errorf("entry = %v", entry)
	}
	value, err := api_account_get(thread, sl.NewBuiltin("mochi.account.get", api_account_get), sl.Tuple{sl.String("acc1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := sl_decode(value).(map[string]any); got["profile"] != true {
		t.Errorf("get after showing: profile = %v", got["profile"])
	}
	if _, err := api_account_update(thread, update, sl.Tuple{sl.String("acc1")}, []sl.Tuple{{sl.String("profile"), sl.False}}); err != nil {
		t.Fatal(err)
	}
	if shown := profile(); len(shown) != 0 {
		t.Errorf("after hiding: %v", shown)
	}
}

// TestAccountProfileChat: a hosted XMPP or Matrix account shown on the
// profile is linked by the address its network's clients open a chat with,
// and every change to what the profile shows - an account shown or hidden,
// a shown account switched off or removed - asks the app that keeps the
// person's friends told (People) to tell them; a change to an account that
// is not shown asks nothing.
func TestAccountProfileChat(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, parent, kind, created) values ('example.com', 'alice_news', 'u-alice', 'alice', 'handle', 1)")
	db := db_user(alice, "user")
	db.exec("create table if not exists accounts (id text not null primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null, verified integer not null default 0, enabled integer not null default 1, \"default\" text not null default '', last_delivered integer not null default 0, device text not null default '')")
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('x1', 'xmpp', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('m1', 'matrix', '', '@alice:example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 2)")
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('n1', 'xmpp', '', 'alice_news@example.com', '{\"hosted\":true,\"handle\":\"alice_news\",\"domain\":\"example.com\"}', 3)")
	told := make(chan string, 16)
	saved_call := activitypub_call
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if function == "profile/accounts" {
			told <- user.UID + " " + args["identity"].(string)
		}
		return nil, nil
	}
	t.Cleanup(func() { activitypub_call = saved_call })
	apps_lock.Lock()
	saved_apps := apps
	apps = map[string]*App{"people": {id: "people", internal: &AppVersion{Services: []string{"people", "friends", "contacts", "books"}, Functions: map[string]AppFunction{"profile/accounts": {Function: "function_profile_accounts"}}}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved_apps
		apps_lock.Unlock()
	})
	app := create_external_app("app1")
	for _, permission := range []string{"accounts/read", "accounts/write"} {
		permission_grant(alice, app.id, permission)
	}
	thread := create_test_thread(alice, app)
	update := sl.NewBuiltin("mochi.account.update", api_account_update)
	set := func(id string, key string, value sl.Value) {
		t.Helper()
		if _, err := api_account_update(thread, update, sl.Tuple{sl.String(id)}, []sl.Tuple{{sl.String(key), value}}); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(what string, want bool) {
		t.Helper()
		select {
		case got := <-told:
			if !want {
				t.Errorf("THE POINT: %s told the friends (%s), though nothing shown changed", what, got)
			} else if got != "u-alice e-alice" {
				t.Errorf("%s told %q, want alice's identity", what, got)
			}
		case <-time.After(2 * time.Second):
			if want {
				t.Errorf("THE POINT: %s did not tell the friends", what)
			}
		}
	}
	set("x1", "profile", sl.True)
	expect("showing the XMPP account", true)
	set("m1", "profile", sl.True)
	expect("showing the Matrix account", true)
	value, err := api_account_profile(thread, sl.NewBuiltin("mochi.account.profile", api_account_profile), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	links := map[string]string{}
	for _, entry := range sl_decode(value).([]any) {
		account := entry.(map[string]any)
		links[account["type"].(string)] = account["url"].(string)
	}
	if links["xmpp"] != "xmpp:alice@example.com" || links["matrix"] != "https://matrix.to/#/@alice:example.com" || len(links) != 2 {
		t.Errorf("THE POINT: the profile links %v, want the XMPP account at xmpp:alice@example.com and the Matrix one at https://matrix.to/#/@alice:example.com", links)
	}
	set("n1", "enabled", sl.False)
	expect("switching off an account not shown", false)
	set("x1", "enabled", sl.False)
	expect("switching off a shown account", true)
	set("m1", "profile", sl.False)
	expect("hiding the Matrix account", true)
	set("m1", "profile", sl.True)
	expect("showing the Matrix account again", true)
	remove := sl.NewBuiltin("mochi.account.remove", api_account_remove)
	reauthentication_mark(thread)
	if _, err := api_account_remove(thread, remove, sl.Tuple{sl.String("n1")}, nil); err != nil {
		t.Fatal(err)
	}
	expect("removing an account not shown", false)
	if _, err := api_account_remove(thread, remove, sl.Tuple{sl.String("m1")}, nil); err != nil {
		t.Fatal(err)
	}
	expect("removing a shown account", true)
}

// TestAccountRemovalTellsTheNotificationsApp is #983: core tells the
// notifications app an account is gone, from the removal itself, so its
// destinations and queued pushes go whichever page removed the account; an
// app that declares no such function is not called.
func TestAccountRemovalTellsTheNotificationsApp(t *testing.T) {
	alice := create_linked_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('l1', 'lemmy', 'Alice', 'alice@lemmy.example', '{}', 1, 1), ('l2', 'lemmy', 'Alice', 'alice@other.example', '{}', 1, 1)")
	db.close()
	version := &AppVersion{Version: "1.0", Services: []string{"notifications"}, Functions: map[string]AppFunction{account_removal_function: {Function: "function_accounts_removed"}}}
	notifications := &App{id: "notifications-told", internal: version}
	version.app = notifications
	apps_lock.Lock()
	apps[notifications.id] = notifications
	apps_lock.Unlock()
	resolution_invalidate()
	var told []string
	saved := account_removed_call
	account_removed_call = func(user *User, a *App, function string, args Map) (any, error) {
		told = append(told, fmt.Sprintf("%s %s %v", a.id, function, args["id"]))
		return nil, nil
	}
	t.Cleanup(func() {
		account_removed_call = saved
		apps_lock.Lock()
		delete(apps, notifications.id)
		apps_lock.Unlock()
		resolution_invalidate()
	})

	remove := sl.NewBuiltin("mochi.account.remove", api_account_remove)
	if value, err := api_account_remove(linked_thread(alice), remove, sl.Tuple{sl.String("l1")}, nil); err != nil || value != sl.True {
		t.Fatalf("CONTROL: removing the account: %v %v", value, err)
	}
	if len(told) != 1 || told[0] != "notifications-told accounts/removed l1" {
		t.Errorf("THE POINT: the notifications app was told %v, want accounts/removed for l1", told)
	}
	apps_lock.Lock()
	delete(version.Functions, account_removal_function)
	apps_lock.Unlock()
	if _, err := api_account_remove(linked_thread(alice), remove, sl.Tuple{sl.String("l2")}, nil); err != nil {
		t.Fatal(err)
	}
	if len(told) != 1 {
		t.Errorf("an app declaring no such function was called: %v", told)
	}
}

// TestAccountAddressMigration: a hosted fediverse account made with the
// earlier name@domain identifier gets the @name@domain address on the next
// open of the user's database; linked accounts and migrated rows are left.
func TestAccountAddressMigration(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('old', 'fediverse', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('new', 'fediverse', '', '@alice_news@example.com', '{\"hosted\":true,\"handle\":\"alice_news\",\"domain\":\"example.com\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m1', 'mastodon', '', '@bob@remote.example', '{\"server\":\"https://remote.example\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x1', 'xmpp', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	networks_tables(db)
	want := map[string]string{"old": "@alice@example.com", "new": "@alice_news@example.com", "m1": "@bob@remote.example", "x1": "alice@example.com"}
	for id, address := range want {
		row, _ := db.row("select identifier from accounts where id=?", id)
		if row == nil || row["identifier"] != address {
			t.Errorf("account %s has identifier %v, want %s", id, row["identifier"], address)
		}
	}
}

// TestAccountNetworksAlphabetical pins the order the settings and the Networks
// page list the networks in: alphabetical by the names people see (ActivityPub,
// Bluesky, Matrix, XMPP), not the order they were built.
func TestAccountNetworksAlphabetical(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	thread := create_test_thread(alice, create_external_app("app1"))
	v, err := api_account_networks(thread, sl.NewBuiltin("mochi.account.networks", api_account_networks), nil, nil)
	if err != nil {
		t.Fatalf("mochi.account.networks: %v", err)
	}
	if got := fmt.Sprint(sl_decode(v)); got != "[fediverse bluesky matrix xmpp]" {
		t.Errorf("THE POINT: mochi.account.networks = %s, want [fediverse bluesky matrix xmpp]", got)
	}
}

// TestXMPPAccountGoneTakesItsState: a hosted XMPP account going - removed,
// its handle released, or its user deleted - takes with it what it held, so
// whoever takes its address next holds none of it: its contacts are told the
// subscriptions are over, and the changes still waiting to go are dropped;
// Mochi's own sessions leave the rooms they are in; it is of no room here,
// a room it alone owned given to its admin or, with none, ended; it is no
// longer in any room; its files go; its rows in the user's networks.db go;
// its actor is marked gone; and what was kept of its presence goes - what
// Mochi's own sessions showed, what it heard of its contacts and what chat
// was told of each - and no other account's. A deleted user's relayed rooms
// end, and the files kept for them go; a user suspended before they were
// deleted is no different.
func TestXMPPAccountGoneTakesItsState(t *testing.T) {
	for _, way := range []string{"removed", "released", "deleted", "suspended and deleted"} {
		t.Run(way, func(t *testing.T) {
			deleted := strings.HasSuffix(way, "deleted")
			env := create_xmpp_server_env(t)
			env.apps(t)
			remote := env.remote(t, "remote.test")
			bob := mustjid("bob@example.com")
			networks := networks_database()
			own := db_user_brief(env.bob, "networks")
			own.exec("insert into roster (account, address, subscription, listed, created, updated) values ('x2', 'carol@remote.test', 'both', 1, 1, 1), ('x2', 'dave@remote.test', 'none', 1, 1, 1), ('x2', 'alice@example.com', 'from', 1, 1, 1)")
			db_user_brief(env.alice, "networks").exec("insert into roster (account, address, subscription, listed, created, updated) values ('x1', 'bob@example.com', 'to', 1, 1, 1)")
			own.exec("insert into offline (account, stanza, created) values ('x2', '<message/>', 1)")
			own.exec("insert into pushes (account, service, node, created) values ('x2', 'push.remote.test', 'n', 1)")
			own.exec("insert into nodes (account, node, created) values ('x2', 'urn:xmpp:avatar:data', 1)")
			own.exec("insert into items (account, node, item, payload, updated) values ('x2', 'urn:xmpp:avatar:data', 'i', '<data/>', 1)")
			own.exec("insert into joined (account, address, room, nick, created) values ('x2', 'bob@example.com', 'club@remote.test', 'bob', 1)")
			for _, room := range []string{"lounge@remote.test", "club@remote.test", "shared@rooms.example.com"} {
				own.exec("insert into items (account, node, item, payload, updated) values ('x2', 'urn:xmpp:bookmarks:1', ?, '<conference xmlns=\"urn:xmpp:bookmarks:1\" autojoin=\"true\"/>', 1)", room)
			}
			networks.exec("insert into deliveries (id, user, account, network, inbox, host, body, next, created, address) values ('waiting', 'u-bob', 'x2', 'xmpp', 'xmpp:eve@remote.test#to', 'xmpp:remote.test', '<presence type=\"subscribe\"/>', 0, 1, 'eve@remote.test')")
			uploaded, err := xmpp_upload_store(env.bob, "x2", "example.com", []byte("a file"), "text/plain", "note.txt")
			if err != nil {
				t.Fatal(err)
			}
			upload := networks.integer("select count(*) from uploads where user='u-bob'")
			if upload != 1 || uploaded["url"] == "" {
				t.Fatalf("the upload kept: %d %v", upload, uploaded)
			}
			row, _ := networks.row("select id from uploads where user='u-bob'")
			file := media_path(env.bob, row_string(row, "id"))
			if _, err := os.Stat(file); err != nil {
				t.Fatalf("the uploaded file: %v", err)
			}

			owned := conference_make("owned@rooms.example.com", "Owned", bob)
			owned.lock.Lock()
			owned.affiliate("carol@remote.test", "admin", "")
			owned.lock.Unlock()
			conference_make("lonely@rooms.example.com", "Lonely", bob)
			shared := conference_make("shared@rooms.example.com", "Shared", mustjid("alice@example.com"))
			shared.lock.Lock()
			shared.affiliate("bob@example.com", "member", "Bob")
			shared.occupants["Bob"] = &conference_occupant{nick: "Bob", bare: "bob@example.com", sessions: map[string]string{"bob@example.com/phone": ""}, latest: "bob@example.com/phone", role: "participant"}
			shared.lock.Unlock()
			networks.exec("insert into occupants (room, address, nick, bare, role, presence) values ('shared@rooms.example.com', 'bob@example.com/laptop', 'Bob', 'bob@example.com', 'participant', '')")
			var relayed string
			if deleted {
				made, err := relay_create(env.bob, "chat-1", "Friends", []string{"carol@remote.test"}, nil)
				if err != nil {
					t.Fatal(err)
				}
				relayed = made["room"].(string)
				if _, err := relay_upload(env.bob, relayed, []byte("a picture"), "image/png", "p.png"); err != nil {
					t.Fatal(err)
				}
			}

			// What was kept of the account's presence, and of another's whose
			// id begins with its.
			xmpp_shown_lock.Lock()
			xmpp_shown["x2"] = ""
			xmpp_shown_lock.Unlock()
			xmpp_heard_lock.Lock()
			xmpp_heard["x2"] = map[string]map[string][2]string{"carol@remote.test": {"phone": {"online", ""}}}
			xmpp_told["x2 carol@remote.test"] = "online\n"
			xmpp_told["x20 carol@remote.test"] = "online\n"
			xmpp_heard_lock.Unlock()
			t.Cleanup(func() {
				xmpp_heard_lock.Lock()
				delete(xmpp_told, "x20 carol@remote.test")
				xmpp_heard_lock.Unlock()
			})

			switch way {
			case "removed":
				app := create_external_app("remover")
				permission_grant(env.bob, app.id, "accounts/write")
				if _, err := api_account_remove(reauthenticated_thread(create_test_thread(env.bob, app)), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("x2")}, nil); err != nil {
					t.Fatal(err)
				}
			case "released":
				if err := handle_release(env.bob, "example.com", "bob"); err != nil {
					t.Fatal(err)
				}
			default:
				if way != "deleted" {
					user_suspend(env.bob.UID)
				}
				// The rest of core's schema, which a purge goes through.
				db_create()
				if _, err := user_delete(env.bob.UID); err != nil {
					t.Fatal(err)
				}
			}

			told := func(inbox string, kind string) bool {
				found, _ := networks.exists("select 1 from deliveries where account='x2' and network='xmpp' and inbox=? and body like ?", inbox, `%type="`+kind+`"%`)
				return found
			}
			if !told("xmpp:carol@remote.test#to", "unsubscribe") || !told("xmpp:carol@remote.test#from", "unsubscribed") {
				t.Error("THE POINT: a contact subscribed both ways was not told the subscriptions are over")
			}
			if found, _ := networks.exists("select 1 from deliveries where account='x2' and (id='waiting' or inbox like 'xmpp:dave@%')"); found {
				t.Error("THE POINT: a change waiting to go, or one for a contact with no subscription, is queued")
			}
			if row, _ := db_user_brief(env.alice, "networks").row("select subscription from roster where account='x1' and address='bob@example.com'"); row_string(row, "subscription") == "to" {
				t.Error("THE POINT: a contact here still sees the account's presence")
			}
			if c := conference_of("owned@rooms.example.com"); c == nil || c.affiliation("bob@example.com") != "none" || c.affiliation("carol@remote.test") != "owner" {
				t.Error("THE POINT: a room the account alone owned was not given to its admin")
			}
			if conference_of("lonely@rooms.example.com") != nil {
				t.Error("THE POINT: a room the account alone owned, with no admin, was not ended")
			}
			c := conference_of("shared@rooms.example.com")
			c.lock.Lock()
			affiliation, nick, in := c.affiliation("bob@example.com"), c.nicks["bob@example.com"], c.occupants["Bob"] != nil
			c.lock.Unlock()
			if affiliation != "none" || nick != "" || in {
				t.Errorf("THE POINT: the account is still of a room here (%s, nick %q) or in it (%v)", affiliation, nick, in)
			}
			if n := networks.integer("select count(*) from affiliations where address='bob@example.com'") + networks.integer("select count(*) from occupants where bare='bob@example.com'"); n != 0 {
				t.Errorf("THE POINT: %d affiliations or seats of the account kept", n)
			}
			if n := networks.integer("select count(*) from uploads where user='u-bob'"); n != 0 {
				t.Errorf("THE POINT: %d of the account's uploads kept, still served", n)
			}
			if _, err := os.Stat(file); !os.IsNotExist(err) {
				t.Errorf("THE POINT: the account's uploaded file is still there: %v", err)
			}
			if a := actor_get("x2"); a == nil || a.Deleted == 0 {
				t.Errorf("THE POINT: the account's actor is not marked gone: %+v", a)
			}
			xmpp_shown_lock.Lock()
			_, shown := xmpp_shown["x2"]
			xmpp_shown_lock.Unlock()
			xmpp_heard_lock.Lock()
			_, heard := xmpp_heard["x2"]
			var remaining []string
			for key := range xmpp_told {
				if strings.HasPrefix(key, "x2 ") {
					remaining = append(remaining, key)
				}
			}
			_, other := xmpp_told["x20 carol@remote.test"]
			xmpp_heard_lock.Unlock()
			if shown || heard || len(remaining) > 0 {
				t.Errorf("THE POINT: what was kept of the account's presence: shown %v, heard %v, told %v", shown, heard, remaining)
			}
			if !other {
				t.Error("what was told of another account, whose id begins with the account's, went too")
			}
			if deleted {
				if bridge_of(relayed) != nil || conference_of(strings.TrimPrefix(relayed, "xmpp:")) != nil {
					t.Error("THE POINT: a deleted user's relayed room outlived them")
				}
			} else {
				for _, table := range []string{"roster", "offline", "pushes", "nodes", "items", "joined"} {
					if n := db_user_brief(env.bob, "networks").integer("select count(*) from " + table + " where account='x2'"); n != 0 {
						t.Errorf("THE POINT: %d of the account's rows kept in %s", n, table)
					}
				}
			}
			wait(t, "THE POINT: Mochi's own sessions leave the rooms they are in", func() bool {
				return len(remote.heard(`to="club@remote.test/bob"`, `type="unavailable"`)) > 0
			})

			// Each room elsewhere the account was known to be in - joined
			// or bookmarked - is asked to drop its affiliation, once, through
			// the delivery queue; a room here is not asked, being done with
			// above.
			asked := func(room string) int {
				return networks.integer("select count(*) from deliveries where account='x2' and network='xmpp' and inbox=? and body like '%jabber:iq:register%' and body like '%<remove/>%'", "xmpp:"+room+"#register")
			}
			if asked("club@remote.test") != 1 || asked("lounge@remote.test") != 1 {
				t.Errorf("THE POINT: the rooms elsewhere were asked %d and %d times to drop the account, want once each", asked("club@remote.test"), asked("lounge@remote.test"))
			}
			if n := asked("shared@rooms.example.com"); n != 0 {
				t.Errorf("a room here was asked %d times", n)
			}
			saved := xmpp_confirm_timeout
			xmpp_confirm_timeout = 5 * time.Second
			t.Cleanup(func() { xmpp_confirm_timeout = saved })
			remote.answering(true)
			rows, _ := delivery_claim("xmpp:remote.test")
			for i := range rows {
				if strings.HasSuffix(rows[i].Inbox, "#register") {
					delivery_attempt(&rows[i])
				}
			}
			for _, room := range []string{"club@remote.test", "lounge@remote.test"} {
				if heard := remote.heard(`to="`+room+`"`, `type="set"`, "jabber:iq:register", "<remove/>"); len(heard) != 1 {
					t.Errorf("THE POINT: %s heard the account's registration cancelled %d times, want once", room, len(heard))
				}
			}
		})
	}
}

// TestNetworkStrangerShare: a stranger at one address spends no more than
// their share of the budget for requests strangers cause to a host, and one
// refused at their share leaves the host's budget as it was, for the others;
// an IPv6 address counts by its /64; the server's own requests are apart.
func TestNetworkStrangerShare(t *testing.T) {
	create_activitypub_test_env(t)
	saved, saved_share := rate_limit_provoked, network_share
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 4, window: 60}
	network_share = 2
	t.Cleanup(func() { rate_limit_provoked, network_share = saved, saved_share })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(server.Close)
	send := func(ctx context.Context) error {
		t.Helper()
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
		response, err := network_request(ctx, nil, "", request, 0)
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	var limited *RateLimitError
	one := network_stranger(context.Background(), "198.51.100.1")
	for i := range 2 {
		if err := send(one); err != nil {
			t.Fatalf("request %d of the first address: %v", i, err)
		}
	}
	if err := send(one); !errors.As(err, &limited) || !strings.Contains(err.Error(), "198.51.100.1") {
		t.Errorf("THE POINT: a request past one address's share: %v, want refused", err)
	}
	two := network_stranger(context.Background(), "198.51.100.2")
	for i := range 2 {
		if err := send(two); err != nil {
			t.Errorf("THE POINT: request %d of another address after the first spent its share: %v", i, err)
		}
	}
	if err := send(network_stranger(context.Background(), "198.51.100.3")); !errors.As(err, &limited) {
		t.Errorf("the host's budget for strangers, spent by two shares: %v, want refused", err)
	}
	if err := send(context.Background()); err != nil {
		t.Errorf("the server's own request after strangers spent theirs: %v", err)
	}

	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 4, window: 60}
	for i, address := range []string{"2001:db8:1:2::1", "2001:db8:1:2::ffff"} {
		if err := send(network_stranger(context.Background(), address)); err != nil {
			t.Fatalf("request %d from the /64: %v", i, err)
		}
	}
	if err := send(network_stranger(context.Background(), "2001:db8:1:2:abcd::9")); !errors.As(err, &limited) {
		t.Errorf("THE POINT: a third address of one /64 past its share: %v, want refused", err)
	}
	if err := send(network_stranger(context.Background(), "2001:db8:1:3::1")); err != nil {
		t.Errorf("another /64: %v", err)
	}
}

// TestNetworkSenderShare: a sender - an inbox POST or a signed GET - is held
// to their share by what does not verify, not by every lookup: each request a
// sender's request makes takes a unit of the share before it is made, and the
// request that verifies as the host's own gives back what it took, its later
// requests to the host taking nothing, and gives back what it spent of the
// host's budget for strangers, so the host's own server is held by the
// server's own budget for the host alone; one never verifying is held back
// once it has asked its share of times, and another address is not; a request
// the host's budget refuses gives its unit back, as never made; a visitor's
// lookup takes nothing of the sender's share.
func TestNetworkSenderShare(t *testing.T) {
	create_activitypub_test_env(t)
	saved, saved_unverified, saved_share, saved_host := rate_limit_provoked, network_unverified, network_share, rate_limit_host
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 4, window: 60}
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	network_share = 2
	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 4, window: 60}
	t.Cleanup(func() {
		rate_limit_provoked, network_unverified, network_share, rate_limit_host = saved, saved_unverified, saved_share, saved_host
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(server.Close)
	host := url_host(strings.Split(strings.TrimPrefix(server.URL, "http://"), ":")[0])
	send := func(ctx context.Context) error {
		t.Helper()
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
		response, err := network_request(ctx, nil, "", request, 0)
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	taken := func(address string) int {
		network_unverified.lock.Lock()
		defer network_unverified.lock.Unlock()
		if entry := network_unverified.entries[host+"|"+address]; entry != nil {
			return entry.count
		}
		return 0
	}
	var limited *RateLimitError
	one := network_sender(context.Background(), "198.51.100.1")
	for i := range 2 {
		if err := send(one); err != nil {
			t.Fatalf("lookup %d of a sender, within their share: %v", i, err)
		}
	}
	if err := send(one); !errors.As(err, &limited) || !strings.Contains(err.Error(), "198.51.100.1") {
		t.Errorf("THE POINT: a lookup past the share, before the request verifies: %v, want held back", err)
	}
	network_verified(one, host)
	if got := taken("198.51.100.1"); got != 0 {
		t.Errorf("THE POINT: a request that verified still holds %d of its share", got)
	}
	rate_limit_provoked.lock.Lock()
	spent := 0
	if entry := rate_limit_provoked.entries[host+"|provoked"]; entry != nil {
		spent = entry.count
	}
	rate_limit_provoked.lock.Unlock()
	if spent != 0 {
		t.Errorf("THE POINT: a request that verified still holds %d of the host's budget for strangers", spent)
	}
	for i := range 2 {
		if err := send(one); err != nil {
			t.Fatalf("THE POINT: lookup %d of a request verified as the host's: %v, want only the host's budget to hold it", i, err)
		}
	}
	if err := send(one); !errors.As(err, &limited) || strings.Contains(err.Error(), "198.51.100.1") || strings.Contains(err.Error(), "others caused") {
		t.Errorf("past the server's own budget for the host: %v, want its refusal", err)
	}

	network_settled(one)

	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 4, window: 60}
	two := network_sender(context.Background(), "198.51.100.2")
	if err := send(two); err != nil {
		t.Errorf("a sender's first lookup: %v", err)
	}
	network_settled(two)
	another := network_sender(context.Background(), "198.51.100.2")
	if err := send(another); err != nil {
		t.Errorf("another request's lookup from the address, within its share: %v", err)
	}
	network_settled(another)
	started := time.Now()
	last := network_sender(context.Background(), "198.51.100.2")
	if err := send(last); !errors.As(err, &limited) || !strings.Contains(err.Error(), "198.51.100.2") || limited.Retry <= int(network_share_wait/time.Second) {
		t.Errorf("THE POINT: requests from one address that asked their share of times unverified: %v, want held back for the share's minute", err)
	}
	if waited := time.Since(started); waited > network_share_wait/2 {
		t.Errorf("THE POINT: a request whose address spent its share waited %v, want refused at once", waited)
	}
	network_settled(last)
	other := network_sender(context.Background(), "198.51.100.3")
	if err := send(other); err != nil {
		t.Errorf("another address after one was held back: %v", err)
	}
	network_settled(other)

	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	three := network_sender(context.Background(), "198.51.100.5")
	if err := send(three); err != nil {
		t.Fatalf("a lookup within the host's budget: %v", err)
	}
	if err := send(three); !errors.As(err, &limited) || strings.Contains(err.Error(), "198.51.100.5") {
		t.Errorf("past the host's budget: %v, want the host's refusal", err)
	}
	if got := taken("198.51.100.5"); got != 1 {
		t.Errorf("THE POINT: a lookup the host's budget refused kept its unit: %d taken, want 1", got)
	}
	network_settled(three)

	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 4, window: 60}
	visitor := network_stranger(context.Background(), "198.51.100.4")
	send(visitor)
	network_verified(visitor, host)
	if got := taken("198.51.100.4"); got != 0 {
		t.Errorf("a visitor's lookup took %d of a sender's share", got)
	}
}

// TestNetworkSenderShareWaits: requests from one address past its share while
// others are under way wait for one of them to end rather than being refused:
// those that verify let the next through, and those that end without leave
// their units spent, which refuses the waiting at once for the share's
// minute. A request holding units never waits, the waiting are bounded in
// number and in time, and a request already ended spends what it takes at
// once.
func TestNetworkSenderShareWaits(t *testing.T) {
	create_activitypub_test_env(t)
	saved, saved_unverified, saved_wait, saved_waiting := rate_limit_provoked, network_unverified, network_share_wait, network_share_waiting
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1000, window: 60}
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	network_share_wait = 3 * time.Second
	t.Cleanup(func() {
		rate_limit_provoked, network_unverified, network_share_wait, network_share_waiting = saved, saved_unverified, saved_wait, saved_waiting
	})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			<-release
			return
		}
		time.Sleep(30 * time.Millisecond)
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
	})
	host := url_host(strings.Split(strings.TrimPrefix(server.URL, "http://"), ":")[0])
	send := func(ctx context.Context, path string) error {
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+path, nil)
		response, err := network_request(ctx, nil, "", request, 0)
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	var limited *RateLimitError

	// Six at once from one address with a share of two, each verifying.
	errs := make([]error, 6)
	var wait sync.WaitGroup
	for i := range errs {
		wait.Add(1)
		go func() {
			defer wait.Done()
			ctx := network_sender(context.Background(), "198.51.100.20")
			defer network_settled(ctx)
			if errs[i] = send(ctx, "/key"); errs[i] == nil {
				network_verified(ctx, host)
			}
		}()
	}
	wait.Wait()
	for i, err := range errs {
		if err != nil {
			t.Errorf("THE POINT: request %d of six at once that all verify, on a share of two: %v, want each to wait its turn", i+1, err)
		}
	}

	// Six at once that never verify: two ask, the rest are refused once
	// those two have ended, not after the whole wait.
	started := time.Now()
	for i := range errs {
		wait.Add(1)
		go func() {
			defer wait.Done()
			ctx := network_sender(context.Background(), "198.51.100.21")
			defer network_settled(ctx)
			errs[i] = send(ctx, "/key")
		}()
	}
	wait.Wait()
	refused := 0
	for _, err := range errs {
		if errors.As(err, &limited) {
			refused++
			if limited.Retry <= int(network_share_wait/time.Second) {
				t.Errorf("a request refused once the share was spent was told to come back in %ds, want the share's minute", limited.Retry)
			}
		}
	}
	if refused != 4 {
		t.Errorf("THE POINT: six at once that never verify, on a share of two: %d refused, want 4 (%v)", refused, errs)
	}
	if waited := time.Since(started); waited >= network_share_wait {
		t.Errorf("THE POINT: those waiting on requests that ended unverified waited %v, want refused when they ended", waited)
	}

	// A request holding a unit never waits: with the share full of its own
	// and another's under way, its next request is refused at once.
	held := network_sender(context.Background(), "198.51.100.22")
	if err := send(held, "/key"); err != nil {
		t.Fatalf("a first request: %v", err)
	}
	blocking := network_sender(context.Background(), "198.51.100.22")
	go send(blocking, "/hold")
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		network_pending.lock.Lock()
		n := network_pending.held[host+"|198.51.100.22"]
		network_pending.lock.Unlock()
		if n == 2 {
			break
		}
	}
	started = time.Now()
	if err := send(held, "/key"); !errors.As(err, &limited) {
		t.Errorf("a request holding a unit asking again on a full share: %v, want refused", err)
	}
	if waited := time.Since(started); waited > network_share_wait/2 {
		t.Errorf("THE POINT: a request holding a unit waited %v for the share, want refused at once", waited)
	}

	// One new request waits for those under way, up to the wait, and is told
	// to come back after it; past the waiting allowed, one is refused at once.
	network_share_waiting = 1
	network_share_wait = 300 * time.Millisecond
	var waiting error
	waited := make(chan time.Duration)
	go func() {
		ctx := network_sender(context.Background(), "198.51.100.22")
		defer network_settled(ctx)
		started := time.Now()
		waiting = send(ctx, "/key")
		waited <- time.Since(started)
	}()
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
		network_pending.lock.Lock()
		n := network_pending.waiting[host+"|198.51.100.22"]
		network_pending.lock.Unlock()
		if n == 1 {
			break
		}
	}
	started = time.Now()
	past := network_sender(context.Background(), "198.51.100.22")
	if err := send(past, "/key"); !errors.As(err, &limited) {
		t.Errorf("a request past the waiting allowed: %v, want refused", err)
	}
	if took := time.Since(started); took > 200*time.Millisecond {
		t.Errorf("THE POINT: a request past the waiting allowed waited %v, want refused at once", took)
	}
	network_settled(past)
	if took := <-waited; took < 250*time.Millisecond || !errors.As(waiting, &limited) || limited.Retry != 1 {
		t.Errorf("THE POINT: a request waiting on one that never ends: %v after %v, want refused after the wait and told to come back in a second, not the share's minute", waiting, took)
	}
	close(release)
	network_settled(held)
	network_settled(blocking)

	// Ended, a request's units are spent at once: none is left under way.
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	ended := network_sender(context.Background(), "198.51.100.23")
	network_settled(ended)
	if err := send(ended, "/key"); err != nil {
		t.Fatalf("a request after its handler ended, within the share: %v", err)
	}
	network_pending.lock.Lock()
	under := network_pending.held[host+"|198.51.100.23"]
	network_pending.lock.Unlock()
	network_unverified.lock.Lock()
	spent := network_unverified.entries[host+"|198.51.100.23"].count
	network_unverified.lock.Unlock()
	if under != 0 || spent != 1 {
		t.Errorf("THE POINT: a request after its handler ended left %d under way and spent %d, want none under way and one spent", under, spent)
	}
}

// TestNetworkRedirectsCharged: every redirect a request follows is a request
// of its own to the host it goes to, charged to that host's budget: one on the
// same host to the request's own key, one to another host to that host's, so
// a server cannot send this server on to another uncounted.
func TestNetworkRedirectsCharged(t *testing.T) {
	create_activitypub_test_env(t)
	saved := rate_limit_host
	t.Cleanup(func() { rate_limit_host = saved })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/same":
			http.Redirect(w, r, "/end", http.StatusFound)
		case "/other":
			http.Redirect(w, r, strings.Replace("http://"+r.Host, "127.0.0.1", "localhost", 1)+"/end", http.StatusFound)
		}
	}))
	t.Cleanup(server.Close)
	other := strings.Replace(server.URL, "127.0.0.1", "localhost", 1)
	send := func(address string) error {
		t.Helper()
		request, _ := http.NewRequest("GET", address, nil)
		response, err := network_request(context.Background(), nil, "", request, 3)
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	var limited *RateLimitError

	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	if err := send(server.URL + "/same"); err != nil {
		t.Fatalf("a request redirected on its host, within the budget: %v", err)
	}
	if err := send(server.URL + "/end"); !errors.As(err, &limited) {
		t.Errorf("THE POINT: a request after one redirected on the host spent its budget of two: %v, want refused", err)
	}

	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	if err := send(server.URL + "/other"); err != nil {
		t.Fatalf("a request redirected to another host, within each budget: %v", err)
	}
	if err := send(other + "/end"); !errors.As(err, &limited) {
		t.Errorf("THE POINT: a request to the host a redirect went to, its budget of one spent by it: %v, want refused", err)
	}
	if err := send(server.URL + "/other"); !errors.As(err, &limited) {
		t.Errorf("a redirect whose own host's budget is spent: %v, want refused", err)
	}
}

// TestNetworkVerifiedDisowns: what does not verify spends a sender's share
// but leaves the fetches of its requests that do verify as the host's own
// to the host's budget, as a server sending Deletes for accounts nobody here
// knew still has an Announce's object read; keys that verified but were
// nobody's, past the share's number of them, refuse those fetches too.
func TestNetworkVerifiedDisowns(t *testing.T) {
	create_activitypub_test_env(t)
	saved_disowns := network_disowns
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	network_disowns = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	t.Cleanup(func() { network_disowns = saved_disowns })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(server.Close)
	host := "127.0.0.1"
	send := func(ctx context.Context) error {
		t.Helper()
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+"/object", nil)
		response, err := network_request(ctx, nil, "", request, 0)
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	address := "198.51.100.60"
	for range 2 {
		failing := network_sender(context.Background(), address)
		send(failing)
		network_settled(failing)
	}
	var limited *RateLimitError
	if err := send(network_sender(context.Background(), address)); !errors.As(err, &limited) {
		t.Fatalf("CONTROL: a lookup past the share spent by what did not verify: %v, want refused", err)
	}
	verified := network_sender(context.Background(), address)
	network_verified(verified, host)
	if err := send(verified); err != nil {
		t.Errorf("THE POINT: a verified request's fetch from an address whose share what did not verify spent: %v, want made", err)
	}
	network_settled(verified)

	// Another address, whose share nothing has spent: the refusal is the
	// disowns', with their window to come back after.
	address = "198.51.100.61"
	for range 2 {
		disowned := network_sender(context.Background(), address)
		network_signed(disowned, host, 0)
		network_disowned(disowned, host)
		network_settled(disowned)
	}
	after := network_sender(context.Background(), address)
	network_verified(after, host)
	if err := send(after); !errors.As(err, &limited) {
		t.Errorf("THE POINT: a verified request's fetch from an address past its share of keys that were nobody's: %v, want refused", err)
	} else if !strings.Contains(err.Error(), "not their actors'") || limited.Retry < 1 {
		t.Errorf("THE POINT: a verified request refused for keys that were nobody's was told %q, to come back in %ds, want the disowns' refusal and window", err.Error(), limited.Retry)
	}
	network_settled(after)
}

// TestNetworkRedirectShare: a redirect on the host a sender's request was
// admitted to takes no further unit of the sender's share, so a server whose
// key redirects on its own host is not refused on a share its fetch fills; the
// redirect is charged to the host's budget all the same, and one to another
// host takes a unit of that host's share as any request there does. The
// redirects are spent from the share with the request's unit where it ends
// without verifying, so a stranger whose lookups redirect and fail is held to
// its share in requests to the host, and forgiven with it where it verifies.
func TestNetworkRedirectShare(t *testing.T) {
	create_activitypub_test_env(t)
	saved, saved_unverified := rate_limit_provoked, network_unverified
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	t.Cleanup(func() { rate_limit_provoked, network_unverified = saved, saved_unverified })
	var chained, burst, long atomic.Int32
	// The first requests of five lookups are answered together, once all
	// five are under way, so each has taken its unit before any redirect,
	// and so are their first redirects on /burst.
	gate := func() func() {
		var arrived atomic.Int32
		all := make(chan struct{})
		return func() {
			if arrived.Add(1) == 5 {
				close(all)
			}
			select {
			case <-all:
			case <-time.After(3 * time.Second):
			}
		}
	}
	bursting, redirected, once := gate(), gate(), gate()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/key":
			http.Redirect(w, r, "/key/main", http.StatusFound)
		case "/away":
			http.Redirect(w, r, strings.Replace("http://"+r.Host, "127.0.0.1", "localhost", 1)+"/end", http.StatusFound)
		case "/chain":
			chained.Add(1)
			http.Redirect(w, r, "/chain/1", http.StatusFound)
		case "/chain/1":
			chained.Add(1)
			http.Redirect(w, r, "/chain/2", http.StatusFound)
		case "/chain/2":
			chained.Add(1)
		case "/burst", "/burst/1", "/burst/2", "/burst/3":
			burst.Add(1)
			next := 1
			if step := strings.TrimPrefix(r.URL.Path, "/burst/"); step != r.URL.Path {
				next, _ = strconv.Atoi(step)
				next++
				if next == 2 {
					redirected()
				}
			} else {
				bursting()
			}
			http.Redirect(w, r, "/burst/"+strconv.Itoa(next), http.StatusFound)
		case "/burst/4":
			burst.Add(1)
		case "/once":
			once()
			http.Redirect(w, r, "/once/end", http.StatusFound)
		case "/long", "/long/1", "/long/2", "/long/3":
			long.Add(1)
			next := 1
			if step := strings.TrimPrefix(r.URL.Path, "/long/"); step != r.URL.Path {
				next, _ = strconv.Atoi(step)
				next++
			}
			http.Redirect(w, r, "/long/"+strconv.Itoa(next), http.StatusFound)
		case "/long/4":
			long.Add(1)
		}
	}))
	t.Cleanup(server.Close)
	follow := func(ctx context.Context, path string, redirects int) error {
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL+path, nil)
		response, err := network_request(ctx, nil, "", request, redirects)
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	send := func(ctx context.Context, path string) error {
		return follow(ctx, path, 3)
	}
	count := func(limiter *rate_limiter, key string) int {
		limiter.lock.Lock()
		defer limiter.lock.Unlock()
		if entry := limiter.entries[key]; entry != nil {
			return entry.count
		}
		return 0
	}

	ctx := network_sender(context.Background(), "198.51.100.30")
	if err := send(ctx, "/key"); err != nil {
		t.Errorf("THE POINT: a sender's request redirected on its host, on a share of one: %v, want taken", err)
	}
	if got := count(network_unverified, "127.0.0.1|198.51.100.30"); got != 2 {
		t.Errorf("THE POINT: a request redirected on its host holds %d units of the share, want its own and its redirect's", got)
	}
	if got := count(rate_limit_provoked, "127.0.0.1|provoked"); got != 2 {
		t.Errorf("THE POINT: a request redirected on its host was charged %d times to the host's budget, want 2", got)
	}
	network_settled(ctx)

	away := network_sender(context.Background(), "198.51.100.31")
	if err := send(away, "/away"); err != nil {
		t.Errorf("a sender's request redirected to another host, within each share: %v", err)
	}
	if got := count(network_unverified, "localhost|198.51.100.31"); got != 1 {
		t.Errorf("THE POINT: a redirect to another host took %d units of that host's share, want 1", got)
	}
	network_settled(away)

	// Lookups redirected twice on the host, on a share of three.
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 3, window: 60}
	for range 5 {
		failing := network_sender(context.Background(), "198.51.100.32")
		send(failing, "/chain")
		network_settled(failing)
	}
	if got := int(chained.Load()); got > network_unverified.limit {
		t.Errorf("THE POINT: a stranger's lookups that redirect and never verify asked the host %d times, past their share of %d", got, network_unverified.limit)
	}
	genuine := network_sender(context.Background(), "198.51.100.33")
	if err := send(genuine, "/chain"); err != nil {
		t.Fatalf("a lookup redirected twice, on a share of three: %v", err)
	}
	network_verified(genuine, "127.0.0.1")
	network_settled(genuine)
	if got := count(network_unverified, "127.0.0.1|198.51.100.33"); got != 0 {
		t.Errorf("THE POINT: a lookup that redirected and verified left %d of its share spent, want none", got)
	}

	// A redirect the host's budget refuses spends nothing of the share.
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	refused := network_sender(context.Background(), "198.51.100.35")
	send(refused, "/chain")
	network_settled(refused)
	if got := count(network_unverified, "127.0.0.1|198.51.100.35"); got != 2 {
		t.Errorf("THE POINT: a lookup whose second redirect the host's budget refused spent %d of its share, want 2", got)
	}

	// Five lookups at once from one address, on a share of five, each first
	// request answered once all five have taken their units.
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 100, window: 60}
	at_once := func(address string, path string) []error {
		t.Helper()
		network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 5, window: 60}
		errs := make([]error, 5)
		contexts := make([]context.Context, 5)
		var wait sync.WaitGroup
		for i := range errs {
			contexts[i] = network_sender(context.Background(), address)
			wait.Add(1)
			go func() {
				defer wait.Done()
				errs[i] = follow(contexts[i], path, 5)
			}()
		}
		wait.Wait()
		for _, ctx := range contexts {
			if path == "/once" {
				network_verified(ctx, "127.0.0.1")
			}
			network_settled(ctx)
		}
		return errs
	}

	// Each redirected once, as a genuine server's keys may be: every lookup
	// follows its redirect, whatever the others hold.
	for i, err := range at_once("198.51.100.36", "/once") {
		if err != nil {
			t.Errorf("THE POINT: lookup %d of five at once, each redirected once on the host, on a share of five: %v, want made", i+1, err)
		}
	}

	// Each redirected four times, their first redirects followed together:
	// past its allowance a redirect takes a unit only where the others' units
	// leave room, so the five ask the host no more than twice the share
	// between them.
	for _, err := range at_once("198.51.100.34", "/burst") {
		var refusal *RateLimitError
		if !errors.As(err, &refusal) {
			t.Errorf("CONTROL: a lookup of five at once, each redirected four times on a full share: %v, want refused", err)
		}
	}
	if got := int(burst.Load()); got > 2*network_unverified.limit {
		t.Errorf("THE POINT: five lookups at once, redirected four times each, asked the host %d times on a share of five", got)
	}

	// A lookup whose request has ended, as one whose sender hung up, follows
	// its redirects on the same terms, its units spent at once: past its
	// allowance, only where the share has room.
	network_unverified = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	ended := network_sender(context.Background(), "198.51.100.37")
	network_settled(ended)
	var refusal *RateLimitError
	if err := follow(ended, "/long", 5); !errors.As(err, &refusal) {
		t.Errorf("CONTROL: an ended request's lookup redirected four times on a share of two: %v, want refused", err)
	}
	if got := long.Load(); got != 2 {
		t.Errorf("THE POINT: an ended request's lookup, redirected four times, asked the host %d times on a share of two, want its own, its allowance's and none past", got)
	}
}

// TestNetworkProvokedBudget: requests to a host that a stranger caused draw on
// a smaller budget of their own, so spending it leaves the server's own
// requests to the host theirs; the inbox's fetches and a lookup by a public
// action with nobody signed in are such requests, and a signed-in user's
// lookup is not.
func TestNetworkProvokedBudget(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	saved := rate_limit_provoked
	rate_limit_provoked = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 60}
	t.Cleanup(func() { rate_limit_provoked = saved })
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(server.Close)
	send := func(ctx context.Context) error {
		t.Helper()
		request, _ := http.NewRequestWithContext(ctx, "GET", server.URL, nil)
		response, err := network_request(ctx, nil, "", request, 0)
		if err == nil {
			response.Body.Close()
		}
		return err
	}
	provoked := network_provoking(context.Background())
	for i := range 2 {
		if err := send(provoked); err != nil {
			t.Fatalf("provoked request %d: %v", i, err)
		}
	}
	var limited *RateLimitError
	if err := send(provoked); !errors.As(err, &limited) {
		t.Errorf("THE POINT: a provoked request past its budget: %v, want refused", err)
	}
	if err := send(context.Background()); err != nil {
		t.Errorf("THE POINT: the server's own request after strangers spent theirs: %v", err)
	}

	// Senders at other addresses whose requests do not verify spend the
	// strangers' budget; a sender verified as the host's own is still
	// admitted, charged to the server's own budget for the host, and what a
	// sender spent of the strangers' before it verified is given back.
	rate_limit_provoked.reset(url_host("127.0.0.1") + "|provoked")
	early := network_sender(context.Background(), "192.0.2.10")
	if err := send(early); err != nil {
		t.Fatalf("a sender's first request: %v", err)
	}
	for i, address := range []string{"192.0.2.11", "192.0.2.12"} {
		stranger := network_sender(context.Background(), address)
		err := send(stranger)
		network_settled(stranger)
		if i == 0 && err != nil {
			t.Fatalf("a stranger's request within the budget: %v", err)
		}
		if i == 1 && !errors.As(err, &limited) {
			t.Fatalf("CONTROL: a stranger's request past the budget: %v, want refused", err)
		}
	}
	host := network_sender(context.Background(), "192.0.2.13")
	network_verified(host, "127.0.0.1")
	if err := send(host); err != nil {
		t.Errorf("THE POINT: the host's own verified request after strangers spent their budget: %v", err)
	}
	network_settled(host)
	network_verified(early, "127.0.0.1")
	network_settled(early)
	late := network_sender(context.Background(), "192.0.2.14")
	if err := send(late); err != nil {
		t.Errorf("THE POINT: a stranger's request after a sender's verified request gave back its unit: %v", err)
	}
	network_settled(late)

	// Who caused what is fetched.
	asked := map[string]bool{}
	fetch := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		asked[address] = network_provoked(ctx)
		return fetch(ctx, address, accept)
	}
	t.Cleanup(func() { resolve_fetch = fetch })
	if w := signed_post(t, bob, "/~f1/inbox", follow_activity(bob, "https://remote.example/follows/p1"), nil); w.Code != http.StatusAccepted {
		t.Fatalf("follow: %d %s", w.Code, w.Body.String())
	}
	if provoked, found := asked[bob.id]; !found || !provoked {
		t.Errorf("THE POINT: the inbox's fetch of the sender's key was charged as the server's own (asked %v)", asked)
	}
	fn := sl.NewBuiltin("test", nil)
	visitor := create_test_thread(nil, create_external_app("app7"))
	visitor.SetLocal("owner", alice)
	visitor.SetLocal("context", context.Background())
	forget := func() {
		resolve_lock.Lock()
		resolve_cache = map[string]resolve_entry{}
		resolve_lock.Unlock()
		asked = map[string]bool{}
	}
	forget()
	api_account_resolve(visitor, fn, sl.Tuple{sl.String(bob.id)}, nil)
	if provoked, found := asked[bob.id]; !found || !provoked {
		t.Errorf("THE POINT: a lookup with nobody signed in was charged as the server's own (asked %v)", asked)
	}
	forget()
	api_account_resolve(create_acting_thread(alice), fn, sl.Tuple{sl.String(bob.id)}, nil)
	if provoked, found := asked[bob.id]; !found || provoked {
		t.Errorf("a signed-in user's lookup was charged as a stranger's (asked %v)", asked)
	}
}

// TestHostedAddressKept: a hosted account made here, on each network, on a
// handle and on a name under it, is known by the address it was made with:
// the one its handle makes is its identifier, and a Matrix or XMPP account
// acts as it.
func TestHostedAddressKept(t *testing.T) {
	alice, _ := create_atproto_test_env(t)
	// Registered after the data directory, so it runs first: each XMPP
	// account's device is published away from its making (omemo_start), and
	// finishes with its writes before the directory goes.
	t.Cleanup(encryption_running.Wait)
	users := db_open("db/users.db")
	users.exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'alicia', ?, '', 'handle', 1)", alice.UID)
	users.exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'alicia_news', ?, 'alicia', 'handle', 1)", alice.UID)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	for _, network := range []string{"fediverse", "bluesky", "matrix", "xmpp"} {
		for _, name := range []string{"alicia", "alicia_news"} {
			value, err := api_account_add(thread, fn, sl.Tuple{sl.String(network)}, []sl.Tuple{{sl.String("handle"), sl.String(name)}, {sl.String("domain"), sl.String("example.com")}})
			if err != nil {
				t.Fatalf("CONTROL: the %s account on %s not made: %v", network, name, err)
			}
			id, _ := sl_decode_map(value)["id"].(string)
			row := account_hosted_get(alice, id)
			made := row_string(row, "identifier")
			if made == "" || hosted_identifier(alice, row) != made {
				t.Errorf("THE POINT: the %s account on %s, made as %q, is known as %q", network, name, made, hosted_identifier(alice, row))
			}
			switch network {
			case "matrix":
				if h := matrix_hosted_of(alice, row); h == nil || h.address != made {
					t.Errorf("THE POINT: the Matrix account made as %s acts as %v", made, h)
				}
			case "xmpp":
				if a := xmpp_hosted_of(alice, row); a == nil || a.address.String() != made {
					t.Errorf("THE POINT: the XMPP account made as %s acts as %v", made, a)
				}
			}
		}
	}
}

// TestHostedAddressHeld: Matrix and XMPP rows a restored bundle wrote, as a
// settling that never reached them leaves them, are known by the handle each
// is on only where its user holds that handle: root's Matrix row on alice's
// handle, its identifier hers, is no account of anyone's, and root's XMPP row
// on his own handle with alice's address as its identifier is root's address
// on his profile, his sessions and a permission naming it.
func TestHostedAddressHeld(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	db := db_user_brief(root, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m9', 'matrix', '', '@alice:example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\",\"profile\":true}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x9', 'xmpp', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\",\"profile\":true}', 2, 1)")
	m9, x9 := account_network_get(root, "m9"), account_network_get(root, "x9")
	if h := matrix_hosted_of(root, m9); h != nil {
		t.Errorf("THE POINT: root's Matrix row on alice's handle acts as %s", h.address)
	}
	if address := hosted_identifier(root, m9); address != "" {
		t.Errorf("THE POINT: root's Matrix row on alice's handle is known as %s", address)
	}
	if a := xmpp_hosted_of(root, x9); a == nil || a.address.String() != "rooty@example.com" {
		t.Errorf("THE POINT: root's XMPP row acts as %v", a)
	}
	if address := hosted_identifier(root, x9); address != "rooty@example.com" {
		t.Errorf("THE POINT: root's XMPP row is known as %s", address)
	}

	// His profile.
	app := create_external_app("app1")
	permission_grant(root, app.id, "accounts/read")
	value, err := api_account_profile(create_test_thread(root, app), sl.NewBuiltin("mochi.account.profile", api_account_profile), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	shown := map[string]string{}
	for _, entry := range sl_decode(value).([]any) {
		account := entry.(map[string]any)
		shown[account["type"].(string)] = fmt.Sprint(account["identifier"]) + " " + fmt.Sprint(account["url"])
	}
	if shown["xmpp"] != "rooty@example.com xmpp:rooty@example.com" || shown["matrix"] != "" {
		t.Errorf("THE POINT: root's profile shows %v", shown)
	}

	// His sessions.
	users := db_open("db/users.db")
	users.exec("create table if not exists tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	users.exec("insert into tokens (hash, user, app, created, kind, account, network) values ('h9', 'u-root', '', 1, ?, 'x9', 'xmpp')", token_password)
	listed := token_list_kind(root, token_password)
	if len(listed) != 1 || listed[0]["address"] != "rooty@example.com" {
		t.Errorf("THE POINT: root's sessions list his XMPP account as %v", listed)
	}

	// A permission naming each.
	if address := account_address(root, "x9"); address != "rooty@example.com" {
		t.Errorf("THE POINT: a permission names root's XMPP account %s", address)
	}
	if address := account_address(root, "m9"); address != "m9" {
		t.Errorf("THE POINT: a permission names root's Matrix row %s", address)
	}

	// The owner's table of handles.
	permission_grant(root, app.id, "server/read")
	value, err = api_handle_registry(create_test_thread(root, app), sl.NewBuiltin("mochi.handle.registry", api_handle_registry), nil, []sl.Tuple{{sl.String("search"), sl.String("rooty")}})
	if err != nil {
		t.Fatal(err)
	}
	listed = nil
	for _, entry := range sl_decode(value).([]any) {
		accounts, _ := entry.(map[string]any)["accounts"].([]any)
		for _, account := range accounts {
			listed = append(listed, account.(map[string]any))
		}
	}
	if len(listed) != 1 || listed[0]["id"] != "x9" || listed[0]["identifier"] != "rooty@example.com" {
		t.Errorf("THE POINT: the table of handles lists root's accounts as %v", listed)
	}
}
