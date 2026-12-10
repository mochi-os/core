// Mochi server: the CalDAV client against the engine and against fixtures
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
)

// dav_client_test_account is a caldav account row pointed at a server.
func dav_client_test_account(address string) map[string]any {
	return map[string]any{
		"id": "acc-1", "type": "caldav", "label": "Test", "identifier": address,
		"data": json_encode(map[string]any{"url": address, "username": "u", "password": "p"}),
	}
}

// TestDavClientSyncsWithTheEngine drives the whole sync surface against the
// engine serving the fake app, the way the calendars app syncs with another
// Mochi server: discovery from the root, the empty listing, a new object, its
// etag in the listing and its text in a multiget, a write over the wrong
// version refused and over the right one taken, and the same for a delete.
func TestDavClientSyncsWithTheEngine(t *testing.T) {
	private_endpoints_allowed(t)
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	ctx := context.Background()

	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/people/caldav/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	calendars, err := client.calendars(ctx)
	if err != nil {
		t.Fatalf("calendars: %v", err)
	}
	collection := server.URL + "/people/caldav/fp1/calendars/main/"
	if len(calendars) != 1 || calendars[0].Href != collection || calendars[0].Name != "Book main" || calendars[0].Readonly {
		t.Fatalf("calendars = %+v", calendars)
	}

	if _, _, err := client.status(ctx, collection); err != nil {
		t.Fatalf("status: %v", err)
	}
	listing, err := client.list(ctx, collection)
	if err != nil || len(listing) != 0 {
		t.Fatalf("empty listing = %+v, %v", listing, err)
	}

	// Etags travel as the server writes them, quotes included: the listing,
	// the multiget and the PUT answer all read the same string, and it goes
	// back verbatim in If-Match.
	object := collection + "ev1.ics"
	etag, err := client.put(ctx, object, dav_test_event, "")
	if err != nil || etag != `"etag-1"` {
		t.Fatalf("put new: %q, %v", etag, err)
	}
	if _, err := client.put(ctx, object, dav_test_event, ""); err == nil || !strings.HasPrefix(err.Error(), "conflict") {
		t.Errorf("a second create over an existing object was not a conflict: %v", err)
	}
	listing, err = client.list(ctx, collection)
	if err != nil || len(listing) != 1 || listing[0].Href != object || listing[0].Etag != `"etag-1"` {
		t.Fatalf("listing = %+v, %v", listing, err)
	}
	objects, err := client.get(ctx, collection, []string{object, collection + "absent.ics"})
	if err != nil || len(objects) != 1 {
		t.Fatalf("multiget = %+v, %v", objects, err)
	}
	if objects[0]["href"] != object || objects[0]["etag"] != `"etag-1"` || !strings.Contains(objects[0]["ics"].(string), "SUMMARY:Standup") {
		t.Fatalf("multiget object = %+v", objects[0])
	}

	changed := strings.Replace(dav_test_event, "SUMMARY:Standup", "SUMMARY:Moved", 1)
	if _, err := client.put(ctx, object, changed, `"etag-stale"`); err == nil || !strings.HasPrefix(err.Error(), "conflict") {
		t.Errorf("a write over a stale version was not a conflict: %v", err)
	}
	etag, err = client.put(ctx, object, changed, `"etag-1"`)
	if err != nil || etag != `"etag-2"` {
		t.Fatalf("put over the current version: %q, %v", etag, err)
	}
	if fake.objects["main"]["ev1"]["summary"] != "Moved" {
		t.Errorf("the write did not reach the app: %+v", fake.objects["main"]["ev1"])
	}

	if err := client.delete(ctx, object, `"etag-1"`); err == nil || !strings.HasPrefix(err.Error(), "conflict") {
		t.Errorf("a delete of a stale version was not a conflict: %v", err)
	}
	if err := client.delete(ctx, object, `"etag-2"`); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if fake.objects["main"]["ev1"] != nil {
		t.Error("the delete did not reach the app")
	}
	if err := client.delete(ctx, object, ""); err != nil {
		t.Errorf("deleting an object already gone: %v, want nil", err)
	}
}

// TestDavClientRefusesInternalAddress: the account's address is the user's,
// but the request is the server's, so the outbound guard applies to it as to
// every other caller-supplied address.
func TestDavClientRefusesInternalAddress(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	ctx := context.Background()
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/people/caldav/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	with_private_allowed(t, func() {
		if _, err := client.calendars(ctx); err != nil {
			t.Fatalf("unreachable with the guard off, so the case below proves nothing: %v", err)
		}
	})
	if _, err := client.calendars(ctx); err == nil || err.Error() != "transport" {
		t.Errorf("a loopback calendar server was contacted with the guard on: %v", err)
	}
}

// TestDavClientFollowsRedirectsWithTheCredential: iCloud answers the
// discovery on one host and keeps the calendars on another, and Go's client
// drops the credential on a change of host, so the client follows by hand -
// to an origin that is the account's, and to no other.
func TestDavClientFollowsRedirectsWithTheCredential(t *testing.T) {
	private_endpoints_allowed(t)
	var seen []string
	var mux *http.ServeMux
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { mux.ServeHTTP(w, r) }))
	defer second.Close()
	mux = http.NewServeMux()
	mux.HandleFunc("/moved/", func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.Header.Get("Authorization"))
		w.Header().Set("ETag", "\"e9\"")
		w.WriteHeader(http.StatusCreated)
	})
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, second.URL+"/moved/"+strings.TrimPrefix(r.URL.Path, "/"), http.StatusTemporaryRedirect)
	}))
	defer first.Close()

	// THE POINT: a redirect to an origin the account has never been found on
	// is not followed, so the credential stays with the account's server.
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(first.URL+"/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	if _, err := client.put(context.Background(), first.URL+"/ev.ics", dav_test_event, ""); err == nil || err.Error() != "transport" {
		t.Errorf("a redirect to another origin: %v, want transport", err)
	}
	if len(seen) != 0 {
		t.Fatalf("the credential followed a redirect to another origin: %v", seen)
	}

	// Once discovery has found the account's calendars there, it is followed.
	account := dav_client_test_account(first.URL + "/")
	account["data"] = json_encode(map[string]any{"url": first.URL + "/", "username": "u", "password": "p", "origins": []string{second.URL}})
	client, err = dav_client_for(&User{UID: "u-sync"}, account)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	etag, err := client.put(context.Background(), first.URL+"/ev.ics", dav_test_event, "")
	if err != nil || etag != "\"e9\"" {
		t.Fatalf("put through a redirect: %q, %v", etag, err)
	}
	if len(seen) != 1 || !strings.HasPrefix(seen[0], "PUT Basic ") {
		t.Errorf("the redirected request carried no credential: %v", seen)
	}
}

// TestDavClientKeepsTheCredentialToTheAccount: an href an app passes is never
// sent the credential unless it is one of the account's origins, whichever
// call carries it, and nothing is sent to http after https.
func TestDavClientKeepsTheCredentialToTheAccount(t *testing.T) {
	private_endpoints_allowed(t)
	var seen []string
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
	}))
	defer elsewhere.Close()
	home := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))
	defer home.Close()
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(home.URL+"/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	ctx := context.Background()
	target := elsewhere.URL + "/steal/"
	calls := map[string]func() error{
		"status": func() error { _, _, err := client.status(ctx, target); return err },
		"list":   func() error { _, err := client.list(ctx, target); return err },
		"get":    func() error { _, err := client.get(ctx, target, []string{target + "a.ics"}); return err },
		"put":    func() error { _, err := client.put(ctx, target+"a.ics", dav_test_event, ""); return err },
		"delete": func() error { return client.delete(ctx, target+"a.ics", "") },
		"etag":   func() error { _, err := client.etag(ctx, target+"a.ics"); return err },
	}
	for name, call := range calls {
		if err := call(); err == nil || err.Error() != "transport" {
			t.Errorf("%s to another origin: %v, want transport", name, err)
		}
	}
	if len(seen) != 0 {
		t.Fatalf("THE POINT: the credential reached another origin: %v", seen)
	}
	// The https form of an http origin is the account's; its http form is
	// not an https account's, and a host merely ending in the provider's
	// domain is not the provider's.
	address, _ := url.Parse(home.URL)
	upgraded := &url.URL{Scheme: "https", Host: address.Host, Path: "/"}
	if !client.allowed(upgraded) {
		t.Errorf("the https form of the account's origin was refused")
	}
	apple, err := dav_client_for(&User{UID: "u-sync"}, map[string]any{"id": "acc-a", "type": "apple", "data": json_encode(map[string]any{"username": "u", "password": "p"})})
	if err != nil {
		t.Fatalf("apple client: %v", err)
	}
	for address, want := range map[string]bool{
		"https://p42-caldav.icloud.com/1/calendars/": true,
		"https://caldav.icloud.com/":                 true,
		"http://p42-caldav.icloud.com/":              false,
		"https://evilicloud.com/":                    false,
		"https://icloud.com.example.com/":            false,
	} {
		u, _ := url.Parse(address)
		if got := apple.allowed(u); got != want {
			t.Errorf("apple %s allowed = %v, want %v", address, got, want)
		}
	}
	if apple.learn("http://p42-caldav.icloud.com/") != "" {
		t.Error("an https account learned an http origin")
	}

	// After an https hop nothing goes to http, even an origin of the
	// account's: the password would cross the network in clear.
	var plain []string
	insecure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		plain = append(plain, r.Method+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusCreated)
	}))
	defer insecure.Close()
	secure := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, insecure.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer secure.Close()
	downgraded, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(secure.URL+"/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	downgraded.http = secure.Client()
	downgraded.http.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
	downgraded.origins = append(downgraded.origins, insecure.URL)
	if _, err := downgraded.put(ctx, secure.URL+"/ev.ics", dav_test_event, ""); err == nil || err.Error() != "transport" {
		t.Errorf("a redirect from https to http: %v, want transport", err)
	}
	if len(plain) != 0 {
		t.Errorf("THE POINT: the credential followed https to http: %v", plain)
	}
}

// TestDavClientComparesOriginsAsDialled: an origin is compared in the form
// the transport dials it. Go lowercases U+0130 to a plain i while the
// transport looks a non-ASCII name up in its IDNA form, so
// caldav.fastmaİl.com is caldav.xn--fastmail-u0e.com and never the account's
// caldav.fastmail.com, nor p01-caldav.İcloud.com a host under icloud.com. A
// default port and a fully qualified name's trailing dot spell the same
// origin as the name alone, wherever the origin is written.
func TestDavClientComparesOriginsAsDialled(t *testing.T) {
	client := func(address string, origins ...string) *dav_client {
		t.Helper()
		account := dav_client_test_account(address)
		account["data"] = json_encode(map[string]any{"url": address, "username": "u", "password": "p", "origins": origins})
		c, err := dav_client_for(&User{UID: "u-sync"}, account)
		if err != nil {
			t.Fatalf("client for %s: %v", address, err)
		}
		return c
	}
	fastmail := client("https://caldav.fastmail.com/dav/")
	apple, err := dav_client_for(&User{UID: "u-sync"}, map[string]any{"id": "acc-a", "type": "apple", "data": json_encode(map[string]any{"username": "u", "password": "p"})})
	if err != nil {
		t.Fatalf("apple client: %v", err)
	}
	for _, tt := range []struct {
		client  *dav_client
		address string
		want    bool
	}{
		{fastmail, "https://caldav.fastmaİl.com/x.ics", false},
		{fastmail, "https://caldav.fastma%C4%B0l.com/x.ics", false},
		{apple, "https://p01-caldav.İcloud.com/1/calendars/", false},
		{client("https://caldav.xn--fastmail-u0e.com/"), "https://caldav.fastmaİl.com/x.ics", true},
		{fastmail, "https://CALDAV.fastmail.com/x.ics", true},
		{fastmail, "https://caldav.fastmail.com:443/x.ics", true},
		{fastmail, "https://caldav.fastmail.com./x.ics", true},
		{fastmail, "https://caldav.fastmail.com.:443/x.ics", true},
		{fastmail, "https://caldav.fastmail.com:8443/x.ics", false},
		{client("http://cal.example.org/dav/"), "http://cal.example.org:80/x.ics", true},
		{client("http://cal.example.org/dav/"), "https://cal.example.org:443/x.ics", true},
		{client("https://cal.example.org:443/dav/"), "https://cal.example.org/x.ics", true},
		{client("https://cal.example.org/", "https://Other.example.org.:443"), "https://other.example.org/cal/", true},
	} {
		u, err := url.Parse(tt.address)
		if err != nil {
			t.Fatalf("parse %s: %v", tt.address, err)
		}
		if got := tt.client.allowed(u); got != tt.want {
			t.Errorf("%s allowed %s = %v, want %v", dav_client_origin(tt.client.base), tt.address, got, tt.want)
		}
	}
	if got := apple.learn("https://P42-caldav.icloud.com.:443/1/"); got != "https://p42-caldav.icloud.com" {
		t.Errorf("learned origin = %q, want the one spelling https://p42-caldav.icloud.com", got)
	}
	if got := apple.learn("https://[::1]:8443/1/"); got != "https://[::1]:8443" {
		t.Errorf("learned origin = %q, want https://[::1]:8443", got)
	}
	if u, _ := url.Parse("https://gİt_hub.com/"); dav_client_origin(u) != "" {
		t.Errorf("a host IDNA refuses has origin %q, want none", dav_client_origin(u))
	}

	// Discovery records a calendar's origin unless the provider's domain
	// covers it, judged as dialled: p02-caldav.İcloud.com is not under
	// icloud.com, so its origin is recorded, the only one that is.
	private_endpoints_allowed(t)
	multistatus := func(body string) string {
		return `<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` + body + `</D:multistatus>`
	}
	calendar := func(href string) string {
		return `<D:response><D:href>` + href + `</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`
	}
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMultiStatus)
		switch r.URL.Path {
		case "/":
			w.Write([]byte(multistatus(`<D:response><D:href>/</D:href><D:propstat><D:prop><D:current-user-principal><D:href>/principals/me/</D:href></D:current-user-principal><C:calendar-home-set><D:href>/home/</D:href></C:calendar-home-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/principals/me/":
			w.Write([]byte(multistatus(`<D:response><D:href>/principals/me/</D:href><D:propstat><D:prop><C:calendar-home-set><D:href>/home/</D:href></C:calendar-home-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/home/":
			w.Write([]byte(multistatus(calendar("https://p01-caldav.icloud.com/1/work/") + calendar("https://p02-caldav.İcloud.com/1/home/"))))
		}
	}))
	defer provider.Close()
	apple.base, _ = url.Parse(provider.URL + "/")
	if list, err := apple.calendars(context.Background()); err != nil || len(list) != 2 {
		t.Fatalf("discovery = %+v, %v", list, err)
	}
	if len(apple.found) != 1 || !strings.HasPrefix(apple.found[0], "https://p02-caldav.xn--") {
		t.Errorf("found = %v, want only p02-caldav.İcloud.com's origin, as dialled", apple.found)
	}
}

// TestDavClientRefusesAnHrefWithNoOriginAtOnce: an href naming no http or
// https origin - empty, relative, another scheme, a host IDNA refuses - can
// never be the account's, so it is refused before any request, without the
// discovery an origin not yet recorded earns.
func TestDavClientRefusesAnHrefWithNoOriginAtOnce(t *testing.T) {
	private_endpoints_allowed(t)
	served := 0
	own := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served++
		http.NotFound(w, r)
	}))
	defer own.Close()
	host := strings.TrimPrefix(own.URL, "http://")
	for _, href := range []string{"", "cal/", "/cal/", "webcal://" + host + "/cal/", "mailto:someone@example.org", "https://gİt_hub.com/cal/"} {
		client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(own.URL+"/"))
		if err != nil {
			t.Fatalf("client: %v", err)
		}
		served = 0
		if _, _, err := client.status(context.Background(), href); err == nil || err.Error() != "transport" {
			t.Errorf("status of %q = %v, want transport", href, err)
		}
		if served != 0 {
			t.Errorf("THE POINT: %q cost %d requests to the account's server before it was refused", href, served)
		}
	}
}

// TestDavClientUpgradesTheServersHttpHrefs: a server behind a TLS proxy may
// write absolute http hrefs for its own host. For an account set up over
// https such an href is requested over https, when that is an origin of the
// account's, so discovery and the calls on its calendars work; an http href
// is never sent the credential over http.
func TestDavClientUpgradesTheServersHttpHrefs(t *testing.T) {
	private_endpoints_allowed(t)
	multistatus := func(body string) string {
		return `<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:CS="http://calendarserver.org/ns/">` + body + `</D:multistatus>`
	}
	plain := ""
	var seen []string
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
		switch r.URL.Path {
		case "/dav/":
			w.Write([]byte(multistatus(`<D:response><D:href>` + plain + `/dav/</D:href><D:propstat><D:prop><D:current-user-principal><D:href>` + plain + `/principals/me/</D:href></D:current-user-principal></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/principals/me/":
			w.Write([]byte(multistatus(`<D:response><D:href>` + plain + `/principals/me/</D:href><D:propstat><D:prop><C:calendar-home-set><D:href>` + plain + `/home/</D:href></C:calendar-home-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/home/":
			w.Write([]byte(multistatus(`<D:response><D:href>` + plain + `/home/work/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>Work</D:displayname></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/home/work/":
			w.Write([]byte(multistatus(`<D:response><D:href>` + plain + `/home/work/</D:href><D:propstat><D:prop><CS:getctag>c1</CS:getctag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		}
	}))
	defer server.Close()
	plain = "http://" + strings.TrimPrefix(server.URL, "https://")
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/dav/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	client.http = server.Client()
	client.http.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
	ctx := context.Background()
	list, err := client.calendars(ctx)
	if err != nil || len(list) != 1 {
		t.Fatalf("THE POINT: discovery through the server's own http hrefs: %+v, %v (served %v)", list, err, seen)
	}
	if ctag, _, err := client.status(ctx, list[0].Href); err != nil || ctag != "c1" {
		t.Errorf("status of the calendar %s = %q, %v", list[0].Href, ctag, err)
	}
	if len(seen) != 4 {
		t.Errorf("served %v, want the three discovery steps and the status", seen)
	}
	for _, request := range seen {
		if !strings.HasSuffix(request, " Basic dTpw") {
			t.Errorf("%s carried no credential", request)
		}
	}

	// The https form of an http href is tried, never the http form: here
	// the account's host speaks only http, so nothing is sent.
	var clear []string
	insecure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clear = append(clear, r.Method+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
	}))
	defer insecure.Close()
	secure, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account("https://"+strings.TrimPrefix(insecure.URL, "http://")+"/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	if _, _, err := secure.status(ctx, insecure.URL+"/cal/"); err == nil || err.Error() != "transport" {
		t.Errorf("status of an http href on an https account's host that speaks only http = %v, want transport", err)
	}
	if len(clear) != 0 {
		t.Errorf("the credential went over http: %v", clear)
	}

	// The https form of http://host and http://host:80 is https://host; an
	// http href on another origin, or on an account set up over http, stays.
	account, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account("https://caldav.example.com/dav/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	unsecured, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account("http://caldav.example.com/dav/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	for _, tt := range []struct {
		client  *dav_client
		address string
		want    string
	}{
		{account, "http://caldav.example.com/cal/", "https://caldav.example.com/cal/"},
		{account, "http://caldav.example.com:80/cal/", "https://caldav.example.com/cal/"},
		{account, "http://other.example.com/cal/", "http://other.example.com/cal/"},
		{unsecured, "http://caldav.example.com/cal/", "http://caldav.example.com/cal/"},
	} {
		u, _ := url.Parse(tt.address)
		if got := tt.client.upgrade(u).String(); got != tt.want {
			t.Errorf("%s upgraded %s to %s, want %s", dav_client_origin(tt.client.base), tt.address, got, tt.want)
		}
	}
}

// TestDavClientDiscoveryFollowsTheServersRedirect: a well-known path on the
// address the user typed commonly redirects to the provider's own host.
// Discovery starts from the account's address, never from an app's href, so
// it follows a redirect to another https origin with the credential and
// learns it, and the calendars' origins with it; never one to http. An href
// an app passes is still held to the origins the account has.
func TestDavClientDiscoveryFollowsTheServersRedirect(t *testing.T) {
	private_endpoints_allowed(t)
	multistatus := func(body string) string {
		return `<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` + body + `</D:multistatus>`
	}
	var seen []string
	calendars := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))
	defer calendars.Close()
	provider := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
		switch r.URL.Path {
		case "/principals/me/":
			w.Write([]byte(multistatus(`<D:response><D:href>/principals/me/</D:href><D:propstat><D:prop><D:current-user-principal><D:href>/principals/me/</D:href></D:current-user-principal><C:calendar-home-set><D:href>/home/</D:href></C:calendar-home-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/home/":
			w.Write([]byte(multistatus(`<D:response><D:href>` + calendars.URL + `/cal/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>Work</D:displayname></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		}
	}))
	defer provider.Close()
	var plain []string
	insecure := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		plain = append(plain, r.Method+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
	}))
	defer insecure.Close()
	var foreign []string
	elsewhere := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		foreign = append(foreign, r.Method+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
	}))
	defer elsewhere.Close()
	direction := provider.URL + "/principals/me/"
	typed := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/.well-known/caldav":
			http.Redirect(w, r, direction, http.StatusMovedPermanently)
		case "/away/":
			http.Redirect(w, r, elsewhere.URL+"/cal/", http.StatusTemporaryRedirect)
		default:
			http.NotFound(w, r)
		}
	}))
	defer typed.Close()
	client := func() *dav_client {
		t.Helper()
		c, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(typed.URL+"/"))
		if err != nil {
			t.Fatalf("client: %v", err)
		}
		// The test servers share one certificate, which this client trusts.
		c.http = typed.Client()
		c.http.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
		return c
	}
	ctx := context.Background()

	c := client()
	list, err := c.calendars(ctx)
	if err != nil || len(list) != 1 || list[0].Href != calendars.URL+"/cal/" {
		t.Fatalf("THE POINT: discovery through the well-known redirect: %+v, %v", list, err)
	}
	if len(seen) == 0 || !strings.HasSuffix(seen[0], " Basic dTpw") {
		t.Errorf("the provider was not sent the credential: %v", seen)
	}
	if !slices.Contains(c.found, provider.URL) || !slices.Contains(c.found, calendars.URL) {
		t.Errorf("found = %v, want the provider's origin and the calendars'", c.found)
	}

	// An app's href is held to the origins the account has: a redirect from
	// the account's own server to another https origin is not followed.
	if _, _, err := c.status(ctx, typed.URL+"/away/"); err == nil || err.Error() != "transport" {
		t.Errorf("an app's href redirected to another origin: %v, want transport", err)
	}
	if len(foreign) != 0 {
		t.Errorf("the credential followed an app's href to another origin: %v", foreign)
	}

	// Nor does discovery follow a redirect to http: from https, nor from an
	// account set up over http to another http origin.
	direction = insecure.URL + "/principals/me/"
	if _, err := client().calendars(ctx); err == nil {
		t.Error("discovery followed a redirect from https to http")
	}
	unsecured := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/.well-known/caldav" {
			http.Redirect(w, r, insecure.URL+"/principals/me/", http.StatusMovedPermanently)
			return
		}
		http.NotFound(w, r)
	}))
	defer unsecured.Close()
	other, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(unsecured.URL+"/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	if _, err := other.calendars(ctx); err == nil {
		t.Error("discovery followed a redirect to another http origin")
	}
	if len(plain) != 0 {
		t.Errorf("the credential followed discovery to http: %v", plain)
	}
}

// TestDavClientReadsCollections pins how a home set listing is read: a
// collection that is not a calendar is skipped, one holding only tasks is
// skipped, Apple's eight-digit colour is cut to the app's six, a privilege set
// without write makes the calendar read-only, and a nameless collection is
// named by its path.
func TestDavClientReadsCollections(t *testing.T) {
	answer := `<?xml version="1.0"?>
<D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:A="http://apple.com/ns/ical/">
 <D:response><D:href>/home/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
 <D:response><D:href>/home/work/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>Work</D:displayname><A:calendar-color>#FF8800FF</A:calendar-color><C:supported-calendar-component-set><C:comp name="VEVENT"/><C:comp name="VTODO"/></C:supported-calendar-component-set><D:current-user-privilege-set><D:privilege><D:read/></D:privilege></D:current-user-privilege-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
 <D:response><D:href>/home/tasks/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>Tasks</D:displayname><C:supported-calendar-component-set><C:comp name="VTODO"/></C:supported-calendar-component-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
 <D:response><D:href>https://other.example.com/home/nameless/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:current-user-privilege-set><D:privilege><D:read/></D:privilege><D:privilege><D:write/></D:privilege></D:current-user-privilege-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>
</D:multistatus>`
	private_endpoints_allowed(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMultiStatus)
		w.Write([]byte(answer))
	}))
	defer server.Close()
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/home/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	from, _ := url.Parse(server.URL + "/home/")
	answered, _, err := client.propfind(context.Background(), server.URL+"/home/", "1", dav_client_calendar_props)
	if err != nil {
		t.Fatalf("propfind: %v", err)
	}
	var calendars []dav_client_calendar
	for i := range answered.Responses {
		if cal := dav_client_calendar_of(from, &answered.Responses[i]); cal != nil {
			calendars = append(calendars, *cal)
		}
	}
	if len(calendars) != 2 {
		t.Fatalf("calendars = %+v, want the two event calendars", calendars)
	}
	work := calendars[0]
	if work.Href != server.URL+"/home/work/" || work.Name != "Work" || work.Colour != "#ff8800" || !work.Readonly {
		t.Errorf("work = %+v", work)
	}
	other := calendars[1]
	if other.Href != "https://other.example.com/home/nameless/" || other.Name != "nameless" || other.Readonly {
		t.Errorf("nameless = %+v", other)
	}
}

// TestDavClientStatuses pins the answer codes an app reads.
func TestDavClientStatuses(t *testing.T) {
	cases := map[int]string{401: "unauthorised", 403: "unauthorised", 404: "missing", 412: "conflict", 413: "large", 507: "large", 500: "status", 502: "status"}
	for status, code := range cases {
		err := dav_client_status(status)
		if err == nil || !strings.HasPrefix(err.Error(), code) {
			t.Errorf("status %d = %v, want %s", status, err, code)
		}
	}
	for _, status := range []int{200, 201, 204, 207} {
		if err := dav_client_status(status); err != nil {
			t.Errorf("status %d = %v, want nil", status, err)
		}
	}
	if out := dav_client_result(dav_client_fail("status", 502)); out["error"] != "status" || out["status"] != 502 {
		t.Errorf("result = %v", out)
	}
	if out := dav_client_result(context.DeadlineExceeded); out["error"] != "transport" {
		t.Errorf("a plain error reads as %v, want transport", out)
	}
}

// TestDavClientTellsUnreadableFromGone: a multiget answers each object it is
// asked for on its own, and an app deletes its copy of one the server no
// longer holds, so an object the server holds but will not hand over must
// never read as gone. One answered 404 or 410, or left out of the answer, is
// gone; one answered 403 or 500 of itself, whose properties are all reported
// missing, whose calendar data is reported 404 beside a found etag, or whose
// calendar data is empty comes back unreadable, with the status the server
// gave where it gave one; one too large comes back large; and the rest come
// back with their text.
func TestDavClientTellsUnreadableFromGone(t *testing.T) {
	private_endpoints_allowed(t)
	object := func(etag string, data string) string {
		return `<D:propstat><D:prop><D:getetag>` + etag + `</D:getetag><C:calendar-data>` + data + `</C:calendar-data></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat>`
	}
	responses := map[string]string{
		"read":      object(`"r"`, "BEGIN:VCALENDAR\r\nEND:VCALENDAR\r\n"),
		"missing":   `<D:status>HTTP/1.1 404 Not Found</D:status>`,
		"gone":      `<D:status>HTTP/1.1 410 Gone</D:status>`,
		"forbidden": `<D:status>HTTP/1.1 403 Forbidden</D:status>`,
		"failed":    `<D:status>HTTP/1.1 500 Internal Server Error</D:status>`,
		"withheld":  `<D:propstat><D:prop><D:getetag/><C:calendar-data/></D:prop><D:status>HTTP/1.1 403 Forbidden</D:status></D:propstat>`,
		"dataless": `<D:propstat><D:prop><D:getetag>"d"</D:getetag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat>` +
			`<D:propstat><D:prop><C:calendar-data/></D:prop><D:status>HTTP/1.1 404 Not Found</D:status></D:propstat>`,
		"empty": object(`"e"`, "  \r\n"),
		"large": object(`"l"`, strings.Repeat("x", dav_client_object_maximum+1)),
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body strings.Builder
		body.WriteString(`<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">`)
		for name, inner := range responses {
			body.WriteString(`<D:response><D:href>/cal/` + name + `.ics</D:href>` + inner + `</D:response>`)
		}
		body.WriteString(`</D:multistatus>`)
		w.WriteHeader(http.StatusMultiStatus)
		w.Write([]byte(body.String()))
	}))
	defer server.Close()
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/cal/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	asked := []string{}
	for _, name := range []string{"read", "missing", "gone", "forbidden", "failed", "withheld", "dataless", "empty", "large", "unlisted"} {
		asked = append(asked, server.URL+"/cal/"+name+".ics")
	}
	objects, err := client.get(context.Background(), server.URL+"/cal/", asked)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	got := map[string]map[string]any{}
	for _, o := range objects {
		got[strings.TrimSuffix(strings.TrimPrefix(o["href"].(string), server.URL+"/cal/"), ".ics")] = o
	}
	for _, name := range []string{"missing", "gone", "unlisted"} {
		if o, ok := got[name]; ok {
			t.Errorf("%s = %v, want it left out as gone", name, o)
		}
	}
	unreadable := map[string]int{"forbidden": 403, "failed": 500, "withheld": 403, "dataless": 404, "empty": 0}
	for name, status := range unreadable {
		o, ok := got[name]
		code, coded := o["status"]
		if !ok || o["error"] != "unreadable" || o["ics"] != nil || (status == 0 && coded) || (status != 0 && code != status) {
			t.Errorf("%s = %v, want unreadable with status %d", name, o, status)
		}
	}
	if o := got["dataless"]; o["etag"] != `"d"` {
		t.Errorf("an object whose data is withheld beside its etag = %v, want the etag", o)
	}
	if o := got["large"]; o["error"] != "large" || o["ics"] != nil {
		t.Errorf("large = %v, want large", o)
	}
	if o := got["read"]; o["error"] != nil || o["etag"] != `"r"` || !strings.HasPrefix(o["ics"].(string), "BEGIN:VCALENDAR") {
		t.Errorf("read = %v, want its text", o)
	}
	if len(got) != 7 {
		t.Errorf("objects = %d, want the seven the server holds", len(got))
	}
}

// TestDavClientAsksForTheHrefAsListed: a multiget names each object by the
// href the server listed, so an escaped slash beside a `|`, which Go would
// re-escape into a separator, still names the one object.
func TestDavClientAsksForTheHrefAsListed(t *testing.T) {
	private_endpoints_allowed(t)
	var asked string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		asked = string(body)
		w.WriteHeader(http.StatusMultiStatus)
		w.Write([]byte(`<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"></D:multistatus>`))
	}))
	defer server.Close()
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/cal/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	if _, err := client.get(context.Background(), server.URL+"/cal/", []string{server.URL + "/cal/plain.ics", server.URL + "/cal/a|b%2Fc.ics"}); err != nil {
		t.Fatalf("get: %v", err)
	}
	if !strings.Contains(asked, "<D:href>/cal/plain.ics</D:href>") {
		t.Fatalf("CONTROL: the multiget = %q, want the plain href", asked)
	}
	if !strings.Contains(asked, "<D:href>/cal/a|b%2Fc.ics</D:href>") {
		t.Errorf("THE POINT: the multiget = %q, want the href as listed", asked)
	}
}

// TestDavClientKeepsAnEscapedSlashInItsSegment: an href holding "%2F" beside
// a "|", which Go re-escapes into a separator, names one object wherever the
// client takes it: in a listing, in a write or delete, and in a redirect.
func TestDavClientKeepsAnEscapedSlashInItsSegment(t *testing.T) {
	private_endpoints_allowed(t)
	var asked []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == "PROPFIND":
			w.WriteHeader(http.StatusMultiStatus)
			w.Write([]byte(`<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` +
				`<D:response><D:href>/cal/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>` +
				`<D:response><D:href>/cal/plain.ics</D:href><D:propstat><D:prop><D:getetag>"p"</D:getetag><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>` +
				`<D:response><D:href>/cal/a|b%2Fc.ics</D:href><D:propstat><D:prop><D:getetag>"s"</D:getetag><D:resourcetype/></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>` +
				`</D:multistatus>`))
		case strings.HasPrefix(r.RequestURI, "/old"):
			w.Header().Set("Location", "/cal/a|b%2Fc.ics")
			w.WriteHeader(http.StatusTemporaryRedirect)
		default:
			asked = append(asked, r.Method+" "+r.RequestURI)
			w.Header().Set("ETag", `"e"`)
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer server.Close()
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/cal/"))
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	ctx := context.Background()

	listed, err := client.list(ctx, server.URL+"/cal/")
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	hrefs := map[string]string{}
	for _, o := range listed {
		hrefs[o.Etag] = o.Href
	}
	if hrefs[`"p"`] != server.URL+"/cal/plain.ics" {
		t.Fatalf("CONTROL: the listing = %v, want the plain href", listed)
	}
	if hrefs[`"s"`] != server.URL+"/cal/a%7Cb%2Fc.ics" {
		t.Errorf("THE POINT: the listing = %v, want the escaped slash kept in its segment", listed)
	}

	for _, href := range []string{server.URL + "/cal/plain.ics", server.URL + "/cal/a|b%2Fc.ics", server.URL + "/old|x%2Fy.ics"} {
		if _, err := client.put(ctx, href, dav_test_event, ""); err != nil {
			t.Fatalf("put %s: %v", href, err)
		}
	}
	if err := client.delete(ctx, server.URL+"/cal/a|b%2Fc.ics", ""); err != nil {
		t.Fatalf("delete: %v", err)
	}
	want := []string{"PUT /cal/plain.ics", "PUT /cal/a%7Cb%2Fc.ics", "PUT /cal/a%7Cb%2Fc.ics", "DELETE /cal/a%7Cb%2Fc.ics"}
	if len(asked) != len(want) || asked[0] != want[0] {
		t.Fatalf("CONTROL: the requests = %v, want %v", asked, want)
	}
	if asked[1] != want[1] {
		t.Errorf("THE POINT: a write asked for %q, want %q", asked[1], want[1])
	}
	if asked[2] != want[2] {
		t.Errorf("THE POINT: a redirected write asked for %q, want %q", asked[2], want[2])
	}
	if asked[3] != want[3] {
		t.Errorf("THE POINT: a delete asked for %q, want %q", asked[3], want[3])
	}
}

// TestDavClientNeedsAGrant: a Google account without the calendar grant has
// nothing to sync with, and answers unauthorised before any request.
func TestDavClientNeedsAGrant(t *testing.T) {
	row := map[string]any{"id": "acc-g", "type": "google", "identifier": "sub-1", "data": json_encode(map[string]any{"refresh": "r", "scopes": []string{"openid"}})}
	if _, err := dav_client_for(&User{UID: "u-g"}, row); err == nil || err.Error() != "unauthorised" {
		t.Errorf("client for an ungranted google account: %v, want unauthorised", err)
	}
	if oauth_account_granted(&User{UID: "u-g"}, row, "calendar") {
		t.Error("granted without the calendar scope")
	}
	row["data"] = json_encode(map[string]any{"refresh": "r", "scopes": []string{"openid", "https://www.googleapis.com/auth/calendar"}})
	if !oauth_account_granted(&User{UID: "u-g"}, row, "calendar") {
		t.Error("not granted with the calendar scope")
	}
}

// TestDavClientDiscoveryFallsThrough: a server whose root answers nothing
// useful (Google's does not name a principal there) is asked at the well-known
// path, and one that answers nothing there either is asked at the principal
// the provider documents, which a Google account derives from its email.
func TestDavClientDiscoveryFallsThrough(t *testing.T) {
	private_endpoints_allowed(t)
	multistatus := func(body string) string {
		return `<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` + body + `</D:multistatus>`
	}
	var served []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		served = append(served, r.URL.Path)
		switch r.URL.Path {
		case "/.well-known/caldav":
			http.Redirect(w, r, "/principals/me/", http.StatusTemporaryRedirect)
		case "/principals/me/":
			w.WriteHeader(http.StatusMultiStatus)
			w.Write([]byte(multistatus(`<D:response><D:href>/principals/me/</D:href><D:propstat><D:prop><D:current-user-principal><D:href>/principals/me/</D:href></D:current-user-principal><C:calendar-home-set><D:href>/home/</D:href></C:calendar-home-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/home/":
			w.WriteHeader(http.StatusMultiStatus)
			w.Write([]byte(multistatus(`<D:response><D:href>/home/work/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>Work</D:displayname></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	// The root answers 404: the well-known path leads to the principal.
	client, err := dav_client_for(&User{UID: "u-sync"}, dav_client_test_account(server.URL+"/caldav/v2/"))
	if err != nil {
		t.Fatal(err)
	}
	calendars, err := client.calendars(context.Background())
	if err != nil || len(calendars) != 1 || calendars[0].Name != "Work" {
		t.Fatalf("discovery through the well-known path: %+v, %v (served %v)", calendars, err, served)
	}

	// Neither the root nor the well-known path answers: the documented
	// principal is used, here the one a Google account derives.
	served = nil
	client.principal = server.URL + "/principals/me/"
	client.base, _ = url.Parse(server.URL + "/nowhere/")
	blind := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) }))
	defer blind.Close()
	client.base, _ = url.Parse(blind.URL + "/")
	calendars, err = client.calendars(context.Background())
	if err != nil || len(calendars) != 1 {
		t.Fatalf("discovery through the documented principal: %+v, %v", calendars, err)
	}

	// A refused credential stops discovery at once rather than being retried
	// at the next address.
	refusing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	defer refusing.Close()
	client.base, _ = url.Parse(refusing.URL + "/")
	if _, err := client.calendars(context.Background()); err == nil || !strings.HasPrefix(err.Error(), "unauthorised") {
		t.Errorf("a refused credential: %v, want unauthorised", err)
	}

	// A Google account derives its documented principal from its email.
	if got := dav_client_google_principal(map[string]any{"label": "someone@example.test"}); got != dav_client_google_root+"someone@example.test/user" {
		t.Errorf("google principal = %q", got)
	}
	if got := dav_client_google_principal(map[string]any{"label": "Someone"}); got != "" {
		t.Errorf("a label that is no address gave %q", got)
	}
}
