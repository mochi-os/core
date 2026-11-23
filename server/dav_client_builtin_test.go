// Mochi server: the CalDAV builtins as an app calls them
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// TestCaldavBuiltinsAnswerDicts: an app gets a dict whatever happens - a
// missing account, one that cannot hold a calendar, and a Google account with
// no grant each name their error rather than raising - and a working account
// lists the server's calendars through the same call.
func TestCaldavBuiltinsAnswerDicts(t *testing.T) {
	private_endpoints_allowed(t)
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	db := db_user(user, "user")
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('c1', 'caldav', '', ?, ?, 1)", server.URL+"/people/caldav/", json_encode(map[string]any{"url": server.URL + "/people/caldav/", "username": "u", "password": "p"}))
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('e1', 'email', '', 'a@b.c', '', 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('g1', 'google', '', 'sub', ?, 1)", json_encode(map[string]any{"refresh": "r", "scopes": []string{"openid"}}))

	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", user)
	call := func(name string, fn func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args ...sl.Value) map[string]any {
		t.Helper()
		out, err := fn(thread, sl.NewBuiltin(name, fn), sl.Tuple(args), nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return sl_decode(out).(map[string]any)
	}
	if out := call("mochi.caldav.calendars", api_caldav_calendars, sl.String("absent")); out["error"] != "missing" {
		t.Errorf("unknown account = %v, want missing", out)
	}
	if out := call("mochi.caldav.calendars", api_caldav_calendars, sl.String("e1")); out["error"] != "unauthorised" {
		t.Errorf("an email account = %v, want unauthorised", out)
	}
	if out := call("mochi.caldav.calendars", api_caldav_calendars, sl.String("g1")); out["error"] != "unauthorised" {
		t.Errorf("an ungranted google account = %v, want unauthorised", out)
	}
	out := call("mochi.caldav.calendars", api_caldav_calendars, sl.String("c1"))
	calendars, _ := out["calendars"].([]any)
	if len(calendars) != 1 {
		t.Fatalf("calendars = %v", out)
	}
	collection := calendars[0].(map[string]any)["href"].(string)
	if out := call("mochi.caldav.list", api_caldav_list, sl.String("c1"), sl.String(collection)); len(out["objects"].([]any)) != 0 {
		t.Errorf("listing = %v, want empty", out)
	}
	put := call("mochi.caldav.put", api_caldav_put, sl.String("c1"), sl.String(collection+"a.ics"), sl.String(dav_test_event))
	if put["etag"] != `"etag-1"` {
		t.Errorf("put = %v", put)
	}
	hrefs := sl.NewList([]sl.Value{sl.String(collection + "a.ics")})
	got := call("mochi.caldav.get", api_caldav_get, sl.String("c1"), sl.String(collection), hrefs)
	objects, _ := got["objects"].([]any)
	if len(objects) != 1 || objects[0].(map[string]any)["etag"] != `"etag-1"` {
		t.Errorf("get = %v", got)
	}
	if out := call("mochi.caldav.delete", api_caldav_delete, sl.String("c1"), sl.String(collection+"a.ics"), sl.String(`"etag-9"`)); out["error"] != "conflict" {
		t.Errorf("delete of a stale version = %v, want conflict", out)
	}
	if out := call("mochi.caldav.delete", api_caldav_delete, sl.String("c1"), sl.String(collection+"a.ics"), sl.String(`"etag-1"`)); out["error"] != nil {
		t.Errorf("delete = %v", out)
	}
	// Without the permission the call fails as a Starlark error, not a dict.
	thread.SetLocal("app", &App{id: "external"})
	if _, err := api_caldav_calendars(thread, sl.NewBuiltin("mochi.caldav.calendars", api_caldav_calendars), sl.Tuple{sl.String("c1")}, nil); err == nil {
		t.Error("an app without accounts/calendar was served")
	}
}

// TestCaldavRecordsTheOriginsDiscoveryFinds: a server may keep an account's
// calendars on another origin than its own. A collection there is sent the
// credential once discovery has found the account's calendars on it, which
// core then records in the account; the app names hrefs, never origins. A
// calendar linked before its origin was recorded heals: the first call for
// it runs discovery of its own accord. An href discovery does not find is
// refused, at the cost of one discovery a client.
func TestCaldavRecordsTheOriginsDiscoveryFinds(t *testing.T) {
	private_endpoints_allowed(t)
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	db := db_user(user, "user")
	multistatus := func(body string) string {
		return `<?xml version="1.0"?><D:multistatus xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav" xmlns:CS="http://calendarserver.org/ns/">` + body + `</D:multistatus>`
	}
	var seen []string
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
		w.Write([]byte(multistatus(`<D:response><D:href>/cal/</D:href><D:propstat><D:prop><CS:getctag>c1</CS:getctag></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
	}))
	defer other.Close()
	var foreign []string
	elsewhere := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		foreign = append(foreign, r.Method+" "+r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusMultiStatus)
	}))
	defer elsewhere.Close()
	discoveries := 0
	own := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusMultiStatus)
		switch r.URL.Path {
		case "/":
			discoveries++
			w.Write([]byte(multistatus(`<D:response><D:href>/</D:href><D:propstat><D:prop><D:current-user-principal><D:href>/principals/me/</D:href></D:current-user-principal></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/principals/me/":
			w.Write([]byte(multistatus(`<D:response><D:href>/principals/me/</D:href><D:propstat><D:prop><C:calendar-home-set><D:href>/home/</D:href></C:calendar-home-set></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		case "/home/":
			w.Write([]byte(multistatus(`<D:response><D:href>` + other.URL + `/cal/</D:href><D:propstat><D:prop><D:resourcetype><D:collection/><C:calendar/></D:resourcetype><D:displayname>Work</D:displayname></D:prop><D:status>HTTP/1.1 200 OK</D:status></D:propstat></D:response>`)))
		}
	}))
	defer own.Close()
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('c2', 'caldav', '', ?, ?, 1)", own.URL+"/", json_encode(map[string]any{"url": own.URL + "/", "username": "u", "password": "p"}))

	thread := &sl.Thread{}
	thread.SetLocal("app", &App{id: "internal", internal: &AppVersion{}})
	thread.SetLocal("user", user)
	call := func(name string, fn func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args ...sl.Value) map[string]any {
		t.Helper()
		out, err := fn(thread, sl.NewBuiltin(name, fn), sl.Tuple(args), nil)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		return sl_decode(out).(map[string]any)
	}
	collection := other.URL + "/cal/"
	recorded := func() []string {
		row, _ := db.row("select data from accounts where id='c2'")
		return object_strings(account_data(row)["origins"])
	}

	// THE POINT: no origin recorded yet, as for a calendar linked before
	// origins were: the call runs discovery, which finds the calendar there
	// and records it, and goes on.
	if out := call("mochi.caldav.status", api_caldav_status, sl.String("c2"), sl.String(collection)); out["ctag"] != "c1" {
		t.Errorf("status on a calendar not yet recorded = %v, want it healed", out)
	}
	if origins := recorded(); len(origins) != 1 || origins[0] != other.URL {
		t.Fatalf("recorded origins = %v, want %s", origins, other.URL)
	}
	if discoveries != 1 || len(seen) != 1 || !strings.HasSuffix(seen[0], "Basic dTpw") {
		t.Errorf("%d discoveries; the calendar's origin saw %v", discoveries, seen)
	}

	// An href discovery does not find is refused, one discovery a client,
	// and never sent the credential.
	if out := call("mochi.caldav.status", api_caldav_status, sl.String("c2"), sl.String(elsewhere.URL+"/steal/")); out["error"] != "transport" {
		t.Errorf("status on a foreign href = %v, want transport", out)
	}
	if discoveries != 2 {
		t.Errorf("%d discoveries, want one for the call", discoveries)
	}
	row, _ := db.row("select id, type, label, identifier, data from accounts where id='c2'")
	client, err := dav_client_for(user, row)
	if err != nil {
		t.Fatalf("client: %v", err)
	}
	for _, href := range []string{elsewhere.URL + "/a/", elsewhere.URL + "/b/"} {
		if _, _, err := client.status(context.Background(), href); err == nil || err.Error() != "transport" {
			t.Errorf("status on %s = %v, want transport", href, err)
		}
	}
	if discoveries != 3 {
		t.Errorf("%d discoveries, want one more for the client's two foreign hrefs", discoveries)
	}
	if len(foreign) != 0 {
		t.Fatalf("THE POINT: the credential reached a foreign href: %v", foreign)
	}

	out := call("mochi.caldav.calendars", api_caldav_calendars, sl.String("c2"))
	if calendars, _ := out["calendars"].([]any); len(calendars) != 1 || calendars[0].(map[string]any)["href"] != collection {
		t.Fatalf("calendars = %v", out)
	}
	if origins := recorded(); len(origins) != 1 || origins[0] != other.URL {
		t.Fatalf("recorded origins after calendars() = %v, want %s", origins, other.URL)
	}
}
