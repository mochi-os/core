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

// TestCaldavRefusalNamesItsPrecondition: a server answers 409, or 403, both
// for a write to wait out and for an object it refuses for good, and only the
// body tells them apart, a DAV:error naming the condition (RFC 4791 5.3.2).
// A put or delete refused with a 4xx whose body names one carries it as
// precondition: the first element that is a condition code, past what
// SabreDAV writes of its own before it. A bare answer, one whose body is not
// XML or not a DAV:error, one past the bound, and a 5xx carry none, each
// beside a twin that differs only there and carries one, so its absence is
// not the test's own; a body past the bound is not read whole, and a
// success's body is read as before.
func TestCaldavRefusalNamesItsPrecondition(t *testing.T) {
	private_endpoints_allowed(t)
	oauth_binding_setup(t)
	user := user_by_uid("u-link")
	db := db_user(user, "user")
	condition := func(inner string) string {
		return `<?xml version="1.0" encoding="utf-8"?><D:error xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav">` + inner + `</D:error>`
	}
	uid := condition(`<C:no-uid-conflict><D:href>/cal/other.ics</D:href></C:no-uid-conflict>`)
	sabre := func(inner string) string {
		return `<?xml version="1.0" encoding="utf-8"?><d:error xmlns:d="DAV:" xmlns:s="http://sabredav.org/ns"><s:sabredav-version>4.6.0</s:sabredav-version><s:exception>Sabre\DAV\Exception\Conflict</s:exception><s:message>Refused</s:message>` + inner + `</d:error>`
	}
	padded := func(size int) string {
		return condition(`<C:no-uid-conflict/><D:responsedescription>` + strings.Repeat("x", size) + `</D:responsedescription>`)
	}
	type answer struct {
		status int
		body   string
	}
	answers := map[string]answer{
		"/cal/uid.ics":       {409, uid},
		"/cal/forbidden.ics": {403, condition(`<C:supported-calendar-data/>`)},
		"/cal/sabre.ics":     {409, sabre(`<cal:valid-calendar-object-resource xmlns:cal="urn:ietf:params:xml:ns:caldav"/>`)},
		"/cal/sabrebare.ics": {409, sabre("")},
		"/cal/bare.ics":      {409, ""},
		"/cal/text.ics":      {409, "Conflict: try again later"},
		"/cal/html.ics":      {409, "<html><body><h1>409 Conflict</h1></body></html>"},
		"/cal/empty.ics":     {409, condition("")},
		"/cal/described.ics": {409, condition(`<D:responsedescription>Busy</D:responsedescription>`)},
		"/cal/within.ics":    {409, padded(dav_client_refusal_maximum - 400)},
		"/cal/past.ics":      {409, padded(dav_client_refusal_maximum)},
		"/cal/huge.ics":      {409, padded(dav_client_body_maximum + 1024)},
		"/cal/failed.ics":    {500, uid},
		"/cal/locked.ics":    {423, ""},
		"/cal/taken.ics":     {201, strings.Repeat("y", 2*dav_client_refusal_maximum)},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a, ok := answers[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if a.status == 201 {
			w.Header().Set("ETag", `"taken"`)
		}
		if strings.HasPrefix(a.body, "<?xml") {
			w.Header().Set("Content-Type", "application/xml; charset=utf-8")
		}
		w.WriteHeader(a.status)
		w.Write([]byte(a.body))
	}))
	defer server.Close()
	db.exec("insert into accounts (id, type, label, identifier, data, created) values ('c3', 'caldav', '', ?, ?, 1)", server.URL+"/cal/", json_encode(map[string]any{"url": server.URL + "/cal/", "username": "u", "password": "p"}))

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
	put := func(path string) map[string]any {
		t.Helper()
		return call("mochi.caldav.put", api_caldav_put, sl.String("c3"), sl.String(server.URL+path), sl.String(dav_test_event), sl.String(`"etag-1"`))
	}
	remove := func(path string) map[string]any {
		t.Helper()
		return call("mochi.caldav.delete", api_caldav_delete, sl.String("c3"), sl.String(server.URL+path), sl.String(`"etag-1"`))
	}
	expect := func(what string, out map[string]any, code string, status int, precondition string) {
		t.Helper()
		got, has := out["precondition"]
		if out["error"] != code || out["status"] != int64(status) || (precondition == "" && has) || (precondition != "" && got != precondition) {
			t.Errorf("%s = %v, want {error: %s, status: %d, precondition: %q}", what, out, code, status, precondition)
		}
	}

	// THE POINT: the condition a refusal names reaches the app, for a put and
	// a delete, a 409 and a 403 alike.
	expect("a put refused for a clash of UIDs", put("/cal/uid.ics"), "status", 409, "no-uid-conflict")
	expect("a delete refused so", remove("/cal/uid.ics"), "status", 409, "no-uid-conflict")
	expect("a put refused as forbidden, naming the data it will not store", put("/cal/forbidden.ics"), "unauthorised", 403, "supported-calendar-data")
	expect("SabreDAV's refusal, its own elements before the condition", put("/cal/sabre.ics"), "status", 409, "valid-calendar-object-resource")

	// Nothing named, nothing carried: each beside the twin above that names one.
	expect("SabreDAV's bare conflict, its own elements alone", put("/cal/sabrebare.ics"), "status", 409, "")
	expect("a bare 409", put("/cal/bare.ics"), "status", 409, "")
	expect("a bare 409 to a delete", remove("/cal/bare.ics"), "status", 409, "")
	expect("a 409 whose body is not XML", put("/cal/text.ics"), "status", 409, "")
	expect("a 409 whose body is XML but no DAV:error", put("/cal/html.ics"), "status", 409, "")
	expect("a DAV:error naming nothing", put("/cal/empty.ics"), "status", 409, "")
	expect("a DAV:error holding only a description", put("/cal/described.ics"), "status", 409, "")
	expect("a 423 with no body", put("/cal/locked.ics"), "status", 423, "")
	expect("a 5xx whose body names a condition", put("/cal/failed.ics"), "status", 500, "")

	// The bound: a body within it is read; one past it names nothing, and
	// one past the cap on a whole answer is still the refusal, not large.
	expect("a precondition within the bound, a description after it", put("/cal/within.ics"), "status", 409, "no-uid-conflict")
	expect("the same past the bound", put("/cal/past.ics"), "status", 409, "")
	expect("the same past the cap on a whole answer", put("/cal/huge.ics"), "status", 409, "")
	expect("and to a delete", remove("/cal/huge.ics"), "status", 409, "")

	// A success is read as before, its body past the bound included.
	if out := put("/cal/taken.ics"); out["etag"] != `"taken"` || out["error"] != nil {
		t.Errorf("a put taken with a long body = %v, want its etag", out)
	}
	if out := remove("/cal/missing.ics"); len(out) != 0 {
		t.Errorf("a delete of an object already gone = %v, want {}", out)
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
