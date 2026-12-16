// Mochi server: CardDAV and CalDAV tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
	"github.com/emersion/go-vcard"
	"github.com/emersion/go-webdav"
	"github.com/emersion/go-webdav/caldav"
	"github.com/emersion/go-webdav/carddav"
	"github.com/gin-gonic/gin"
)

// dav_fake_app answers the dav/* contract in memory the way the people app
// does: collections and objects addressed by slug, property lists for cards,
// iCalendar text for calendar objects, an etag per write, and the error codes
// dav_error maps. It is the contract's executable description.
type dav_fake_app struct {
	collections []map[string]any
	objects     map[string]map[string]map[string]any
	sequence    int
	calls       []string
	arguments   []Map
	// ranged answers a call naming no objects with those whose stored start
	// and finish overlap the start and finish it is given, with or without
	// their content, as an app whose caldav route is paged does. Without it
	// the range is ignored and every object is a candidate.
	ranged bool
}

func new_dav_fake_app(slugs ...string) *dav_fake_app {
	f := &dav_fake_app{objects: map[string]map[string]map[string]any{}}
	for _, slug := range slugs {
		f.collections = append(f.collections, map[string]any{"slug": slug, "name": "Book " + slug, "description": "", "readonly": false})
		f.objects[slug] = map[string]map[string]any{}
	}
	return f
}

func (f *dav_fake_app) call(function string, args Map) (any, error) {
	f.calls = append(f.calls, function)
	f.arguments = append(f.arguments, args)
	slug, _ := args["collection"].(string)
	switch function {
	case "dav/collections":
		out := []any{}
		for _, c := range f.collections {
			if slug == "" || c["slug"] == slug {
				out = append(out, c)
			}
		}
		return out, nil
	case "dav/collections/create":
		for _, c := range f.collections {
			if c["slug"] == slug {
				return map[string]any{"error": "exists"}, nil
			}
		}
		f.collections = append(f.collections, map[string]any{"slug": slug, "name": args["name"], "description": args["description"]})
		f.objects[slug] = map[string]map[string]any{}
		return map[string]any{"slug": slug}, nil
	case "dav/collections/delete":
		if slug == "default" {
			return map[string]any{"error": "forbidden"}, nil
		}
		kept := f.collections[:0]
		found := false
		for _, c := range f.collections {
			if c["slug"] == slug {
				found = true
				continue
			}
			kept = append(kept, c)
		}
		if !found {
			return map[string]any{"error": "not_found"}, nil
		}
		f.collections = kept
		delete(f.objects, slug)
		return map[string]any{}, nil
	case "dav/objects":
		objects, ok := f.objects[slug]
		if !ok {
			return map[string]any{"error": "not_found"}, nil
		}
		wanted := map[string]bool{}
		names, _ := args["names"].([]string)
		for _, n := range names {
			wanted[n] = true
		}
		keys := make([]string, 0, len(objects))
		for k := range objects {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		if offset, ok := args["offset"].(int); ok {
			limit, _ := args["limit"].(int)
			keys = keys[min(offset, len(keys)):]
			keys = keys[:min(limit, len(keys))]
		}
		data, _ := args["data"].(bool)
		start, starts := args["start"].(int64)
		finish, finishes := args["finish"].(int64)
		out := []any{}
		for _, k := range keys {
			if names != nil && !wanted[k] {
				continue
			}
			if f.ranged && names == nil {
				begins, _ := objects[k]["start"].(int64)
				ends, _ := objects[k]["finish"].(int64)
				if (finishes && begins >= finish) || (starts && ends <= start) {
					continue
				}
			}
			row := map[string]any{}
			for field, value := range objects[k] {
				if !data && (field == "card" || field == "ics") {
					continue
				}
				row[field] = value
			}
			out = append(out, row)
		}
		return out, nil
	case "dav/put":
		objects, ok := f.objects[slug]
		if !ok {
			return map[string]any{"error": "not_found"}, nil
		}
		name, _ := args["name"].(string)
		match, _ := args["match"].(string)
		absent, _ := args["absent"].(bool)
		existing := objects[name]
		if absent && existing != nil {
			return map[string]any{"error": "conflict"}, nil
		}
		if match == "*" && existing == nil {
			return map[string]any{"error": "conflict"}, nil
		}
		if match != "" && match != "*" && (existing == nil || existing["etag"] != match) {
			return map[string]any{"error": "conflict"}, nil
		}
		f.sequence++
		etag := fmt.Sprintf("etag-%d", f.sequence)
		row := map[string]any{"name": name, "etag": etag, "updated": int64(1700000000 + f.sequence)}
		if card, ok := args["card"]; ok {
			row["card"] = card
		}
		if ics, ok := args["ics"]; ok {
			row["ics"] = ics
			row["summary"] = args["summary"]
			row["start"] = args["start"]
			row["recurring"] = args["recurring"]
		}
		objects[name] = row
		return map[string]any{"name": name, "etag": etag, "updated": row["updated"]}, nil
	case "dav/delete":
		objects, ok := f.objects[slug]
		name, _ := args["name"].(string)
		if !ok || objects[name] == nil {
			return map[string]any{"error": "not_found"}, nil
		}
		match, _ := args["match"].(string)
		absent, _ := args["absent"].(bool)
		if absent || (match != "" && match != "*" && objects[name]["etag"] != match) {
			return map[string]any{"error": "conflict"}, nil
		}
		delete(objects, name)
		return map[string]any{}, nil
	}
	return nil, fmt.Errorf("unknown function %q", function)
}

// dav_test_server mounts the engine for one feature the way web_action does,
// with the fake app behind it and no authentication in the way.
func dav_test_server(t *testing.T, feature string, fake *dav_fake_app) *httptest.Server {
	t.Helper()
	prefix := "/people/" + feature
	// One backend per request, as dav_http_handler builds it: it carries the
	// request's preconditions, its call budget and its object cache.
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := &dav_backend{feature: feature, prefix: prefix, principal: "fp1", call: fake.call,
			match: webdav.ConditionalMatch(r.Header.Get("If-Match")),
			none:  webdav.ConditionalMatch(r.Header.Get("If-None-Match"))}
		dav_body_settle(r)
		if status := b.survey(r); status != 0 {
			http.Error(w, http.StatusText(status), status)
			return
		}
		dav_mkcalendar(feature, r)
		if feature == "carddav" {
			(&carddav.Handler{Backend: b, Prefix: prefix}).ServeHTTP(w, r)
		} else {
			(&caldav.Handler{Backend: b, Prefix: prefix}).ServeHTTP(w, r)
		}
	})
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	return server
}

func dav_raw(t *testing.T, server *httptest.Server, method string, target string, body string, headers map[string]string) *http.Response {
	t.Helper()
	request, err := http.NewRequest(method, server.URL+target, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		request.Header.Set(k, v)
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { response.Body.Close() })
	return response
}

func dav_test_card(name string, email string) vcard.Card {
	card := vcard.Card{}
	card.SetValue(vcard.FieldVersion, "3.0")
	card.SetValue(vcard.FieldFormattedName, name)
	card.Add(vcard.FieldEmail, &vcard.Field{Value: email, Params: vcard.Params{vcard.ParamType: {"home"}}})
	return card
}

func TestDavCardDavDiscoveryAndObjects(t *testing.T) {
	fake := new_dav_fake_app("default")
	server := dav_test_server(t, "carddav", fake)
	ctx := context.Background()

	client, err := carddav.NewClient(nil, server.URL+"/people/carddav/")
	if err != nil {
		t.Fatal(err)
	}
	principal, err := client.FindCurrentUserPrincipal(ctx)
	if err != nil {
		t.Fatalf("principal: %v", err)
	}
	if principal != "/people/carddav/fp1/" {
		t.Fatalf("principal = %q", principal)
	}
	home, err := client.FindAddressBookHomeSet(ctx, principal)
	if err != nil {
		t.Fatalf("home set: %v", err)
	}
	if home != "/people/carddav/fp1/books/" {
		t.Fatalf("home set = %q", home)
	}
	books, err := client.FindAddressBooks(ctx, home)
	if err != nil {
		t.Fatalf("books: %v", err)
	}
	if len(books) != 1 || books[0].Path != "/people/carddav/fp1/books/default/" || books[0].Name != "Book default" {
		t.Fatalf("books = %+v", books)
	}

	// Create at a client-chosen name, then read it back by that name.
	object := home + "default/ADA-1.vcf"
	put, err := client.PutAddressObject(ctx, object, dav_test_card("Ada Lovelace", "ada@example.org"))
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if put.ETag != "etag-1" {
		t.Fatalf("put etag = %q", put.ETag)
	}
	got, err := client.GetAddressObject(ctx, object)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.ETag != "etag-1" || got.Card.Value(vcard.FieldFormattedName) != "Ada Lovelace" {
		t.Fatalf("get = %+v", got)
	}
	if got.Card.Get(vcard.FieldEmail).Params.Get(vcard.ParamType) != "home" {
		t.Fatalf("email parameter lost: %+v", got.Card.Get(vcard.FieldEmail))
	}
	if got.Card.Get(vcard.FieldName) == nil {
		t.Fatal("a 3.0 card served without N")
	}
	stored := fake.objects["default"]["ADA-1"]["card"].([]any)
	names := []string{}
	for _, p := range stored {
		names = append(names, p.(map[string]any)["name"].(string))
	}
	if strings.Join(names, ",") != "EMAIL,FN,VERSION" {
		t.Fatalf("stored property list = %v", names)
	}

	// The second card lets the query and the multiget pick one of two.
	if _, err := client.PutAddressObject(ctx, home+"default/grace.vcf", dav_test_card("Grace Hopper", "grace@example.org")); err != nil {
		t.Fatalf("put 2: %v", err)
	}
	query := &carddav.AddressBookQuery{
		DataRequest: carddav.AddressDataRequest{AllProp: true},
		PropFilters: []carddav.PropFilter{{Name: vcard.FieldFormattedName, TextMatches: []carddav.TextMatch{{Text: "grace"}}}},
	}
	hits, err := client.QueryAddressBook(ctx, home+"default/", query)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(hits) != 1 || hits[0].Path != home+"default/grace.vcf" {
		t.Fatalf("query hits = %+v", hits)
	}
	multi, err := client.MultiGetAddressBook(ctx, home+"default/", &carddav.AddressBookMultiGet{Paths: []string{object}, DataRequest: carddav.AddressDataRequest{AllProp: true}})
	if err != nil {
		t.Fatalf("multiget: %v", err)
	}
	if len(multi) != 1 || multi[0].Card.Value(vcard.FieldFormattedName) != "Ada Lovelace" {
		t.Fatalf("multiget = %+v", multi)
	}

	// Depth 1 on the collection lists both objects with their etags.
	response := dav_raw(t, server, "PROPFIND", home+"default/", `<?xml version="1.0"?><D:propfind xmlns:D="DAV:"><D:prop><D:getetag/></D:prop></D:propfind>`, map[string]string{"Depth": "1", "Content-Type": "application/xml"})
	body, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusMultiStatus || strings.Count(string(body), "<href>") != 3 || !strings.Contains(string(body), "etag-2") {
		t.Fatalf("propfind depth 1: %d %s", response.StatusCode, body)
	}

	if err := client.RemoveAll(ctx, object); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := client.GetAddressObject(ctx, object); err == nil {
		t.Fatal("deleted object still served")
	}
	if fake.objects["default"]["ADA-1"] != nil {
		t.Fatal("delete did not reach the app")
	}
}

func TestDavPreconditionsReachTheApp(t *testing.T) {
	fake := new_dav_fake_app("default")
	server := dav_test_server(t, "carddav", fake)
	object := "/people/carddav/fp1/books/default/x.vcf"
	var card bytes.Buffer
	vcard.NewEncoder(&card).Encode(dav_test_card("X", "x@example.org"))
	headers := func(extra map[string]string) map[string]string {
		h := map[string]string{"Content-Type": "text/vcard; charset=utf-8"}
		for k, v := range extra {
			h[k] = v
		}
		return h
	}

	// If-Match on an object that does not exist yet: 412.
	if r := dav_raw(t, server, "PUT", object, card.String(), headers(map[string]string{"If-Match": `"etag-0"`})); r.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("If-Match on a missing object: %d", r.StatusCode)
	}
	// If-None-Match: * creates.
	if r := dav_raw(t, server, "PUT", object, card.String(), headers(map[string]string{"If-None-Match": "*"})); r.StatusCode != http.StatusCreated || r.Header.Get("ETag") != `"etag-1"` {
		t.Fatalf("create: %d etag=%q", r.StatusCode, r.Header.Get("ETag"))
	}
	// ...and refuses to overwrite.
	if r := dav_raw(t, server, "PUT", object, card.String(), headers(map[string]string{"If-None-Match": "*"})); r.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("If-None-Match on an existing object: %d", r.StatusCode)
	}
	// A stale If-Match is refused; the current one is honoured.
	if r := dav_raw(t, server, "PUT", object, card.String(), headers(map[string]string{"If-Match": `"etag-0"`})); r.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("stale If-Match: %d", r.StatusCode)
	}
	if r := dav_raw(t, server, "PUT", object, card.String(), headers(map[string]string{"If-Match": `"etag-1"`})); r.StatusCode != http.StatusCreated || r.Header.Get("ETag") != `"etag-2"` {
		t.Fatalf("current If-Match: %d etag=%q", r.StatusCode, r.Header.Get("ETag"))
	}
	// A card at a name without the suffix cannot be created: the href a client
	// would see back differs from the one it used.
	if r := dav_raw(t, server, "PUT", "/people/carddav/fp1/books/default/plain", card.String(), headers(nil)); r.StatusCode != http.StatusNotFound {
		t.Fatalf("suffix-less name: %d", r.StatusCode)
	}
	// Another principal's path is not served.
	if r := dav_raw(t, server, "PUT", "/people/carddav/fp2/books/default/y.vcf", card.String(), headers(nil)); r.StatusCode != http.StatusNotFound {
		t.Fatalf("other principal: %d", r.StatusCode)
	}
}

func TestDavCollectionsCreateAndDelete(t *testing.T) {
	fake := new_dav_fake_app("default")
	server := dav_test_server(t, "carddav", fake)
	mkcol := `<?xml version="1.0" encoding="utf-8" ?><D:mkcol xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:set><D:prop><D:resourcetype><D:collection/><C:addressbook/></D:resourcetype><D:displayname>Work</D:displayname></D:prop></D:set></D:mkcol>`
	if r := dav_raw(t, server, "MKCOL", "/people/carddav/fp1/books/work/", mkcol, map[string]string{"Content-Type": "application/xml"}); r.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(r.Body)
		t.Fatalf("mkcol: %d %s", r.StatusCode, body)
	}
	if len(fake.collections) != 2 || fake.collections[1]["slug"] != "work" || fake.collections[1]["name"] != "Work" {
		t.Fatalf("collections after mkcol = %+v", fake.collections)
	}
	// Creating it again is refused with the status MKCOL defines.
	if r := dav_raw(t, server, "MKCOL", "/people/carddav/fp1/books/work/", mkcol, map[string]string{"Content-Type": "application/xml"}); r.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("mkcol twice: %d", r.StatusCode)
	}
	// A collection anywhere but under the home set is refused.
	if r := dav_raw(t, server, "MKCOL", "/people/carddav/fp1/work/", "", nil); r.StatusCode != http.StatusForbidden {
		t.Fatalf("mkcol outside the home set: %d", r.StatusCode)
	}
	if r := dav_raw(t, server, "DELETE", "/people/carddav/fp1/books/work/", "", nil); r.StatusCode != http.StatusNoContent {
		t.Fatalf("delete collection: %d", r.StatusCode)
	}
	if len(fake.collections) != 1 {
		t.Fatalf("collections after delete = %+v", fake.collections)
	}
	// The app's refusal reaches the client as 403.
	if r := dav_raw(t, server, "DELETE", "/people/carddav/fp1/books/default/", "", nil); r.StatusCode != http.StatusForbidden {
		t.Fatalf("delete the default book: %d", r.StatusCode)
	}
	// OPTIONS on the route reports the protocol.
	r := dav_raw(t, server, "OPTIONS", "/people/carddav/fp1/books/default/", "", nil)
	if !strings.Contains(r.Header.Get("DAV"), "addressbook") {
		t.Fatalf("OPTIONS DAV header = %q", r.Header.Get("DAV"))
	}
}

// A calendar is made with MKCALENDAR, which the engine serves as the
// library's MKCOL, and removed with DELETE on the collection, which the
// library routes through the object delete.
func TestDavCalDavCollectionsCreateAndDelete(t *testing.T) {
	fake := new_dav_fake_app("default")
	server := dav_test_server(t, "caldav", fake)
	mkcalendar := `<?xml version="1.0" encoding="utf-8" ?><C:mkcalendar xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:set><D:prop><D:displayname>Work &amp; play</D:displayname><C:calendar-description>Team</C:calendar-description></D:prop></D:set></C:mkcalendar>`
	if r := dav_raw(t, server, "MKCALENDAR", "/people/caldav/fp1/calendars/work/", mkcalendar, map[string]string{"Content-Type": "application/xml"}); r.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(r.Body)
		t.Fatalf("mkcalendar: %d %s", r.StatusCode, body)
	}
	if len(fake.collections) != 2 || fake.collections[1]["slug"] != "work" || fake.collections[1]["name"] != "Work & play" {
		t.Fatalf("collections after mkcalendar = %+v", fake.collections)
	}
	if r := dav_raw(t, server, "MKCALENDAR", "/people/caldav/fp1/calendars/work/", mkcalendar, map[string]string{"Content-Type": "application/xml"}); r.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("mkcalendar twice: %d", r.StatusCode)
	}
	// Without a body the calendar takes the client's path segment as its name.
	if r := dav_raw(t, server, "MKCALENDAR", "/people/caldav/fp1/calendars/plain/", "", nil); r.StatusCode != http.StatusCreated {
		t.Fatalf("mkcalendar without a body: %d", r.StatusCode)
	}
	if len(fake.collections) != 3 || fake.collections[2]["slug"] != "plain" || fake.collections[2]["name"] != "" {
		t.Fatalf("collections after a bare mkcalendar = %+v", fake.collections)
	}
	if r := dav_raw(t, server, "MKCALENDAR", "/people/caldav/fp1/work/", "", nil); r.StatusCode != http.StatusForbidden {
		t.Fatalf("mkcalendar outside the home set: %d", r.StatusCode)
	}
	if r := dav_raw(t, server, "DELETE", "/people/caldav/fp1/calendars/work/", "", nil); r.StatusCode != http.StatusNoContent {
		t.Fatalf("delete calendar: %d", r.StatusCode)
	}
	if len(fake.collections) != 2 || fake.collections[1]["slug"] != "plain" {
		t.Fatalf("collections after delete = %+v", fake.collections)
	}
	if r := dav_raw(t, server, "DELETE", "/people/caldav/fp1/calendars/default/", "", nil); r.StatusCode != http.StatusForbidden {
		t.Fatalf("delete the fixed calendar: %d", r.StatusCode)
	}
	if r := dav_raw(t, server, "DELETE", "/people/caldav/fp1/calendars/missing/", "", nil); r.StatusCode != http.StatusNotFound {
		t.Fatalf("delete a missing calendar: %d", r.StatusCode)
	}
	// The address book route knows no MKCALENDAR.
	books := dav_test_server(t, "carddav", new_dav_fake_app("default"))
	if r := dav_raw(t, books, "MKCALENDAR", "/people/carddav/fp1/books/work/", "", nil); r.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("mkcalendar on carddav: %d", r.StatusCode)
	}
}

const dav_test_event = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:ev1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260908T090000Z\r\nDTEND:20260908T100000Z\r\nSUMMARY:Standup\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"

func TestDavCalDavObjectsAndQuery(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	ctx := context.Background()
	client, err := caldav.NewClient(nil, server.URL+"/people/caldav/")
	if err != nil {
		t.Fatal(err)
	}
	principal, err := client.FindCurrentUserPrincipal(ctx)
	if err != nil {
		t.Fatalf("principal: %v", err)
	}
	home, err := client.FindCalendarHomeSet(ctx, principal)
	if err != nil {
		t.Fatalf("home: %v", err)
	}
	if home != "/people/caldav/fp1/calendars/" {
		t.Fatalf("home = %q", home)
	}
	calendars, err := client.FindCalendars(ctx, home)
	if err != nil {
		t.Fatalf("calendars: %v", err)
	}
	if len(calendars) != 1 || calendars[0].Path != home+"main/" {
		t.Fatalf("calendars = %+v", calendars)
	}

	cal, err := ical.NewDecoder(strings.NewReader(dav_test_event)).Decode()
	if err != nil {
		t.Fatal(err)
	}
	object := home + "main/ev1.ics"
	if _, err := client.PutCalendarObject(ctx, object, cal); err != nil {
		t.Fatalf("put: %v", err)
	}
	stored := fake.objects["main"]["ev1"]
	if stored["summary"] != "Standup" || stored["start"] != int64(1788858000) || stored["recurring"] != true {
		t.Fatalf("shadow columns = %+v", stored)
	}
	got, err := client.GetCalendarObject(ctx, object)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(got.Data.Events()) != 1 || got.ETag != "etag-1" {
		t.Fatalf("get = %+v", got)
	}

	// A time-range query in the third week finds the recurrence's instance
	// and passes the range to the app.
	query := &caldav.CalendarQuery{
		CompRequest: caldav.CalendarCompRequest{Name: ical.CompCalendar, AllProps: true, AllComps: true},
		CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
			Name:  ical.CompEvent,
			Start: time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC),
			End:   time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC),
		}}},
	}
	hits, err := client.QueryCalendar(ctx, home+"main/", query)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(hits) != 1 {
		t.Fatalf("query hits = %d", len(hits))
	}
	query.CompFilter.Comps[0].Start = time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	query.CompFilter.Comps[0].End = time.Date(2026, 11, 8, 0, 0, 0, 0, time.UTC)
	if hits, err = client.QueryCalendar(ctx, home+"main/", query); err != nil || len(hits) != 0 {
		t.Fatalf("query past the last occurrence: %d %v", len(hits), err)
	}
}

func TestDavParseAndPrefix(t *testing.T) {
	b := &dav_backend{feature: "carddav", prefix: "/people/carddav", principal: "fp1"}
	cases := []struct {
		path       string
		kind       int
		collection string
		object     string
		ok         bool
	}{
		{"/people/carddav/", dav_kind_root, "", "", true},
		{"/people/carddav", dav_kind_root, "", "", true},
		{"/people/carddav/fp1/", dav_kind_principal, "", "", true},
		{"/people/carddav/fp1/books/", dav_kind_home, "", "", true},
		{"/people/carddav/fp1/books/abc/", dav_kind_collection, "abc", "", true},
		{"/people/carddav/fp1/books/abc/x-1.vcf", dav_kind_object, "abc", "x-1", true},
		{"/people/carddav/fp2/books/abc/", 0, "", "", false},
		{"/people/carddav/fp1/calendars/abc/", 0, "", "", false},
		{"/people/carddav/fp1/books/abc/x.ics", 0, "", "", false},
		{"/people/carddav/fp1/books/a b/", 0, "", "", false},
		{"/people/carddav/fp1/books/abc/x.vcf/more", 0, "", "", false},
		{"/other/carddav/fp1/", 0, "", "", false},
	}
	for _, c := range cases {
		kind, collection, object, err := b.parse(c.path)
		if (err == nil) != c.ok || kind != c.kind || collection != c.collection || object != c.object {
			t.Errorf("parse(%q) = %d %q %q %v", c.path, kind, collection, object, err)
		}
	}
	if b.object_path("abc", "x") != "/people/carddav/fp1/books/abc/x.vcf" {
		t.Errorf("object_path = %q", b.object_path("abc", "x"))
	}

	prefixes := []struct{ request, name, want string }{
		{"/people/carddav/fp1/books/", "carddav/*path", "/people/carddav"},
		{"/people/carddav", "carddav/*path", "/people/carddav"},
		{"/carddav/fp1/", "carddav/*path", "/carddav"},
		{"/calendars/caldav/x/", "caldav/*path", "/calendars/caldav"},
		{"/people/x/", ":person/carddav/*path", ""},
		{"/people/other/", "carddav/*path", ""},
	}
	for _, c := range prefixes {
		if got := dav_prefix(c.request, c.name); got != c.want {
			t.Errorf("dav_prefix(%q, %q) = %q, want %q", c.request, c.name, got, c.want)
		}
	}
	if dav_route_literal("carddav/*path") != "carddav" || dav_route_literal(":person/carddav/*path") != "" || dav_route_literal("carddav") != "" {
		t.Error("dav_route_literal")
	}
}

func TestDavCardConversionRoundTrips(t *testing.T) {
	text := "BEGIN:VCARD\r\nVERSION:4.0\r\nFN:Ada Lovelace\r\nN:Lovelace;Ada;;;\r\nitem1.URL:https://example.org\r\nitem1.X-ABLabel:Home Page\r\nTEL;TYPE=cell,voice;PREF=1:+44 20 7946 0000\r\nEND:VCARD\r\n"
	card, err := vcard.NewDecoder(strings.NewReader(text)).Decode()
	if err != nil {
		t.Fatal(err)
	}
	list := dav_properties_from_card(card)
	var url map[string]any
	for _, p := range list {
		if m := p.(map[string]any); m["name"] == "URL" {
			url = m
		}
	}
	if url == nil || url["group"] != "item1" {
		t.Fatalf("group lost: %+v", url)
	}
	back, err := dav_card_from_properties(list)
	if err != nil {
		t.Fatal(err)
	}
	if back.Value(vcard.FieldVersion) != "4.0" || back.Get("URL").Group != "item1" {
		t.Fatalf("round trip: %+v", back)
	}
	types := back.Get(vcard.FieldTelephone).Params[vcard.ParamType]
	if len(types) != 2 || types[0] != "cell" || types[1] != "voice" {
		t.Fatalf("parameters: %v", types)
	}
	var buf bytes.Buffer
	if err := vcard.NewEncoder(&buf).Encode(back); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(buf.String(), "item1.X-ABLABEL:Home Page\r\n") {
		t.Fatalf("encoded: %s", buf.String())
	}

	// A list with no VERSION and no N, as a friend's migrated card, serves as
	// a valid 3.0 card.
	minimal, err := dav_card_from_properties([]any{map[string]any{"name": "FN", "params": map[string]any{}, "value": "Bob"}})
	if err != nil {
		t.Fatal(err)
	}
	if minimal.Value(vcard.FieldVersion) != "3.0" || minimal.Value(vcard.FieldName) != ";;;;" {
		t.Fatalf("minimal card: %+v", minimal)
	}
	out, err := dav_card_text([]any{map[string]any{"name": "FN", "params": map[string]any{}, "value": "Bob"}})
	if err != nil || !strings.HasPrefix(out, "BEGIN:VCARD\r\nVERSION:3.0\r\n") {
		t.Fatalf("dav_card_text: %q %v", out, err)
	}
}

// === Authentication ===

func basic_auth_encode(username string, password string) string {
	return base64.StdEncoding.EncodeToString([]byte(username + ":" + password))
}

func dav_auth_env(t *testing.T) (*App, *AppAction) {
	t.Helper()
	test_data_directory(t)
	setup_users_test_schema()
	db_open("db/sessions.db").exec("create table accesses (hash text primary key not null, user text not null, used integer not null default 0)")
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, methods, status) values ('u-dav', 'dav@example.com', 'email', 'active')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values ('e-dav', '', 'fp-dav', 'u-dav', 'person', 'Dav')")
	a := &App{id: "people"}
	a.internal = &AppVersion{app: a}
	return a, &AppAction{Feature: "carddav", Public: true, name: "carddav/*path"}
}

// dav_test_register_app puts an app with the given actions in the registry
// for the test's lifetime, as the DAV engine looks another app up by id.
func dav_test_register_app(t *testing.T, id string, actions map[string]AppAction) {
	t.Helper()
	apps_lock.Lock()
	apps[id] = &App{id: id, internal: &AppVersion{Actions: actions}}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, id)
		apps_lock.Unlock()
	})
}

func dav_test_context(method string, target string, headers map[string]string) (*gin.Context, *httptest.ResponseRecorder) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(method, target, nil)
	for k, v := range headers {
		c.Request.Header.Set(k, v)
	}
	return c, recorder
}

func TestDavAuthenticate(t *testing.T) {
	a, aa := dav_auth_env(t)
	dav := token_create("u-dav", "people", "iPad", []string{"dav"}, 0, "carddav/*path", "")
	unbound := token_create("u-dav", "people", "api", nil, 0, "", "")
	git := token_create("u-dav", "people", "git", []string{"git"}, 0, "", "")
	other := token_create("u-dav", "feeds", "dav", []string{"dav"}, 0, "", "")
	elsewhere := token_create("u-dav", "people", "bound", []string{"dav"}, 0, ":repository/git/*path", "")
	// The calendars app serves CalDAV: its device credentials open this
	// route too, so a phone holds one password for contacts and calendars.
	dav_test_register_app(t, "calendars", map[string]AppAction{
		"caldav/*path":     {Feature: "caldav", Public: true, name: "caldav/*path"},
		"-/calendars/list": {name: "-/calendars/list"},
	})
	shared := token_create("u-dav", "calendars", "phone", []string{"dav"}, 0, "caldav/*path", "")
	json_bound := token_create("u-dav", "calendars", "api", []string{"dav"}, 0, "-/calendars/list", "")
	every_scope := token_create("u-dav", "calendars", "all", nil, 0, "caldav/*path", "")
	basic := func(secret string) map[string]string {
		return map[string]string{"Authorization": "Basic " + basic_auth_encode("dav@example.com", secret)}
	}

	cases := []struct {
		name    string
		headers map[string]string
		query   string
		want    bool
	}{
		{"no credential", nil, "", false},
		{"dav token over Basic", basic(dav), "", true},
		{"unbound token with every scope", basic(unbound), "", true},
		{"git-scoped token", basic(git), "", false},
		{"another app's token", basic(other), "", false},
		{"token bound to another route", basic(elsewhere), "", false},
		{"another app's device credential", basic(shared), "", true},
		{"another app's dav token bound to a plain action", basic(json_bound), "", false},
		{"another app's token with every scope", basic(every_scope), "", false},
		{"garbage password", basic("mochi-nope"), "", false},
		{"dav token as Bearer", map[string]string{"Authorization": "Bearer " + dav}, "", true},
		// A credential in the URL is logged and copied, and no client needs one.
		{"dav token in the query", nil, "?token=" + dav, false},
		{"a valid Basic credential beside a query token", basic(dav), "?token=" + dav, false},
		{"a JWT", map[string]string{"Authorization": "Bearer eyJhbGciOiJIUzI1NiJ9.e30.x"}, "", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			ctx, _ := dav_test_context("PROPFIND", "/people/carddav/"+c.query, c.headers)
			user := dav_authenticate(ctx, a, aa)
			if (user != nil) != c.want {
				t.Fatalf("authenticated = %v, want %v", user != nil, c.want)
			}
			if user != nil && user.UID != "u-dav" {
				t.Fatalf("user = %q", user.UID)
			}
		})
	}
}

func TestDavHandlerChallengesAndServes(t *testing.T) {
	a, aa := dav_auth_env(t)
	ctx, recorder := dav_test_context("PROPFIND", "/people/carddav/", nil)
	if !dav_http_handler(ctx, a, aa) {
		t.Fatal("handler did not claim the request")
	}
	if recorder.Code != http.StatusUnauthorized || !strings.HasPrefix(recorder.Header().Get("WWW-Authenticate"), "Basic ") {
		t.Fatalf("unauthenticated: %d %q", recorder.Code, recorder.Header().Get("WWW-Authenticate"))
	}

	token := token_create("u-dav", "people", "iPad", []string{"dav"}, 0, "carddav/*path", "")
	ctx, recorder = dav_test_context("PROPFIND", "/people/carddav/", map[string]string{
		"Authorization": "Basic " + basic_auth_encode("x", token),
		"Depth":         "0",
	})
	dav_http_handler(ctx, a, aa)
	if recorder.Code != http.StatusMultiStatus || !strings.Contains(recorder.Body.String(), "/people/carddav/fp-dav/") {
		t.Fatalf("root propfind: %d %s", recorder.Code, recorder.Body.String())
	}
}

// TestDavDiscoveryUnderRoute: discovery sends a client to the app's own tree;
// on a domain whose routes take that tree's path, as a site at the domain's
// root does, it sends it to the same tree under the discovery path, which the
// engine answers before any route, so no other domain is named. The app's
// route here has two segments before its wildcard, which the tree's prefix
// does not depend on.
func TestDavDiscoveryUnderRoute(t *testing.T) {
	dav_auth_env(t)
	av, _ := dav_table_app(t)
	actions := map[string]AppAction{"dav/carddav/*path": {Feature: "carddav", Public: true}}
	apps_lock.Lock()
	av.Actions = actions
	av.table.Store(av.actions_index(actions))
	apps_lock.Unlock()
	engines_test_reset(t)
	engine_register(dav_engine())
	domains := db_open("db/domains.db")
	domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null)")
	domains.exec("create table if not exists routes (domain text not null, path text not null default '', method text not null default 'app', target text not null, context text not null default '', owner text not null default '', priority integer not null default 0, enabled integer not null default 1, created integer not null, updated integer not null, primary key (domain, path))")
	domains.exec("insert into domains (domain, verified, created, updated) values ('site.example', 1, 1, 1)")
	domains.exec("insert into routes (domain, path, method, target, created, updated) values ('site.example', '/', 'app', 'website', 1, 1)")
	token := token_create("u-dav", "people", "iPad", []string{"dav"}, 0, "dav/carddav/*path", "")
	request := func(method string, target string, headers map[string]string) *httptest.ResponseRecorder {
		t.Helper()
		ctx, recorder := dav_test_context(method, target, headers)
		if e := engine_for(ctx.Request.URL.Path); e == nil || e.name != "dav" {
			t.Fatalf("THE POINT: %s is not the DAV engine's", ctx.Request.URL.Path)
		}
		web_well_known_dav(ctx)
		// A status set and not yet sent is sent as gin sends it after the
		// handler.
		ctx.Writer.WriteHeaderNow()
		return recorder
	}
	if w := request("PROPFIND", "http://example.com/.well-known/carddav", nil); w.Code != http.StatusPermanentRedirect || w.Header().Get("Location") != "/people/dav/carddav/" {
		t.Fatalf("CONTROL: discovery on a domain with no routes: %d %q", w.Code, w.Header().Get("Location"))
	}
	if w := request("PROPFIND", "http://site.example/.well-known/carddav", nil); w.Code != http.StatusPermanentRedirect || w.Header().Get("Location") != "/.well-known/carddav/" {
		t.Errorf("THE POINT: discovery on a domain whose route takes the app's path: %d %q", w.Code, w.Header().Get("Location"))
	}
	w := request("PROPFIND", "http://site.example/.well-known/carddav/", map[string]string{"Authorization": "Basic " + basic_auth_encode("x", token), "Depth": "0"})
	if w.Code != http.StatusMultiStatus || !strings.Contains(w.Body.String(), "/.well-known/carddav/fp-dav/") {
		t.Errorf("THE POINT: the tree under the discovery path: %d %s", w.Code, w.Body.String())
	}
	if w := request("PROPFIND", "http://site.example/.well-known/carddav/fp-dav/", nil); w.Code != http.StatusUnauthorized {
		t.Errorf("THE POINT: the tree under the discovery path without a credential: %d", w.Code)
	}
}

// === Middleware ===

func TestWebOptionsProbeReachesTheRoute(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(web_security_headers)
	r.Any("/x", func(c *gin.Context) { c.String(http.StatusOK, "reached") })

	preflight := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodOptions, "/x", nil)
	request.Header.Set("Origin", "null")
	request.Header.Set("Access-Control-Request-Method", "POST")
	r.ServeHTTP(preflight, request)
	if preflight.Code != http.StatusNoContent || preflight.Header().Get("Access-Control-Allow-Methods") == "" {
		t.Fatalf("preflight: %d", preflight.Code)
	}

	probe := httptest.NewRecorder()
	r.ServeHTTP(probe, httptest.NewRequest(http.MethodOptions, "/x", nil))
	if probe.Code != http.StatusOK || probe.Body.String() != "reached" {
		t.Fatalf("probe: %d %q", probe.Code, probe.Body.String())
	}
}

// The DAV ceiling is the DAV route's, not a property of what a body says it is:
// a body labelled as a card is held to the general cap anywhere else, and the
// DAV route raises it for a PUT and nothing else.
func TestWebBodyLimitRaisesTheCeilingForCards(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	r.Use(web_body_limit)
	read := func(c *gin.Context) {
		if _, err := io.ReadAll(c.Request.Body); err != nil {
			c.String(http.StatusRequestEntityTooLarge, "too large")
			return
		}
		c.String(http.StatusOK, "ok")
	}
	r.Handle(http.MethodPut, "/x", read)
	r.Handle(http.MethodPut, "/dav", func(c *gin.Context) { dav_body_allow(c); read(c) })
	r.Handle("PROPFIND", "/dav", func(c *gin.Context) { dav_body_allow(c); read(c) })
	body := bytes.Repeat([]byte("x"), web_body_maximum+1)
	for _, c := range []struct {
		method  string
		path    string
		content string
		want    int
	}{
		{http.MethodPut, "/dav", "text/vcard; charset=utf-8", http.StatusOK},
		{http.MethodPut, "/dav", "text/calendar", http.StatusOK},
		{"PROPFIND", "/dav", "application/xml", http.StatusRequestEntityTooLarge},
		{http.MethodPut, "/x", "text/vcard", http.StatusRequestEntityTooLarge},
		{http.MethodPut, "/x", "text/calendar", http.StatusRequestEntityTooLarge},
	} {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(c.method, c.path, bytes.NewReader(body))
		request.Header.Set("Content-Type", c.content)
		r.ServeHTTP(recorder, request)
		if recorder.Code != c.want {
			t.Errorf("%s %s %s: %d, want %d", c.method, c.path, c.content, recorder.Code, c.want)
		}
	}
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPut, "/dav", bytes.NewReader(bytes.Repeat([]byte("x"), dav_body_maximum+1)))
	request.Header.Set("Content-Type", "text/vcard")
	r.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("a card past the DAV ceiling was accepted")
	}
	if !strings.Contains(function_body(t, "dav.go", "func dav_serve("), "dav_body_allow(c)") {
		t.Error("the DAV route no longer raises its own ceiling")
	}
}

func TestDavRootFromManifests(t *testing.T) {
	apps_lock.Lock()
	previous := apps
	apps = map[string]*App{}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = previous
		apps_lock.Unlock()
	})
	if dav_root("carddav") != "" {
		t.Fatal("a root with no apps")
	}
	av := &AppVersion{Paths: []string{"people"}, Actions: map[string]AppAction{
		"carddav/*path": {Feature: "carddav", Public: true},
		"-/contacts":    {Function: "action_contacts"},
	}}
	a := &App{id: "people", development: true, internal: av}
	av.app = a
	apps_lock.Lock()
	apps["people"] = a
	apps_lock.Unlock()
	if got := dav_root("carddav"); got != "/people/carddav/" {
		t.Fatalf("root = %q", got)
	}
	if dav_root("caldav") != "" {
		t.Fatal("caldav root from an app that declares only carddav")
	}
}

// dav_table_app installs, for the rest of the test, a development app serving
// CardDAV whose action table its load built, as app_read builds one, and
// answers it with a device credential bound to its DAV route.
func dav_table_app(t *testing.T) (*AppVersion, *Token) {
	t.Helper()
	apps_lock.Lock()
	previous := apps
	apps = map[string]*App{}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = previous
		apps_lock.Unlock()
		resolution_invalidate()
	})
	av := &AppVersion{Paths: []string{"people"}, Actions: map[string]AppAction{
		"carddav/*path": {Feature: "carddav", Public: true},
		"-/contacts":    {Function: "action_contacts"},
	}}
	a := &App{id: "people", development: true, internal: av}
	av.app = a
	av.table.Store(av.actions_index(av.Actions))
	apps_lock.Lock()
	apps["people"] = a
	apps_lock.Unlock()
	// The path resolves to this test's app, not one an earlier test cached.
	resolution_invalidate()
	return av, &Token{App: "people", Action: "carddav/*path", Scopes: []string{"dav"}}
}

// DAV reads a version's actions through the table its load built, which a
// reload replaces whole, never the actions map, which a development reload
// replaces while a request may be reading it.
func TestDavReadsTheActionTable(t *testing.T) {
	av, token := dav_table_app(t)
	if !dav_token_shared(token) || dav_root("carddav") != "/people/carddav/" {
		t.Fatalf("CONTROL: the device credential shared %v, root %q", dav_token_shared(token), dav_root("carddav"))
	}
	// The map changing in place, as nothing but a reload may, is not what
	// DAV reads.
	apps_lock.Lock()
	delete(av.Actions, "carddav/*path")
	apps_lock.Unlock()
	if !dav_token_shared(token) {
		t.Error("THE POINT: dav_token_shared read the actions map rather than the table")
	}
	if got := dav_root("carddav"); got != "/people/carddav/" {
		t.Errorf("THE POINT: dav_root read the actions map rather than the table: %q", got)
	}
}

// A development reload replacing a version's actions while DAV resolves them
// is no data race: run with -race.
func TestDavLookupsRaceNoReload(t *testing.T) {
	av, token := dav_table_app(t)
	for name, lookup := range map[string]func() bool{
		"dav_token_shared": func() bool { return dav_token_shared(token) },
		"dav_root":         func() bool { return dav_root("carddav") == "/people/carddav/" },
	} {
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			for {
				select {
				case <-stop:
					return
				default:
				}
				// What reload does under apps_lock with the manifest it read.
				fresh := map[string]AppAction{
					"carddav/*path": {Feature: "carddav", Public: true},
					"-/contacts":    {Function: "action_contacts"},
				}
				table := av.actions_index(fresh)
				apps_lock.Lock()
				av.Actions = fresh
				av.table.Store(table)
				apps_lock.Unlock()
			}
		}()
		for i := 0; i < 2000; i++ {
			if !lookup() {
				t.Errorf("%s during a reload lost the DAV route", name)
				break
			}
		}
		close(stop)
		<-done
	}
}

func TestDavFeatureRouteMatchesItsRoot(t *testing.T) {
	av := &AppVersion{Actions: map[string]AppAction{
		"":              {File: "web/dist/index.html"},
		"carddav/*path": {Feature: "carddav", Public: true},
		"-/files/*path": {Function: "action_files"},
	}, app: &App{id: "people"}}
	for _, c := range []struct{ name, want, path string }{
		{"carddav", "carddav/*path", ""},
		{"carddav/fp1/books/x/", "carddav/*path", "fp1/books/x/"},
		{"-/files/a/b", "-/files/*path", "a/b"},
	} {
		aa := av.find_action(c.name)
		if aa == nil || aa.name != c.want || aa.parameters["path"] != c.path {
			t.Errorf("find_action(%q) = %+v, want %q with path %q", c.name, aa, c.want, c.path)
		}
	}
	// A plain wildcard still needs a segment, and an action path that matches
	// nothing is a miss rather than the page.
	if aa := av.find_action("-/files"); aa != nil {
		t.Errorf("find_action(%q) = %q, want a miss", "-/files", aa.name)
	}
}

func TestDavOptionsWithoutCredentialNamesTheProtocol(t *testing.T) {
	a, aa := dav_auth_env(t)
	ctx, recorder := dav_test_context(http.MethodOptions, "/people/carddav/", nil)
	dav_http_handler(ctx, a, aa)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Header().Get("DAV"), "addressbook") {
		t.Fatalf("anonymous OPTIONS: %d DAV=%q", recorder.Code, recorder.Header().Get("DAV"))
	}
}

// A PROPFIND with no body asks for every property. The body arrives wrapped by
// web_body_limit, whose zero-length read reports no end of file.
func TestDavEmptyPropfindThroughTheBodyLimit(t *testing.T) {
	a, aa := dav_auth_env(t)
	token := token_create("u-dav", "people", "iPad", []string{"dav"}, 0, "carddav/*path", "")
	ctx, recorder := dav_test_context("PROPFIND", "/people/carddav/", map[string]string{
		"Authorization": "Basic " + basic_auth_encode("x", token),
		"Depth":         "0",
	})
	ctx.Request.Body = http.MaxBytesReader(recorder, ctx.Request.Body, web_body_maximum)
	dav_http_handler(ctx, a, aa)
	if recorder.Code != http.StatusMultiStatus || !strings.Contains(recorder.Body.String(), "current-user-principal") {
		t.Fatalf("empty PROPFIND: %d %s", recorder.Code, recorder.Body.String())
	}

	// A body that is present still reaches the library whole.
	body := `<?xml version="1.0"?><D:propfind xmlns:D="DAV:"><D:prop><D:current-user-principal/></D:prop></D:propfind>`
	ctx, recorder = dav_test_context("PROPFIND", "/people/carddav/", map[string]string{
		"Authorization": "Basic " + basic_auth_encode("x", token),
		"Depth":         "0",
		"Content-Type":  "application/xml",
	})
	ctx.Request.Body = http.MaxBytesReader(recorder, io.NopCloser(strings.NewReader(body)), web_body_maximum)
	dav_http_handler(ctx, a, aa)
	if recorder.Code != http.StatusMultiStatus || !strings.Contains(recorder.Body.String(), "/people/carddav/fp-dav/") {
		t.Fatalf("PROPFIND with a body: %d %s", recorder.Code, recorder.Body.String())
	}
}

// A route's closing state: a closed or restricted app refuses a token minted
// while it was open.
func TestDavHandlerAppliesTheAppsRequirements(t *testing.T) {
	a, aa := dav_auth_env(t)
	a.internal.Require.Role = "administrator"
	token := token_create("u-dav", "people", "iPad", []string{"dav"}, 0, "carddav/*path", "")
	ctx, recorder := dav_test_context("PROPFIND", "/people/carddav/", map[string]string{
		"Authorization": "Basic " + basic_auth_encode("x", token),
		"Depth":         "0",
	})
	dav_http_handler(ctx, a, aa)
	if recorder.Code != http.StatusForbidden {
		t.Fatalf("a user the app is not offered to: %d", recorder.Code)
	}
}

func TestDavDeleteHonoursIfMatch(t *testing.T) {
	fake := new_dav_fake_app("default")
	server := dav_test_server(t, "carddav", fake)
	object := "/people/carddav/fp1/books/default/x.vcf"
	var card bytes.Buffer
	vcard.NewEncoder(&card).Encode(dav_test_card("X", "x@example.org"))
	if r := dav_raw(t, server, "PUT", object, card.String(), map[string]string{"Content-Type": "text/vcard"}); r.StatusCode != http.StatusCreated {
		t.Fatalf("create: %d", r.StatusCode)
	}
	if r := dav_raw(t, server, "DELETE", object, "", map[string]string{"If-Match": `"etag-0"`}); r.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("DELETE with a stale If-Match: %d", r.StatusCode)
	}
	if fake.objects["default"]["x"] == nil {
		t.Fatal("a stale DELETE removed the object")
	}
	if r := dav_raw(t, server, "DELETE", object, "", map[string]string{"If-Match": `"etag-1"`}); r.StatusCode != http.StatusNoContent {
		t.Fatalf("DELETE with the current If-Match: %d", r.StatusCode)
	}
}

// A multiget of many hrefs in one collection costs an app call per page of
// them, not one each; hrefs spread over many collections stop at the call
// budget.
func TestDavMultigetIsBounded(t *testing.T) {
	fake := new_dav_fake_app("default")
	for i := 0; i < 300; i++ {
		name := fmt.Sprintf("c%03d", i)
		fake.objects["default"][name] = map[string]any{"name": name, "etag": "e", "updated": int64(1), "card": []any{map[string]any{"name": "FN", "params": map[string]any{}, "value": name}}}
	}
	server := dav_test_server(t, "carddav", fake)
	var hrefs strings.Builder
	for i := 0; i < 300; i++ {
		fmt.Fprintf(&hrefs, "<D:href>/people/carddav/fp1/books/default/c%03d.vcf</D:href>", i)
	}
	body := `<?xml version="1.0"?><C:addressbook-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/><C:address-data/></D:prop>` + hrefs.String() + `</C:addressbook-multiget>`
	fake.calls, fake.arguments = nil, nil
	r := dav_raw(t, server, "REPORT", "/people/carddav/fp1/books/default/", body, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
	all, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusMultiStatus || strings.Count(string(all), "c299") == 0 {
		t.Fatalf("multiget: %d", r.StatusCode)
	}
	if want := (300 + dav_page - 1) / dav_page; len(fake.calls) != want {
		t.Fatalf("300 hrefs in one collection made %d app calls, want %d", len(fake.calls), want)
	}
	for _, args := range fake.arguments {
		if names, _ := args["names"].([]string); len(names) > dav_page {
			t.Fatalf("one app call asked for %d names, more than a page", len(names))
		}
	}

	// Hrefs over many collections stop at the call budget.
	hrefs.Reset()
	for i := 0; i < dav_calls_maximum+100; i++ {
		fmt.Fprintf(&hrefs, "<D:href>/people/carddav/fp1/books/b%d/x.vcf</D:href>", i)
	}
	body = `<?xml version="1.0"?><C:addressbook-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/></D:prop>` + hrefs.String() + `</C:addressbook-multiget>`
	fake.calls = nil
	dav_raw(t, server, "REPORT", "/people/carddav/fp1/books/default/", body, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
	if len(fake.calls) > dav_calls_maximum {
		t.Fatalf("hrefs over many collections made %d app calls, budget %d", len(fake.calls), dav_calls_maximum)
	}

	// Past the href cap the report is refused before any work.
	hrefs.Reset()
	for i := 0; i < dav_hrefs_maximum+1; i++ {
		fmt.Fprintf(&hrefs, "<D:href>/people/carddav/fp1/books/default/c%d.vcf</D:href>", i)
	}
	body = `<?xml version="1.0"?><C:addressbook-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/></D:prop>` + hrefs.String() + `</C:addressbook-multiget>`
	fake.calls = nil
	a, aa := dav_auth_env(t)
	token := token_create("u-dav", "people", "iPad", []string{"dav"}, 0, "carddav/*path", "")
	ctx, recorder := dav_test_context("REPORT", "/people/carddav/fp-dav/books/default/", map[string]string{
		"Authorization": "Basic " + basic_auth_encode("x", token),
		"Content-Type":  "application/xml",
	})
	ctx.Request.Body = io.NopCloser(strings.NewReader(body))
	dav_http_handler(ctx, a, aa)
	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("a report past the href cap: %d", recorder.Code)
	}
}

// A listing asks the app for etags alone unless the request names content;
// a query walks pages and still finds a match past the first.
func TestDavListingsAskForContentOnlyWhenNamed(t *testing.T) {
	fake := new_dav_fake_app("default")
	for i := 0; i < 250; i++ {
		name := fmt.Sprintf("c%03d", i)
		fake.objects["default"][name] = map[string]any{"name": name, "etag": "e" + name, "updated": int64(1), "card": []any{
			map[string]any{"name": "VERSION", "params": map[string]any{}, "value": "3.0"},
			map[string]any{"name": "FN", "params": map[string]any{}, "value": "Person " + name},
		}}
	}
	server := dav_test_server(t, "carddav", fake)
	listing := `<?xml version="1.0"?><D:propfind xmlns:D="DAV:"><D:prop><D:getetag/></D:prop></D:propfind>`
	fake.arguments = nil
	r := dav_raw(t, server, "PROPFIND", "/people/carddav/fp1/books/default/", listing, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
	body, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusMultiStatus || strings.Count(string(body), "<href>") != 251 {
		t.Fatalf("listing: %d, %d hrefs", r.StatusCode, strings.Count(string(body), "<href>"))
	}
	for _, args := range fake.arguments {
		if args["data"] == true {
			t.Fatalf("an etag listing asked the app for content: %+v", args)
		}
	}
	data := `<?xml version="1.0"?><D:propfind xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/><C:address-data/></D:prop></D:propfind>`
	fake.arguments = nil
	r = dav_raw(t, server, "PROPFIND", "/people/carddav/fp1/books/default/", data, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
	body, _ = io.ReadAll(r.Body)
	if r.StatusCode != http.StatusMultiStatus || !strings.Contains(string(body), "FN:Person c249") {
		t.Fatalf("listing with address-data: %d", r.StatusCode)
	}

	ctx := context.Background()
	client, err := carddav.NewClient(nil, server.URL+"/people/carddav/")
	if err != nil {
		t.Fatal(err)
	}
	fake.calls = nil
	hits, err := client.QueryAddressBook(ctx, "/people/carddav/fp1/books/default/", &carddav.AddressBookQuery{
		DataRequest: carddav.AddressDataRequest{AllProp: true},
		PropFilters: []carddav.PropFilter{{Name: vcard.FieldFormattedName, TextMatches: []carddav.TextMatch{{Text: "PERSON C24"}}}},
	})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(hits) != 10 || len(fake.calls) != 4 {
		t.Fatalf("query over the names and three pages: %d hits, %d calls", len(hits), len(fake.calls))
	}
}

// A rule that recurs every second from 1970 is two billion steps from a query
// about this week. The query stops walking it when its steps run out, and
// lists it for the client to read, rather than expanding it. The walk is
// counted in the steps it charges, never timed: the object as stored spends
// no more than its share of the query's.
func TestDavCalendarQuerySkipsRunawayRecurrences(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	ctx := context.Background()
	client, err := caldav.NewClient(nil, server.URL+"/people/caldav/")
	if err != nil {
		t.Fatal(err)
	}
	put := func(name string, text string) {
		cal, err := ical.NewDecoder(strings.NewReader(text)).Decode()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.PutCalendarObject(ctx, "/people/caldav/fp1/calendars/main/"+name+".ics", cal); err != nil {
			t.Fatalf("put %s: %v", name, err)
		}
	}
	put("runaway", "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:r1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:19700101T000000Z\r\nDTEND:19700101T000001Z\r\nRRULE:FREQ=SECONDLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	put("weekly", dav_test_event)
	query := &caldav.CalendarQuery{
		CompRequest: caldav.CalendarCompRequest{Name: ical.CompCalendar, AllProps: true, AllComps: true},
		CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
			Name:  ical.CompEvent,
			Start: time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC),
			End:   time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC),
		}}},
	}
	hits, err := client.QueryCalendar(ctx, "/people/caldav/fp1/calendars/main/", query)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(hits) != 2 {
		t.Fatalf("hits = %d, want the weekly event and the runaway one", len(hits))
	}
	stored, _ := fake.objects["main"]["runaway"]["ics"].(string)
	cal, err := ical_decode(stored)
	if err != nil {
		t.Fatalf("CONTROL: the stored runaway rule does not decode: %v", err)
	}
	budget := ical_budget_query
	listed := dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "runaway.ics", Data: cal}, &budget, time.UTC)
	if spent := ical_budget_query - budget; !listed || spent > ical_budget_object {
		t.Errorf("THE POINT: the runaway rule spent %d steps, listed %v; want it listed within an object's share of %d", spent, listed, ical_budget_object)
	}
}

// A time-range query over a calendar holding an event in a Windows zone
// answers it, as written: the library cannot load the zone, and one such
// object used to fail the whole query.
func TestDavCalendarQueryReadsAWindowsZone(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	ctx := context.Background()
	client, err := caldav.NewClient(nil, server.URL+"/people/caldav/")
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{"outlook": ical_test_windows, "weekly": dav_test_event} {
		cal, err := ical.NewDecoder(strings.NewReader(text)).Decode()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := client.PutCalendarObject(ctx, "/people/caldav/fp1/calendars/main/"+name+".ics", cal); err != nil {
			t.Fatalf("put %s: %v", name, err)
		}
	}
	query := &caldav.CalendarQuery{
		CompRequest: caldav.CalendarCompRequest{Name: ical.CompCalendar, AllProps: true, AllComps: true},
		CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
			Name:  ical.CompEvent,
			Start: time.Date(2026, 1, 15, 7, 30, 0, 0, time.UTC),
			End:   time.Date(2026, 1, 15, 8, 30, 0, 0, time.UTC),
		}}},
	}
	hits, err := client.QueryCalendar(ctx, "/people/caldav/fp1/calendars/main/", query)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if len(hits) != 1 || !strings.HasSuffix(hits[0].Path, "/outlook.ics") {
		t.Fatalf("hits = %+v, want the Outlook event alone", hits)
	}
	if got := hits[0].Data.Children[1].Props.Get("DTSTART").Params.Get("TZID"); got != "W. Europe Standard Time" {
		t.Fatalf("answered TZID %q, want the name the event was written with", got)
	}
}

func TestDavGitRouteStillNeedsASegment(t *testing.T) {
	av := &AppVersion{Actions: map[string]AppAction{
		"":                      {File: "web/dist/index.html"},
		":repository/git/*path": {Feature: "git", Public: true},
		":repository":           {File: "web/dist/index.html"},
	}, app: &App{id: "repositories"}}
	if aa := av.find_action("abcdefghi/git"); aa == nil || aa.name == ":repository/git/*path" {
		t.Fatalf("a bare git URL matched the git route: %+v", aa)
	}
	if aa := av.find_action("abcdefghi/git/info/refs"); aa == nil || aa.name != ":repository/git/*path" {
		t.Fatalf("git/info/refs did not match the git route: %+v", aa)
	}
}

// dav_test_privileges reads the privilege set each collection answered in a
// multistatus: the set of privilege names per href.
func dav_test_privileges(t *testing.T, body []byte) map[string][]string {
	t.Helper()
	var status struct {
		Responses []struct {
			Href     string `xml:"DAV: href"`
			Propstat []struct {
				Status string `xml:"DAV: status"`
				Prop   struct {
					Privileges *struct {
						Privilege []struct {
							Read  *struct{} `xml:"DAV: read"`
							Write *struct{} `xml:"DAV: write"`
						} `xml:"DAV: privilege"`
					} `xml:"DAV: current-user-privilege-set"`
				} `xml:"DAV: prop"`
			} `xml:"DAV: propstat"`
		} `xml:"DAV: response"`
	}
	if err := xml.Unmarshal(body, &status); err != nil {
		t.Fatalf("multistatus: %v\n%s", err, body)
	}
	out := map[string][]string{}
	for _, response := range status.Responses {
		for _, propstat := range response.Propstat {
			if !strings.Contains(propstat.Status, "200") || propstat.Prop.Privileges == nil {
				continue
			}
			names := []string{}
			for _, privilege := range propstat.Prop.Privileges.Privilege {
				if privilege.Read != nil {
					names = append(names, "read")
				}
				if privilege.Write != nil {
					names = append(names, "write")
				}
			}
			out[response.Href] = names
		}
	}
	return out
}

// TestDavReadOnlyCollectionsAdvertiseThePrivilegeSet: a collection the app
// marks read-only answers a privilege set holding read alone, and every other
// collection read and write, on both routes, so a client knows before its
// first write, which the engine would refuse anyway.
func TestDavReadOnlyCollectionsAdvertiseThePrivilegeSet(t *testing.T) {
	propfind := `<?xml version="1.0"?><D:propfind xmlns:D="DAV:"><D:prop><D:current-user-privilege-set/></D:prop></D:propfind>`
	for _, route := range []struct{ feature, home string }{
		{"caldav", "/people/caldav/fp1/calendars/"},
		{"carddav", "/people/carddav/fp1/books/"},
	} {
		fake := new_dav_fake_app("default", "birthdays")
		fake.collections[1]["readonly"] = true
		server := dav_test_server(t, route.feature, fake)
		r := dav_raw(t, server, "PROPFIND", route.home, propfind, map[string]string{"Depth": "1", "Content-Type": "application/xml"})
		body, _ := io.ReadAll(r.Body)
		if r.StatusCode != http.StatusMultiStatus {
			t.Fatalf("%s propfind: %d %s", route.feature, r.StatusCode, body)
		}
		granted := dav_test_privileges(t, body)
		if got := granted[route.home+"default/"]; !slices.Equal(got, []string{"read", "write"}) {
			t.Errorf("%s: the writable collection answered %v, want read and write", route.feature, got)
		}
		if got := granted[route.home+"birthdays/"]; !slices.Equal(got, []string{"read"}) {
			t.Errorf("%s: the read-only collection answered %v, want read alone", route.feature, got)
		}
	}
}

// dav_test_tags reads each response's CS:getctag and DAV:getetag from a
// multistatus, by href.
func dav_test_tags(t *testing.T, body []byte) (map[string]string, map[string]string) {
	t.Helper()
	var status struct {
		Responses []struct {
			Href     string `xml:"DAV: href"`
			Propstat []struct {
				Status string `xml:"DAV: status"`
				Prop   struct {
					Change *string `xml:"http://calendarserver.org/ns/ getctag"`
					Entity *string `xml:"DAV: getetag"`
				} `xml:"DAV: prop"`
			} `xml:"DAV: propstat"`
		} `xml:"DAV: response"`
	}
	if err := xml.Unmarshal(body, &status); err != nil {
		t.Fatalf("multistatus: %v\n%s", err, body)
	}
	changes, entities := map[string]string{}, map[string]string{}
	for _, response := range status.Responses {
		for _, propstat := range response.Propstat {
			if !strings.Contains(propstat.Status, "200") {
				continue
			}
			if propstat.Prop.Change != nil {
				changes[response.Href] = *propstat.Prop.Change
			}
			if propstat.Prop.Entity != nil {
				entities[response.Href] = *propstat.Prop.Entity
			}
		}
	}
	return changes, entities
}

// TestDavCollectionsAnswerTheirChangeTag: a client compares a collection's
// tag - CS:getctag, or the collection's own getetag - before it lists the
// objects, and lists them only when it moved. The tag is the version the app
// gives; a collection given none, the birthdays calendar, whose events follow
// another app and the date, answers neither, so a client always lists it.
func TestDavCollectionsAnswerTheirChangeTag(t *testing.T) {
	propfind := `<?xml version="1.0"?><D:propfind xmlns:D="DAV:" xmlns:CS="http://calendarserver.org/ns/"><D:prop><CS:getctag/><D:getetag/></D:prop></D:propfind>`
	for _, route := range []struct{ feature, home string }{
		{"caldav", "/people/caldav/fp1/calendars/"},
		{"carddav", "/people/carddav/fp1/books/"},
	} {
		fake := new_dav_fake_app("default", "birthdays")
		fake.collections[0]["version"] = int64(7)
		server := dav_test_server(t, route.feature, fake)
		tags := func(depth string, target string) (map[string]string, map[string]string) {
			t.Helper()
			r := dav_raw(t, server, "PROPFIND", target, propfind, map[string]string{"Depth": depth, "Content-Type": "application/xml"})
			body, _ := io.ReadAll(r.Body)
			if r.StatusCode != http.StatusMultiStatus {
				t.Fatalf("%s propfind: %d %s", route.feature, r.StatusCode, body)
			}
			return dav_test_tags(t, body)
		}

		changes, entities := tags("1", route.home)
		if got := changes[route.home+"default/"]; got != "7" {
			t.Errorf("THE POINT: %s: the collection's getctag is %q, want its version 7", route.feature, got)
		}
		if got := entities[route.home+"default/"]; got != `"7"` {
			t.Errorf("THE POINT: %s: the collection's getetag is %q, want its version quoted", route.feature, got)
		}
		if got, found := changes[route.home+"birthdays/"]; found {
			t.Errorf("THE POINT: %s: a collection with no version answered getctag %q", route.feature, got)
		}
		if got, found := entities[route.home+"birthdays/"]; found {
			t.Errorf("THE POINT: %s: a collection with no version answered getetag %q", route.feature, got)
		}

		// A write moves the version, and the tag with it, on the collection
		// itself as well as in its home's listing.
		fake.collections[0]["version"] = int64(8)
		changes, _ = tags("0", route.home+"default/")
		if got := changes[route.home+"default/"]; got != "8" {
			t.Errorf("THE POINT: %s: after a write the getctag is %q, want 8", route.feature, got)
		}
	}
}

// dav_test_put stores a calendar object by a raw PUT, as a client sends it,
// and answers the status.
func dav_test_put(t *testing.T, server *httptest.Server, name string, text string) int {
	t.Helper()
	r := dav_raw(t, server, "PUT", "/people/caldav/fp1/calendars/main/"+name+".ics", text, map[string]string{"Content-Type": "text/calendar"})
	io.Copy(io.Discard, r.Body)
	return r.StatusCode
}

// dav_test_query sends a calendar-query whose VEVENT filter carries the
// given time-range attributes, and answers the status and the names of the
// objects listed.
func dav_test_query(t *testing.T, server *httptest.Server, attributes string) (int, []string) {
	t.Helper()
	body := `<?xml version="1.0"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop>` +
		`<C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"><C:time-range ` + attributes + `/></C:comp-filter></C:comp-filter></C:filter></C:calendar-query>`
	r := dav_raw(t, server, "REPORT", "/people/caldav/fp1/calendars/main/", body, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
	answer, _ := io.ReadAll(r.Body)
	var names []string
	for _, part := range strings.Split(string(answer), "/people/caldav/fp1/calendars/main/")[1:] {
		if name, _, found := strings.Cut(part, ".ics<"); found {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	return r.StatusCode, names
}

// A time-range with a start and no end runs to the end of time, as a client
// syncing from some days ago asks (RFC 4791 9.9): it lists a weekly event
// whose later occurrences fall after the start, and the app is handed the
// start alone. Each end alone is a range.
func TestDavCalendarQueryOpenRange(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	// Weekly on Tuesdays from 8 September, four times: 8, 15, 22 and 29.
	if status := dav_test_put(t, server, "weekly", dav_test_event); status != http.StatusCreated {
		t.Fatalf("put: %d", status)
	}
	for _, c := range []struct {
		name       string
		attributes string
		want       []string
	}{
		{"THE POINT: start only, from the third week", `start="20260921T000000Z"`, []string{"weekly"}},
		{"start only, after the last occurrence", `start="20261001T000000Z"`, nil},
		{"end only, before the first", `end="20260907T000000Z"`, nil},
		{"end only, after the first", `end="20260909T000000Z"`, []string{"weekly"}},
	} {
		fake.calls, fake.arguments = nil, nil
		status, names := dav_test_query(t, server, c.attributes)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
		if c.attributes == `start="20260921T000000Z"` {
			for i, function := range fake.calls {
				args := fake.arguments[i]
				if _, found := args["finish"]; function == "dav/objects" && (found || args["start"] != time.Date(2026, 9, 20, 23, 59, 59, 0, time.UTC).Unix()) {
					t.Errorf("the app was asked for %v, want the start alone, a second earlier", args)
				}
			}
		}
	}
}

// One event whose EXDATE holds a comma list, as the web client writes it when
// a second occurrence is deleted, is read whole: the weeks it removes are not
// listed, the others are, and the rest of the calendar still answers.
func TestDavCalendarQueryReadsAnExceptionList(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	listed := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:ex1\r\nDTSTAMP:20260901T000000Z\r\n" +
		"DTSTART;TZID=Europe/London:20260907T090000\r\nDTEND;TZID=Europe/London:20260907T100000\r\nSUMMARY:Excepted\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\n" +
		"EXDATE;TZID=Europe/London:20260914T090000,20260921T090000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	for name, text := range map[string]string{"listed": listed, "weekly": dav_test_event} {
		if status := dav_test_put(t, server, name, text); status != http.StatusCreated {
			t.Fatalf("put %s: %d", name, status)
		}
	}
	for _, c := range []struct {
		name       string
		attributes string
		want       []string
	}{
		{"THE POINT: the second week, which the list removes", `start="20260914T000000Z" end="20260921T000000Z"`, []string{"weekly"}},
		{"the third week, which the list removes", `start="20260921T000000Z" end="20260922T000000Z"`, nil},
		{"the first week, which it keeps", `start="20260907T000000Z" end="20260908T000000Z"`, []string{"listed"}},
		{"the fourth week, which it keeps", `start="20260928T000000Z" end="20260929T000000Z"`, []string{"listed"}},
	} {
		status, names := dav_test_query(t, server, c.attributes)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
	}
}

// A series with an override for this and future occurrences is listed where
// the override moved each of them, and not for the slots they left.
func TestDavCalendarQueryFollowsARangeOverride(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	if status := dav_test_put(t, server, "ranged", ical_test_ranged); status != http.StatusCreated {
		t.Fatalf("put: %d", status)
	}
	for _, c := range []struct {
		name       string
		attributes string
		want       []string
	}{
		{"THE POINT: a slot the future override took", `start="20260928T090000Z" end="20260928T100000Z"`, nil},
		{"where the future override moved it", `start="20260928T103000Z" end="20260928T120000Z"`, []string{"ranged"}},
		{"where a later future override moved one earlier", `start="20261019T073000Z" end="20261019T083000Z"`, []string{"ranged"}},
	} {
		status, names := dav_test_query(t, server, c.attributes)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
	}
}

// A series with an occurrence moved by an override is listed for the
// override's time and the series' others, and not for the slot the override
// replaced, which none of its instances fills.
func TestDavCalendarQueryLeavesOutAReplacedOccurrence(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	moved := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:mv1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nSUMMARY:Series\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:mv1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID:20260914T090000Z\r\nDTSTART:20260915T090000Z\r\nDTEND:20260915T100000Z\r\nSUMMARY:Series (moved)\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	if status := dav_test_put(t, server, "moved", moved); status != http.StatusCreated {
		t.Fatalf("put: %d", status)
	}
	for _, c := range []struct {
		name       string
		attributes string
		want       []string
	}{
		{"THE POINT: the replaced slot", `start="20260914T000000Z" end="20260915T000000Z"`, nil},
		{"the override's own time", `start="20260915T000000Z" end="20260916T000000Z"`, []string{"moved"}},
		{"an occurrence left in place", `start="20260921T000000Z" end="20260922T000000Z"`, []string{"moved"}},
	} {
		status, names := dav_test_query(t, server, c.attributes)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
	}
}

// The objects of one query spend one budget: an object whose walk would take
// more than the query has left is listed unwalked, for the client to read, and
// what it walked is spent.
func TestDavCalendarQuerySpendsOneBudget(t *testing.T) {
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:o1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:19700105T090000Z\r\nDTEND:19700105T100000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	co := &caldav.CalendarObject{Path: "old.ics", Data: cal}
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
		Name:  ical.CompEvent,
		Start: time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC),
		End:   time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC),
	}}}}
	budget := ical_budget_query
	if !dav_query_matches(context.Background(), query, co, &budget, time.UTC) {
		t.Fatal("a weekly event from 1970 did not match a week it falls in")
	}
	spent := ical_budget_query - budget
	if spent <= 0 {
		t.Fatalf("the walk spent %d steps", spent)
	}
	budget = spent / 2
	if !dav_query_matches(context.Background(), query, co, &budget, time.UTC) || budget != 0 {
		t.Errorf("THE POINT: with half the steps it needs left the object was left out, or left %d", budget)
	}
}

// A calendar-query whose client has gone asks the app for no page past the
// one in hand and walks no object of it: a collection of three pages, its
// client gone while the second is read, answers the client's going after
// two pages, where it read all three and answered every object.
func TestDavCalendarQueryStopsForAClientThatHasGone(t *testing.T) {
	fake := new_dav_fake_app("main")
	for i := 0; i < 2*dav_page+50; i++ {
		name := fmt.Sprintf("e%03d", i)
		fake.objects["main"][name] = map[string]any{"name": name, "etag": "e", "updated": int64(1), "ics": dav_test_event}
	}
	collection := "/people/caldav/fp1/calendars/main/"
	body := `<?xml version="1.0"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop><C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"/></C:comp-filter></C:filter></C:calendar-query>`
	b, _ := dav_test_backend(t, "caldav", fake, "REPORT", collection, body)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	inner := b.call
	pages := 0
	b.call = func(function string, args Map) (any, error) {
		if _, named := args["names"]; function == "dav/objects" && named {
			pages++
			if pages == 2 {
				cancel()
			}
		}
		return inner(function, args)
	}
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{Name: ical.CompEvent}}}}
	found, err := b.QueryCalendarObjects(ctx, collection, query)
	if !errors.Is(err, context.Canceled) || len(found) != 0 {
		t.Errorf("THE POINT: the query for a client that has gone answered %d objects and %v, want context.Canceled", len(found), err)
	}
	if pages != 2 {
		t.Errorf("THE POINT: the query read %d pages for a client gone during the second, want 2", pages)
	}
}

// An object the app holds that cannot be read, or holds nothing, is left out
// of a query's answer, never the reason it fails.
func TestDavCalendarQueryLeavesOutAnUnreadableObject(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	if status := dav_test_put(t, server, "weekly", dav_test_event); status != http.StatusCreated {
		t.Fatalf("put: %d", status)
	}
	fake.objects["main"]["broken"] = map[string]any{"name": "broken", "etag": "e", "updated": int64(1),
		"ics": "BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nUID:b1\r\nDTSTART:20260915T090000Z\r\nATTENDEE;CN=Jo\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"}
	fake.objects["main"]["empty"] = map[string]any{"name": "empty", "etag": "e", "updated": int64(1), "ics": ""}
	status, names := dav_test_query(t, server, `start="20260914T000000Z" end="20260921T000000Z"`)
	if status != http.StatusMultiStatus || strings.Join(names, " ") != "weekly" {
		t.Fatalf("query: %d %v, want weekly alone", status, names)
	}
}

// A body that does not parse is the client's error: a line that ends inside
// its parameters, a quoted value followed by text, and components nested past
// the bound each answer 400, where the decoder's panic answered 500.
func TestDavPutRefusesAnUnreadableBody(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_test_server(t, "caldav", fake)
	event := func(line string) string {
		return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:p1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\n" + line + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	}
	deep := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + strings.Repeat("BEGIN:X-A\r\n", 100) + strings.Repeat("END:X-A\r\n", 100) + "END:VCALENDAR\r\n"
	for name, text := range map[string]string{"unterminated": event("ATTENDEE;CN=Jo"), "quoted": event(`X;A="b"c:d`), "deep": deep} {
		if status := dav_test_put(t, server, name, text); status != http.StatusBadRequest {
			t.Errorf("%s: %d, want 400", name, status)
		}
		if fake.objects["main"][name] != nil {
			t.Errorf("%s: stored", name)
		}
	}
	if status := dav_test_put(t, server, "fine", event("SUMMARY:Fine")); status != http.StatusCreated {
		t.Errorf("a readable body: %d", status)
	}
}

// An addressbook-query is bounded in its filters as a calendar-query is: each
// property filter, text match and parameter filter is tested against every
// property of every card, so a body holding thousands is refused before the
// app is asked for a card.
func TestDavAddressQueryFiltersAreBounded(t *testing.T) {
	fake := new_dav_fake_app("default")
	fake.objects["default"]["c"] = map[string]any{"name": "c", "etag": "e", "updated": int64(1), "card": []any{
		map[string]any{"name": "VERSION", "params": map[string]any{}, "value": "3.0"},
		map[string]any{"name": "FN", "params": map[string]any{}, "value": "Person"},
		map[string]any{"name": "NOTE", "params": map[string]any{}, "value": "x"},
	}}
	server := dav_test_server(t, "carddav", fake)
	query := func(filters string) int {
		t.Helper()
		body := `<?xml version="1.0"?><C:addressbook-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/></D:prop><C:filter>` + filters + `</C:filter></C:addressbook-query>`
		fake.calls = nil
		r := dav_raw(t, server, "REPORT", "/people/carddav/fp1/books/default/", body, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
		io.Copy(io.Discard, r.Body)
		return r.StatusCode
	}
	matches := func(count int) string {
		return `<C:prop-filter name="NOTE">` + strings.Repeat(`<C:text-match>x</C:text-match>`, count) + `</C:prop-filter>`
	}
	if status := query(matches(dav_query_filters_maximum - 1)); status != http.StatusMultiStatus {
		t.Fatalf("a query at the bound: %d", status)
	}
	for name, filters := range map[string]string{
		"text matches":      matches(dav_query_filters_maximum),
		"property filters":  strings.Repeat(matches(1), dav_query_filters_maximum/2+1),
		"parameter filters": `<C:prop-filter name="EMAIL">` + strings.Repeat(`<C:param-filter name="TYPE"><C:text-match>home</C:text-match></C:param-filter>`, dav_query_filters_maximum/2) + `</C:prop-filter>`,
	} {
		if status := query(filters); status != http.StatusForbidden {
			t.Errorf("THE POINT: %s past the bound: %d, want 403", name, status)
		}
		if slices.Contains(fake.calls, "dav/objects") {
			t.Errorf("THE POINT: %s past the bound: the app was asked for cards", name)
		}
	}
}

// An If-Match naming the empty etag, which no object carries, fails its
// precondition: the app reads an empty etag as no condition at all, so a PUT
// or DELETE carrying one went ahead.
func TestDavEmptyIfMatchFails(t *testing.T) {
	fake := new_dav_fake_app("default")
	server := dav_test_server(t, "carddav", fake)
	object := "/people/carddav/fp1/books/default/x.vcf"
	var card bytes.Buffer
	vcard.NewEncoder(&card).Encode(dav_test_card("X", "x@example.org"))
	vcf := map[string]string{"Content-Type": "text/vcard"}
	if r := dav_raw(t, server, "PUT", object, card.String(), vcf); r.StatusCode != http.StatusCreated {
		t.Fatalf("create: %d", r.StatusCode)
	}
	empty := map[string]string{"Content-Type": "text/vcard", "If-Match": `""`}
	if r := dav_raw(t, server, "PUT", object, card.String(), empty); r.StatusCode != http.StatusPreconditionFailed {
		t.Errorf("THE POINT: PUT with If-Match \"\": %d, want 412", r.StatusCode)
	}
	if etag := fake.objects["default"]["x"]["etag"]; etag != "etag-1" {
		t.Errorf("THE POINT: PUT with If-Match \"\" rewrote the object, now %v", etag)
	}
	if r := dav_raw(t, server, "DELETE", object, "", map[string]string{"If-Match": `""`}); r.StatusCode != http.StatusPreconditionFailed {
		t.Errorf("THE POINT: DELETE with If-Match \"\": %d, want 412", r.StatusCode)
	}
	if fake.objects["default"]["x"] == nil {
		t.Error("THE POINT: DELETE with If-Match \"\" removed the object")
	}
	if r := dav_raw(t, server, "PUT", "/people/carddav/fp1/books/default/y.vcf", card.String(), empty); r.StatusCode != http.StatusPreconditionFailed {
		t.Errorf("THE POINT: PUT of a new object with If-Match \"\": %d, want 412", r.StatusCode)
	}
	if fake.objects["default"]["y"] != nil {
		t.Error("THE POINT: PUT with If-Match \"\" created an object")
	}
}

// dav_test_record is what a backend asked of the fake app's dav/objects: the
// names each call named (-1 for a call naming none), whether each asked for
// content, and how many objects came back with it.
type dav_test_record struct {
	names    []int
	content  []bool
	answered int
}

// dav_test_backend is the backend of one request to the fake app, built as
// dav_test_server builds it and with the request's body surveyed, for tests
// that read what it holds between the library's calls.
func dav_test_backend(t *testing.T, feature string, fake *dav_fake_app, method string, target string, body string) (*dav_backend, *dav_test_record) {
	t.Helper()
	record := &dav_test_record{}
	b := &dav_backend{feature: feature, prefix: "/people/" + feature, principal: "fp1"}
	b.call = func(function string, args Map) (any, error) {
		result, err := fake.call(function, args)
		if function == "dav/objects" {
			names, named := args["names"].([]string)
			if !named {
				record.names = append(record.names, -1)
			} else {
				record.names = append(record.names, len(names))
			}
			content, _ := args["data"].(bool)
			record.content = append(record.content, content)
			if list, ok := result.([]any); ok && content {
				record.answered += len(list)
			}
		}
		return result, err
	}
	request := httptest.NewRequest(method, target, strings.NewReader(body))
	if status := b.survey(request); status != 0 {
		t.Fatalf("survey: %d", status)
	}
	return b, record
}

// dav_test_large_event is a calendar object whose description holds size
// bytes on one line.
func dav_test_large_event(size int) string {
	return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:large\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260908T090000Z\r\nDTEND:20260908T100000Z\r\nDESCRIPTION:" + strings.Repeat("x", size) + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
}

// A multiget reads its hrefs a page of names per app call, in the order
// named, and keeps each object only until the library asks for it, as the
// text it is served as, never decoded. Once the answer is full the app is
// asked for nothing more, and every href past that point answers 507.
func TestDavMultigetStopsReadingWhenFull(t *testing.T) {
	const count = 1000
	note := strings.Repeat("x", 512<<10)
	card := []any{
		map[string]any{"name": "VERSION", "params": map[string]any{}, "value": "3.0"},
		map[string]any{"name": "FN", "params": map[string]any{}, "value": "Large"},
		map[string]any{"name": "NOTE", "params": map[string]any{}, "value": note},
	}
	fake := new_dav_fake_app("default")
	var hrefs strings.Builder
	for i := 0; i < count; i++ {
		name := fmt.Sprintf("c%04d", i)
		fake.objects["default"][name] = map[string]any{"name": name, "etag": "e" + name, "updated": int64(1), "card": card}
		fmt.Fprintf(&hrefs, "<D:href>/people/carddav/fp1/books/default/%s.vcf</D:href>", name)
	}
	body := `<?xml version="1.0"?><C:addressbook-multiget xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/><C:address-data/></D:prop>` + hrefs.String() + `</C:addressbook-multiget>`
	b, record := dav_test_backend(t, "carddav", fake, "REPORT", "/people/carddav/fp1/books/default/", body)
	ctx := context.Background()
	served, refused, held, carried := 0, 0, 0, 0
	for i := 0; i < count; i++ {
		ao, err := b.GetAddressObject(ctx, fmt.Sprintf("/people/carddav/fp1/books/default/c%04d.vcf", i), nil)
		held = max(held, len(b.answers["default"]))
		for name, answer := range b.answers["default"] {
			if answer.object != nil && (answer.object.card != nil || answer.object.ics != "") {
				t.Fatalf("THE POINT: %s is held in its stored form until it is answered", name)
			}
		}
		if errors.Is(err, dav_full) {
			refused++
			continue
		}
		if err != nil {
			t.Fatalf("c%04d: %v", i, err)
		}
		if refused > 0 {
			t.Fatalf("c%04d answered after an earlier href was refused", i)
		}
		if ao.Card != nil || !bytes.Contains(ao.Text, []byte("FN:Large")) || ao.ETag != fmt.Sprintf("ec%04d", i) {
			t.Fatalf("THE POINT: c%04d was handed over decoded or without its text: card %v, %d bytes of text", i, ao.Card != nil, len(ao.Text))
		}
		served++
		carried += len(ao.Text)
	}
	if served == 0 || served+refused != count || carried > dav_retained_maximum || b.retained <= dav_retained_maximum {
		t.Fatalf("served %d (%d bytes) and refused %d, %d bytes retained", served, carried, refused, b.retained)
	}
	for i, names := range record.names {
		if names > dav_page {
			t.Errorf("THE POINT: call %d asked the app for %d names, more than a page", i, names)
		}
	}
	if record.answered > served+dav_page {
		t.Errorf("THE POINT: the app answered %d cards for %d served: it was asked for more after the answer was full", record.answered, served)
	}
	if held >= dav_page {
		t.Errorf("THE POINT: %d objects were held for the library at once, more than a page", held)
	}
}

// A listing that carries content reads the names first, in one call, then
// the content a page of names per call, handing each object over as the text
// it is served as rather than decoded, and stops once the answer is full,
// asking the app for nothing more.
func TestDavListingReadsContentByPage(t *testing.T) {
	ctx := context.Background()
	collection := "/people/caldav/fp1/calendars/main/"
	propfind := `<?xml version="1.0"?><D:propfind xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/><C:calendar-data/></D:prop></D:propfind>`
	fake := new_dav_fake_app("main")
	for i := 0; i < 250; i++ {
		name := fmt.Sprintf("e%03d", i)
		fake.objects["main"][name] = map[string]any{"name": name, "etag": "e" + name, "updated": int64(1), "ics": dav_test_event}
	}
	b, record := dav_test_backend(t, "caldav", fake, "PROPFIND", collection, propfind)
	list, err := b.ListCalendarObjects(ctx, collection, nil)
	if err != nil || len(list) != 250 {
		t.Fatalf("listing: %d objects, %v", len(list), err)
	}
	carried := 0
	for _, co := range list {
		if co.Data != nil || !bytes.Contains(co.Text, []byte("SUMMARY:Standup")) {
			t.Fatalf("THE POINT: %s was handed over decoded or without its text", co.Path)
		}
		carried += len(co.Text)
	}
	if b.retained != carried {
		t.Errorf("%d bytes retained for %d carried", b.retained, carried)
	}
	if len(record.names) != 4 || record.names[0] != -1 || record.content[0] {
		t.Errorf("THE POINT: the listing's calls named %v, content %v; want the names alone first, then three pages", record.names, record.content)
	}
	for i := 1; i < len(record.names); i++ {
		if record.names[i] < 1 || record.names[i] > dav_page || !record.content[i] {
			t.Errorf("THE POINT: call %d named %d objects, content %v", i, record.names[i], record.content[i])
		}
	}

	// A collection of more pages than the request's call budget is read
	// whole: the pages read the one collection its names call listed, where
	// a listing past 49,800 objects was refused with a 503 that one call
	// answered before paging.
	many := (dav_calls_maximum + 2) * dav_page
	fake = new_dav_fake_app("main")
	for i := 0; i < many; i++ {
		name := fmt.Sprintf("e%05d", i)
		fake.objects["main"][name] = map[string]any{"name": name, "etag": "e", "updated": int64(1), "ics": dav_test_event}
	}
	b, record = dav_test_backend(t, "caldav", fake, "PROPFIND", collection, propfind)
	if list, err := b.ListCalendarObjects(ctx, collection, nil); err != nil || len(list) != many {
		t.Errorf("THE POINT: a listing of %d objects, %d pages: %d objects, %v", many, dav_calls_maximum+2, len(list), err)
	}
	if len(record.names) != dav_calls_maximum+3 {
		t.Errorf("a listing of %d pages made %d app calls, want the names and each page", dav_calls_maximum+2, len(record.names))
	}

	// A collection larger than an answer may hold is refused having read no
	// more than the page that filled it.
	large := dav_test_large_event(1 << 20)
	fake = new_dav_fake_app("main")
	for i := 0; i < 300; i++ {
		name := fmt.Sprintf("e%03d", i)
		fake.objects["main"][name] = map[string]any{"name": name, "etag": "e", "updated": int64(1), "ics": large}
	}
	b, record = dav_test_backend(t, "caldav", fake, "PROPFIND", collection, propfind)
	if _, err := b.ListCalendarObjects(ctx, collection, nil); !errors.Is(err, dav_full) {
		t.Fatalf("a listing past the cap: %v, want the answer refused as full", err)
	}
	if record.answered > dav_page {
		t.Errorf("THE POINT: the app answered %d objects' content for a listing full after %d", record.answered, dav_retained_maximum/len(large)+1)
	}

	// An object the app holds without content answers its calendar-data as
	// unavailable, where encoding the missing calendar panicked.
	fake = new_dav_fake_app("main")
	fake.objects["main"]["empty"] = map[string]any{"name": "empty", "etag": "e", "updated": int64(1), "ics": ""}
	server := dav_test_server(t, "caldav", fake)
	r := dav_raw(t, server, "PROPFIND", collection, propfind, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
	answer, _ := io.ReadAll(r.Body)
	if r.StatusCode != http.StatusMultiStatus || !strings.Contains(string(answer), "/empty.ics") {
		t.Errorf("a listing holding an object without content: %d %s", r.StatusCode, answer)
	}
}

// A query reads the collection's names before its content, so an object
// removed by another device while the query reads leaves every other object
// in the answer: read a page at a time by position, the removal moved the
// next page's first object onto the page already read, and it was never
// answered.
func TestDavQueryKeepsObjectsPastARemoval(t *testing.T) {
	fake := new_dav_fake_app("default")
	for i := 0; i < 250; i++ {
		name := fmt.Sprintf("c%03d", i)
		fake.objects["default"][name] = map[string]any{"name": name, "etag": "e", "updated": int64(1), "card": []any{
			map[string]any{"name": "VERSION", "params": map[string]any{}, "value": "3.0"},
			map[string]any{"name": "FN", "params": map[string]any{}, "value": "Person " + name},
		}}
	}
	collection := "/people/carddav/fp1/books/default/"
	body := `<?xml version="1.0"?><C:addressbook-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:carddav"><D:prop><D:getetag/></D:prop><C:filter><C:prop-filter name="FN"><C:text-match>person</C:text-match></C:prop-filter></C:filter></C:addressbook-query>`
	b, _ := dav_test_backend(t, "carddav", fake, "REPORT", collection, body)
	inner := b.call
	reads := 0
	b.call = func(function string, args Map) (any, error) {
		result, err := inner(function, args)
		if function == "dav/objects" {
			reads++
			if reads == 2 {
				delete(fake.objects["default"], "c000")
			}
		}
		return result, err
	}
	hits, err := b.QueryAddressObjects(context.Background(), collection, &carddav.AddressBookQuery{
		PropFilters: []carddav.PropFilter{{Name: vcard.FieldFormattedName, TextMatches: []carddav.TextMatch{{Text: "person"}}}},
	})
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	found := map[string]bool{}
	for _, hit := range hits {
		found[hit.Path] = true
	}
	if !found[collection+"c100.vcf"] || len(hits) != 250 {
		t.Errorf("THE POINT: %d hits, c100 among them %v: an object was lost to a removal elsewhere", len(hits), found[collection+"c100.vcf"])
	}
}

// A calendar-query charges what its answer carries: one matching nothing in
// a calendar larger than an answer may hold answers with nothing, one asking
// for etags alone answers every match, and one asking for the calendars of
// more than an answer may hold is refused.
func TestDavCalendarQueryChargesTheMatches(t *testing.T) {
	large := dav_test_large_event(1 << 20)
	count := dav_retained_maximum/len(large) + 6
	fake := new_dav_fake_app("main")
	for i := 0; i < count; i++ {
		name := fmt.Sprintf("e%03d", i)
		fake.objects["main"][name] = map[string]any{"name": name, "etag": "e", "updated": int64(1), "ics": large}
	}
	server := dav_test_server(t, "caldav", fake)
	query := func(prop string, component string) (int, int) {
		t.Helper()
		body := `<?xml version="1.0"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop>` + prop + `</D:prop>` +
			`<C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="` + component + `</C:comp-filter></C:comp-filter></C:filter></C:calendar-query>`
		r := dav_raw(t, server, "REPORT", "/people/caldav/fp1/calendars/main/", body, map[string]string{"Content-Type": "application/xml", "Depth": "1"})
		answer, _ := io.ReadAll(r.Body)
		return r.StatusCode, strings.Count(string(answer), "<href>")
	}
	// The events are on 8 September; a range the app answers with every
	// candidate, as the fake does, is the second way a query reads.
	week := `VEVENT"><C:time-range start="20260907T000000Z" end="20260914T000000Z"/>`
	later := `VEVENT"><C:time-range start="20261007T000000Z" end="20261014T000000Z"/>`
	for _, c := range []struct {
		name, prop, component string
		status, hits          int
	}{
		{"THE POINT: a query matching nothing", `<D:getetag/><C:calendar-data/>`, `VTODO">`, http.StatusMultiStatus, 0},
		{"THE POINT: a ranged query matching nothing", `<D:getetag/><C:calendar-data/>`, later, http.StatusMultiStatus, 0},
		{"THE POINT: a query for etags alone", `<D:getetag/>`, `VEVENT">`, http.StatusMultiStatus, count},
		{"THE POINT: a ranged query for etags alone", `<D:getetag/>`, week, http.StatusMultiStatus, count},
		{"a query for the calendars of more than an answer holds", `<D:getetag/><C:calendar-data/>`, `VEVENT">`, http.StatusInsufficientStorage, 0},
		{"a ranged query for the calendars of more than an answer holds", `<D:getetag/><C:calendar-data/>`, week, http.StatusInsufficientStorage, 0},
	} {
		if status, hits := query(c.prop, c.component); status != c.status || hits != c.hits {
			t.Errorf("%s: %d with %d hits, want %d with %d", c.name, status, hits, c.status, c.hits)
		}
	}
}

// dav_test_week is the range the paged-query tests ask for, 7 to 14 September
// 2026, as a calendar-query asking for etags and calendars.
var (
	dav_test_week_start  = time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC)
	dav_test_week_finish = time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC)
	dav_test_week_body   = `<?xml version="1.0"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/><C:calendar-data/></D:prop>` +
		`<C:filter><C:comp-filter name="VCALENDAR"><C:comp-filter name="VEVENT"><C:time-range start="20260907T000000Z" end="20260914T000000Z"/></C:comp-filter></C:comp-filter></C:filter></C:calendar-query>`
)

func dav_test_week_query() *caldav.CalendarQuery {
	return &caldav.CalendarQuery{
		CompRequest: caldav.CalendarCompRequest{Name: ical.CompCalendar, AllProps: true, AllComps: true},
		CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
			Name: ical.CompEvent, Start: dav_test_week_start, End: dav_test_week_finish,
		}}},
	}
}

// dav_test_dated_event is an hour's event at nine on a day of 2026, with a
// description of size bytes.
func dav_test_dated_event(uid string, month time.Month, day int, size int) string {
	start := time.Date(2026, month, day, 9, 0, 0, 0, time.UTC)
	return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:" + uid + "\r\nDTSTAMP:20260901T000000Z\r\n" +
		"DTSTART:" + start.Format("20060102T150405Z") + "\r\nDTEND:" + start.Add(time.Hour).Format("20060102T150405Z") + "\r\n" +
		"SUMMARY:Dated\r\nDESCRIPTION:" + strings.Repeat("x", size) + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
}

// dav_test_range_fake is a calendar of 300 events whose app lists a range's
// names: 150 in the test's week, 30 its columns place in the week whose
// calendars do not (the superset an app's columns may answer), and 120 a month
// later.
func dav_test_range_fake() (*dav_fake_app, []string) {
	fake := new_dav_fake_app("main")
	fake.ranged = true
	september := time.Date(2026, 9, 8, 9, 0, 0, 0, time.UTC)
	october := time.Date(2026, 10, 8, 9, 0, 0, 0, time.UTC)
	add := func(name string, columns time.Time, month time.Month) {
		fake.objects["main"][name] = map[string]any{"name": name, "etag": "e" + name, "updated": int64(1),
			"ics": dav_test_dated_event(name, month, 8, 16), "start": columns.Unix(), "finish": columns.Add(time.Hour).Unix()}
	}
	var matches []string
	for i := 0; i < 150; i++ {
		name := fmt.Sprintf("in%03d", i)
		add(name, september, time.September)
		matches = append(matches, name)
	}
	for i := 0; i < 30; i++ {
		add(fmt.Sprintf("decoy%03d", i), september, time.October)
	}
	for i := 0; i < 120; i++ {
		add(fmt.Sprintf("out%03d", i), october, time.October)
	}
	return fake, matches
}

// dav_test_hit_names is the object names a query answered, sorted.
func dav_test_hit_names(hits []caldav.CalendarObject) []string {
	names := make([]string, 0, len(hits))
	for _, hit := range hits {
		names = append(names, strings.TrimSuffix(path.Base(hit.Path), ".ics"))
	}
	sort.Strings(names)
	return names
}

// dav_test_objects_calls is the arguments of each dav/objects call the fake
// answered.
func dav_test_objects_calls(fake *dav_fake_app) []Map {
	var out []Map
	for i, function := range fake.calls {
		if function == "dav/objects" {
			out = append(out, fake.arguments[i])
		}
	}
	return out
}

// On a route declaring its app pages a range, a time-range query lists the
// range's names first, with no content, then reads their content by name a
// page at a time, never the objects outside the range, and charges only the
// matches.
func TestDavPagedRangeQueryReadsByName(t *testing.T) {
	fake, matches := dav_test_range_fake()
	collection := "/people/caldav/fp1/calendars/main/"
	b, record := dav_test_backend(t, "caldav", fake, "REPORT", collection, dav_test_week_body)
	b.paged = true
	hits, err := b.QueryCalendarObjects(context.Background(), collection, dav_test_week_query())
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if got := dav_test_hit_names(hits); !slices.Equal(got, matches) {
		t.Fatalf("THE POINT: the query answered %d objects, want the %d in the week", len(got), len(matches))
	}
	calls := dav_test_objects_calls(fake)
	if len(calls) == 0 {
		t.Fatal("the app was asked for nothing")
	}
	if record.names[0] != -1 || record.content[0] || calls[0]["start"] == nil || calls[0]["finish"] == nil {
		t.Errorf("THE POINT: the first call was %v; want the range's names alone, with no content", calls[0])
	}
	asked := map[string]bool{}
	for i := 1; i < len(calls); i++ {
		if record.names[i] < 1 || record.names[i] > dav_page || !record.content[i] {
			t.Errorf("THE POINT: call %d named %d objects, content %v; want at most a page, with content", i, record.names[i], record.content[i])
		}
		names, _ := calls[i]["names"].([]string)
		for _, name := range names {
			asked[name] = true
		}
	}
	if len(calls) != 3 || len(asked) != 180 {
		t.Errorf("THE POINT: %d calls asked for the content of %d objects; want the names, then the 180 the range lists in two pages", len(calls), len(asked))
	}
	for name := range asked {
		if strings.HasPrefix(name, "out") {
			t.Errorf("THE POINT: the content of %s, outside the range, was asked for", name)
			break
		}
	}
	carried := 0
	for _, hit := range hits {
		carried += len(hit.Text)
	}
	if carried == 0 || b.retained != carried {
		t.Errorf("THE POINT: %d bytes charged for %d carried by the matches", b.retained, carried)
	}
}

// On a route that does not declare it, a time-range query asks the app for
// the range's candidates with their content in one call, as an app that
// ignores the range when it lists names alone needs.
func TestDavRangeQueryOnARouteNotPaged(t *testing.T) {
	fake, matches := dav_test_range_fake()
	collection := "/people/caldav/fp1/calendars/main/"
	b, record := dav_test_backend(t, "caldav", fake, "REPORT", collection, dav_test_week_body)
	hits, err := b.QueryCalendarObjects(context.Background(), collection, dav_test_week_query())
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if got := dav_test_hit_names(hits); !slices.Equal(got, matches) {
		t.Fatalf("the query answered %d objects, want the %d in the week", len(got), len(matches))
	}
	calls := dav_test_objects_calls(fake)
	if len(calls) != 1 || record.names[0] != -1 || !record.content[0] || calls[0]["start"] == nil || calls[0]["finish"] == nil {
		t.Errorf("THE POINT: %d calls, the first naming %d with content %v; want one call for the range's candidates with their content", len(calls), record.names[0], record.content[0])
	}
}

// A paged range larger than an answer may hold is refused having read the
// content of no more than the page that filled it.
func TestDavPagedRangeQueryStopsWhenFull(t *testing.T) {
	fake := new_dav_fake_app("main")
	fake.ranged = true
	september := time.Date(2026, 9, 8, 9, 0, 0, 0, time.UTC)
	large := dav_test_dated_event("large", time.September, 8, 1<<20)
	for i := 0; i < 300; i++ {
		name := fmt.Sprintf("e%03d", i)
		fake.objects["main"][name] = map[string]any{"name": name, "etag": "e", "updated": int64(1), "ics": large,
			"start": september.Unix(), "finish": september.Add(time.Hour).Unix()}
	}
	collection := "/people/caldav/fp1/calendars/main/"
	b, record := dav_test_backend(t, "caldav", fake, "REPORT", collection, dav_test_week_body)
	b.paged = true
	if _, err := b.QueryCalendarObjects(context.Background(), collection, dav_test_week_query()); !errors.Is(err, dav_full) {
		t.Fatalf("a range past the cap: %v, want the answer refused as full", err)
	}
	if record.answered > dav_page {
		t.Errorf("THE POINT: the app answered %d objects' content for a range full after %d", record.answered, dav_retained_maximum/len(large)+1)
	}
}

// The handler takes the route's declaration from the manifest: a ranged query
// on a caldav route marked paged lists the range's names first, and on one not
// marked asks for the candidates whole.
func TestDavHandlerPagesARangeForAPagedRoute(t *testing.T) {
	dav_auth_env(t)
	a := &App{id: "calendars"}
	a.internal = &AppVersion{app: a}
	fake, matches := dav_test_range_fake()
	saved := dav_call
	dav_call = func(user *User, a *App, function string, args Map) (any, error) {
		return fake.call(function, args)
	}
	t.Cleanup(func() { dav_call = saved })
	token := token_create("u-dav", "calendars", "phone", []string{"dav"}, 0, "caldav/*path", "")
	for _, paged := range []bool{true, false} {
		fake.calls, fake.arguments = nil, nil
		aa := &AppAction{}
		if err := json.Unmarshal([]byte(fmt.Sprintf(`{"feature": "caldav", "public": true, "paged": %v}`, paged)), aa); err != nil {
			t.Fatalf("the route's manifest: %v", err)
		}
		aa.name = "caldav/*path"
		ctx, recorder := dav_test_context("REPORT", "/calendars/caldav/fp-dav/calendars/main/", map[string]string{
			"Authorization": "Basic " + basic_auth_encode("x", token),
			"Content-Type":  "application/xml",
			"Depth":         "1",
		})
		ctx.Request.Body = io.NopCloser(strings.NewReader(dav_test_week_body))
		dav_http_handler(ctx, a, aa)
		if recorder.Code != http.StatusMultiStatus || strings.Count(recorder.Body.String(), "<href>") != len(matches) {
			t.Fatalf("paged %v: %d with %d hrefs, want %d", paged, recorder.Code, strings.Count(recorder.Body.String(), "<href>"), len(matches))
		}
		calls := dav_test_objects_calls(fake)
		if len(calls) == 0 {
			t.Fatalf("paged %v: the app was asked for nothing", paged)
		}
		if content, _ := calls[0]["data"].(bool); content == paged {
			t.Errorf("THE POINT: on a route marked paged %v the first of %d calls asked for content %v", paged, len(calls), content)
		}
	}
}
