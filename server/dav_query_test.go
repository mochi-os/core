// Mochi server: CalDAV calendar-query tests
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
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
	"github.com/emersion/go-webdav"
	"github.com/emersion/go-webdav/caldav"
)

// dav_query_app is the fake app answering dav/objects with the time-range
// prefilter the calendars app applies, over the columns dav/put was given:
// an object starting before the range's end, and finishing after its start,
// or starting in it with no length, or open-ended (a finish of 0), or
// recurring.
func dav_query_app(fake *dav_fake_app) dav_caller {
	return dav_query_filtered(fake, func(s, f, start int64) bool { return f > start || (f == s && s >= start) })
}

// dav_query_shipped is the fake app with the prefilter the calendars app
// shipped as 2.8, which keeps an object starting in the range with no length
// only when its start is after the range's.
func dav_query_shipped(fake *dav_fake_app) dav_caller {
	return dav_query_filtered(fake, func(s, f, start int64) bool { return f > start })
}

// dav_query_filtered is the fake app answering dav/objects with a time-range
// prefilter: an object starting before the range's end, and open-ended,
// recurring, or kept by after, given its start and finish columns and the
// range's start.
func dav_query_filtered(fake *dav_fake_app, after func(s, f, start int64) bool) dav_caller {
	columns := map[string]Map{}
	return func(function string, args Map) (any, error) {
		if function == "dav/put" {
			columns[dav_string(args["name"])] = Map{"start": args["start"], "finish": args["finish"], "recurring": args["recurring"]}
		}
		result, err := fake.call(function, args)
		if function != "dav/objects" || err != nil {
			return result, err
		}
		start, from := args["start"].(int64)
		finish, until := args["finish"].(int64)
		rows, _ := result.([]any)
		kept := []any{}
		for _, row := range rows {
			c := columns[dav_string(row.(map[string]any)["name"])]
			s, f := dav_int64(c["start"]), dav_int64(c["finish"])
			if until && s >= finish {
				continue
			}
			if from && f != 0 && !after(s, f, start) && !dav_bool(c["recurring"]) {
				continue
			}
			kept = append(kept, row)
		}
		return kept, nil
	}
}

// dav_query_server mounts the CalDAV engine over call, as dav_test_server
// does, for an owner in zone.
func dav_query_server(t *testing.T, call dav_caller, zone *time.Location) *httptest.Server {
	t.Helper()
	prefix := "/people/caldav"
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := &dav_backend{feature: "caldav", prefix: prefix, principal: "fp1", call: call,
			match: webdav.ConditionalMatch(r.Header.Get("If-Match")),
			none:  webdav.ConditionalMatch(r.Header.Get("If-None-Match")),
			zone:  func() *time.Location { return zone }}
		dav_body_settle(r)
		if status := b.survey(r); status != 0 {
			http.Error(w, http.StatusText(status), status)
			return
		}
		(&caldav.Handler{Backend: b, Prefix: prefix}).ServeHTTP(w, r)
	})
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	return server
}

// dav_query_report sends a calendar-query with the given filter beneath its
// VCALENDAR comp-filter, and answers the status and the names listed.
func dav_query_report(t *testing.T, server *httptest.Server, filter string) (int, []string) {
	t.Helper()
	body := `<?xml version="1.0"?><C:calendar-query xmlns:D="DAV:" xmlns:C="urn:ietf:params:xml:ns:caldav"><D:prop><D:getetag/></D:prop>` +
		`<C:filter><C:comp-filter name="VCALENDAR">` + filter + `</C:comp-filter></C:filter></C:calendar-query>`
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

// dav_query_object is a calendar of one component with the given name and
// properties.
func dav_query_object(name string, body string) string {
	return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:" + name + "\r\nUID:" + strings.ToLower(name) + "\r\nDTSTAMP:20260901T000000Z\r\n" + body + "END:" + name + "\r\nEND:VCALENDAR\r\n"
}

// The app is asked for a time range only when an object outside it cannot
// match: one from an event or journal filter directly under the calendar.
// An alarm's range is of its triggers, a day or more from the event; a
// to-do's reads its due time, which the app's columns do not hold; and a
// property's reads the property. Each of these objects was left out by the
// app before the query could read it.
func TestDavQueryAsksForARangeOnlyFromTheEventsOwn(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_query_server(t, dav_query_app(fake), time.UTC)
	for name, text := range map[string]string{
		"alarmed": dav_query_object("VEVENT", "DTSTART:20260908T090000Z\r\nDTEND:20260908T100000Z\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Tomorrow\r\nTRIGGER:-P1D\r\nEND:VALARM\r\n"),
		"todo":    dav_query_object("VTODO", "DTSTART:20260831T090000Z\r\nDUE:20260908T090000Z\r\n"),
		"stamped": dav_query_object("VEVENT", "DTSTART:20270101T090000Z\r\nDTEND:20270101T100000Z\r\n"),
	} {
		if status := dav_test_put(t, server, name, text); status != http.StatusCreated {
			t.Fatalf("put %s: %d", name, status)
		}
	}
	for _, c := range []struct {
		name   string
		filter string
		want   []string
	}{
		{"THE POINT: an alarm due today for an event tomorrow", `<C:comp-filter name="VEVENT"><C:comp-filter name="VALARM"><C:time-range start="20260907T090000Z" end="20260907T100000Z"/></C:comp-filter></C:comp-filter>`, []string{"alarmed"}},
		{"THE POINT: a to-do due tomorrow, started last week", `<C:comp-filter name="VTODO"><C:time-range start="20260907T000000Z" end="20260908T000000Z"/></C:comp-filter>`, []string{"todo"}},
		{"THE POINT: a stamp in the range on an event next year", `<C:comp-filter name="VEVENT"><C:prop-filter name="DTSTAMP"><C:time-range start="20260901T000000Z" end="20260902T000000Z"/></C:prop-filter></C:comp-filter>`, []string{"alarmed", "stamped"}},
		{"an event's own range", `<C:comp-filter name="VEVENT"><C:time-range start="20260908T000000Z" end="20260909T000000Z"/></C:comp-filter>`, []string{"alarmed"}},
	} {
		fake.calls, fake.arguments = nil, nil
		status, names := dav_query_report(t, server, c.filter)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
	}
	// The event's own range is the one the app is asked for, a second wider
	// each way.
	for i, function := range fake.calls {
		if function == "dav/objects" && (fake.arguments[i]["start"] != time.Date(2026, 9, 7, 23, 59, 59, 0, time.UTC).Unix() || fake.arguments[i]["finish"] != time.Date(2026, 9, 9, 0, 0, 1, 0, time.UTC).Unix()) {
			t.Errorf("the app was asked for %v, want the event's range", fake.arguments[i])
		}
	}
}

// A query reads floating times and dates in the owner's zone, as the listing
// does, and asks the app for a range a day wider each way, since the app's
// columns read them in UTC: a floating 09:00 in Los Angeles is 16:00 UTC in
// September, an hour the columns put at 09:00.
func TestDavQueryReadsFloatingTimesInTheOwnersZone(t *testing.T) {
	angeles, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	fake := new_dav_fake_app("main")
	server := dav_query_server(t, dav_query_app(fake), angeles)
	for name, text := range map[string]string{
		"floating": dav_query_object("VEVENT", "DTSTART:20260907T090000\r\nDTEND:20260907T100000\r\n"),
		"day":      dav_query_object("VEVENT", "DTSTART;VALUE=DATE:20260910\r\n"),
	} {
		if status := dav_test_put(t, server, name, text); status != http.StatusCreated {
			t.Fatalf("put %s: %d", name, status)
		}
	}
	for _, c := range []struct {
		name       string
		attributes string
		want       []string
	}{
		{"THE POINT: the floating hour in the owner's zone", `start="20260907T160000Z" end="20260907T170000Z"`, []string{"floating"}},
		{"the floating hour as UTC reads it", `start="20260907T090000Z" end="20260907T100000Z"`, nil},
		{"the evening of the day in the owner's zone", `start="20260911T030000Z" end="20260911T050000Z"`, []string{"day"}},
		{"the night before the day in the owner's zone", `start="20260910T010000Z" end="20260910T030000Z"`, nil},
	} {
		fake.calls, fake.arguments = nil, nil
		status, names := dav_test_query(t, server, c.attributes)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
	}
	for i, function := range fake.calls {
		if function == "dav/objects" && fake.arguments[i]["start"] != time.Date(2026, 9, 9, 1, 0, 0, 0, time.UTC).Unix() {
			t.Errorf("the app was asked for %v, want a day before the range", fake.arguments[i])
		}
	}
	// The listing reads them in the same zone.
	cal, err := ical_decode(dav_query_object("VEVENT", "DTSTART:20260907T090000\r\nDTEND:20260907T100000\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got := ical_instances(context.Background(), cal, time.Date(2026, 9, 7, 16, 0, 0, 0, time.UTC), time.Date(2026, 9, 7, 17, 0, 0, 0, time.UTC), angeles, false); len(got) != 1 {
		t.Errorf("the listing = %v, want the floating hour", got)
	}
}

// An object is found by any of its occurrences, not only by its first
// series' own: the app prefilters by the span the summary gives dav/put, and
// a span of the series alone left out an occurrence an override moved, an
// extra date before the start, and a second UID's or kind's event. The
// overrides here are CalDAV's own, written with their series.
func TestDavQueryFindsAnObjectByEachOccurrence(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_query_server(t, dav_query_app(fake), time.UTC)
	for name, text := range map[string]string{
		"moved": ical_test_object(
			"BEGIN:VEVENT\r\nUID:moved\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:moved\r\nRECURRENCE-ID:20260901T090000Z\r\nDTSTART:20260905T140000Z\r\nDTEND:20260905T150000Z\r\nEND:VEVENT\r\n"),
		"early": ical_test_object(
			"BEGIN:VEVENT\r\nUID:early\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:early\r\nRECURRENCE-ID:20260908T090000Z\r\nDTSTART:20260825T090000Z\r\nDTEND:20260825T100000Z\r\nEND:VEVENT\r\n"),
		"dated": ical_test_object(
			"BEGIN:VEVENT\r\nUID:dated\r\nDTSTART:20260910T090000Z\r\nDTEND:20260910T100000Z\r\nRDATE:20260903T090000Z\r\nEND:VEVENT\r\n"),
		"pair": ical_test_object(
			"BEGIN:VEVENT\r\nUID:first\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:second\r\nDTSTART:20261001T090000Z\r\nDTEND:20261001T100000Z\r\nEND:VEVENT\r\n"),
		"mixed": ical_test_object(
			"BEGIN:VTODO\r\nUID:mixed\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260901T090000Z\r\nEND:VTODO\r\n",
			"BEGIN:VEVENT\r\nUID:mixed\r\nDTSTART:20261001T090000Z\r\nDTEND:20261001T100000Z\r\nEND:VEVENT\r\n"),
		"later": ical_test_object(
			"BEGIN:VEVENT\r\nUID:once\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:weekly\r\nDTSTART:20260902T090000Z\r\nDTEND:20260902T100000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\n"),
	} {
		if status := dav_test_put(t, server, name, text); status != http.StatusCreated {
			t.Fatalf("put %s: %d", name, status)
		}
	}
	for _, c := range []struct {
		name       string
		attributes string
		want       []string
	}{
		{"THE POINT: the day an override moved an event to", `start="20260905T000000Z" end="20260906T000000Z"`, []string{"moved"}},
		{"THE POINT: the day an override moved an occurrence back to, before the series' start", `start="20260825T000000Z" end="20260826T000000Z"`, []string{"early"}},
		{"THE POINT: an extra date before the start", `start="20260903T000000Z" end="20260904T000000Z"`, []string{"dated"}},
		{"THE POINT: a second UID's event, and an event after a to-do", `start="20261001T000000Z" end="20261002T000000Z"`, []string{"mixed", "pair"}},
		{"THE POINT: a second UID's series, the first's event long over", `start="20261014T000000Z" end="20261015T000000Z"`, []string{"later"}},
		{"a day none of them has anything on", `start="20260920T000000Z" end="20260921T000000Z"`, nil},
	} {
		status, names := dav_test_query(t, server, c.attributes)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
	}
}

// A to-do with no start and no due time, as RFC 5545 allows, is taken by a
// PUT, with no times of its own, and found by a to-do range of any day (RFC
// 4791 9.9), which the app is asked for every object for; one due alone by
// the range it is due in. A journal entry with no start is taken too, and in
// no range; an event with no start is still refused.
func TestDavQueryFindsATodoWithNoTimes(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_query_server(t, dav_query_app(fake), time.UTC)
	for _, c := range []struct {
		name   string
		text   string
		status int
	}{
		{"someday", dav_query_object("VTODO", "SUMMARY:Someday\r\n"), http.StatusCreated},
		{"due", dav_query_object("VTODO", "DUE:20260910T170000Z\r\n"), http.StatusCreated},
		{"note", dav_query_object("VJOURNAL", "SUMMARY:Note\r\n"), http.StatusCreated},
		{"nowhen", dav_query_object("VEVENT", "SUMMARY:Nowhen\r\n"), http.StatusBadRequest},
	} {
		if status := dav_test_put(t, server, c.name, c.text); status != c.status {
			t.Errorf("THE POINT: put %s: %d, want %d", c.name, status, c.status)
		}
	}
	for i, function := range fake.calls {
		if a := fake.arguments[i]; function == "dav/put" && a["name"] == "someday" && (a["component"] != "VTODO" || a["start"] != int64(0) || a["finish"] != int64(0) || a["recurring"] != false) {
			t.Errorf("the to-do was put as %v, want a VTODO from 0, open-ended", a)
		}
	}
	for _, c := range []struct {
		name   string
		filter string
		want   []string
	}{
		{"THE POINT: a to-do range years away", `<C:comp-filter name="VTODO"><C:time-range start="20300101T000000Z" end="20300102T000000Z"/></C:comp-filter>`, []string{"someday"}},
		{"THE POINT: a to-do range the due time ends", `<C:comp-filter name="VTODO"><C:time-range start="20260910T000000Z" end="20260910T170000Z"/></C:comp-filter>`, []string{"due", "someday"}},
		{"an event range", `<C:comp-filter name="VEVENT"><C:time-range start="20260910T000000Z" end="20260911T000000Z"/></C:comp-filter>`, nil},
		{"a journal range", `<C:comp-filter name="VJOURNAL"><C:time-range start="20260910T000000Z" end="20260911T000000Z"/></C:comp-filter>`, nil},
		{"every to-do", `<C:comp-filter name="VTODO"/>`, []string{"due", "someday"}},
	} {
		status, names := dav_query_report(t, server, c.filter)
		if status != http.StatusMultiStatus || strings.Join(names, " ") != strings.Join(c.want, " ") {
			t.Errorf("%s: %d %v, want %v", c.name, status, names, c.want)
		}
	}
}

// A calendar-query of more filters than any client sends is refused, and
// each test of one the query does answer is a step of its budget: a body of
// a megabyte held ten thousand filters, each tested against every object.
func TestDavQueryBoundsItsFilters(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_query_server(t, dav_query_app(fake), time.UTC)
	if status := dav_test_put(t, server, "weekly", dav_test_event); status != http.StatusCreated {
		t.Fatalf("put: %d", status)
	}
	filter := `<C:comp-filter name="VEVENT"><C:time-range start="20260907T000000Z" end="20261007T000000Z"/></C:comp-filter>`
	if status, names := dav_query_report(t, server, strings.Repeat(filter, 50)); status != http.StatusMultiStatus || len(names) != 1 {
		t.Errorf("fifty filters: %d %v, want the event", status, names)
	}
	if status, _ := dav_query_report(t, server, strings.Repeat(filter, 120)); status != http.StatusForbidden {
		t.Errorf("THE POINT: 120 filters: %d, want 403", status)
	}

	cal, err := ical_decode(dav_query_object("VEVENT", "DTSTART:20260908T090000Z\r\nDTEND:20260908T100000Z\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	comps := make([]caldav.CompFilter, 5000)
	for i := range comps {
		comps[i] = caldav.CompFilter{Name: ical.CompEvent, Start: time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 10, 7, 0, 0, 0, 0, time.UTC)}
	}
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: comps}}
	budget := ical_budget_query
	if !dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "once.ics", Data: cal}, &budget, time.UTC) {
		t.Fatal("the event did not match its own month")
	}
	if spent := ical_budget_query - budget; spent < 5000 {
		t.Errorf("THE POINT: 5,000 tests of an event that does not recur spent %d steps", spent)
	}
}

// The app is asked for a range at least a second wider each way than the
// query's, for an owner in UTC too: the calendars app shipped as 2.8 keeps an
// object only when it finishes after the range's start, so an event with no
// length at that start, which the query matches, never reached it.
func TestDavQueryWidensTheRangeItAsksFor(t *testing.T) {
	fake := new_dav_fake_app("main")
	server := dav_query_server(t, dav_query_shipped(fake), time.UTC)
	for name, text := range map[string]string{
		"instant":  dav_query_object("VEVENT", "DTSTART:20261201T000000Z\r\n"),
		"touching": dav_query_object("VEVENT", "DTSTART:20261201T000000Z\r\nDTEND:20261201T000000Z\r\n"),
		"before":   dav_query_object("VEVENT", "DTSTART:20261130T230000Z\r\nDTEND:20261201T000000Z\r\n"),
	} {
		if status := dav_test_put(t, server, name, text); status != http.StatusCreated {
			t.Fatalf("put %s: %d", name, status)
		}
	}
	fake.calls, fake.arguments = nil, nil
	status, names := dav_test_query(t, server, `start="20261201T000000Z" end="20261202T000000Z"`)
	if status != http.StatusMultiStatus || strings.Join(names, " ") != "instant touching" {
		t.Errorf("THE POINT: %d %v, want the events with no length at the range's start", status, names)
	}
	for i, function := range fake.calls {
		if function == "dav/objects" && (fake.arguments[i]["start"] != time.Date(2026, 11, 30, 23, 59, 59, 0, time.UTC).Unix() || fake.arguments[i]["finish"] != time.Date(2026, 12, 2, 0, 0, 1, 0, time.UTC).Unix()) {
			t.Errorf("the app was asked for %v, want the range a second wider each way", fake.arguments[i])
		}
	}
}
