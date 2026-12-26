// Mochi server: tests for reading the zones an iCalendar text names.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/zip"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
	"github.com/emersion/go-webdav/caldav"
	sl "go.starlark.net/starlark"
)

// ical_zones_test_berlin is a VTIMEZONE for Europe/Berlin as clients write
// it, with its summer time.
const ical_zones_test_berlin = "BEGIN:VTIMEZONE\r\nTZID:Europe/Berlin\r\n" +
	"BEGIN:DAYLIGHT\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nTZNAME:CEST\r\nDTSTART:19700329T020000\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=-1SU\r\nEND:DAYLIGHT\r\n" +
	"BEGIN:STANDARD\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nTZNAME:CET\r\nDTSTART:19701025T030000\r\nRRULE:FREQ=YEARLY;BYMONTH=10;BYDAY=-1SU\r\nEND:STANDARD\r\n" +
	"END:VTIMEZONE\r\n"

// ical_zones_test_seventh is 7 September 2026 at the given UTC hour and
// minute.
func ical_zones_test_seventh(hour, minute int) time.Time {
	return time.Date(2026, 9, 7, hour, minute, 0, 0, time.UTC)
}

// ical_zones_test_query matches an object against a query for events in
// [from, until).
func ical_zones_test_query(cal *ical.Calendar, from, until time.Time) bool {
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
		Name: ical.CompEvent, Start: from, End: until,
	}}}}
	budget := ical_budget_query
	return dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "z.ics", Data: cal}, &budget, time.UTC)
}

// A date naming a zone no zone source holds is refused without looking for
// it: each name went to the zone files, tens of microseconds, at every read
// past the cache, so an event of 20,000 dates each in a zone of its own, or
// 20,000 events each starting in one, took over half a second a summary, a
// listing or a query. Nor does such a name read the zone sources again, a
// walk of the zone directories, more than once an hour. What is counted is the
// zones loaded and the reads of the sources, not the time taken, which a
// machine under load or the race detector stretches.
func TestIcalZonesOnDatesCostNoLookup(t *testing.T) {
	prefix := fmt.Sprintf("Junk%d", time.Now().UnixNano())
	// Europe/Berlin is loaded, and the sources read, before anything is
	// counted.
	if _, err := ical.LoadLocation("Europe/Berlin"); err != nil {
		t.Fatal(err)
	}
	loads, reads := ical.Lookups()
	for i := 0; i < 100; i++ {
		if _, err := ical.LoadLocation(fmt.Sprintf("%s/p%d", prefix, i)); err == nil {
			t.Fatalf("%s/p%d loaded", prefix, i)
		}
	}
	loaded, read := ical.Lookups()
	if read != reads {
		// Each of the names below would walk the zone directories too,
		// minutes in all.
		t.Fatalf("THE POINT: 100 names no zone source holds read the zone sources %d times", read-reads)
	}
	if loaded != loads {
		t.Errorf("THE POINT: 100 names no zone source holds loaded %d zones", loaded-loads)
	}
	var b strings.Builder
	for i := 0; i < 20000; i++ {
		fmt.Fprintf(&b, "RDATE;TZID=%s/r%d:20260907T090000\r\n", prefix, i)
	}
	dated := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260907T090000\r\nDTEND;TZID=Europe/Berlin:20260907T100000\r\n"+b.String())
	b.Reset()
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	b.WriteString("BEGIN:VEVENT\r\nUID:kept\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/Berlin:20260907T090000\r\nDTEND;TZID=Europe/Berlin:20260907T100000\r\nEND:VEVENT\r\n")
	for i := 0; i < 20000; i++ {
		fmt.Fprintf(&b, "BEGIN:VEVENT\r\nUID:e%d\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=%s/e%d:20260907T090000\r\nEND:VEVENT\r\n", i, prefix, i)
	}
	b.WriteString("END:VCALENDAR\r\n")
	started, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	from, until := ical_zones_test_seventh(0, 0), ical_zones_test_seventh(23, 0)
	for name, cal := range map[string]*ical.Calendar{"20,000 dates": dated, "20,000 events": started} {
		steps := map[string]func(){}
		steps["summary"] = func() {
			if summary := ical_summary(cal); summary == nil || summary["start"] != ical_zones_test_seventh(7, 0).Unix() {
				t.Errorf("%s: the summary = %v", name, summary)
			}
		}
		steps["listing"] = func() {
			if listed := ical_instances(context.Background(), cal, from, until, time.UTC, false); len(listed) != 1 || listed[0].(map[string]any)["start"] != ical_zones_test_seventh(7, 0).Unix() {
				t.Errorf("%s: listed %v", name, listed)
			}
		}
		steps["query"] = func() {
			if !ical_zones_test_query(cal, from, until) {
				t.Errorf("%s: the query did not match", name)
			}
		}
		for step, run := range steps {
			loads, _ := ical.Lookups()
			run()
			if loaded, _ := ical.Lookups(); loaded != loads {
				t.Errorf("THE POINT: %s: the %s loaded %d zones", name, step, loaded-loads)
			}
		}
	}
}

// Every zone in the Go release's zone database loads: package time/tzdata
// builds that database into the binary (main.go), but go-ical refuses a name
// its list of the release's zones lacks wherever the platform's zone
// directories lack it too, as on Windows always, so a Go release adding a zone
// left it refused until the list was written again. go-ical's own test of the
// list is not run with the server's, so the list is checked against the
// release here, and each name loaded as a server loads it.
func TestIcalZonesHoldTheReleases(t *testing.T) {
	if path := os.Getenv("MOCHI_ZONES_RELEASE"); path != "" {
		if root := os.Getenv("GOROOT"); root != "" {
			t.Fatalf("GOROOT is %s", root)
		}
		for _, name := range ical_zones_test_release(t, path) {
			if location, err := ical.LoadLocation(name); err != nil || location.String() != name {
				t.Errorf("THE POINT: without GOROOT, ical.LoadLocation(%q) = %v, %v", name, location, err)
			}
		}
		return
	}
	root := runtime.GOROOT()
	if root == "" {
		out, err := exec.Command("go", "env", "GOROOT").Output()
		if err != nil {
			t.Fatalf("finding the Go release: %v", err)
		}
		root = strings.TrimSpace(string(out))
	}
	path := filepath.Join(root, "lib", "time", "zoneinfo.zip")
	built := map[string]bool{}
	for _, name := range ical.BuiltZones() {
		built[name] = true
	}
	const again = "write the list again: cd third_party/go-ical && MOCHI_ZONE_NAMES=write go test -run TestBuiltNamesAreTheReleases"
	for _, name := range ical_zones_test_release(t, path) {
		if !built[name] {
			t.Errorf("THE POINT: %s, in %s, is not among go-ical's built-in zones; %s", name, path, again)
		}
		delete(built, name)
	}
	for name := range built {
		t.Errorf("%s, among go-ical's built-in zones, is not in %s; %s", name, path, again)
	}
	// go test sets GOROOT, whose copy of the release's zones go-ical reads as
	// a zone source, so here every name is held whatever the list holds; a
	// server has no GOROOT, so the names are loaded in a process without it.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestIcalZonesHoldTheReleases$", "-test.count=1", "-test.timeout=100s")
	for _, variable := range os.Environ() {
		if !strings.HasPrefix(variable, "GOROOT=") {
			command.Env = append(command.Env, variable)
		}
	}
	command.Env = append(command.Env, "MOCHI_ZONES_RELEASE="+path)
	if out, err := command.CombinedOutput(); err != nil {
		t.Errorf("loading the release's zones without GOROOT: %v\n%s", err, out)
	}
}

// ical_zones_test_release lists the zones in the Go release's zone file at
// path, failing the test if it cannot be read.
func ical_zones_test_release(t *testing.T, path string) []string {
	archive, err := zip.OpenReader(path)
	if err != nil {
		t.Fatalf("reading the Go release's zones: %v", err)
	}
	defer archive.Close()
	var names []string
	for _, file := range archive.File {
		if !strings.HasSuffix(file.Name, "/") {
			names = append(names, file.Name)
		}
	}
	if len(names) < 400 {
		t.Fatalf("%s holds %d zones", path, len(names))
	}
	return names
}

// A zone name in another case loads as the zone database spells it, on every
// platform: only a case-insensitive file system (macOS, Windows with
// ZONEINFO) found europe/berlin, so elsewhere an event naming it was refused,
// or moved to the standard offset the calendar's VTIMEZONE gives, an hour off
// all summer. Every spelling is the one zone loaded once, which names itself
// as the database does, so a calendar spelling a zone in thousands of cases
// fills no cache, and a path that is not a zone's name is refused as before.
func TestIcalZonesInAnotherCase(t *testing.T) {
	// A zone met first in another case is loaded as the database spells it:
	// the first built-in zone no test before has loaded, met in lower case.
	met := false
	for _, name := range ical.BuiltZones() {
		loads, _ := ical.Lookups()
		location, err := ical.LoadLocation(strings.ToLower(name))
		if loaded, _ := ical.Lookups(); loaded == loads {
			continue
		}
		met = true
		if err != nil || location.String() != name {
			t.Errorf("THE POINT: ical.LoadLocation(%q), the zone met first in lower case, = %v, %v, want %s", strings.ToLower(name), location, err, name)
		}
		break
	}
	if !met {
		t.Error("every built-in zone was loaded before")
	}
	berlin, err := ical.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	loads, _ := ical.Lookups()
	const spelt = "Europe/Berlin"
	wrong := 0
	for i := 0; i < 1<<12; i++ {
		variant := []byte(spelt)
		letter := 0
		for j, c := range variant {
			if c == '/' {
				continue
			}
			if i&(1<<letter) != 0 {
				variant[j] = c ^ 0x20
			}
			letter++
		}
		if location, err := ical.LoadLocation(string(variant)); err != nil || location != berlin || location.String() != spelt {
			if wrong == 0 {
				t.Errorf("THE POINT: ical.LoadLocation(%q) = %v, %v, want the location loaded for %s", variant, location, err, spelt)
			}
			wrong++
		}
	}
	if wrong > 0 {
		t.Errorf("THE POINT: %d of 4,096 spellings of %s did not give the location loaded for it", wrong, spelt)
	}
	if loaded, _ := ical.Lookups(); loaded != loads {
		t.Errorf("THE POINT: 4,096 spellings of %s loaded %d zones", spelt, loaded-loads)
	}
	for _, name := range []string{"Europe//Berlin", "europe/./berlin", "../zoneinfo/Europe/Berlin", "posix/../Europe/Berlin", "/Europe/Berlin", "Europe/Berlin/", `Europe\Berlin`, "local"} {
		if _, err := ical.LoadLocation(name); err == nil {
			t.Errorf("THE POINT: ical.LoadLocation(%q) loaded", name)
		}
	}
	zone := strings.ReplaceAll(ical_zones_test_berlin, "TZID:Europe/Berlin", "TZID:europe/berlin")
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + zone +
		"BEGIN:VEVENT\r\nUID:b1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=europe/berlin:20260907T090000\r\nDTEND;TZID=EUROPE/BERLIN:20260907T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	if ical_resolve(cal) != cal {
		t.Error("THE POINT: a calendar naming a zone the database holds in another case had it replaced")
	}
	if summary := ical_summary(cal); summary == nil || summary["start"] != ical_zones_test_seventh(7, 0).Unix() || summary["finish"] != ical_zones_test_seventh(8, 0).Unix() {
		t.Errorf("THE POINT: the summary = %v, want 07:00 to 08:00 UTC, in summer time", summary)
	}
	listed := ical_instances(context.Background(), cal, ical_zones_test_seventh(0, 0), ical_zones_test_seventh(23, 0), time.UTC, false)
	if len(listed) != 1 || listed[0].(map[string]any)["start"] != ical_zones_test_seventh(7, 0).Unix() {
		t.Errorf("THE POINT: listed %v, want one occurrence at 07:00 UTC", listed)
	}
	if !ical_zones_test_query(cal, ical_zones_test_seventh(7, 0), ical_zones_test_seventh(7, 30)) {
		t.Error("THE POINT: the query did not match the event's first half hour")
	}
}

// Every name a calendar gives is judged on its own: past the first hundred
// names met, a zone the database holds was read as unknown, so one the
// calendar also defined in a VTIMEZONE was moved to its standard offset, an
// hour off all summer, and which names came first followed map order.
func TestIcalResolveJudgesEveryName(t *testing.T) {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	for i := 0; i < 150; i++ {
		fmt.Fprintf(&b, "X-NAMED;TZID=Nowhere/Junk%d:v\r\n", i)
	}
	b.WriteString(ical_zones_test_berlin)
	b.WriteString("BEGIN:VEVENT\r\nUID:b1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/Berlin:20260907T090000\r\nDTEND;TZID=Europe/Berlin:20260907T100000\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	cal, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	if ical_resolve(cal) != cal {
		t.Error("THE POINT: a calendar whose only unknown names have nothing to replace them was copied")
	}
	if summary := ical_summary(cal); summary == nil || summary["start"] != ical_zones_test_seventh(7, 0).Unix() {
		t.Errorf("THE POINT: the summary = %v, want the start at 07:00 UTC, in summer time", summary)
	}
	listed := ical_instances(context.Background(), cal, ical_zones_test_seventh(0, 0), ical_zones_test_seventh(23, 0), time.UTC, false)
	if len(listed) != 1 || listed[0].(map[string]any)["start"] != ical_zones_test_seventh(7, 0).Unix() {
		t.Errorf("THE POINT: listed %v, want one occurrence at 07:00 UTC", listed)
	}
	if !ical_zones_test_query(cal, ical_zones_test_seventh(7, 0), ical_zones_test_seventh(7, 30)) {
		t.Error("THE POINT: the query did not match the event's first half hour")
	}
	if ical_zones_test_query(cal, ical_zones_test_seventh(8, 0), ical_zones_test_seventh(8, 30)) {
		t.Error("the query matched the half hour after the event")
	}
}

// A zone name the database cannot load is resolved in a calendar that leaves
// out a property RFC 5545 requires: the copy resolved was written out and read
// back, which go-ical's encoder refuses for a VEVENT without DTSTAMP or a
// VCALENDAR without PRODID, so such an event in a Windows zone had no summary
// and was not listed, and mochi.ical.resolve handed its names over as written.
func TestIcalResolveWithoutRequiredProperties(t *testing.T) {
	const windows = "W. Europe Standard Time"
	event := func(stamp, zone string) string {
		return "BEGIN:VEVENT\r\nUID:w1\r\n" + stamp + "DTSTART;TZID=" + zone + ":20260907T090000\r\nDTEND;TZID=" + zone + ":20260907T100000\r\nEND:VEVENT\r\n"
	}
	const stamp = "DTSTAMP:20260901T000000Z\r\n"
	const office = "BEGIN:VTIMEZONE\r\nTZID:Office Time\r\nBEGIN:STANDARD\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0200\r\nDTSTART:19700101T000000\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n"
	const nameless = "BEGIN:VTIMEZONE\r\nBEGIN:STANDARD\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0100\r\nDTSTART:19700101T000000\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n"
	head := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n"
	for _, c := range []struct {
		name, text, zone, start string
	}{
		{"no DTSTAMP, a Windows zone", head + event("", windows) + "END:VCALENDAR\r\n", windows, "DTSTART;TZID=Europe/Berlin:20260907T090000"},
		{"no PRODID, a Windows zone", "BEGIN:VCALENDAR\r\nVERSION:2.0\r\n" + event(stamp, windows) + "END:VCALENDAR\r\n", windows, "DTSTART;TZID=Europe/Berlin:20260907T090000"},
		{"no DTSTAMP, a zone the calendar defines", head + office + event("", "Office Time") + "END:VCALENDAR\r\n", "Office Time", "DTSTART:20260907T070000Z"},
		{"a VTIMEZONE without TZID", head + nameless + event(stamp, windows) + "END:VCALENDAR\r\n", windows, "DTSTART;TZID=Europe/Berlin:20260907T090000"},
	} {
		cal, err := ical_decode(c.text)
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if summary := ical_summary(cal); summary == nil || summary["start"] != ical_zones_test_seventh(7, 0).Unix() || summary["finish"] != ical_zones_test_seventh(8, 0).Unix() {
			t.Errorf("THE POINT: %s: the summary = %v, want 07:00 to 08:00 UTC", c.name, summary)
		}
		listed := ical_instances(context.Background(), cal, ical_zones_test_seventh(0, 0), ical_zones_test_seventh(23, 0), time.UTC, false)
		if len(listed) != 1 || listed[0].(map[string]any)["start"] != ical_zones_test_seventh(7, 0).Unix() {
			t.Errorf("THE POINT: %s: listed %v, want one occurrence at 07:00 UTC", c.name, listed)
		}
		if !ical_zones_test_query(cal, ical_zones_test_seventh(7, 0), ical_zones_test_seventh(7, 30)) {
			t.Errorf("%s: the query did not match the event's first half hour", c.name)
		}
		resolve := sl.NewBuiltin("mochi.ical.resolve", api_ical_resolve)
		value, err := api_ical_resolve(ical_test_thread(), resolve, sl.Tuple{sl.String(c.text)}, nil)
		if text, ok := value.(sl.String); err != nil || !ok || !strings.Contains(string(text), c.start+"\r\n") {
			t.Errorf("THE POINT: %s: mochi.ical.resolve = %v, %v, want %s", c.name, value, err, c.start)
		}
		if got := cal.Children[len(cal.Children)-1].Props.Get(ical.PropDateTimeStart).Params.Get(ical.ParamTimezoneID); got != c.zone {
			t.Errorf("%s: resolving changed the calendar read: its start is in %q", c.name, got)
		}
	}
}

// A series in a zone only its VTIMEZONE defines ends where its UNTIL says, on
// that zone's clock: its start is rewritten to UTC at the zone's offset, and an
// UNTIL without Z, or a date, was read in UTC instead. West of UTC the last
// occurrence fell after the UNTIL read that way and was lost; east of it a
// date UNTIL ran to the end of the day in UTC and let in the next day's.
func TestIcalResolveReadsUntilInTheDefinedZone(t *testing.T) {
	zone := func(name, offset string) string {
		return "BEGIN:VTIMEZONE\r\nTZID:" + name + "\r\nBEGIN:STANDARD\r\nTZOFFSETFROM:" + offset + "\r\nTZOFFSETTO:" + offset + "\r\nDTSTART:19700101T000000\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n"
	}
	head := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + zone("Office West", "-0500") + zone("Office East", "+1000")
	event := func(uid, name, until string) string {
		return "BEGIN:VEVENT\r\nUID:" + uid + "\r\nDTSTAMP:20240301T000000Z\r\nDTSTART;TZID=" + name + ":20240308T090000\r\nDURATION:PT1H\r\nRRULE:FREQ=DAILY;UNTIL=" + until + "\r\nEND:VEVENT\r\n"
	}
	for _, c := range []struct {
		name, zone, until string
		want              []time.Time
	}{
		// 09:00 at -05:00 is 14:00 in UTC, so the 10th's falls after an
		// UNTIL of 09:00 read in UTC.
		{"a local UNTIL west of UTC", "Office West", "20240310T090000", []time.Time{
			time.Date(2024, 3, 8, 14, 0, 0, 0, time.UTC), time.Date(2024, 3, 9, 14, 0, 0, 0, time.UTC), time.Date(2024, 3, 10, 14, 0, 0, 0, time.UTC)}},
		{"a date UNTIL west of UTC", "Office West", "20240310", []time.Time{
			time.Date(2024, 3, 8, 14, 0, 0, 0, time.UTC), time.Date(2024, 3, 9, 14, 0, 0, 0, time.UTC), time.Date(2024, 3, 10, 14, 0, 0, 0, time.UTC)}},
		// 09:00 at +10:00 is 23:00 the day before in UTC, so the 11th's
		// falls before the 10th's end read in UTC.
		{"a date UNTIL east of UTC", "Office East", "20240310", []time.Time{
			time.Date(2024, 3, 7, 23, 0, 0, 0, time.UTC), time.Date(2024, 3, 8, 23, 0, 0, 0, time.UTC), time.Date(2024, 3, 9, 23, 0, 0, 0, time.UTC)}},
	} {
		cal, err := ical_decode(head + event("u1", c.zone, c.until) + "END:VCALENDAR\r\n")
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		var got []time.Time
		for _, listed := range ical_instances(context.Background(), cal, time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 3, 20, 0, 0, 0, 0, time.UTC), time.UTC, false) {
			got = append(got, time.Unix(listed.(map[string]any)["start"].(int64), 0).UTC())
		}
		if !slices.EqualFunc(got, c.want, time.Time.Equal) {
			t.Errorf("THE POINT: %s: occurrences %v, want %v", c.name, got, c.want)
		}
		last := c.want[len(c.want)-1]
		if !ical_zones_test_query(cal, last, last.Add(30*time.Minute)) {
			t.Errorf("THE POINT: %s: the query did not match the last occurrence, at %v", c.name, last)
		}
		if next := last.Add(24 * time.Hour); ical_zones_test_query(cal, next, next.Add(30*time.Minute)) {
			t.Errorf("THE POINT: %s: the query matched the day after the last occurrence, at %v", c.name, next)
		}
	}
}

// A name a calendar defines with the daylight-saving rule a zone the database
// knows keeps now reads as that zone, as Outlook's own copies of a zone are
// written: a weekly 09:00 keeps 09:00 in summer, where its standard offset
// alone read it an hour out, and an edit wrote that offset back. A name whose
// rule no known zone keeps still reads at its standard offset.
func TestIcalResolveMatchesAKnownZonesRule(t *testing.T) {
	custom := strings.Replace(ical_zones_test_berlin, "TZID:Europe/Berlin", "TZID:Customized Time Zone", 1)
	resolve := func(zone string) ical.Prop {
		t.Helper()
		text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + zone +
			"BEGIN:VEVENT\r\nUID:c1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Customized Time Zone:20260706T090000\r\n" +
			"DTEND;TZID=Customized Time Zone:20260706T100000\r\nRRULE:FREQ=WEEKLY\r\nSUMMARY:Standup\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
		cal, err := ical_decode(text)
		if err != nil {
			t.Fatal(err)
		}
		for _, child := range ical_resolve(cal).Children {
			if child.Name == ical.CompEvent {
				return *child.Props.Get(ical.PropDateTimeStart)
			}
		}
		t.Fatal("no event")
		return ical.Prop{}
	}

	start := resolve(custom)
	zone := start.Params.Get(ical.ParamTimezoneID)
	loc, err := time.LoadLocation(zone)
	if err != nil || start.Value != "20260706T090000" {
		t.Fatalf("custom zone keeping Berlin's rule read as %q %q (%v)", zone, start.Value, err)
	}
	if _, offset := time.Date(2026, 7, 6, 9, 0, 0, 0, loc).Zone(); offset != 2*3600 {
		t.Fatalf("%s is %d seconds east in July, want summer time", zone, offset)
	}

	odd := strings.NewReplacer("BYMONTH=3", "BYMONTH=2", "BYMONTH=10", "BYMONTH=11").Replace(custom)
	if fixed := resolve(odd); fixed.Params.Get(ical.ParamTimezoneID) != "" || fixed.Value != "20260706T080000Z" {
		t.Fatalf("custom zone keeping no known rule read as %q %q, want its standard offset in UTC", fixed.Params.Get(ical.ParamTimezoneID), fixed.Value)
	}

	// Where several zones keep a rule now, the one that kept it longest, by
	// the first Windows name where several kept it as long: Grand Turk keeps
	// New York's rule but kept standard time all year until 2018, Chisinau
	// has kept Kyiv's since 2022, and Indianapolis and Hobart have kept New
	// York's and Sydney's as long as they have.
	outlook := func(standard, daylight, from, to string, standard_day, daylight_day string) string {
		return "BEGIN:VTIMEZONE\r\nTZID:Customized Time Zone\r\n" +
			"BEGIN:STANDARD\r\nDTSTART:16010101T" + standard + "\r\nTZOFFSETFROM:" + to + "\r\nTZOFFSETTO:" + from + "\r\nRRULE:FREQ=YEARLY;INTERVAL=1;" + standard_day + "\r\nEND:STANDARD\r\n" +
			"BEGIN:DAYLIGHT\r\nDTSTART:16010101T" + daylight + "\r\nTZOFFSETFROM:" + from + "\r\nTZOFFSETTO:" + to + "\r\nRRULE:FREQ=YEARLY;INTERVAL=1;" + daylight_day + "\r\nEND:DAYLIGHT\r\n" +
			"END:VTIMEZONE\r\n"
	}
	for want, zone := range map[string]string{
		"America/New_York":    outlook("020000", "020000", "-0500", "-0400", "BYDAY=1SU;BYMONTH=11", "BYDAY=2SU;BYMONTH=3"),
		"America/Los_Angeles": outlook("020000", "020000", "-0800", "-0700", "BYDAY=1SU;BYMONTH=11", "BYDAY=2SU;BYMONTH=3"),
		"Australia/Sydney":    outlook("030000", "020000", "+1000", "+1100", "BYDAY=1SU;BYMONTH=4", "BYDAY=1SU;BYMONTH=10"),
		"Europe/Kyiv":         outlook("040000", "030000", "+0200", "+0300", "BYDAY=-1SU;BYMONTH=10", "BYDAY=-1SU;BYMONTH=3"),
	} {
		if got := resolve(zone).Params.Get(ical.ParamTimezoneID); got != want {
			t.Errorf("THE POINT: custom zone keeping %s's rule read as %q", want, got)
		}
	}
}

// A name a calendar defines with a rule no known zone keeps is matched once,
// however many properties name it, as each match reads every part of the
// zone.
func TestIcalResolveMatchesEachNameOnce(t *testing.T) {
	var parts, exclusions strings.Builder
	for i := 0; i < 60; i++ {
		fmt.Fprintf(&parts, "BEGIN:STANDARD\r\nDTSTART:%d0101T000000\r\nTZOFFSETFROM:+0130\r\nTZOFFSETTO:+0130\r\nEND:STANDARD\r\n", 1900+i)
		fmt.Fprintf(&exclusions, "EXDATE;TZID=Odd:2026%02d%02dT090000\r\n", 2+i/28, 1+i%28)
	}
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VTIMEZONE\r\nTZID:Odd\r\n" + parts.String() + "END:VTIMEZONE\r\n" +
		"BEGIN:VEVENT\r\nUID:o1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Odd:20260101T090000\r\nRRULE:FREQ=DAILY\r\n" + exclusions.String() +
		"SUMMARY:Odd\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	asked := 0
	defer func(saved func(*ical.Component) (string, bool)) { ical_matcher = saved }(ical_matcher)
	ical_matcher = func(zone *ical.Component) (string, bool) {
		asked++
		return ical_matched(zone)
	}
	resolved := ical_resolve(cal)
	if asked != 1 {
		t.Errorf("THE POINT: a name 61 properties name was matched %d times, want once", asked)
	}
	for _, child := range resolved.Children {
		if child.Name == ical.CompEvent {
			if start := child.Props.Get(ical.PropDateTimeStart); start.Value != "20260101T073000Z" {
				t.Errorf("the start read as %q, want its standard offset in UTC", start.Value)
			}
		}
	}
}
