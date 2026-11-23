// Mochi server: iCalendar API tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
	sl "go.starlark.net/starlark"
)

const ical_test_weekly = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
	"BEGIN:VEVENT\r\nUID:w1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/London:20260901T090000\r\nDTEND;TZID=Europe/London:20260901T100000\r\nSUMMARY:Weekly\r\nRRULE:FREQ=WEEKLY\r\nEXDATE;TZID=Europe/London:20260915T090000\r\nEND:VEVENT\r\n" +
	"BEGIN:VEVENT\r\nUID:w1\r\nRECURRENCE-ID;TZID=Europe/London:20260922T090000\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/London:20260922T100000\r\nDTEND;TZID=Europe/London:20260922T110000\r\nSUMMARY:Weekly (moved)\r\nEND:VEVENT\r\n" +
	"BEGIN:VEVENT\r\nUID:d1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;VALUE=DATE:20260910\r\nSUMMARY:Holiday\r\nEND:VEVENT\r\n" +
	"END:VCALENDAR\r\n"

func ical_test_thread() *sl.Thread {
	return &sl.Thread{Name: "test"}
}

func TestIcalInstancesExpandWithExceptionsAndOverrides(t *testing.T) {
	cal, err := ical_decode(ical_test_weekly)
	if err != nil {
		t.Fatal(err)
	}
	london, _ := time.LoadLocation("Europe/London")
	from := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	until := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	instances := ical_instances(cal, from, until, london, false)

	var got []string
	for _, item := range instances {
		m := item.(map[string]any)
		got = append(got, m["uid"].(string)+"@"+time.Unix(m["start"].(int64), 0).In(london).Format("01-02 15:04")+" "+m["summary"].(string))
	}
	want := []string{
		"w1@09-01 09:00 Weekly",
		"w1@09-08 09:00 Weekly",
		"d1@09-10 00:00 Holiday",
		"w1@09-22 10:00 Weekly (moved)",
		"w1@09-29 09:00 Weekly",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("instances:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	holiday := instances[2].(map[string]any)
	if holiday["allday"] != true || holiday["date"] != "2026-09-10" || holiday["finish"].(int64)-holiday["start"].(int64) != 86400 {
		t.Fatalf("all-day instance: %+v", holiday)
	}
	moved := instances[3].(map[string]any)
	if moved["exception"] != true || moved["recurring"] != true {
		t.Fatalf("override instance: %+v", moved)
	}
	// The override names the occurrence it replaces, not the one it moved to.
	if moved["occurrence"] != time.Date(2026, 9, 22, 9, 0, 0, 0, london).Unix() {
		t.Fatalf("override occurrence = %v", moved["occurrence"])
	}
	for _, item := range instances {
		m := item.(map[string]any)
		if _, named := m["occurrence"]; named && m["exception"] != true {
			t.Fatalf("an occurrence that is no override names one: %+v", m)
		}
	}

	// A range that starts inside an occurrence still sees it.
	partial := ical_instances(cal, time.Date(2026, 9, 1, 8, 30, 0, 0, time.UTC), time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC), london, false)
	if len(partial) != 1 {
		t.Fatalf("overlapping range: %d instances", len(partial))
	}
}

// A whole-day override moved to another day names the day it replaces, at
// that day's midnight in the zone the listing reads days in, as its start is.
func TestIcalInstancesNameTheDayAWholeDayOverrideReplaces(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:a1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;VALUE=DATE:20260907\r\nDTEND;VALUE=DATE:20260908\r\nSUMMARY:Bins\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:a1\r\nRECURRENCE-ID;VALUE=DATE:20260914\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;VALUE=DATE:20260916\r\nDTEND;VALUE=DATE:20260917\r\nSUMMARY:Bins (late)\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	york, _ := time.LoadLocation("America/New_York")
	instances := ical_instances(cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), york, false)
	var moved map[string]any
	for _, item := range instances {
		if m := item.(map[string]any); m["exception"] == true {
			moved = m
		}
	}
	if moved == nil || moved["date"] != "2026-09-16" {
		t.Fatalf("override: %+v", moved)
	}
	if moved["occurrence"] != time.Date(2026, 9, 14, 0, 0, 0, 0, york).Unix() {
		t.Fatalf("override occurrence = %v", moved["occurrence"])
	}
}

func TestIcalSummaryReadsTheShadowColumns(t *testing.T) {
	cal, err := ical_decode(ical_test_weekly)
	if err != nil {
		t.Fatal(err)
	}
	summary := ical_summary(cal)
	if summary["uid"] != "w1" || summary["summary"] != "Weekly" || summary["recurring"] != true || summary["finish"] != int64(0) || summary["allday"] != false {
		t.Fatalf("summary = %+v", summary)
	}
	if summary["start"] != time.Date(2026, 9, 1, 8, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("start = %v", summary["start"])
	}
}

func TestIcalParseAndFormatRoundTrip(t *testing.T) {
	parse := sl.NewBuiltin("mochi.ical.parse", api_ical_parse)
	tree, err := api_ical_parse(ical_test_thread(), parse, sl.Tuple{sl.String(ical_test_weekly)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	top := sl_decode(tree).(map[string]any)
	if top["name"] != "VCALENDAR" || len(top["components"].([]any)) != 3 {
		t.Fatalf("tree = %+v", top)
	}
	event := top["components"].([]any)[0].(map[string]any)
	var tzid any
	for _, p := range event["properties"].([]any) {
		m := p.(map[string]any)
		if m["name"] == "DTSTART" {
			tzid = m["params"].(map[string]any)["TZID"]
		}
	}
	if list, ok := tzid.([]any); !ok || len(list) != 1 || list[0] != "Europe/London" {
		t.Fatalf("DTSTART TZID = %v", tzid)
	}

	format := sl.NewBuiltin("mochi.ical.format", api_ical_format)
	text, err := api_ical_format(ical_test_thread(), format, sl.Tuple{tree}, nil)
	if err != nil {
		t.Fatal(err)
	}
	out := string(text.(sl.String))
	if !strings.Contains(out, "DTSTART;TZID=Europe/London:20260901T090000\r\n") || !strings.Contains(out, "RRULE:FREQ=WEEKLY\r\n") {
		t.Fatalf("formatted:\n%s", out)
	}
	if _, err := api_ical_parse(ical_test_thread(), parse, sl.Tuple{sl.String("not a calendar")}, nil); err != nil {
		t.Fatalf("unparsable text should yield None, not an error: %v", err)
	}

	instances := sl.NewBuiltin("mochi.ical.instances", api_ical_instances)
	value, err := api_ical_instances(ical_test_thread(), instances, sl.Tuple{sl.String(ical_test_weekly)}, []sl.Tuple{
		{sl.String("start"), sl.MakeInt64(time.Date(2026, 9, 20, 0, 0, 0, 0, time.UTC).Unix())},
		{sl.String("finish"), sl.MakeInt64(time.Date(2026, 9, 27, 0, 0, 0, 0, time.UTC).Unix())},
	})
	if err != nil {
		t.Fatal(err)
	}
	list := sl_decode(value).([]any)
	if len(list) != 1 || list[0].(map[string]any)["summary"] != "Weekly (moved)" {
		t.Fatalf("instances = %+v", list)
	}
}

func TestVcardFormat(t *testing.T) {
	format := sl.NewBuiltin("mochi.vcard.format", api_vcard_format)
	properties := sl.NewList([]sl.Value{sl_encode(map[string]any{"name": "FN", "params": map[string]any{}, "value": "Ada"})})
	value, err := api_vcard_format(ical_test_thread(), format, sl.Tuple{properties}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(value.(sl.String)), "FN:Ada\r\n") {
		t.Fatalf("formatted: %q", value)
	}
}

func TestTimeIcalFormat(t *testing.T) {
	stamp := time.Date(2026, 9, 18, 9, 30, 0, 0, time.UTC).Unix()
	local := sl.NewBuiltin("mochi.time.local", api_time_local)
	value, err := api_time_local(ical_test_thread(), local, sl.Tuple{sl.MakeInt64(stamp), sl.String("ical")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(value.(sl.String)) != "20260918T093000Z" {
		t.Fatalf("local ical = %q", value)
	}
	parse := sl.NewBuiltin("mochi.time.parse", api_time_parse)
	for _, c := range []struct {
		text string
		want int64
	}{
		{"20260918T093000Z", stamp},
		{"20260918", time.Date(2026, 9, 18, 0, 0, 0, 0, time.UTC).Unix()},
	} {
		value, err := api_time_parse(ical_test_thread(), parse, sl.Tuple{sl.String(c.text), sl.String("ical")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := value.(sl.Int).Int64()
		if got != c.want {
			t.Errorf("parse(%q) = %d, want %d", c.text, got, c.want)
		}
	}
	value, _ = api_time_parse(ical_test_thread(), parse, sl.Tuple{sl.String("tomorrow"), sl.String("ical")}, nil)
	if value != sl.None {
		t.Errorf("parse of a non-time should be None, got %v", value)
	}
}

func TestIcalInstancesStopOnARunawayRule(t *testing.T) {
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:r1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:19700101T000000Z\r\nDTEND:19700101T000001Z\r\nRRULE:FREQ=SECONDLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	began := time.Now()
	ical_instances(cal, time.Time{}, time.Time{}, time.UTC, false)
	ical_instances(cal, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC), time.UTC, false)
	if elapsed := time.Since(began); elapsed > 5*time.Second {
		t.Fatalf("expansion took %s", elapsed)
	}
	steps := ical_budget_object
	if ical_query_for(cal, &steps).matches(cal.Children[0], nil, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)) || steps != 0 {
		t.Fatalf("a secondly rule from 1970 matched, or left %d steps unspent", steps)
	}
	weekly, _ := ical_decode(ical_test_weekly)
	if !ical_test_match(weekly, weekly.Children[0], nil, time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 5, 0, 0, 0, 0, time.UTC)) {
		t.Fatal("a weekly rule did not match a week it falls in")
	}
}

// ical_test_match is the time-range test of one component of a calendar,
// given an object's budget.
func ical_test_match(cal *ical.Calendar, comp *ical.Component, prop *ical.Prop, from, until time.Time) bool {
	steps := ical_budget_object
	return ical_query_for(cal, &steps).matches(comp, prop, from, until)
}

// A rule that never matches is walked within the budget, not to the year
// 9999: each of these took from minutes to hours, or for ever, in one call.
func TestIcalInstancesBoundARuleThatNeverMatches(t *testing.T) {
	for _, rule := range []string{
		"FREQ=SECONDLY;BYSETPOS=2",
		"FREQ=SECONDLY;BYSETPOS=2;COUNT=1",
		"FREQ=MINUTELY;BYSETPOS=2;UNTIL=20270101T000000Z",
		"FREQ=DAILY;BYMONTH=2;BYMONTHDAY=30",
		"FREQ=HOURLY;INTERVAL=24;BYHOUR=5",
	} {
		cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:r1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260101T000000Z\r\nDTEND:20260101T010000Z\r\nRRULE:" + rule + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
		if err != nil {
			t.Fatal(err)
		}
		began := time.Now()
		if got := ical_instances(cal, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC), time.UTC, false); len(got) != 0 {
			t.Errorf("%s: %d occurrences", rule, len(got))
		}
		if ical_test_match(cal, cal.Children[0], nil, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Time{}) {
			t.Errorf("%s: matched", rule)
		}
		if elapsed := time.Since(began); elapsed > 5*time.Second {
			t.Errorf("%s: took %s", rule, elapsed)
		}
	}
}

// ical_query is the CalDAV time-range test: a range open at either end, an
// occurrence that began before the range, dates written as a comma list or a
// period, dates with no rule, and a property's own value.
func TestIcalMatchTimeRanges(t *testing.T) {
	day := func(d int) time.Time { return time.Date(2026, 9, d, 0, 0, 0, 0, time.UTC) }
	event := func(body string) *ical.Calendar {
		t.Helper()
		cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:m1\r\nDTSTAMP:20260901T120000Z\r\n" + body + "END:VEVENT\r\nEND:VCALENDAR\r\n")
		if err != nil {
			t.Fatal(err)
		}
		return cal
	}
	// Weekly on Mondays from 7 September, four times: 7, 14, 21 and 28.
	weekly := event("DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\n")
	listed := event("DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEXDATE:20260914T090000Z,20260921T090000Z\r\n")
	dates := event("DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRDATE:20260917T090000Z\r\n")
	period := event("DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRDATE;VALUE=PERIOD:20260917T090000Z/PT48H\r\n")
	long := event("DTSTART:20260906T220000Z\r\nDTEND:20260907T020000Z\r\n")
	unreadable := event("DTSTART:yesterday\r\n")
	for _, c := range []struct {
		name  string
		cal   *ical.Calendar
		from  time.Time
		until time.Time
		want  bool
	}{
		{"start only, from the third week", weekly, day(20), time.Time{}, true},
		{"start only, after the last occurrence", weekly, day(29), time.Time{}, false},
		{"end only, before the first", weekly, time.Time{}, day(6), false},
		{"end only, after the first", weekly, time.Time{}, day(8), true},
		{"a week between two occurrences", weekly, day(15), day(21), false},
		{"a comma list excludes the second week", listed, day(14), day(15), false},
		{"a comma list excludes the third week", listed, day(21), day(22), false},
		{"a comma list keeps the first week", listed, day(7), day(8), true},
		{"a date with no rule", dates, day(17), day(18), true},
		{"the start of an event with dates and no rule", dates, day(7), day(8), true},
		{"between a date with no rule and the start", dates, day(10), day(11), false},
		{"inside a period, after the event's own length", period, day(18), day(19), true},
		{"after a period", period, day(20), day(21), false},
		{"an event that began before the range", long, day(7), day(8), true},
		{"an event that ended at the range's start", long, time.Date(2026, 9, 7, 2, 0, 0, 0, time.UTC), day(8), false},
		{"a start that cannot be read", unreadable, time.Time{}, time.Time{}, false},
	} {
		if got := ical_test_match(c.cal, c.cal.Children[0], nil, c.from, c.until); got != c.want {
			t.Errorf("%s: matched %v, want %v", c.name, got, c.want)
		}
	}
	// A property filter's range reads the property: DTSTAMP is on 1 September.
	stamp := weekly.Children[0].Props.Get(ical.PropDateTimeStamp)
	if !ical_test_match(weekly, weekly.Children[0], stamp, day(1), day(2)) || ical_test_match(weekly, weekly.Children[0], stamp, day(2), time.Time{}) {
		t.Error("a DTSTAMP time-range was not read from the property")
	}
}

// ical_test_component is a calendar holding one component of the given
// name and properties.
func ical_test_component(t *testing.T, name string, body string) *ical.Calendar {
	t.Helper()
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:" + name + "\r\nUID:q1\r\nDTSTAMP:20260901T000000Z\r\n" + body + "END:" + name + "\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	return cal
}

// Each component overlaps a range by the rule RFC 4791 9.9 gives it: an event
// by its end, duration or day; a to-do by its start, duration, due time,
// completion or creation; a journal entry by its start; free-busy time by its
// span or its periods.
func TestIcalQueryFollowsEachComponentsRule(t *testing.T) {
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 9, day, hour, minute, 0, 0, time.UTC) }
	open := time.Time{}
	for _, c := range []struct {
		name  string
		kind  string
		body  string
		from  time.Time
		until time.Time
		want  bool
	}{
		{"THE POINT: an event ending as it starts, at the range's start", "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T090000Z\r\n", at(7, 9, 0), at(7, 10, 0), true},
		{"an event ending as it starts, at the range's end", "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T090000Z\r\n", at(7, 8, 0), at(7, 9, 0), false},
		{"a whole day ending as it starts, on its day", "VEVENT", "DTSTART;VALUE=DATE:20260907\r\nDTEND;VALUE=DATE:20260907\r\n", at(7, 0, 0), at(8, 0, 0), true},
		{"an event ending as it starts, inside the range", "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T090000Z\r\n", at(7, 8, 0), at(7, 10, 0), true},
		{"an event of no duration, at the range's start", "VEVENT", "DTSTART:20260907T090000Z\r\nDURATION:PT0S\r\n", at(7, 9, 0), at(7, 10, 0), true},
		{"an event with an hour's duration, begun before", "VEVENT", "DTSTART:20260907T090000Z\r\nDURATION:PT1H\r\n", at(7, 9, 30), at(7, 11, 0), true},
		{"an event with neither end, at the range's start", "VEVENT", "DTSTART:20260907T090000Z\r\n", at(7, 9, 0), at(7, 10, 0), true},
		{"a whole day with neither end, at noon", "VEVENT", "DTSTART;VALUE=DATE:20260907\r\n", at(7, 12, 0), at(7, 13, 0), true},
		{"a whole day with neither end, the next day", "VEVENT", "DTSTART;VALUE=DATE:20260907\r\n", at(8, 0, 0), at(8, 1, 0), false},

		{"THE POINT: a to-do from its start until due, in between", "VTODO", "DTSTART:20260907T090000Z\r\nDUE:20260909T090000Z\r\n", at(8, 0, 0), at(8, 1, 0), true},
		{"a to-do from its start until due, after", "VTODO", "DTSTART:20260907T090000Z\r\nDUE:20260909T090000Z\r\n", at(9, 10, 0), open, false},
		{"a to-do with a duration, at its end", "VTODO", "DTSTART:20260907T090000Z\r\nDURATION:PT2H\r\n", at(7, 11, 0), at(7, 12, 0), true},
		{"a to-do with a duration, after its end", "VTODO", "DTSTART:20260907T090000Z\r\nDURATION:PT2H\r\n", at(7, 11, 1), at(7, 12, 0), false},
		{"a to-do with a start alone, before it", "VTODO", "DTSTART:20260907T090000Z\r\n", at(7, 8, 0), at(7, 9, 0), false},
		{"a to-do with a start alone, from it", "VTODO", "DTSTART:20260907T090000Z\r\n", at(7, 9, 0), at(7, 10, 0), true},
		{"THE POINT: a to-do due alone, ending when it is due", "VTODO", "DUE:20260910T170000Z\r\n", at(10, 0, 0), at(10, 17, 0), true},
		{"a to-do due alone, after", "VTODO", "DUE:20260910T170000Z\r\n", at(10, 17, 0), open, false},
		{"a to-do created and completed, between", "VTODO", "CREATED:20260901T000000Z\r\nCOMPLETED:20260905T000000Z\r\n", at(3, 0, 0), at(4, 0, 0), true},
		{"a to-do created and completed, after", "VTODO", "CREATED:20260901T000000Z\r\nCOMPLETED:20260905T000000Z\r\n", at(6, 0, 0), at(7, 0, 0), false},
		{"a to-do completed alone, at it", "VTODO", "COMPLETED:20260905T000000Z\r\n", at(5, 0, 0), at(5, 0, 0), true},
		{"a to-do completed alone, before", "VTODO", "COMPLETED:20260905T000000Z\r\n", at(3, 0, 0), at(4, 0, 0), false},
		{"a to-do created alone, a range ending later", "VTODO", "CREATED:20260901T000000Z\r\n", at(2, 0, 0), at(3, 0, 0), true},
		{"a to-do created alone, a range ending first", "VTODO", "CREATED:20260905T000000Z\r\n", at(2, 0, 0), at(3, 0, 0), false},
		{"a to-do with no times overlaps every range", "VTODO", "SUMMARY:Someday\r\n", at(2, 0, 0), at(3, 0, 0), true},
		{"a recurring to-do, a later occurrence", "VTODO", "DTSTART:20260907T090000Z\r\nDUE:20260907T100000Z\r\nRRULE:FREQ=DAILY;COUNT=5\r\n", at(10, 9, 30), at(10, 9, 40), true},

		{"a journal entry at a time, in the range", "VJOURNAL", "DTSTART:20260907T090000Z\r\n", at(7, 9, 0), at(7, 10, 0), true},
		{"a journal entry at a time, before it", "VJOURNAL", "DTSTART:20260907T090000Z\r\n", at(7, 9, 1), at(7, 10, 0), false},
		{"a journal entry for a day, at noon", "VJOURNAL", "DTSTART;VALUE=DATE:20260907\r\n", at(7, 12, 0), at(7, 13, 0), true},
		{"a journal entry with no start", "VJOURNAL", "SUMMARY:Notes\r\n", open, open, false},

		{"free-busy time by its span", "VFREEBUSY", "DTSTART:20260907T000000Z\r\nDTEND:20260914T000000Z\r\n", at(14, 0, 0), at(15, 0, 0), true},
		{"free-busy time by its span, after", "VFREEBUSY", "DTSTART:20260907T000000Z\r\nDTEND:20260914T000000Z\r\n", at(14, 0, 1), at(15, 0, 0), false},
		{"THE POINT: free-busy time by a period", "VFREEBUSY", "FREEBUSY:20260907T090000Z/20260907T100000Z,20260908T090000Z/PT1H\r\n", at(8, 9, 30), at(8, 9, 45), true},
		{"free-busy time between its periods", "VFREEBUSY", "FREEBUSY:20260907T090000Z/20260907T100000Z,20260908T090000Z/PT1H\r\n", at(7, 11, 0), at(8, 8, 0), false},
		{"free-busy time with neither", "VFREEBUSY", "SUMMARY:Nothing\r\n", open, open, false},
	} {
		cal := ical_test_component(t, c.kind, c.body)
		if got := ical_test_match(cal, cal.Children[0], nil, c.from, c.until); got != c.want {
			t.Errorf("%s: matched %v, want %v", c.name, got, c.want)
		}
	}
}

// An alarm overlaps a range when one of its triggers does: before or after
// each occurrence's start or end, at a fixed time, or repeated.
func TestIcalQueryMatchesAlarmsByTheirTriggers(t *testing.T) {
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 9, day, hour, minute, 0, 0, time.UTC) }
	event := func(alarm string, more string) *ical.Calendar {
		return ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n"+more+"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\n"+alarm+"END:VALARM\r\n")
	}
	alarm := func(cal *ical.Calendar, from, until time.Time) bool {
		return ical_test_match(cal, cal.Children[0].Children[0], nil, from, until)
	}
	before := event("TRIGGER:-PT15M\r\n", "")
	if !alarm(before, at(14, 8, 40), at(14, 8, 50)) {
		t.Error("THE POINT: an alarm fifteen minutes before the second occurrence did not match")
	}
	if alarm(before, at(14, 9, 0), at(14, 10, 0)) {
		t.Error("an alarm matched the occurrence rather than its trigger")
	}
	if alarm(before, at(28, 8, 40), at(28, 8, 50)) {
		t.Error("an alarm matched past the last occurrence")
	}
	ending := event("TRIGGER;RELATED=END:PT5M\r\n", "")
	if !alarm(ending, at(21, 10, 0), at(21, 10, 10)) || alarm(ending, at(21, 9, 0), at(21, 10, 0)) {
		t.Error("an alarm after the end was not read from the end")
	}
	repeated := event("TRIGGER:-PT15M\r\nREPEAT:2\r\nDURATION:PT5M\r\n", "")
	if !alarm(repeated, at(7, 8, 52), at(7, 8, 56)) || alarm(repeated, at(7, 8, 56), at(7, 9, 0)) {
		t.Error("a repeated alarm's repeats were not read")
	}
	fixed := event("TRIGGER;VALUE=DATE-TIME:20260906T120000Z\r\n", "")
	if !alarm(fixed, at(6, 11, 0), at(6, 13, 0)) || alarm(fixed, at(7, 11, 0), at(7, 13, 0)) {
		t.Error("an alarm at a fixed time was not read as one")
	}
	if !alarm(before, at(14, 8, 40), time.Time{}) || alarm(before, time.Time{}, at(7, 8, 40)) {
		t.Error("an alarm's range open at one end was not read")
	}
	// A to-do due alone sets off an alarm related to its end from when it
	// is due.
	todo := ical_test_component(t, "VTODO", "DUE:20260910T170000Z\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Due\r\nTRIGGER;RELATED=END:-PT1H\r\nEND:VALARM\r\n")
	if !alarm(todo, at(10, 15, 30), at(10, 16, 30)) || alarm(todo, at(10, 16, 30), at(10, 17, 30)) {
		t.Error("an alarm on a to-do due alone was not read from when it is due")
	}
}

// An occurrence an override replaces is not one of the series' own: the
// series does not overlap a range holding only that slot, and nor do its
// alarms; the override overlaps its own.
func TestIcalQueryLeavesOutAReplacedOccurrence(t *testing.T) {
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:o1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:o1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID:20260914T090000Z\r\nDTSTART:20260915T090000Z\r\nDTEND:20260915T100000Z\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:other\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID:20260921T090000Z\r\nDTSTART:20260922T090000Z\r\nDTEND:20260922T100000Z\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	day := func(d int) time.Time { return time.Date(2026, 9, d, 0, 0, 0, 0, time.UTC) }
	master, moved := cal.Children[0], cal.Children[1]
	if ical_test_match(cal, master, nil, day(14), day(15)) {
		t.Error("THE POINT: the series matched the slot its override replaces")
	}
	if ical_test_match(cal, master.Children[0], nil, time.Date(2026, 9, 14, 8, 40, 0, 0, time.UTC), time.Date(2026, 9, 14, 8, 50, 0, 0, time.UTC)) {
		t.Error("the series' alarm matched the slot its override replaces")
	}
	if !ical_test_match(cal, moved, nil, day(15), day(16)) || ical_test_match(cal, moved, nil, day(14), day(15)) {
		t.Error("the override was not matched at its own time")
	}
	// Another UID's override replaces nothing of this series.
	if !ical_test_match(cal, master, nil, day(21), day(22)) {
		t.Error("an override of another series replaced an occurrence")
	}
}

// ical_test_ranged is a weekly series of seven, from 7 September at 09:00 for
// an hour, with an override for this and future occurrences from 21 September
// (two hours later, half an hour long, with an alarm), a single override
// moving 5 October to the next day, and another for this and future
// occurrences from 12 October (an hour earlier).
const ical_test_ranged = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
	"BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nSUMMARY:Standup\r\nRRULE:FREQ=WEEKLY;COUNT=7\r\nEND:VEVENT\r\n" +
	"BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID;RANGE=THISANDFUTURE:20260921T090000Z\r\nDTSTART:20260921T110000Z\r\nDTEND:20260921T113000Z\r\nSUMMARY:Standup (later)\r\n" +
	"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\nEND:VEVENT\r\n" +
	"BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID:20261005T090000Z\r\nDTSTART:20261006T090000Z\r\nDTEND:20261006T100000Z\r\nSUMMARY:Standup (Tuesday)\r\nEND:VEVENT\r\n" +
	"BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID;RANGE=thisandfuture:20261012T090000Z\r\nDTSTART:20261012T080000Z\r\nDTEND:20261012T090000Z\r\nSUMMARY:Standup (early)\r\nEND:VEVENT\r\n" +
	"END:VCALENDAR\r\n"

// An override for this and future occurrences replaces the one it names and
// each later one, moved and stretched as it moved its own and carrying its
// properties, until another override takes over: a single one for its own
// occurrence, a later future one for the rest.
func TestIcalInstancesFollowARangeOverride(t *testing.T) {
	cal, err := ical_decode(ical_test_ranged)
	if err != nil {
		t.Fatal(err)
	}
	list := func(from, until time.Time) []string {
		var got []string
		for _, item := range ical_instances(cal, from, until, time.UTC, false) {
			m := item.(map[string]any)
			line := time.Unix(m["start"].(int64), 0).UTC().Format("01-02 15:04") + "-" + time.Unix(m["finish"].(int64), 0).UTC().Format("15:04") + " " + m["summary"].(string)
			if occurrence, ok := m["occurrence"].(int64); ok {
				line += " for " + time.Unix(occurrence, 0).UTC().Format("01-02 15:04")
			}
			got = append(got, line)
		}
		return got
	}
	got := list(time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC))
	want := []string{
		"09-07 09:00-10:00 Standup",
		"09-14 09:00-10:00 Standup",
		"09-21 11:00-11:30 Standup (later) for 09-21 09:00",
		"09-28 11:00-11:30 Standup (later) for 09-28 09:00",
		"10-06 09:00-10:00 Standup (Tuesday) for 10-05 09:00",
		"10-12 08:00-09:00 Standup (early) for 10-12 09:00",
		"10-19 08:00-09:00 Standup (early) for 10-19 09:00",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("THE POINT: instances:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// A range holding only a moved occurrence finds it, whichever way it
	// moved from the slot it replaces.
	if got := list(time.Date(2026, 9, 28, 10, 30, 0, 0, time.UTC), time.Date(2026, 9, 28, 12, 0, 0, 0, time.UTC)); len(got) != 1 || got[0] != want[3] {
		t.Errorf("a range after the replaced slot = %v, want %v", got, want[3])
	}
	if got := list(time.Date(2026, 10, 19, 7, 30, 0, 0, time.UTC), time.Date(2026, 10, 19, 8, 30, 0, 0, time.UTC)); len(got) != 1 || got[0] != want[6] {
		t.Errorf("a range before the replaced slot = %v, want %v", got, want[6])
	}
	// An event that does not recur is replaced by an override of its one
	// occurrence too.
	single, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:o1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nSUMMARY:Once\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:o1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID:20260907T090000Z\r\nDTSTART:20260907T140000Z\r\nDTEND:20260907T150000Z\r\nSUMMARY:Once (moved)\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if got := ical_instances(single, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false); len(got) != 1 || got[0].(map[string]any)["summary"] != "Once (moved)" {
		t.Errorf("an event moved by an override of its one occurrence = %v", got)
	}
}

// The CalDAV time-range test follows the same rule: the series has none of
// the occurrences a future override took, the override has each of them,
// moved, until another override takes over, and so do its alarms.
func TestIcalQueryFollowsARangeOverride(t *testing.T) {
	cal, err := ical_decode(ical_test_ranged)
	if err != nil {
		t.Fatal(err)
	}
	at := func(month time.Month, day, hour, minute int) time.Time {
		return time.Date(2026, month, day, hour, minute, 0, 0, time.UTC)
	}
	series, later, early := cal.Children[0], cal.Children[1], cal.Children[3]
	for _, c := range []struct {
		name  string
		comp  *ical.Component
		from  time.Time
		until time.Time
		want  bool
	}{
		{"the series before the override", series, at(9, 14, 9, 0), at(9, 14, 10, 0), true},
		{"THE POINT: the series at a slot the future override took", series, at(9, 28, 9, 0), at(9, 28, 10, 0), false},
		{"the series at a slot the later override took", series, at(10, 19, 9, 0), at(10, 19, 10, 0), false},
		{"the series, open-ended from the override", series, at(9, 21, 0, 0), time.Time{}, false},
		{"the override at its own time", later, at(9, 21, 11, 0), at(9, 21, 11, 30), true},
		{"THE POINT: the override at a later occurrence, moved", later, at(9, 28, 11, 0), at(9, 28, 11, 30), true},
		{"the override at a later occurrence's own slot", later, at(9, 28, 9, 0), at(9, 28, 10, 0), false},
		{"the override at an occurrence a single override took", later, at(10, 5, 11, 0), at(10, 5, 11, 30), false},
		{"the override after a later one took over", later, at(10, 19, 11, 0), at(10, 19, 11, 30), false},
		{"the later override at its next occurrence, moved earlier", early, at(10, 19, 8, 0), at(10, 19, 8, 30), true},
		{"the later override before its own time", early, at(9, 28, 8, 0), at(9, 28, 9, 0), false},
		{"the override's alarm at a later occurrence", later.Children[0], at(9, 28, 10, 40), at(9, 28, 10, 50), true},
		{"the override's alarm after a later one took over", later.Children[0], at(10, 19, 7, 40), at(10, 19, 7, 50), false},
	} {
		if got := ical_test_match(cal, c.comp, nil, c.from, c.until); got != c.want {
			t.Errorf("%s: matched %v, want %v", c.name, got, c.want)
		}
	}
}

// An event with dates and no rule occurs at its start and at each date, a
// period lasting as long as it says.
func TestIcalInstancesOfDatesWithNoRule(t *testing.T) {
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:d1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\n" +
		"RDATE:20260910T090000Z\r\nRDATE;VALUE=PERIOD:20260917T090000Z/20260917T170000Z,20260918T090000Z/PT2H\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, item := range ical_instances(cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
		m := item.(map[string]any)
		got = append(got, time.Unix(m["start"].(int64), 0).UTC().Format("01-02 15:04")+"-"+time.Unix(m["finish"].(int64), 0).UTC().Format("15:04"))
	}
	want := []string{"09-07 09:00-10:00", "09-10 09:00-10:00", "09-17 09:00-17:00", "09-18 09:00-11:00"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("instances = %v, want %v", got, want)
	}
}

// Nesting is refused before decoding, counted as the decoder counts it: a
// folded line, a lower-case name and a dotless i all open a component.
func TestIcalDecodeBoundsNesting(t *testing.T) {
	nest := func(begin string, depth int) string {
		return "BEGIN:VCALENDAR\r\n" + strings.Repeat(begin, depth) + strings.Repeat("END:A\r\n", depth) + "END:VCALENDAR\r\n"
	}
	for _, c := range []struct {
		name  string
		begin string
	}{
		{"plain", "BEGIN:A\r\n"},
		{"folded", "BEG\r\n IN:A\r\n"},
		{"lower case", "begin:a\r\n"},
		{"dotless i", "BEGıN:A\r\n"},
		{"a parameter", "BEGIN;X=1:A\r\n"},
	} {
		if _, err := ical_decode(nest(c.begin, 1000)); err == nil || err.Error() != "calendar nested too deeply" {
			t.Errorf("%s: 1000 levels decoded: %v", c.name, err)
		}
	}
	// A calendar as deep as the format goes decodes, and a component after
	// the first closes is not counted.
	if _, err := ical_decode(ical_test_alarms(t)); err != nil {
		t.Errorf("a calendar with an alarm: %v", err)
	}
	if depth := ical_depth("BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n" + strings.Repeat("BEGIN:A\r\n", 20)); depth != 2 {
		t.Errorf("depth = %d, want 2", depth)
	}
}

// ical_test_alarms is a calendar three levels deep, an event with an alarm.
func ical_test_alarms(t *testing.T) string {
	t.Helper()
	return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:a1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Standup\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
}

// The decoder panics on a line that ends inside its parameters or a quoted
// value followed by text; every caller sees a parse failure instead.
func TestIcalDecodeRecoversPanics(t *testing.T) {
	parse := sl.NewBuiltin("mochi.ical.parse", api_ical_parse)
	summary := sl.NewBuiltin("mochi.ical.summary", api_ical_summary)
	plain := sl.NewBuiltin("mochi.ical.plain", api_ical_plain)
	for _, line := range []string{"ATTENDEE;CN=Jo", `ATTENDEE;CN="Jo"`, `X;A="b"c:d`} {
		text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:p1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\n" + line + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
		if _, err := ical_decode(text); err == nil {
			t.Errorf("%s: decoded", line)
		}
		if value, err := api_ical_parse(ical_test_thread(), parse, sl.Tuple{sl.String(text)}, nil); err != nil || value != sl.None {
			t.Errorf("%s: parse = %v, %v, want None", line, value, err)
		}
		if value, err := api_ical_summary(ical_test_thread(), summary, sl.Tuple{sl.String(text)}, nil); err != nil || value != sl.None {
			t.Errorf("%s: summary = %v, %v, want None", line, value, err)
		}
		if value, err := api_ical_plain(ical_test_thread(), plain, sl.Tuple{sl.String(text)}, nil); err != nil || value != sl.String(text) {
			t.Errorf("%s: plain = %v, %v, want the text unchanged", line, value, err)
		}
	}
}

// Events without a UID are each their own event, and two masters sharing a
// UID are both expanded, each with the overrides that follow it.
func TestIcalInstancesKeepEveryEvent(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\nSUMMARY:First\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260902T090000Z\r\nSUMMARY:Second\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260903T090000Z\r\nSUMMARY:Third\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nRRULE:FREQ=DAILY;COUNT=3\r\nSUMMARY:Fourth\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:s1\r\nRECURRENCE-ID:20260908T090000Z\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260908T150000Z\r\nSUMMARY:Fourth (moved)\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, item := range ical_instances(cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
		m := item.(map[string]any)
		got = append(got, time.Unix(m["start"].(int64), 0).UTC().Format("01-02 15:04")+" "+m["summary"].(string))
	}
	want := []string{"09-01 09:00 First", "09-02 09:00 Second", "09-03 09:00 Third", "09-07 09:00 Fourth", "09-08 15:00 Fourth (moved)", "09-09 09:00 Fourth"}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("instances:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// mochi.ical.format answers None for a tree the format refuses, as parse and
// summary do for text they cannot read, so one object fails alone.
func TestIcalFormatAnswersNoneOnRefusal(t *testing.T) {
	format := sl.NewBuiltin("mochi.ical.format", api_ical_format)
	tree := func(event ...map[string]any) sl.Value {
		properties := []any{map[string]any{"name": "VERSION", "params": map[string]any{}, "value": "2.0"}, map[string]any{"name": "PRODID", "params": map[string]any{}, "value": "-//Test//EN"}}
		components := []any{}
		for _, e := range event {
			components = append(components, e)
		}
		return sl_encode(map[string]any{"name": "VCALENDAR", "properties": properties, "components": components})
	}
	property := func(name, value string) map[string]any {
		return map[string]any{"name": name, "params": map[string]any{}, "value": value}
	}
	good := map[string]any{"name": "VEVENT", "properties": []any{property("UID", "f1"), property("DTSTAMP", "20260901T000000Z"), property("DTSTART", "20260901T090000Z")}, "components": []any{}}
	twice := map[string]any{"name": "VEVENT", "properties": []any{property("UID", "f1"), property("UID", "f2"), property("DTSTAMP", "20260901T000000Z")}, "components": []any{}}
	stampless := map[string]any{"name": "VEVENT", "properties": []any{property("UID", "f1")}, "components": []any{}}
	nameless := map[string]any{"properties": []any{}, "components": []any{}}
	if value, err := api_ical_format(ical_test_thread(), format, sl.Tuple{tree(good)}, nil); err != nil || value == sl.None {
		t.Fatalf("a valid tree = %v, %v", value, err)
	}
	for name, e := range map[string]map[string]any{"two UIDs": twice, "no DTSTAMP": stampless, "no name": nameless} {
		if value, err := api_ical_format(ical_test_thread(), format, sl.Tuple{tree(e)}, nil); err != nil || value != sl.None {
			t.Errorf("%s = %v, %v, want None", name, value, err)
		}
	}
}

func TestIcalSummaryApi(t *testing.T) {
	summary := sl.NewBuiltin("mochi.ical.summary", api_ical_summary)
	value, err := api_ical_summary(ical_test_thread(), summary, sl.Tuple{sl.String(ical_test_weekly)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	m := sl_decode(value).(map[string]any)
	if m["uid"] != "w1" || m["recurring"] != true || m["component"] != "VEVENT" {
		t.Fatalf("summary = %+v", m)
	}
	if value, _ := api_ical_summary(ical_test_thread(), summary, sl.Tuple{sl.String("nope")}, nil); value != sl.None {
		t.Fatalf("unparsable text should give None, got %v", value)
	}
	// A start the format cannot read is refused rather than stored as zero,
	// where the event would never appear in a listing.
	broken := strings.Replace(ical_test_weekly, "DTSTART;TZID=Europe/London:20260901T090000", "DTSTART:{start_ical}", 1)
	if broken == ical_test_weekly {
		t.Fatal("the fixture no longer carries the start the test breaks")
	}
	if value, _ := api_ical_summary(ical_test_thread(), summary, sl.Tuple{sl.String(broken)}, nil); value != sl.None {
		t.Fatalf("an unreadable start should give None, got %v", value)
	}
}

// An occurrence says it has a reminder when its own event carries one, so a
// changed occurrence without the series' reminder answers for itself.
func TestIcalInstancesCarryTheirOwnAlarm(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:a1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nSUMMARY:Standup\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Standup\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:a1\r\nRECURRENCE-ID:20260908T090000Z\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260908T100000Z\r\nDTEND:20260908T110000Z\r\nSUMMARY:Standup (late)\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:b1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260902T090000Z\r\nDTEND:20260902T100000Z\r\nSUMMARY:Lunch\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	instances := ical_instances(cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false)
	got := map[string]bool{}
	for _, item := range instances {
		m := item.(map[string]any)
		got[m["summary"].(string)+"@"+time.Unix(m["start"].(int64), 0).UTC().Format("01-02")] = m["alarm"] == true
	}
	want := map[string]bool{
		"Standup@09-01":        true,
		"Standup (late)@09-08": false,
		"Standup@09-15":        true,
		"Lunch@09-02":          false,
	}
	for key, alarm := range want {
		if value, ok := got[key]; !ok || value != alarm {
			t.Errorf("%s: alarm %v, want %v (instances %v)", key, value, alarm, got)
		}
	}
}

func TestIcalInstancesCarryTheirOwnColour(t *testing.T) {
	event := func(uid, colour string) string {
		line := ""
		if colour != "" {
			line = "COLOR:" + colour + "\r\n"
		}
		return "BEGIN:VEVENT\r\nUID:" + uid + "\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nSUMMARY:" + uid + "\r\n" + line + "END:VEVENT\r\n"
	}
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		event("named", "Turquoise") +
		event("hex", "#FF8800") +
		event("short", "#0af") +
		event("unknown", "not-a-colour") +
		event("broken", "#12345g") +
		event("plain", "") +
		"END:VCALENDAR\r\n"
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	instances := ical_instances(cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
	got := map[string]any{}
	for _, item := range instances {
		m := item.(map[string]any)
		got[m["summary"].(string)] = m["colour"]
	}
	want := map[string]any{
		"named":   "#40e0d0",
		"hex":     "#ff8800",
		"short":   "#00aaff",
		"unknown": nil,
		"broken":  nil,
		"plain":   nil,
	}
	for key, colour := range want {
		if value, ok := got[key]; !ok || value != colour {
			t.Errorf("%s: colour %v, want %v (instances %v)", key, value, colour, got)
		}
	}
}

func TestIcalTreeCarriesTextUnescaped(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:a1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20261001T090000Z\r\n" +
		"SUMMARY:Trailhead Lodge\\, Estes Park\r\n" +
		"LOCATION:Trailhead Lodge\\, 130 Stanley Ave\\; rear\r\n" +
		"DESCRIPTION:Payment taken\\nKing bed room\\\\suite\r\n" +
		"COMMENT:Lunch, Bob\r\n" +
		"CATEGORIES:Travel,Hotel\\, lodge\r\n" +
		"END:VEVENT\r\nEND:VCALENDAR\r\n"
	parse := sl.NewBuiltin("mochi.ical.parse", api_ical_parse)
	tree, err := api_ical_parse(ical_test_thread(), parse, sl.Tuple{sl.String(text)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	event := sl_decode(tree).(map[string]any)["components"].([]any)[0].(map[string]any)
	got := map[string]any{}
	for _, p := range event["properties"].([]any) {
		m := p.(map[string]any)
		got[m["name"].(string)] = m["value"]
	}
	want := map[string]string{
		"SUMMARY":     "Trailhead Lodge, Estes Park",
		"LOCATION":    "Trailhead Lodge, 130 Stanley Ave; rear",
		"DESCRIPTION": "Payment taken\nKing bed room\\suite",
		// Written loosely, without the backslash, and still read whole.
		"COMMENT": "Lunch, Bob",
		// A list keeps its written form: the comma separates its values.
		"CATEGORIES": "Travel,Hotel\\, lodge",
	}
	for name, value := range want {
		if got[name] != value {
			t.Errorf("%s = %q, want %q", name, got[name], value)
		}
	}

	format := sl.NewBuiltin("mochi.ical.format", api_ical_format)
	out, err := api_ical_format(ical_test_thread(), format, sl.Tuple{tree}, nil)
	if err != nil {
		t.Fatal(err)
	}
	written := string(out.(sl.String))
	for _, line := range []string{
		"SUMMARY:Trailhead Lodge\\, Estes Park\r\n",
		"LOCATION:Trailhead Lodge\\, 130 Stanley Ave\\; rear\r\n",
		"DESCRIPTION:Payment taken\\nKing bed room\\\\suite\r\n",
		"COMMENT:Lunch\\, Bob\r\n",
		"CATEGORIES:Travel,Hotel\\, lodge\r\n",
	} {
		if !strings.Contains(written, line) {
			t.Errorf("formatted text lacks %q:\n%s", line, written)
		}
	}

	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	instances := ical_instances(cal, time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
	if len(instances) != 1 {
		t.Fatalf("instances = %v", instances)
	}
	instance := instances[0].(map[string]any)
	if instance["summary"] != "Trailhead Lodge, Estes Park" || instance["description"] != "Payment taken\nKing bed room\\suite" {
		t.Errorf("instance = %v", instance)
	}

	// A summary another client wrote without escaping its comma reads whole.
	loose, err := ical_decode(strings.Replace(text, "SUMMARY:Trailhead Lodge\\, Estes Park", "SUMMARY:Lunch, Bob", 1))
	if err != nil {
		t.Fatal(err)
	}
	instances = ical_instances(loose, time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
	if len(instances) != 1 || instances[0].(map[string]any)["summary"] != "Lunch, Bob" {
		t.Errorf("loose instances = %v", instances)
	}
}

func TestIcalFormatWritesALineBreakAsEscapedText(t *testing.T) {
	tree := map[string]any{"name": "VCALENDAR", "properties": []any{
		map[string]any{"name": "VERSION", "params": map[string]any{}, "value": "2.0"},
		map[string]any{"name": "PRODID", "params": map[string]any{}, "value": "-//Test//EN"},
	}, "components": []any{map[string]any{"name": "VEVENT", "properties": []any{
		map[string]any{"name": "UID", "params": map[string]any{}, "value": "a1"},
		map[string]any{"name": "DTSTAMP", "params": map[string]any{}, "value": "20260901T000000Z"},
		map[string]any{"name": "DTSTART", "params": map[string]any{}, "value": "20261001T090000Z"},
		map[string]any{"name": "SUMMARY", "params": map[string]any{}, "value": "Dinner, then drinks"},
		map[string]any{"name": "DESCRIPTION", "params": map[string]any{}, "value": "Line one\nLine two"},
	}, "components": []any{}}}}
	format := sl.NewBuiltin("mochi.ical.format", api_ical_format)
	out, err := api_ical_format(ical_test_thread(), format, sl.Tuple{sl_encode(tree)}, nil)
	if err != nil {
		t.Fatal(err)
	}
	written := string(out.(sl.String))
	if !strings.Contains(written, "SUMMARY:Dinner\\, then drinks\r\n") || !strings.Contains(written, "DESCRIPTION:Line one\\nLine two\r\n") {
		t.Fatalf("formatted:\n%s", written)
	}
}

// Each occurrence carries its own component's alarms: the series' for its
// own occurrences, an override's for the one it changes, none for an override
// that has none, which replaces the occurrence whole.
func TestIcalInstancesCarryEachOccurrencesOwnAlarms(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:alarms@test\r\nDTSTART;TZID=Europe/London:20260901T090000\r\nDTEND;TZID=Europe/London:20260901T100000\r\n" +
		"RRULE:FREQ=DAILY;COUNT=4\r\nSUMMARY:Daily\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER;RELATED=END:-PT5M\r\nEND:VALARM\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER;VALUE=DATE-TIME:20260901T070000Z\r\nEND:VALARM\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\n" +
		"END:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:alarms@test\r\nRECURRENCE-ID;TZID=Europe/London:20260902T090000\r\n" +
		"DTSTART;TZID=Europe/London:20260902T110000\r\nDTEND;TZID=Europe/London:20260902T120000\r\nSUMMARY:Own reminder\r\n" +
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER:-PT1H\r\nEND:VALARM\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:alarms@test\r\nRECURRENCE-ID;TZID=Europe/London:20260903T090000\r\n" +
		"DTSTART;TZID=Europe/London:20260903T090000\r\nDTEND;TZID=Europe/London:20260903T100000\r\nSUMMARY:No reminder\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	london, _ := time.LoadLocation("Europe/London")
	series := []any{
		map[string]any{"related": "start", "offset": int64(-900)},
		map[string]any{"related": "end", "offset": int64(-300)},
		map[string]any{"at": time.Date(2026, 9, 1, 7, 0, 0, 0, time.UTC).Unix()},
	}
	want := map[string][]any{
		"09-01 Daily":        series,
		"09-02 Own reminder": {map[string]any{"related": "start", "offset": int64(-3600)}},
		"09-03 No reminder":  {},
		"09-04 Daily":        series,
	}
	instances := ical_instances(cal, time.Time{}, time.Time{}, london, true)
	if len(instances) != len(want) {
		t.Fatalf("%d occurrences, want %d", len(instances), len(want))
	}
	for _, item := range instances {
		m := item.(map[string]any)
		key := time.Unix(m["start"].(int64), 0).In(london).Format("01-02") + " " + m["summary"].(string)
		expected, ok := want[key]
		if !ok {
			t.Fatalf("unexpected occurrence %s", key)
		}
		if got := fmt.Sprint(m["alarms"]); got != fmt.Sprint(expected) {
			t.Errorf("%s alarms = %s, want %s", key, got, fmt.Sprint(expected))
		}
	}
	for _, item := range ical_instances(cal, time.Time{}, time.Time{}, london, false) {
		if _, ok := item.(map[string]any)["alarms"]; ok {
			t.Fatal("alarms listed without being asked for")
		}
	}
}

// An event Outlook or Exchange writes names its zone the Windows way, with
// the VTIMEZONE inline; the zone database knows only IANA names.
const ical_test_windows = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Microsoft Corporation//Outlook 16.0 MIMEDIR//EN\r\n" +
	"BEGIN:VTIMEZONE\r\nTZID:W. Europe Standard Time\r\nBEGIN:STANDARD\r\nDTSTART:16011028T030000\r\nRRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=10\r\nTZOFFSETFROM:+0200\r\nTZOFFSETTO:+0100\r\nEND:STANDARD\r\n" +
	"BEGIN:DAYLIGHT\r\nDTSTART:16010325T020000\r\nRRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=3\r\nTZOFFSETFROM:+0100\r\nTZOFFSETTO:+0200\r\nEND:DAYLIGHT\r\nEND:VTIMEZONE\r\n" +
	"BEGIN:VEVENT\r\nUID:o1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=W. Europe Standard Time:20260115T090000\r\nDTEND;TZID=W. Europe Standard Time:20260115T100000\r\nSUMMARY:Winter\r\nEND:VEVENT\r\n" +
	"END:VCALENDAR\r\n"

func ical_test_summary_start(t *testing.T, text string) Map {
	t.Helper()
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	return ical_summary(cal)
}

func TestIcalSummaryReadsAWindowsZoneAsItsIanaZone(t *testing.T) {
	winter := ical_test_summary_start(t, ical_test_windows)
	if winter == nil || winter["start"] != time.Date(2026, 1, 15, 8, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("winter start = %v, want 08:00 UTC (Europe/Berlin at +01:00)", winter)
	}
	summer := ical_test_summary_start(t, strings.ReplaceAll(ical_test_windows, "20260115T", "20260715T"))
	if summer == nil || summer["start"] != time.Date(2026, 7, 15, 7, 0, 0, 0, time.UTC).Unix() {
		t.Fatalf("summer start = %v, want 07:00 UTC (Europe/Berlin keeps daylight time)", summer)
	}
}

func TestIcalSummaryFallsBackToTheZonesOwnStandardOffset(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VTIMEZONE\r\nTZID:(UTC+05:30) Chennai\\, Kolkata\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:+0530\r\nTZOFFSETTO:+0530\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n" +
		"BEGIN:VEVENT\r\nUID:c1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=\"(UTC+05:30) Chennai, Kolkata\":20260115T090000\r\nDTEND;TZID=\"(UTC+05:30) Chennai, Kolkata\":20260115T100000\r\nSUMMARY:Chennai\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	summary := ical_test_summary_start(t, text)
	if summary == nil || summary["start"] != time.Date(2026, 1, 15, 3, 30, 0, 0, time.UTC).Unix() {
		t.Fatalf("start = %v, want 03:30 UTC from the zone's +05:30", summary)
	}
}

func TestIcalSummaryStillRefusesAZoneNothingDefines(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:n1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Nowhere/Special:20260115T090000\r\nSUMMARY:Nowhere\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	if summary := ical_test_summary_start(t, text); summary != nil {
		t.Fatalf("summary = %v, want nil for a zone neither the database nor the text defines", summary)
	}
}

func TestIcalInstancesReportTheResolvedZoneAndLeaveTheTextAlone(t *testing.T) {
	cal, err := ical_decode(ical_test_windows)
	if err != nil {
		t.Fatal(err)
	}
	instances := ical_instances(cal, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC), time.UTC, false)
	if len(instances) != 1 {
		t.Fatalf("instances = %d, want 1", len(instances))
	}
	zone := instances[0].(map[string]any)["zone"].(map[string]any)
	if zone["start"] != "Europe/Berlin" || zone["finish"] != "Europe/Berlin" {
		t.Fatalf("zone = %v, want Europe/Berlin, a name clients can format in", zone)
	}
	if got := cal.Children[1].Props.Get("DTSTART").Params.Get("TZID"); got != "W. Europe Standard Time" {
		t.Fatalf("the calendar passed in now names %q; reading its times must not rewrite it", got)
	}
}

func TestIcalResolveApi(t *testing.T) {
	resolve := sl.NewBuiltin("mochi.ical.resolve", api_ical_resolve)
	call := func(text string) sl.Value {
		value, err := api_ical_resolve(ical_test_thread(), resolve, sl.Tuple{sl.String(text)}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	resolved, ok := call(ical_test_windows).(sl.String)
	if !ok || !strings.Contains(string(resolved), "DTSTART;TZID=Europe/Berlin:20260115T090000") || strings.Contains(string(resolved), "DTSTART;TZID=W. Europe") {
		t.Fatalf("resolved text = %v, want the start in Europe/Berlin at the same wall-clock time", resolved)
	}
	if got := call(ical_test_weekly); got != sl.String(ical_test_weekly) {
		t.Fatalf("a text whose zones all load came back changed: %v", got)
	}
	if got := call("nope"); got != sl.None {
		t.Fatalf("unparsable text should give None, got %v", got)
	}
}
