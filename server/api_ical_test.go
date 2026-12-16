// Mochi server: iCalendar API tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"math"
	"math/bits"
	"runtime"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
	"github.com/emersion/go-webdav/caldav"
	"github.com/teambition/rrule-go"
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
	instances := ical_instances(context.Background(), cal, from, until, london, false)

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
	partial := ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 8, 30, 0, 0, time.UTC), time.Date(2026, 9, 1, 12, 0, 0, 0, time.UTC), london, false)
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
	instances := ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), york, false)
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

// A secondly rule from 1970 is listed within the listing's budget: with no
// range the listing stops at its cap of occurrences, and for a week of 2026,
// fifty years of seconds on, it walks until the budget is spent, every unit
// of the walk's work paid for by a step.
func TestIcalInstancesStopOnARunawayRule(t *testing.T) {
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:r1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:19700101T000000Z\r\nDTEND:19700101T000001Z\r\nRRULE:FREQ=SECONDLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	steps := ical_budget_instances
	work := ical_test_count(func() {
		if listed := ical_instances(context.Background(), cal, time.Time{}, time.Time{}, time.UTC, false); len(listed) != ical_instances_maximum {
			t.Errorf("the listing with no range listed %d occurrences, want its cap", len(listed))
		}
		ical_listing(context.Background(), cal, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC), time.UTC, false, &steps)
	})
	if steps != 0 {
		t.Errorf("THE POINT: the listing of a week left %d of its steps unspent", steps)
	}
	ical_test_paid(t, "the listings", work)
	// The query walks it as far as the steps go, and counts it a match.
	steps = ical_budget_object
	if !ical_query_for(context.Background(), cal, &steps, time.UTC).matches(cal.Children[0], nil, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)) || steps != 0 {
		t.Fatalf("a secondly rule from 1970 was not counted a match once its steps ran out, or left %d steps unspent", steps)
	}
	weekly, _ := ical_decode(ical_test_weekly)
	if !ical_test_match(weekly, weekly.Children[0], nil, time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 5, 0, 0, 0, 0, time.UTC)) {
		t.Fatal("a weekly rule did not match a week it falls in")
	}
}

// A listing and a query whose caller has gone stop walking a series as they
// spend its steps, rather than running to the end of the budget: a secondly
// rule from 1970 walked toward 2026 on a budget that takes far longer than
// the test allows stops soon after the caller goes, its steps all taken. A
// query asked after the caller has gone reads no series at all.
func TestIcalWalksStopForACallerThatHasGone(t *testing.T) {
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:r1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:19700101T000000Z\r\nDTEND:19700101T000001Z\r\nRRULE:FREQ=SECONDLY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	from, until := time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)
	const budget = 400000000
	for name, walk := range map[string]func(ctx context.Context, steps *int){
		"listing": func(ctx context.Context, steps *int) { ical_listing(ctx, cal, from, until, time.UTC, false, steps) },
		"query": func(ctx context.Context, steps *int) {
			ical_query_for(ctx, cal, steps, time.UTC).matches(cal.Children[0], nil, from, until)
		},
	} {
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(50*time.Millisecond, cancel)
		steps := budget
		started := time.Now()
		walk(ctx, &steps)
		cancel()
		if elapsed := time.Since(started); elapsed > 5*time.Second || steps != 0 {
			t.Errorf("THE POINT: the %s ran %s after its caller went at 50ms, leaving %d steps", name, elapsed, steps)
		}
	}
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	steps := ical_budget_object
	var matched bool
	work := ical_test_count(func() {
		matched = ical_query_for(gone, cal, &steps, time.UTC).matches(cal.Children[0], nil, from, until)
	})
	if !matched || work.series != 0 {
		t.Errorf("THE POINT: a query for a caller already gone read %d series (matched %v), want none read and the object counted in", work.series, matched)
	}
}

// ical_test_match is the time-range test of one component of a calendar,
// given an object's budget.
func ical_test_match(cal *ical.Calendar, comp *ical.Component, prop *ical.Prop, from, until time.Time) bool {
	steps := ical_budget_object
	return ical_query_for(context.Background(), cal, &steps, time.UTC).matches(comp, prop, from, until)
}

// TestIcalWalkEndsWhenTheCallerGoes: a walk of a series' rule whose caller
// has gone ends within a few steps, inside the one call to a rule that never
// matches, rather than spend every step it was given.
func TestIcalWalkEndsWhenTheCallerGoes(t *testing.T) {
	start := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	rule, err := rrule.NewRRule(rrule.ROption{Freq: rrule.SECONDLY, Bysetpos: []int{2}, Dtstart: start})
	if err != nil {
		t.Fatal(err)
	}
	gone := make(chan struct{})
	close(gone)
	steps := 1000000
	readings := &ical_readings{rule: rule, zone: time.UTC, steps: &steps, done: gone}
	work := ical_test_count(func() { readings.written(start.Add(time.Hour)) })
	if work.Paid > 4096 || steps != 0 {
		t.Errorf("THE POINT: a walk whose caller had gone took %d steps of a million (%d left), want it ended within a few thousand", work.Paid, steps)
	}
}

// ical_test_work is the work reading a calendar did, counted here and in the
// recurrence library while a test ran the reading.
type ical_test_work struct {
	rrule.Counts
	values, parameters, series, governed, probes int64
}

// ical_test_counted is the work counted since the process started.
func ical_test_counted() ical_test_work {
	return ical_test_work{
		Counts:     rrule.Counted(),
		values:     ical_counts.values.Load(),
		parameters: ical_counts.parameters.Load(),
		series:     ical_counts.series.Load(),
		governed:   ical_counts.governed.Load(),
		probes:     ical_counts.probes.Load(),
	}
}

// ical_test_count runs read with the work reading a calendar does counted,
// and reports the work it did.
func ical_test_count(read func()) ical_test_work {
	ical_counting.Store(true)
	rrule.Count(true)
	defer ical_counting.Store(false)
	defer rrule.Count(false)
	before := ical_test_counted()
	read()
	after := ical_test_counted()
	return ical_test_work{
		Counts: rrule.Counts{
			Work:     after.Work - before.Work,
			Paid:     after.Paid - before.Paid,
			Walks:    after.Walks - before.Walks,
			Read:     after.Read - before.Read,
			Compared: after.Compared - before.Compared,
		},
		values:     after.values - before.values,
		parameters: after.parameters - before.parameters,
		series:     after.series - before.series,
		governed:   after.governed - before.governed,
		probes:     after.probes - before.probes,
	}
}

// ical_test_paid fails the test unless the recurrence library's walks in work
// did some work and a step paid for each unit of it.
func ical_test_paid(t *testing.T, name string, work ical_test_work) {
	t.Helper()
	if work.Work == 0 || work.Work > work.Paid {
		t.Errorf("THE POINT: %s did %d units of the recurrence library's work and paid %d steps for it", name, work.Work, work.Paid)
	}
}

// A rule that never matches is walked within the budget, not to the year
// 9999: each of these took from minutes to hours, or for ever, in one call.
// The listing leaves it out, its steps spent; the query, whose steps run out,
// counts it a match; and a step pays for each unit of either walk's work.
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
		steps := ical_budget_instances
		work := ical_test_count(func() {
			if got := ical_listing(context.Background(), cal, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC), time.UTC, false, &steps); len(got) != 0 {
				t.Errorf("%s: %d occurrences", rule, len(got))
			}
			if !ical_test_match(cal, cal.Children[0], nil, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Time{}) {
				t.Errorf("%s: a walk its steps ran out on was not counted a match", rule)
			}
		})
		if steps != 0 {
			t.Errorf("THE POINT: %s: the listing left %d of its steps unspent", rule, steps)
		}
		ical_test_paid(t, rule, work)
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

// An alarm's repeats are counted in whole seconds and its REPEAT held to
// ical_repeats_maximum, so a range centuries after the trigger finds the
// repeat in it, a count of billions is answered at once rather than walked
// one by one past the 292 years a time.Duration holds, and the steps that put
// the count right are spent from the allowance.
func TestIcalQueryCountsAnAlarmsRepeatsInSeconds(t *testing.T) {
	alarm := func(trigger, repeat, duration string) *ical.Calendar {
		return ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\nTRIGGER;VALUE=DATE-TIME:"+trigger+"\r\nREPEAT:"+repeat+"\r\nDURATION:"+duration+"\r\nEND:VALARM\r\n")
	}
	match := func(cal *ical.Calendar, from, until time.Time, steps int) bool {
		answer := make(chan bool, 1)
		go func() {
			answer <- ical_query_for(context.Background(), cal, &steps, time.UTC).matches(cal.Children[0].Children[0], nil, from, until)
		}()
		select {
		case matched := <-answer:
			return matched
		case <-time.After(10 * time.Second):
			t.Fatal("THE POINT: the alarm's test did not finish")
			return false
		}
	}
	second := func(year int, seconds int) time.Time {
		return time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC).Add(time.Duration(seconds) * time.Second)
	}

	endless := alarm("17000101T000000Z", "9223372036854775807", "PT1S")
	if match(endless, second(2400, 0), second(2400, 3600), ical_budget_object) {
		t.Error("an alarm repeating a million seconds matched three centuries on")
	}
	daily := alarm("17000101T000000Z", "999999", "PT24H")
	if !match(daily, second(2400, 0), second(2400, 1), ical_budget_object) {
		t.Error("THE POINT: an alarm repeating every 24 hours did not match its repeat seven centuries on")
	}
	if match(daily, second(2400, 1), second(2400, 2), ical_budget_object) {
		t.Error("an alarm repeating every 24 hours matched between its repeats")
	}
	held := alarm("20260101T000000Z", "9223372036854775807", "PT1S")
	if !match(held, second(2026, 1000000), second(2026, 1000001), ical_budget_object) {
		t.Error("an alarm's millionth repeat did not match")
	}
	if match(held, second(2026, 1000001), second(2026, 1000002), ical_budget_object) {
		t.Error("THE POINT: an alarm matched a repeat past the most REPEAT is held to")
	}
	// The test itself is a step; a count the remaining allowance cannot put
	// right is a match, as a spent allowance is everywhere.
	hourly := alarm("20260101T000000Z", "100", "PT1H")
	if match(hourly, second(2026, 1800), second(2026, 1900), ical_budget_object) {
		t.Error("an hourly alarm matched between its repeats")
	}
	if !match(hourly, second(2026, 1800), second(2026, 1900), 1) {
		t.Error("THE POINT: an alarm whose count the allowance could not put right was no match")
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
		for _, item := range ical_instances(context.Background(), cal, from, until, time.UTC, false) {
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
	if got := ical_instances(context.Background(), single, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false); len(got) != 1 || got[0].(map[string]any)["summary"] != "Once (moved)" {
		t.Errorf("an event moved by an override of its one occurrence = %v", got)
	}
}

// Each occurrence an override governs names it, by its RECURRENCE-ID: an
// override's own, and each later one a future override takes, beside the
// series occurrence it stands for, so a client opens it from the override in
// force; the series' own occurrences name none.
func TestIcalInstancesNameTheirGoverningOverride(t *testing.T) {
	cal, err := ical_decode(ical_test_ranged)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, item := range ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
		m := item.(map[string]any)
		line := time.Unix(m["start"].(int64), 0).UTC().Format("01-02")
		if override, ok := m["override"].(int64); ok {
			line += " by " + time.Unix(override, 0).UTC().Format("01-02 15:04")
		}
		got = append(got, line)
	}
	want := []string{
		"09-07",
		"09-14",
		"09-21 by 09-21 09:00",
		"09-28 by 09-21 09:00",
		"10-06 by 10-05 09:00",
		"10-12 by 10-12 09:00",
		"10-19 by 10-12 09:00",
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("THE POINT: governing overrides:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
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
	for _, item := range ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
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
	if shape := ical_measure("BEGIN:VCALENDAR\r\nBEGIN:VEVENT\r\n\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n" + strings.Repeat("BEGIN:A\r\n", 20)); shape.depth != 2 || shape.lines != 4 || shape.components != 2 {
		t.Errorf("shape = %+v, want depth 2, 4 lines and 2 components", shape)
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
	for _, item := range ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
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
	instances := ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false)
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
	instances := ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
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
	instances := ical_instances(context.Background(), cal, time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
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
	instances = ical_instances(context.Background(), loose, time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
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
	clock := func(day, hour, minute int) int64 { return time.Date(2026, 9, day, hour, minute, 0, 0, london).Unix() }
	series := func(day int) []any {
		return []any{
			map[string]any{"related": "start", "offset": int64(-900), "due": clock(day, 8, 45)},
			map[string]any{"related": "end", "offset": int64(-300), "due": clock(day, 9, 55)},
			map[string]any{"at": time.Date(2026, 9, 1, 7, 0, 0, 0, time.UTC).Unix()},
		}
	}
	want := map[string][]any{
		"09-01 Daily":        series(1),
		"09-02 Own reminder": {map[string]any{"related": "start", "offset": int64(-3600), "due": clock(2, 10, 0)}},
		"09-03 No reminder":  {},
		"09-04 Daily":        series(4),
	}
	instances := ical_instances(context.Background(), cal, time.Time{}, time.Time{}, london, true)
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
	for _, item := range ical_instances(context.Background(), cal, time.Time{}, time.Time{}, london, false) {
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

// TestIcalPeriodsInAZoneTheCalendarDefinesKeepItsOffset: an extra date written
// as a period in a zone only the calendar's own VTIMEZONE defines is placed at
// that zone's offset, both forms of period, in the listing and in a CalDAV
// time-range query, for an owner in another zone. Its zone was taken off
// without the period being converted, so its start was read on the owner's
// clock. A value that cannot be placed keeps the zone, and is refused rather
// than read on another clock.
func TestIcalPeriodsInAZoneTheCalendarDefinesKeepItsOffset(t *testing.T) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	zone := "BEGIN:VTIMEZONE\r\nTZID:Custom\r\nBEGIN:STANDARD\r\nDTSTART:16010101T000000\r\nTZOFFSETFROM:-0500\r\nTZOFFSETTO:-0500\r\nEND:STANDARD\r\nEND:VTIMEZONE\r\n"
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + zone +
		"BEGIN:VEVENT\r\nUID:p1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Custom:20260321T090000\r\nDTEND;TZID=Custom:20260321T100000\r\n" +
		"RDATE;TZID=Custom;VALUE=PERIOD:20260324T090000/PT2H,20260325T090000/20260325T113000\r\nRDATE;TZID=Custom:20260326T090000\r\nSUMMARY:Periods\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	at := func(day, hour, minute int) int64 { return time.Date(2026, 3, day, hour, minute, 0, 0, time.UTC).Unix() }
	want := map[int64]int64{at(21, 14, 0): at(21, 15, 0), at(24, 14, 0): at(24, 16, 0), at(25, 14, 0): at(25, 16, 30), at(26, 14, 0): at(26, 15, 0)}
	steps := ical_budget_instances
	listed := ical_listing(context.Background(), cal, time.Date(2026, 3, 20, 0, 0, 0, 0, time.UTC), time.Date(2026, 3, 28, 0, 0, 0, 0, time.UTC), berlin, false, &steps)
	if len(listed) != len(want) {
		t.Fatalf("THE POINT: listed %d occurrences, want %d: %v", len(listed), len(want), listed)
	}
	for _, item := range listed {
		instance := item.(map[string]any)
		start, _ := instance["start"].(int64)
		if finish, ok := want[start]; !ok || instance["finish"] != finish {
			t.Errorf("THE POINT: an occurrence is listed %s to %v, want each at the zone's -05:00", time.Unix(start, 0).UTC(), instance["finish"])
		}
	}
	matched := func(from, until int64) bool {
		query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
			Name: ical.CompEvent, Start: time.Unix(from, 0), End: time.Unix(until, 0),
		}}}}
		budget := ical_budget_query
		return dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "p.ics", Data: cal}, &budget, berlin)
	}
	if !matched(at(24, 15, 30), at(24, 15, 45)) || !matched(at(25, 16, 15), at(25, 16, 20)) {
		t.Error("THE POINT: the query did not find a period at the zone's offset")
	}
	if matched(at(24, 7, 0), at(24, 9, 0)) || matched(at(25, 7, 0), at(25, 9, 0)) {
		t.Error("THE POINT: the query found a period on the owner's clock")
	}

	unplaced, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + zone +
		"BEGIN:VEVENT\r\nUID:p2\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Custom:20260321T090000\r\nDTEND;TZID=Custom:20260321T100000\r\n" +
		"RDATE;TZID=Custom;VALUE=PERIOD:20260324T090000/PT2H,soon/PT1H\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if got := ical_resolve(unplaced).Children[1].Props.Get(ical.PropRecurrenceDates); got.Params.Get(ical.ParamTimezoneID) != "Custom" || got.Value != "20260324T090000/PT2H,soon/PT1H" {
		t.Errorf("THE POINT: a property with a value that cannot be placed lost its zone: %s %v", got.Value, got.Params)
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
	instances := ical_instances(context.Background(), cal, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC), time.UTC, false)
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

func TestIcalInstancesNameUTCForATimeStoredInUTC(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:u1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260115T090000Z\r\nDTEND:20260115T100000Z\r\nSUMMARY:Stored in UTC\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:u2\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260116T090000Z\r\nDURATION:PT1H\r\nSUMMARY:UTC with a duration\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:u3\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260117T090000\r\nDTEND:20260117T100000\r\nSUMMARY:Floating\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:u4\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=UTC:20260118T090000\r\nDTEND:20260118T100000Z\r\nSUMMARY:Named UTC\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	instances := ical_instances(context.Background(), cal, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC), time.UTC, false)
	want := map[string][2]string{"u1": {"UTC", "UTC"}, "u2": {"UTC", "UTC"}, "u3": {"", ""}, "u4": {"UTC", "UTC"}}
	if len(instances) != len(want) {
		t.Fatalf("instances = %d, want %d", len(instances), len(want))
	}
	for _, value := range instances {
		instance := value.(map[string]any)
		zone := instance["zone"].(map[string]any)
		expected := want[instance["uid"].(string)]
		if zone["start"] != expected[0] || zone["finish"] != expected[1] {
			t.Errorf("%v: zone = %v, want start %q and finish %q", instance["uid"], zone, expected[0], expected[1])
		}
	}
}

// ical_test_events is a calendar of events, each the lines given after its
// UID and DTSTAMP.
func ical_test_events(events ...string) string {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n"
	for _, event := range events {
		text += "BEGIN:VEVENT\r\n" + event + "\r\nDTSTAMP:20240101T000000Z\r\nEND:VEVENT\r\n"
	}
	return text + "END:VCALENDAR\r\n"
}

// ical_test_listed lists text's occurrences in March 2024, floating times read
// in loc, as "uid start reading date" lines, start in UTC.
func ical_test_listed(t *testing.T, text string, loc *time.Location) []string {
	t.Helper()
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 4, 1, 0, 0, 0, 0, time.UTC), loc, false) {
		instance := value.(map[string]any)
		reading, _ := instance["reading"].(string)
		date, _ := instance["date"].(string)
		out = append(out, fmt.Sprintf("%s %s %s %s", instance["uid"], time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339), reading, date))
	}
	sort.Strings(out)
	return out
}

// A reading New York skips is placed after the gap wherever it is written, as
// RFC 5545 3.3.5 says: an event at 02:30 on 10 March 2024 starts at 03:30
// (07:30 UTC), listed with its reading, and a series whose UNTIL is that 02:30
// keeps its occurrence
// then. Read with the offset after the gap, the event started at 01:30 and the
// UNTIL fell an hour before the occurrence it names, which was lost.
func TestIcalInstancesPlaceASkippedReadingAfterTheGap(t *testing.T) {
	newyork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	text := ical_test_events(
		"UID:once\r\nDTSTART;TZID=America/New_York:20240310T023000\r\nDURATION:PT30M",
		"UID:until\r\nDTSTART;TZID=America/New_York:20240308T023000\r\nDURATION:PT30M\r\nRRULE:FREQ=DAILY;UNTIL=20240310T023000",
	)
	want := []string{
		"once 2024-03-10T07:30:00Z 20240310T023000 ",
		"until 2024-03-08T07:30:00Z  ",
		"until 2024-03-09T07:30:00Z  ",
		"until 2024-03-10T07:30:00Z 20240310T023000 ",
	}
	if got := ical_test_listed(t, text, newyork); !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A reading London repeats when its clocks go back is its first occurrence, as
// RFC 5545 3.3.5 says: 01:30 on 27 October 2024 in summer time, 00:30 UTC, for
// an event and for a series' occurrence that day. It was the second, at 01:30
// UTC, which is where Go places a repeated reading east of UTC.
func TestIcalInstancesPlaceARepeatedReadingAtItsFirst(t *testing.T) {
	cal, err := ical_decode(ical_test_events(
		"UID:once\r\nDTSTART;TZID=Europe/London:20241027T013000\r\nDURATION:PT15M",
		"UID:daily\r\nDTSTART;TZID=Europe/London:20241026T013000\r\nDURATION:PT15M\r\nRRULE:FREQ=DAILY;COUNT=3",
	))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 10, 20, 0, 0, 0, 0, time.UTC), time.Date(2024, 11, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
		instance := value.(map[string]any)
		got = append(got, fmt.Sprintf("%s %s", instance["uid"], time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339)))
	}
	sort.Strings(got)
	want := []string{
		"daily 2024-10-26T00:30:00Z",
		"daily 2024-10-27T00:30:00Z",
		"daily 2024-10-28T01:30:00Z",
		"once 2024-10-27T00:30:00Z",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A rule building 01:30 and 02:30 on the day New York skips 02:00-03:00 lists
// both, the skipped 02:30 after the gap at 03:30, and only that one carries a
// reading. Placed before the gap, 02:30 fell on the 01:30 the rule also builds,
// one of the two was dropped as its duplicate, and the 01:30 kept was listed
// with the reading 02:30, so an override moved it from the wrong reading.
func TestIcalInstancesListBothReadingsOfASkippedDay(t *testing.T) {
	newyork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	text := ical_test_events("UID:two\r\nDTSTART;TZID=America/New_York:20240309T013000\r\nDURATION:PT15M\r\nRRULE:FREQ=DAILY;BYHOUR=1,2;BYMINUTE=30;COUNT=6")
	want := []string{
		"two 2024-03-09T06:30:00Z  ",
		"two 2024-03-09T07:30:00Z  ",
		"two 2024-03-10T06:30:00Z  ",
		"two 2024-03-10T07:30:00Z 20240310T023000 ",
		"two 2024-03-11T05:30:00Z  ",
		"two 2024-03-11T06:30:00Z  ",
	}
	if got := ical_test_listed(t, text, newyork); !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A series whose start is written at a reading its zone skips is expanded
// from that reading: New York's 02:30 on 10 March 2024, which the clocks skip,
// is placed after the gap, at 03:30 (RFC 5545 3.3.5), and keeps 02:30 every
// week after; Havana's skipped midnight, placed at 01:30, keeps its Sunday.
func TestIcalInstancesExpandASkippedStartFromItsReading(t *testing.T) {
	newyork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	text := ical_test_events(
		"UID:ny\r\nDTSTART;TZID=America/New_York:20240310T023000\r\nDTEND;TZID=America/New_York:20240310T033000\r\nRRULE:FREQ=WEEKLY;COUNT=3",
		"UID:havana\r\nDTSTART;TZID=America/Havana:20240310T003000\r\nDURATION:PT1H\r\nRRULE:FREQ=WEEKLY;COUNT=2",
	)
	want := []string{
		"havana 2024-03-10T05:30:00Z 20240310T003000 ",
		"havana 2024-03-17T04:30:00Z  ",
		"ny 2024-03-10T07:30:00Z 20240310T023000 ",
		"ny 2024-03-17T06:30:00Z  ",
		"ny 2024-03-24T06:30:00Z  ",
	}
	if got := ical_test_listed(t, text, newyork); !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Each occurrence written at a reading its zone skips is listed with that
// reading, so an app places it from what is written before it reads the
// event: the series' own, an extra date's and an override's. A future
// override moves the occurrences after it from their readings, both when it
// names a skipped one and when it moves one onto a skipped reading. Every
// other occurrence reads as written and is not marked, and a whole-day
// occurrence whose midnight the zone skips keeps its date.
func TestIcalInstancesCarryTheReadingASkippedOccurrenceIsWrittenAt(t *testing.T) {
	newyork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	daily := func(uid, clock string) string {
		return "UID:" + uid + "\r\nDTSTART;TZID=America/New_York:20240308T" + clock + "\r\nDURATION:PT30M\r\nRRULE:FREQ=DAILY;COUNT=4"
	}
	text := ical_test_events(
		daily("rule", "023000"),
		daily("extra", "090000")+"\r\nRDATE;TZID=America/New_York:20240310T024500",
		daily("override", "090000"),
		"UID:override\r\nRECURRENCE-ID;TZID=America/New_York:20240309T090000\r\nDTSTART;TZID=America/New_York:20240310T021500\r\nDURATION:PT30M",
		daily("following", "023000"),
		"UID:following\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240309T023000\r\nDTSTART;TZID=America/New_York:20240309T033000\r\nDURATION:PT30M",
		daily("onto", "013000"),
		"UID:onto\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240309T013000\r\nDTSTART;TZID=America/New_York:20240309T023000\r\nDURATION:PT30M",
		daily("named", "023000"),
		"UID:named\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240310T023000\r\nDTSTART;TZID=America/New_York:20240310T033000\r\nDURATION:PT30M",
		"UID:london\r\nDTSTART;TZID=Europe/London:20240330T013000\r\nDURATION:PT30M\r\nRRULE:FREQ=DAILY;COUNT=2",
	)
	got := ical_test_listed(t, text, newyork)
	want := map[string]string{
		// The rule's own occurrence on the skipped day, placed after the
		// gap.
		"rule 2024-03-10T07:30:00Z": "20240310T023000 ",
		// An extra date and an override written at skipped readings.
		"extra 2024-03-10T07:45:00Z":    "20240310T024500 ",
		"override 2024-03-10T07:15:00Z": "20240310T021500 ",
		// Moved an hour on from 02:30 as written, to 03:30, which exists.
		"following 2024-03-10T07:30:00Z": " ",
		// Moved an hour on from 01:30 onto the skipped 02:30.
		"onto 2024-03-10T07:30:00Z": "20240310T023000 ",
		// Named at the skipped 02:30 and moved to 03:30: an hour, not two.
		"named 2024-03-10T07:30:00Z": " ",
		"named 2024-03-11T07:30:00Z": " ",
		// London's 31 March skips 01:00-02:00, and its 01:30 resolves
		// forward, to 02:30 summer time.
		"london 2024-03-31T01:30:00Z": "20240331T013000 ",
	}
	for key, value := range want {
		line := key + " " + value
		if !slices.Contains(got, line) {
			t.Errorf("THE POINT: no occurrence %q in\n%s", line, strings.Join(got, "\n"))
		}
	}
	for _, line := range got {
		fields := strings.SplitN(line, " ", 3)
		if _, listed := want[fields[0]+" "+fields[1]]; !listed && strings.TrimSpace(fields[2]) != "" {
			t.Errorf("THE POINT: %q is marked, though it reads as written", line)
		}
	}

	havana, err := time.LoadLocation("America/Havana")
	if err != nil {
		t.Fatal(err)
	}
	days := ical_test_listed(t, ical_test_events("UID:days\r\nDTSTART;VALUE=DATE:20240308\r\nRRULE:FREQ=DAILY;COUNT=4", "UID:single\r\nDTSTART;VALUE=DATE:20240310"), havana)
	var dates []string
	for _, line := range days {
		fields := strings.Fields(line)
		dates = append(dates, fields[0]+" "+fields[2])
	}
	if want := []string{"days 2024-03-08", "days 2024-03-09", "days 2024-03-10", "days 2024-03-11", "single 2024-03-10"}; !slices.Equal(dates, want) {
		t.Errorf("THE POINT: whole days in Havana fall on %v, want %v", dates, want)
	}

	// A time-range query moves the occurrences after a future override the
	// same way: named at the skipped 02:30 and moved to 03:30, 11 March falls
	// at 03:30, 07:30 in UTC, and not at 04:30.
	cal, err := ical_decode(ical_test_events(daily("named", "023000"),
		"UID:named\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240310T023000\r\nDTSTART;TZID=America/New_York:20240310T033000\r\nDURATION:PT30M"))
	if err != nil {
		t.Fatal(err)
	}
	override := cal.Children[1]
	if !ical_test_match(cal, override, nil, time.Date(2024, 3, 11, 7, 30, 0, 0, time.UTC), time.Date(2024, 3, 11, 7, 45, 0, 0, time.UTC)) {
		t.Error("THE POINT: the override's 11 March occurrence is not found at 03:30")
	}
	if ical_test_match(cal, override, nil, time.Date(2024, 3, 11, 8, 30, 0, 0, time.UTC), time.Date(2024, 3, 11, 8, 45, 0, 0, time.UTC)) {
		t.Error("the override's 11 March occurrence is found at 04:30")
	}
	// And moves the skipped 10 March occurrence from its 02:30 an hour on, to
	// 03:30, 07:30 in UTC, not from 01:30 to the skipped 02:30 again.
	cal, err = ical_decode(ical_test_events(daily("following", "023000"),
		"UID:following\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240309T023000\r\nDTSTART;TZID=America/New_York:20240309T033000\r\nDURATION:PT30M"))
	if err != nil {
		t.Fatal(err)
	}
	override = cal.Children[1]
	if !ical_test_match(cal, override, nil, time.Date(2024, 3, 10, 7, 30, 0, 0, time.UTC), time.Date(2024, 3, 10, 7, 45, 0, 0, time.UTC)) {
		t.Error("THE POINT: the override's 10 March occurrence is not found at 03:30")
	}
	if ical_test_match(cal, override, nil, time.Date(2024, 3, 10, 6, 30, 0, 0, time.UTC), time.Date(2024, 3, 10, 6, 45, 0, 0, time.UTC)) {
		t.Error("THE POINT: the override's 10 March occurrence is found at the skipped 02:30")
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

// ical_test_starts lists the starts of an expansion in loc, with each
// all-day occurrence's date.
func ical_test_starts(instances []any, loc *time.Location) []string {
	var got []string
	for _, item := range instances {
		m := item.(map[string]any)
		line := time.Unix(m["start"].(int64), 0).In(loc).Format("01-02 15:04")
		if date, ok := m["date"].(string); ok {
			line = date
		}
		got = append(got, line)
	}
	return got
}

// mochi.ical.instances answers an empty list for text that does not parse, as
// parse and summary answer None, rather than an error the app cannot catch:
// text an older core stored, nested deeper or holding a parameter the decoder
// now refuses, failed every listing covering it.
func TestIcalInstancesApiAnswersNothingForUnreadableText(t *testing.T) {
	instances := sl.NewBuiltin("mochi.ical.instances", api_ical_instances)
	nested := "BEGIN:VCALENDAR\r\n" + strings.Repeat("BEGIN:A\r\n", 10) + strings.Repeat("END:A\r\n", 10) + "END:VCALENDAR\r\n"
	malformed := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:p1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\nATTENDEE;CN=Jo\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	for name, text := range map[string]string{"nested ten deep": nested, "a malformed parameter": malformed, "not a calendar": "nope"} {
		value, err := api_ical_instances(ical_test_thread(), instances, sl.Tuple{sl.String(text)}, nil)
		list, ok := value.(sl.Sequence)
		if err != nil || !ok || list.Len() != 0 {
			t.Errorf("THE POINT: %s: %v, %v, want an empty list", name, value, err)
		}
	}
	value, err := api_ical_instances(ical_test_thread(), instances, sl.Tuple{sl.String(ical_test_weekly)}, nil)
	if list, ok := value.(sl.Sequence); err != nil || !ok || list.Len() == 0 {
		t.Errorf("a readable calendar answered %d occurrences, %v", sl.Len(value), err)
	}
}

// A rule the recurrence library fails on costs its own event alone: the
// listing and the query still answer for the others. Each of these rules
// panicked in the library.
func TestIcalSurvivesAFaultyRule(t *testing.T) {
	for _, rule := range []string{"FREQ=MONTHLY;BYDAY=-53MO", "FREQ=MONTHLY;BYDAY=-6MO", "FREQ=YEARLY;BYMONTH=1;BYDAY=-53MO", "FREQ=MONTHLY;INTERVAL=9223372036854775807"} {
		cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
			"BEGIN:VEVENT\r\nUID:f1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260115T090000Z\r\nRRULE:" + rule + "\r\nEND:VEVENT\r\n" +
			"BEGIN:VEVENT\r\nUID:f2\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260120T090000Z\r\nSUMMARY:Kept\r\nEND:VEVENT\r\n" +
			"END:VCALENDAR\r\n")
		if err != nil {
			t.Fatal(err)
		}
		func() {
			defer func() {
				if failure := recover(); failure != nil {
					t.Errorf("THE POINT: %s: %v", rule, failure)
				}
			}()
			kept := false
			for _, item := range ical_instances(context.Background(), cal, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
				kept = kept || item.(map[string]any)["summary"] == "Kept"
			}
			if !kept {
				t.Errorf("%s: the other event was not listed", rule)
			}
			query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
				Name: ical.CompEvent, Start: time.Date(2026, 1, 20, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 1, 21, 0, 0, 0, 0, time.UTC),
			}}}}
			budget := ical_budget_query
			if !dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "f.ics", Data: cal}, &budget, time.UTC) {
				t.Errorf("%s: the object's other event did not match", rule)
			}
		}()
	}
}

// The override in force at an occurrence is found by a search, not a scan of
// every override, so an object of ten thousand of them that each walk of the
// series reaches costs no more than one; scanning took half a minute. Each
// occurrence compares at most as many overrides as a binary search of ten
// thousand does, whatever the budget, so a small one shows it.
func TestIcalInstancesFindTheGoverningOverrideQuickly(t *testing.T) {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:g1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20200101T000000Z\r\nDTEND:20200101T000100Z\r\nRRULE:FREQ=MINUTELY;COUNT=100000000\r\nEND:VEVENT\r\n")
	named := time.Date(1999, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 10000; i++ {
		at := named.Add(time.Duration(i) * time.Second)
		start := at
		if i == 9999 {
			start = at.AddDate(200, 0, 0)
		}
		fmt.Fprintf(&b, "BEGIN:VEVENT\r\nUID:g1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID;RANGE=THISANDFUTURE:%s\r\nDTSTART:%s\r\nDTEND:%s\r\nEND:VEVENT\r\n",
			at.Format(ical_time_format), start.Format(ical_time_format), start.Add(time.Minute).Format(ical_time_format))
	}
	b.WriteString("END:VCALENDAR\r\n")
	cal, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	steps := 100000
	work := ical_test_count(func() {
		ical_listing(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC), time.UTC, false, &steps)
	})
	if search := work.governed * int64(bits.Len(10000)+1); work.governed == 0 || work.probes > search {
		t.Errorf("THE POINT: %d occurrences compared %d overrides to find the one in force, want at most %d", work.governed, work.probes, search)
	}
}

// A query reads a series, its overrides and its exceptions once for the
// object, not once for each component it tests: each of three thousand
// overrides read every other one and ten thousand exception dates again.
func TestIcalQueryReadsASeriesOnce(t *testing.T) {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\n" +
		"DTSTART;TZID=Europe/Berlin:20260105T090000\r\nDTEND;TZID=Europe/Berlin:20260105T100000\r\nRRULE:FREQ=WEEKLY\r\nEXDATE;TZID=Europe/Berlin:")
	first := time.Date(2100, 1, 4, 9, 0, 0, 0, time.UTC)
	for i := 0; i < 10000; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(first.AddDate(0, 0, 7*i).Format("20060102T150405"))
	}
	b.WriteString("\r\nEND:VEVENT\r\n")
	week := time.Date(2026, 1, 5, 9, 0, 0, 0, time.UTC)
	for i := 0; i < 3000; i++ {
		at := week.AddDate(0, 0, 7*i).Format("20060102T150405")
		moved := week.AddDate(0, 0, 7*i).Add(time.Hour).Format("20060102T150405")
		fmt.Fprintf(&b, "BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=Europe/Berlin:%s\r\nDTSTART;TZID=Europe/Berlin:%s\r\nDTEND;TZID=Europe/Berlin:%s\r\nEND:VEVENT\r\n", at, moved, moved)
	}
	b.WriteString("END:VCALENDAR\r\n")
	cal, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
		Name: ical.CompEvent, Start: time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC),
	}}}}
	budget := ical_budget_query
	var matched bool
	work := ical_test_count(func() {
		matched = dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "s.ics", Data: cal}, &budget, time.UTC)
	})
	if work.series != 1 {
		t.Errorf("THE POINT: testing the object's 3,001 components read its series %d times, want once", work.series)
	}
	if !matched {
		t.Error("the override in the range did not match")
	}

	// Testing every component of a series spends one reading of it, a step
	// for each override, two for each exception date, read and then sorted,
	// and a step for each test.
	single, err := ical_decode(strings.ReplaceAll(b.String(), ";RANGE=THISANDFUTURE", ""))
	if err != nil {
		t.Fatal(err)
	}
	steps := ical_budget_object
	q := ical_query_for(context.Background(), single, &steps, time.UTC)
	for _, child := range single.Children {
		if q.matches(child, nil, time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 9, 0, 0, 0, 0, time.UTC)) {
			t.Fatal("a component matched a day none falls on")
		}
	}
	if spent := ical_budget_object - steps; spent > 3000+2*10000+3001+1000 {
		t.Errorf("THE POINT: testing each of 3,001 components spent %d steps, want the series read once", spent)
	}
}

// Text with more content lines or components than any calendar holds is
// refused before it is decoded: a line of three bytes became a kilobyte of
// tree. A sixteen-megabyte export of real events still decodes.
func TestIcalDecodeBoundsLinesAndComponents(t *testing.T) {
	for _, c := range []struct {
		name string
		line string
		want int
	}{
		{"lines", "X:\r\n", 1100000},
		{"components", "BEGIN:X\r\nEND:X\r\n", 300000},
	} {
		text := "BEGIN:VCALENDAR\r\n" + strings.Repeat(c.line, c.want) + "END:VCALENDAR\r\n"
		if _, err := ical_decode(text); err == nil {
			t.Errorf("THE POINT: %d %s decoded", c.want, c.name)
		}
	}
	for name, event := range map[string]string{
		"events": "BEGIN:VEVENT\r\nDTSTART;TZID=Europe/London:20260901T090000\r\nDTEND;TZID=Europe/London:20260901T100000\r\nDTSTAMP:20260901T000000Z\r\nUID:%08dabcdefghijklmnopqrstuv@google.com\r\n" +
			"CREATED:20260801T000000Z\r\nDESCRIPTION:Agenda for the weekly meeting\\, see the document\r\nLAST-MODIFIED:20260801T000000Z\r\nLOCATION:Room 3\r\nSEQUENCE:0\r\nSTATUS:CONFIRMED\r\nSUMMARY:Meeting %d\r\nTRANSP:OPAQUE\r\n" +
			"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:This is an event reminder\r\nTRIGGER:-P0DT0H10M0S\r\nEND:VALARM\r\nEND:VEVENT\r\n",
		"birthdays": "BEGIN:VEVENT\r\nUID:%d\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;VALUE=DATE:20260901\r\nRRULE:FREQ=YEARLY\r\nSUMMARY:Jo %d\r\nEND:VEVENT\r\n",
	} {
		var b strings.Builder
		b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
		for i := 0; b.Len() < ical_text_maximum-1000; i++ {
			fmt.Fprintf(&b, event, i, i)
		}
		b.WriteString("END:VCALENDAR\r\n")
		if _, err := ical_decode(b.String()); err != nil {
			t.Errorf("a %d-byte export of %s: %v", b.Len(), name, err)
		}
	}
}

// An expansion reads each component's alarms and text once, however many
// occurrences share them, and lists at most twenty alarms for one: a list
// built for each occurrence of a minutely event with thousands of alarms
// filled memory, as did an unescaped copy of a long description.
func TestIcalInstancesReadAComponentOnce(t *testing.T) {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:a1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\nRRULE:FREQ=MINUTELY;COUNT=2000\r\n")
	for i := 1; i <= 500; i++ {
		fmt.Fprintf(&b, "BEGIN:VALARM\r\nACTION:DISPLAY\r\nTRIGGER:-PT%dM\r\nEND:VALARM\r\n", i)
	}
	b.WriteString("END:VEVENT\r\nEND:VCALENDAR\r\n")
	cal, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	instances := ical_instances(context.Background(), cal, time.Time{}, time.Time{}, time.UTC, true)
	if len(instances) != 2000 {
		t.Fatalf("%d occurrences, want 2000", len(instances))
	}
	for _, item := range instances {
		alarms := item.(map[string]any)["alarms"].([]any)
		if len(alarms) != 20 || alarms[19].(map[string]any)["offset"] != int64(-1200) {
			t.Fatalf("THE POINT: an occurrence lists %d alarms, want the first 20", len(alarms))
		}
	}

	description := strings.Repeat("Line\\nof text\\, ", 6000)
	cal, err = ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:d1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T090000Z\r\nRRULE:FREQ=DAILY;COUNT=10000\r\nDESCRIPTION:" + description + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	instances = ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2060, 1, 1, 0, 0, 0, 0, time.UTC), time.UTC, false)
	runtime.ReadMemStats(&after)
	if len(instances) != 10000 || !strings.HasPrefix(instances[9999].(map[string]any)["description"].(string), "Line\nof text, ") {
		t.Fatalf("%d occurrences", len(instances))
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 100<<20 {
		t.Errorf("THE POINT: 10,000 occurrences of a %d-byte description allocated %d MB", len(description), allocated>>20)
	}
}

// A walk the steps run out on answers as a match: the client fetches the
// object and reads it itself, where leaving it out told the client it was
// gone. A rule that ends before the range still does not match.
func TestIcalQueryCountsAnUnfinishedWalkAsAMatch(t *testing.T) {
	runaway := ical_test_component(t, "VEVENT", "DTSTART:19700101T000000Z\r\nDTEND:19700101T000001Z\r\nRRULE:FREQ=SECONDLY\r\n")
	steps := 1000
	if !ical_query_for(context.Background(), runaway, &steps, time.UTC).matches(runaway.Children[0], nil, time.Date(2026, 9, 21, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 28, 0, 0, 0, 0, time.UTC)) {
		t.Error("THE POINT: a walk that ran out of steps did not match")
	}
	ended := ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\n")
	if ical_test_match(ended, ended.Children[0], nil, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)) {
		t.Error("a rule that ended before the range matched")
	}
	// Reading a series costs a step for each exception date, before any is
	// read: one with more than the steps left is not read, and matches.
	excepted := ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEXDATE:"+strings.TrimSuffix(strings.Repeat("20300101T000000Z,", 200), ",")+"\r\n")
	steps = 100
	if !ical_query_for(context.Background(), excepted, &steps, time.UTC).matches(excepted.Children[0], nil, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)) || steps != 0 {
		t.Errorf("a series of 200 exception dates read from 100 steps, %d left", steps)
	}
}

// A rule the library cannot read is its start alone, as the listing reads
// it: a trailing semicolon, a lower-case name, an RFC 7529 part and a space
// in a list each made the event match no range at all.
func TestIcalQueryReadsAnUnreadableRuleAsItsStart(t *testing.T) {
	for _, rule := range []string{"FREQ=WEEKLY;BYDAY=MO;", "freq=weekly", "RSCALE=GREGORIAN;FREQ=YEARLY;SKIP=FORWARD", "FREQ=WEEKLY;BYDAY=MO, TU"} {
		cal := ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\nRRULE:"+rule+"\r\n")
		if got := ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC), time.UTC, false); len(got) != 1 {
			t.Errorf("%s: listed %d times, want its start alone", rule, len(got))
		}
		if !ical_test_match(cal, cal.Children[0], nil, time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC)) {
			t.Errorf("THE POINT: %s: the event did not match the day it starts", rule)
		}
		if ical_test_match(cal, cal.Children[0], nil, time.Date(2026, 9, 14, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 15, 0, 0, 0, 0, time.UTC)) {
			t.Errorf("%s: the event matched a week after its start", rule)
		}
	}
}

// An override for this and future occurrences moves each later one as it
// moved its own by the clock of the series' zone, in days and time of day,
// so a move across a daylight-saving change keeps the hour and the date.
func TestIcalInstancesMoveByTheWallClock(t *testing.T) {
	berlin, _ := time.LoadLocation("Europe/Berlin")
	timed, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:t1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Europe/Berlin:20260302T100000\r\nDTEND;TZID=Europe/Berlin:20260302T110000\r\nRRULE:FREQ=WEEKLY;COUNT=10\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:t1\r\nDTSTAMP:20260101T000000Z\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=Europe/Berlin:20260323T100000\r\nDTSTART;TZID=Europe/Berlin:20260331T100000\r\nDTEND;TZID=Europe/Berlin:20260331T110000\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	got := ical_test_starts(ical_instances(context.Background(), timed, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC), berlin, false), berlin)
	want := []string{"03-02 10:00", "03-09 10:00", "03-16 10:00", "03-31 10:00", "04-07 10:00", "04-14 10:00", "04-21 10:00", "04-28 10:00"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("THE POINT: timed = %v, want %v", got, want)
	}
	moved := time.Date(2026, 4, 7, 10, 0, 0, 0, berlin)
	steps := ical_budget_object
	if !ical_query_for(context.Background(), timed, &steps, berlin).matches(timed.Children[1], nil, moved, moved.Add(30*time.Minute)) {
		t.Error("the query did not find a moved occurrence at its hour")
	}

	allday, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:a1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;VALUE=DATE:20260302\r\nRRULE:FREQ=WEEKLY;COUNT=10\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:a1\r\nDTSTAMP:20260101T000000Z\r\nRECURRENCE-ID;VALUE=DATE;RANGE=THISANDFUTURE:20260323\r\nDTSTART;VALUE=DATE:20260331\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	got = ical_test_starts(ical_instances(context.Background(), allday, time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 5, 1, 0, 0, 0, 0, time.UTC), berlin, false), berlin)
	want = []string{"2026-03-02", "2026-03-09", "2026-03-16", "2026-03-31", "2026-04-07", "2026-04-14", "2026-04-21", "2026-04-28"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("THE POINT: all-day = %v, want %v", got, want)
	}
}

// A whole-day occurrence ends at the midnight its length in days reaches,
// whether or not a daylight-saving change shortens or lengthens the day: one
// on the Sunday the clocks go forward reached an hour into the Monday.
func TestIcalInstancesEndAWholeDayAtMidnight(t *testing.T) {
	berlin, _ := time.LoadLocation("Europe/Berlin")
	sunday, monday := time.Date(2026, 3, 29, 0, 0, 0, 0, berlin), time.Date(2026, 3, 30, 0, 0, 0, 0, berlin)
	for name, body := range map[string]string{
		"an end date": "DTSTART;VALUE=DATE:20260322\r\nDTEND;VALUE=DATE:20260323\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n",
		"a duration":  "DTSTART;VALUE=DATE:20260322\r\nDURATION:P1D\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n",
		"no end":      "DTSTART;VALUE=DATE:20260322\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n",
	} {
		cal := ical_test_component(t, "VEVENT", body)
		if got := ical_instances(context.Background(), cal, monday, monday.AddDate(0, 0, 1), berlin, false); len(got) != 0 {
			t.Errorf("THE POINT: %s: the Sunday's occurrence reached the Monday: %v", name, got)
		}
		got := ical_instances(context.Background(), cal, sunday, monday, berlin, false)
		if len(got) != 1 || got[0].(map[string]any)["finish"] != monday.Unix() {
			t.Errorf("%s: the Sunday = %v, want it ending at Monday's midnight", name, got)
		}
	}
}

// The summary is the series', whichever of its components comes first: an
// override listed first was summarised as an event of its own.
func TestIcalSummaryReadsTheSeriesNotAnOverride(t *testing.T) {
	master, override, _ := strings.Cut(strings.TrimPrefix(ical_test_weekly, "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n"), "BEGIN:VEVENT\r\nUID:w1\r\nRECURRENCE-ID")
	if override == "" {
		t.Fatal("the fixture no longer holds the override the test moves")
	}
	override, rest, _ := strings.Cut("BEGIN:VEVENT\r\nUID:w1\r\nRECURRENCE-ID"+override, "BEGIN:VEVENT\r\nUID:d1")
	summary := ical_test_summary_start(t, "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n"+override+master+"BEGIN:VEVENT\r\nUID:d1"+rest)
	if summary == nil || summary["recurring"] != true || summary["start"] != time.Date(2026, 9, 1, 8, 0, 0, 0, time.UTC).Unix() || summary["finish"] != int64(0) {
		t.Fatalf("THE POINT: summary = %v, want the weekly series from 1 September", summary)
	}
	// An end written before the start is no length, so a range the event
	// starts in finds it by its finish too.
	backwards := ical_test_summary_start(t, "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:b1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260901T100000Z\r\nDTEND:20260901T090000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")
	if backwards == nil || backwards["finish"] != backwards["start"] {
		t.Errorf("an event ending before it starts = %v, want its finish at its start", backwards)
	}
}

// An occurrence reaches into the range by its length, never less: an event
// written ending before it starts counts as an instant, and an override that
// moves the rest of its series centuries away leaves the occurrences before it
// in place.
func TestIcalInstancesClampTheirWindow(t *testing.T) {
	for _, c := range []struct {
		name string
		body string
	}{
		{"an end before the start", "DTSTART:20260901T100000Z\r\nDTEND:20260901T090000Z\r\nRRULE:FREQ=DAILY\r\n"},
		{"a negative duration", "DTSTART:20260901T100000Z\r\nDURATION:-P30D\r\nRRULE:FREQ=DAILY\r\n"},
	} {
		cal := ical_test_component(t, "VEVENT", c.body)
		if got := ical_instances(context.Background(), cal, time.Date(2026, 9, 10, 10, 0, 0, 0, time.UTC), time.Date(2026, 9, 10, 12, 0, 0, 0, time.UTC), time.UTC, false); len(got) != 1 {
			t.Errorf("THE POINT: %s: %d occurrences in the range, want the one at its start", c.name, len(got))
		}
	}
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:c1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260901T100000Z\r\nDTEND:20260901T110000Z\r\nRRULE:FREQ=DAILY;COUNT=30\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:c1\r\nDTSTAMP:20260101T000000Z\r\nRECURRENCE-ID;RANGE=THISANDFUTURE:20260920T100000Z\r\nDTSTART:17000101T100000Z\r\nDTEND:17000101T110000Z\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if got := ical_instances(context.Background(), cal, time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 10, 0, 0, 0, 0, time.UTC), time.UTC, false); len(got) != 9 {
		t.Errorf("THE POINT: %d occurrences before an override moving the rest to 1700, want 9", len(got))
	}
}

// A to-do is read by the row of RFC 4791 9.9 its properties choose, and a
// property that row does not use cannot make it unreadable.
func TestIcalQueryReadsOnlyATodosOwnRow(t *testing.T) {
	for name, body := range map[string]string{
		"a start, with a creation time that cannot be read":           "DTSTART:20260907T090000Z\r\nCREATED:2026-01-01T00:00:00Z\r\n",
		"a start and due time, with a completion that cannot be read": "DTSTART:20260907T090000Z\r\nDUE:20260907T100000Z\r\nCOMPLETED:soon\r\n",
		"a due time, with a creation time that cannot be read":        "DUE:20260907T100000Z\r\nCREATED:2026-01-01T00:00:00Z\r\n",
	} {
		cal := ical_test_component(t, "VTODO", body)
		if !ical_test_match(cal, cal.Children[0], nil, time.Date(2026, 9, 7, 0, 0, 0, 0, time.UTC), time.Date(2026, 9, 8, 0, 0, 0, 0, time.UTC)) {
			t.Errorf("THE POINT: %s: did not match the day it falls on", name)
		}
	}
}

// The query groups an object's events as the listing does: an event without
// a UID stands alone, so an override without one replaces nothing of it, and
// the query matches where the listing shows an occurrence.
func TestIcalQueryGroupsAsTheListingDoes(t *testing.T) {
	cal, err := ical_decode("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nRRULE:FREQ=DAILY;COUNT=3\r\nSUMMARY:Daily\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260902T140000Z\r\nSUMMARY:Other\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nDTSTAMP:20260101T000000Z\r\nRECURRENCE-ID:20260902T090000Z\r\nDTSTART:20260902T150000Z\r\nSUMMARY:Override\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n")
	if err != nil {
		t.Fatal(err)
	}
	from, until := time.Date(2026, 9, 2, 8, 0, 0, 0, time.UTC), time.Date(2026, 9, 2, 10, 0, 0, 0, time.UTC)
	if got := ical_instances(context.Background(), cal, from, until, time.UTC, false); len(got) != 1 || got[0].(map[string]any)["summary"] != "Daily" {
		t.Fatalf("the listing = %v, want the daily event", got)
	}
	if !ical_test_match(cal, cal.Children[0], nil, from, until) {
		t.Error("THE POINT: the query left out the occurrence the listing shows")
	}
}

// The query reads floating times and dates in the zone of the calendar's
// owner, as the listing does, not in UTC: a floating 09:00 in Los Angeles is
// 16:00 UTC in September.
func TestIcalQueryReadsFloatingTimesInTheOwnersZone(t *testing.T) {
	angeles, err := time.LoadLocation("America/Los_Angeles")
	if err != nil {
		t.Fatal(err)
	}
	timed := ical_test_component(t, "VEVENT", "DTSTART:20260907T090000\r\nDTEND:20260907T100000\r\n")
	day := ical_test_component(t, "VEVENT", "DTSTART;VALUE=DATE:20260910\r\n")
	at := func(date, hour int) time.Time { return time.Date(2026, 9, date, hour, 0, 0, 0, time.UTC) }
	for _, c := range []struct {
		name  string
		cal   *ical.Calendar
		from  time.Time
		until time.Time
		want  bool
	}{
		{"the floating hour in the owner's zone", timed, at(7, 16), at(7, 17), true},
		{"the floating hour as UTC reads it", timed, at(7, 9), at(7, 10), false},
		{"the evening of the day in the owner's zone", day, at(11, 3), at(11, 5), true},
		{"the night before the day in the owner's zone", day, at(10, 1), at(10, 3), false},
	} {
		steps := ical_budget_object
		matched := ical_query_for(context.Background(), c.cal, &steps, angeles).matches(c.cal.Children[0], nil, c.from, c.until)
		listed := len(ical_instances(context.Background(), c.cal, c.from, c.until, angeles, false)) == 1
		if matched != c.want || listed != c.want {
			t.Errorf("THE POINT: %s: matched %v, listed %v, want %v", c.name, matched, listed, c.want)
		}
	}
}

// ical_test_object is a calendar of the given components, each VEVENT
// stamped.
func ical_test_object(components ...string) string {
	return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + strings.ReplaceAll(strings.Join(components, ""), "BEGIN:VEVENT\r\n", "BEGIN:VEVENT\r\nDTSTAMP:20260101T000000Z\r\n") + "END:VCALENDAR\r\n"
}

// The summary's start and finish span every occurrence the object holds, not
// its first series' own times, so a range an app prefilters by them never
// leaves out an object with an occurrence in it: an override moved away from
// what it replaces, an extra date or an override before the series' start, a
// second UID or kind of component. finish is 0, open, when any of it recurs
// or an override's range runs on; recurring still says whether the first
// series does, which the editors read. A range override's moves are by the
// clock, so its earliest may fall up to a margin before its own start.
func TestIcalSummarySpansEveryOccurrence(t *testing.T) {
	at := func(month time.Month, day, hour int) int64 {
		return time.Date(2026, month, day, hour, 0, 0, 0, time.UTC).Unix()
	}
	margin := int64(ical_margin / time.Second)
	for _, c := range []struct {
		name      string
		text      string
		start     int64 // the earliest occurrence
		slack     int64 // how far before it the start may fall
		finish    int64
		recurring bool
	}{
		{"THE POINT: an event an override moves later", ical_test_object(
			"BEGIN:VEVENT\r\nUID:m1\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:m1\r\nRECURRENCE-ID:20260901T090000Z\r\nDTSTART:20260905T140000Z\r\nDTEND:20260905T150000Z\r\nEND:VEVENT\r\n"),
			at(9, 1, 9), 0, at(9, 5, 15), false},
		{"THE POINT: an event an override moves earlier", ical_test_object(
			"BEGIN:VEVENT\r\nUID:m2\r\nDTSTART:20260905T090000Z\r\nDTEND:20260905T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:m2\r\nRECURRENCE-ID:20260905T090000Z\r\nDTSTART:20260901T140000Z\r\nDTEND:20260901T150000Z\r\nEND:VEVENT\r\n"),
			at(9, 1, 14), 0, at(9, 5, 10), false},
		{"THE POINT: a series with an occurrence moved before its start", ical_test_object(
			"BEGIN:VEVENT\r\nUID:s1\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:s1\r\nRECURRENCE-ID:20260908T090000Z\r\nDTSTART:20260825T090000Z\r\nDTEND:20260825T100000Z\r\nEND:VEVENT\r\n"),
			at(8, 25, 9), 0, 0, true},
		{"THE POINT: an extra date before the start", ical_test_object(
			"BEGIN:VEVENT\r\nUID:r1\r\nDTSTART:20260910T090000Z\r\nDTEND:20260910T100000Z\r\nRDATE:20260915T090000Z,20260903T090000Z\r\nEND:VEVENT\r\n"),
			at(9, 3, 9), 0, 0, true},
		{"THE POINT: a second event of another UID", ical_test_object(
			"BEGIN:VEVENT\r\nUID:a1\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:b1\r\nDTSTART:20261001T090000Z\r\nDTEND:20261001T100000Z\r\nEND:VEVENT\r\n"),
			at(9, 1, 9), 0, at(10, 1, 10), false},
		{"THE POINT: an event beside a to-do listed first", ical_test_object(
			"BEGIN:VTODO\r\nUID:t1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260901T090000Z\r\nEND:VTODO\r\n",
			"BEGIN:VEVENT\r\nUID:e1\r\nDTSTART:20261001T090000Z\r\nDTEND:20261001T100000Z\r\nEND:VEVENT\r\n"),
			at(9, 1, 9), 0, at(10, 1, 10), false},
		{"THE POINT: a second event that recurs", ical_test_object(
			"BEGIN:VEVENT\r\nUID:a2\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:b2\r\nDTSTART:20260902T090000Z\r\nDTEND:20260902T100000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\n"),
			at(9, 1, 9), 0, 0, false},
		{"THE POINT: a range override moving the rest of its series earlier", ical_test_object(
			"BEGIN:VEVENT\r\nUID:f1\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:f1\r\nRECURRENCE-ID;RANGE=THISANDFUTURE:20260908T090000Z\r\nDTSTART:20260820T090000Z\r\nDTEND:20260820T100000Z\r\nEND:VEVENT\r\n"),
			at(8, 20, 9), margin, 0, true},
		// An extra date a minute after the occurrence the override names,
		// written in UTC, moves two weeks back by UTC's clock; the override
		// itself by New York's, across the change of 8 March, an hour later.
		{"THE POINT: a range override whose moves fall before its own start", ical_test_object(
			"BEGIN:VEVENT\r\nUID:f3\r\nDTSTART;TZID=America/New_York:20260312T090000\r\nDTEND;TZID=America/New_York:20260312T091500\r\nRRULE:FREQ=WEEKLY;COUNT=4\r\nRDATE:20260319T130100Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:f3\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20260319T090000\r\nDTSTART;TZID=America/New_York:20260305T090000\r\nDTEND;TZID=America/New_York:20260305T091500\r\nEND:VEVENT\r\n"),
			time.Date(2026, 3, 5, 13, 1, 0, 0, time.UTC).Unix(), margin, 0, true},
		{"a range override of an event that does not recur", ical_test_object(
			"BEGIN:VEVENT\r\nUID:f2\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:f2\r\nRECURRENCE-ID;RANGE=THISANDFUTURE:20260901T090000Z\r\nDTSTART:20260902T090000Z\r\nDTEND:20260902T100000Z\r\nEND:VEVENT\r\n"),
			at(9, 1, 9), margin, 0, false},
		{"an override whose start cannot be read adds nothing", ical_test_object(
			"BEGIN:VEVENT\r\nUID:u1\r\nDTSTART:20260901T090000Z\r\nDTEND:20260901T100000Z\r\nEND:VEVENT\r\n",
			"BEGIN:VEVENT\r\nUID:u1\r\nRECURRENCE-ID:20260901T090000Z\r\nDTSTART:soon\r\nEND:VEVENT\r\n"),
			at(9, 1, 9), 0, at(9, 1, 10), false},
	} {
		summary := ical_test_summary_start(t, c.text)
		if summary == nil {
			t.Errorf("%s: no summary", c.name)
			continue
		}
		start, _ := summary["start"].(int64)
		if start > c.start || start < c.start-c.slack || summary["finish"] != c.finish || summary["recurring"] != c.recurring {
			t.Errorf("%s: start %s, finish %v, recurring %v; want start %s (less at most %ds), finish %v, recurring %v", c.name,
				time.Unix(start, 0).UTC().Format(time.DateTime), summary["finish"], summary["recurring"],
				time.Unix(c.start, 0).UTC().Format(time.DateTime), c.slack, c.finish, c.recurring)
		}
		// Every occurrence the listing finds lies within the span.
		cal, _ := ical_decode(c.text)
		for _, item := range ical_instances(context.Background(), cal, time.Time{}, time.Time{}, time.UTC, false) {
			m := item.(map[string]any)
			if m["start"].(int64) < start || (c.finish != 0 && m["finish"].(int64) > c.finish) {
				t.Errorf("%s: an occurrence %s to %s lies outside the span", c.name,
					time.Unix(m["start"].(int64), 0).UTC().Format(time.DateTime), time.Unix(m["finish"].(int64), 0).UTC().Format(time.DateTime))
			}
		}
	}
}

// RFC 5545 lets a to-do or journal entry carry no start, and a to-do no due
// time either: a task for some day, a note of no date. Such an entry is
// summarised as stored, with no time of its own: it does not recur, and an
// object holding nothing else starts at 0 and is open-ended, as a to-do with
// no times overlaps every range (RFC 4791 9.9). Beside an event it leaves the
// span to the event. An event with no start, or an entry whose start cannot
// be read, is still refused.
func TestIcalSummaryTakesAnEntryWithNoStart(t *testing.T) {
	at := func(month time.Month, day, hour int) int64 {
		return time.Date(2026, month, day, hour, 0, 0, 0, time.UTC).Unix()
	}
	todo := func(uid string, body string) string {
		return "BEGIN:VTODO\r\nUID:" + uid + "\r\nDTSTAMP:20260101T000000Z\r\nSUMMARY:Someday\r\n" + body + "END:VTODO\r\n"
	}
	for _, c := range []struct {
		name      string
		text      string
		component string
		start     int64
		finish    int64
	}{
		{"THE POINT: a to-do with neither a start nor a due time", ical_test_object(todo("t1", "")), "VTODO", 0, 0},
		{"THE POINT: a to-do due alone", ical_test_object(todo("t2", "DUE:20260910T170000Z\r\n")), "VTODO", 0, 0},
		{"THE POINT: a journal entry with no start", ical_test_object("BEGIN:VJOURNAL\r\nUID:j1\r\nDTSTAMP:20260101T000000Z\r\nSUMMARY:Someday\r\nEND:VJOURNAL\r\n"), "VJOURNAL", 0, 0},
		{"THE POINT: a to-do with a rule and no start", ical_test_object(todo("t3", "RRULE:FREQ=DAILY\r\n")), "VTODO", 0, 0},
		{"THE POINT: a to-do with no start before an event", ical_test_object(todo("t4", ""),
			"BEGIN:VEVENT\r\nUID:e4\r\nDTSTART:20261001T090000Z\r\nDTEND:20261001T100000Z\r\nEND:VEVENT\r\n"), "VTODO", at(10, 1, 9), at(10, 1, 10)},
		{"THE POINT: a to-do with no start before a series", ical_test_object(todo("t5", ""),
			"BEGIN:VEVENT\r\nUID:e5\r\nDTSTART:20261001T090000Z\r\nDTEND:20261001T100000Z\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\n"), "VTODO", at(10, 1, 9), 0},
	} {
		summary := ical_test_summary_start(t, c.text)
		if summary == nil {
			t.Errorf("%s: refused", c.name)
			continue
		}
		if summary["component"] != c.component || summary["summary"] != "Someday" || summary["start"] != c.start || summary["finish"] != c.finish || summary["recurring"] != false || summary["allday"] != false {
			t.Errorf("%s: %v, want a %s from %d to %d, not recurring", c.name, summary, c.component, c.start, c.finish)
		}
		// Every occurrence the listing finds lies within the span.
		cal, _ := ical_decode(c.text)
		for _, item := range ical_instances(context.Background(), cal, time.Time{}, time.Time{}, time.UTC, false) {
			m := item.(map[string]any)
			if m["start"].(int64) < c.start || (c.finish != 0 && m["finish"].(int64) > c.finish) {
				t.Errorf("%s: an occurrence %v lies outside the span", c.name, m)
			}
		}
	}
	for _, c := range []struct {
		name string
		text string
	}{
		{"an event with no start", ical_test_object("BEGIN:VEVENT\r\nUID:e6\r\nSUMMARY:Nowhen\r\nEND:VEVENT\r\n")},
		{"an event with no start, before a to-do with none", ical_test_object("BEGIN:VEVENT\r\nUID:e7\r\nEND:VEVENT\r\n", todo("t7", ""))},
		{"a to-do whose start cannot be read", ical_test_object(todo("t8", "DTSTART:soon\r\n"))},
		{"a journal entry whose start cannot be read", ical_test_object("BEGIN:VJOURNAL\r\nUID:j9\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:soon\r\nEND:VJOURNAL\r\n")},
	} {
		if summary := ical_test_summary_start(t, c.text); summary != nil {
			t.Errorf("%s: %v, want it refused", c.name, summary)
		}
	}
	// As the app reads it.
	builtin := sl.NewBuiltin("mochi.ical.summary", api_ical_summary)
	value, err := api_ical_summary(ical_test_thread(), builtin, sl.Tuple{sl.String(ical_test_object(todo("t1", "")))}, nil)
	if err != nil || value == sl.None {
		t.Fatalf("THE POINT: mochi.ical.summary of a to-do with no times = %v, %v", value, err)
	}
	if m := sl_decode(value).(map[string]any); m["uid"] != "t1" || m["component"] != "VTODO" || m["start"] != int64(0) || m["finish"] != int64(0) {
		t.Errorf("mochi.ical.summary of a to-do with no times = %v", m)
	}
}

// A DURATION's days, and its weeks, are nominal (RFC 5545 3.3.6): from 09:00
// the day before the clocks go forward, P1D ends at 09:00 the next day, 23
// hours later, not 24, and the time part is exact. That holds for each
// occurrence of a series from its own start, for an extra date's period, a
// to-do's duration, an override moving the rest of its series, an alarm set
// off by the end, and an alarm's repeats. In Berlin the clocks go forward at
// 02:00 on 29 March 2026.
func TestIcalDurationCountsDaysByTheClock(t *testing.T) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	clock := func(day, hour, minute int) time.Time { return time.Date(2026, 3, day, hour, minute, 0, 0, berlin) }
	// finishes lists each occurrence of an expansion over March and early
	// April as its start and finish by Berlin's clock.
	finishes := func(cal *ical.Calendar) []string {
		var got []string
		for _, item := range ical_instances(context.Background(), cal, clock(1, 0, 0), clock(1, 0, 0).AddDate(0, 1, 15), berlin, false) {
			m := item.(map[string]any)
			got = append(got, time.Unix(m["start"].(int64), 0).In(berlin).Format("01-02 15:04")+"/"+time.Unix(m["finish"].(int64), 0).In(berlin).Format("01-02 15:04"))
		}
		return got
	}
	matched := func(cal *ical.Calendar, comp *ical.Component, from, until time.Time) bool {
		steps := ical_budget_object
		return ical_query_for(context.Background(), cal, &steps, berlin).matches(comp, nil, from, until)
	}

	for _, c := range []struct {
		name   string
		body   string
		finish time.Time
	}{
		{"THE POINT: a day", "DTSTART;TZID=Europe/Berlin:20260328T090000\r\nDURATION:P1D\r\n", clock(29, 9, 0)},
		{"THE POINT: a week", "DTSTART;TZID=Europe/Berlin:20260325T090000\r\nDURATION:P1W\r\n", time.Date(2026, 4, 1, 9, 0, 0, 0, berlin)},
		{"THE POINT: a day and two hours", "DTSTART;TZID=Europe/Berlin:20260328T090000\r\nDURATION:P1DT2H\r\n", clock(29, 11, 0)},
		{"hours alone, exact", "DTSTART;TZID=Europe/Berlin:20260328T090000\r\nDURATION:PT24H\r\n", clock(29, 10, 0)},
	} {
		cal := ical_test_component(t, "VEVENT", c.body)
		start := clock(28, 9, 0)
		if c.name == "THE POINT: a week" {
			start = clock(25, 9, 0)
		}
		want := []string{start.Format("01-02 15:04") + "/" + c.finish.In(berlin).Format("01-02 15:04")}
		if got := finishes(cal); strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("%s: listed %v, want %v", c.name, got, want)
		}
		if summary := ical_summary(cal); summary == nil || summary["finish"] != c.finish.Unix() {
			t.Errorf("%s: summary %v, want finish %s", c.name, summary, c.finish.In(berlin).Format("01-02 15:04"))
		}
		if matched(cal, cal.Children[0], c.finish, c.finish.Add(time.Hour)) || !matched(cal, cal.Children[0], c.finish.Add(-time.Hour), c.finish) {
			t.Errorf("%s: the query did not end it at %s", c.name, c.finish.In(berlin).Format("01-02 15:04"))
		}
	}

	series := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260321T090000\r\nDURATION:P1D\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n")
	if got, want := finishes(series), []string{"03-21 09:00/03-22 09:00", "03-28 09:00/03-29 09:00", "04-04 09:00/04-05 09:00"}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("THE POINT: a series lasting a day = %v, want %v", got, want)
	}
	if matched(series, series.Children[0], clock(29, 9, 30), clock(29, 10, 30)) {
		t.Error("THE POINT: the query found the series' second occurrence an hour after it ended")
	}

	period := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260321T090000\r\nDTEND;TZID=Europe/Berlin:20260321T100000\r\nRDATE;VALUE=PERIOD;TZID=Europe/Berlin:20260328T090000/P1D\r\n")
	if got, want := finishes(period), []string{"03-21 09:00/03-21 10:00", "03-28 09:00/03-29 09:00"}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("THE POINT: an extra date's period of a day = %v, want %v", got, want)
	}
	if matched(period, period.Children[0], clock(29, 9, 30), clock(29, 10, 30)) {
		t.Error("THE POINT: the query found an extra date's period an hour after it ended")
	}

	todo := ical_test_component(t, "VTODO", "DTSTART;TZID=Europe/Berlin:20260328T090000\r\nDURATION:P1D\r\n")
	if matched(todo, todo.Children[0], clock(29, 9, 30), clock(29, 10, 30)) || !matched(todo, todo.Children[0], clock(29, 8, 30), clock(29, 9, 30)) {
		t.Error("THE POINT: the query did not end a to-do lasting a day at 09:00 the next day")
	}

	moved, err := ical_decode(ical_test_object(
		"BEGIN:VEVENT\r\nUID:p1\r\nDTSTART;TZID=Europe/Berlin:20260314T090000\r\nDTEND;TZID=Europe/Berlin:20260314T100000\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\nEND:VEVENT\r\n",
		"BEGIN:VEVENT\r\nUID:p1\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=Europe/Berlin:20260321T090000\r\nDTSTART;TZID=Europe/Berlin:20260321T090000\r\nDURATION:P1D\r\nEND:VEVENT\r\n"))
	if err != nil {
		t.Fatal(err)
	}
	if got, want := finishes(moved), []string{"03-14 09:00/03-14 10:00", "03-21 09:00/03-22 09:00", "03-28 09:00/03-29 09:00"}; strings.Join(got, " ") != strings.Join(want, " ") {
		t.Errorf("THE POINT: a range override lasting a day = %v, want %v", got, want)
	}
	if matched(moved, moved.Children[1], clock(29, 9, 30), clock(29, 10, 30)) {
		t.Error("THE POINT: the query found an occurrence a range override moved an hour after it ended")
	}

	ending := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260328T090000\r\nDURATION:P1D\r\n"+
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:End\r\nTRIGGER;RELATED=END:PT0S\r\nEND:VALARM\r\n")
	if !matched(ending, ending.Children[0].Children[0], clock(29, 9, 0), clock(29, 9, 1)) {
		t.Error("THE POINT: an alarm at the end of an event lasting a day did not go off at 09:00 the next day")
	}
	repeated := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260328T090000\r\nDTEND;TZID=Europe/Berlin:20260328T100000\r\n"+
		"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Daily\r\nTRIGGER:-PT1H\r\nREPEAT:2\r\nDURATION:P1D\r\nEND:VALARM\r\n")
	for _, day := range []int{28, 29, 30} {
		if !matched(repeated, repeated.Children[0].Children[0], clock(day, 8, 0), clock(day, 8, 1)) {
			t.Errorf("THE POINT: an alarm repeating daily did not go off at 08:00 on %d March", day)
		}
	}
	if matched(repeated, repeated.Children[0].Children[0], clock(29, 9, 0), clock(29, 9, 1)) || matched(repeated, repeated.Children[0].Children[0], clock(31, 8, 0), clock(31, 8, 1)) {
		t.Error("an alarm repeating daily went off an hour late or once too often")
	}
}

// A trigger's days and weeks are nominal too: one day before 09:00 on the day
// the clocks go forward is 09:00 the day before, 23 hours earlier, by the clock
// of the time it is relative to, the start's zone or the end's, and its time
// part is exact. Each alarm an expansion lists carries as due the moment it
// goes off for its occurrence, and the query matches it there; offset stays
// the seconds it always was, each day 86,400, for the apps that read it, and
// an alarm at a fixed time is {at} alone, as they compare it. In Berlin the
// clocks go forward at 02:00 on 29 March 2026 and back at 03:00 on 25
// October; in New York they went forward on 8 March.
func TestIcalAlarmsCountDaysByTheClock(t *testing.T) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	clock := func(month time.Month, day, hour, minute int) time.Time {
		return time.Date(2026, month, day, hour, minute, 0, 0, berlin)
	}
	alarmed := func(kind string, body string, trigger string) *ical.Calendar {
		return ical_test_component(t, kind, body+"BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\n"+trigger+"\r\nEND:VALARM\r\n")
	}
	matched := func(cal *ical.Calendar, from, until time.Time) bool {
		steps := ical_budget_object
		return ical_query_for(context.Background(), cal, &steps, berlin).matches(cal.Children[0].Children[0], nil, from, until)
	}
	show := func(t time.Time) string { return t.In(berlin).Format("01-02 15:04") }
	timed := "DTSTART;TZID=Europe/Berlin:20260329T090000\r\nDTEND;TZID=Europe/Berlin:20260329T100000\r\n"
	for _, c := range []struct {
		name    string
		kind    string
		body    string
		trigger string
		offset  int64
		due     time.Time
	}{
		{"THE POINT: a day before the start", "VEVENT", timed, "TRIGGER:-P1D", -86400, clock(3, 28, 9, 0)},
		{"THE POINT: a week before the start", "VEVENT", timed, "TRIGGER:-P1W", -604800, clock(3, 22, 9, 0)},
		{"THE POINT: a day and an hour before the start", "VEVENT", timed, "TRIGGER:-P1DT1H", -90000, clock(3, 28, 8, 0)},
		{"THE POINT: a day after the start", "VEVENT", "DTSTART;TZID=Europe/Berlin:20260328T090000\r\nDTEND;TZID=Europe/Berlin:20260328T100000\r\n", "TRIGGER:P1D", 86400, clock(3, 29, 9, 0)},
		{"THE POINT: a day before the end", "VEVENT", timed, "TRIGGER;RELATED=END:-P1D", -86400, clock(3, 28, 10, 0)},
		{"THE POINT: a day before the end, by the clock of the end's zone", "VEVENT",
			"DTSTART;TZID=America/New_York:20260329T040000\r\nDTEND;TZID=Europe/Berlin:20260329T110000\r\n", "TRIGGER;RELATED=END:-P1D", -86400, clock(3, 28, 11, 0)},
		{"THE POINT: a day before a whole day", "VEVENT", "DTSTART;VALUE=DATE:20260330\r\n", "TRIGGER:-P1D", -86400, clock(3, 29, 0, 0)},
		{"THE POINT: a day before a to-do is due", "VTODO", "DUE;TZID=Europe/Berlin:20260329T090000\r\n", "TRIGGER;RELATED=END:-P1D", -86400, clock(3, 28, 9, 0)},
		{"THE POINT: a day before a to-do is due, by the clock of its due time's zone", "VTODO",
			"DTSTART;TZID=America/New_York:20260329T030000\r\nDUE;TZID=Europe/Berlin:20260329T110000\r\n", "TRIGGER;RELATED=END:-P1D", -86400, clock(3, 28, 11, 0)},
		{"hours alone, exact", "VEVENT", timed, "TRIGGER:-PT24H", -86400, clock(3, 28, 8, 0)},
	} {
		cal := alarmed(c.kind, c.body, c.trigger)
		if c.kind == "VEVENT" {
			instances := ical_instances(context.Background(), cal, time.Time{}, time.Time{}, berlin, true)
			want := fmt.Sprint([]any{map[string]any{"due": c.due.Unix(), "offset": c.offset, "related": map[bool]string{true: "end", false: "start"}[strings.Contains(c.trigger, "END")]}})
			if len(instances) != 1 || fmt.Sprint(instances[0].(map[string]any)["alarms"]) != want {
				t.Errorf("%s: listed %v, want alarms %s, due %s", c.name, instances, want, show(c.due))
			}
		}
		if !matched(cal, c.due, c.due.Add(time.Minute)) {
			t.Errorf("%s: the query did not match it at %s", c.name, show(c.due))
		}
		if matched(cal, c.due.Add(-61*time.Minute), c.due) || matched(cal, c.due.Add(time.Minute), c.due.Add(61*time.Minute)) {
			t.Errorf("%s: the query matched it within an hour of %s", c.name, show(c.due))
		}
	}

	// Each occurrence of a series from its own start, the clocks going back
	// between the second and the day before it.
	series := alarmed("VEVENT", "DTSTART;TZID=Europe/Berlin:20261018T090000\r\nDTEND;TZID=Europe/Berlin:20261018T100000\r\nRRULE:FREQ=WEEKLY;COUNT=3\r\n", "TRIGGER:-P1D")
	var dues []string
	for _, item := range ical_instances(context.Background(), series, time.Time{}, time.Time{}, berlin, true) {
		for _, alarm := range item.(map[string]any)["alarms"].([]any) {
			due, _ := alarm.(map[string]any)["due"].(int64)
			dues = append(dues, show(time.Unix(due, 0)))
		}
	}
	if want := []string{"10-17 09:00", "10-24 09:00", "10-31 09:00"}; strings.Join(dues, " ") != strings.Join(want, " ") {
		t.Errorf("THE POINT: a series' alarms a day before each occurrence fall due at %v, want %v", dues, want)
	}
	for _, day := range []int{17, 24, 31} {
		if !matched(series, clock(10, day, 9, 0), clock(10, day, 9, 1)) {
			t.Errorf("THE POINT: the query did not match a series' alarm at 09:00 on %d October", day)
		}
	}
	if matched(series, clock(10, 24, 10, 0), clock(10, 24, 10, 1)) {
		t.Error("the query matched a series' alarm at its length in seconds before an occurrence")
	}

	fixed := alarmed("VEVENT", timed, "TRIGGER;VALUE=DATE-TIME:20260328T120000Z")
	instances := ical_instances(context.Background(), fixed, time.Time{}, time.Time{}, berlin, true)
	if want := fmt.Sprint([]any{map[string]any{"at": time.Date(2026, 3, 28, 12, 0, 0, 0, time.UTC).Unix()}}); len(instances) != 1 || fmt.Sprint(instances[0].(map[string]any)["alarms"]) != want {
		t.Errorf("an alarm at a fixed time was listed as %v, want %s", instances, want)
	}
}

// A duration of hundreds of thousands of days is longer than a time.Duration
// holds: its length is the longest one either way, not one wrapped round past
// zero, so a series lasting that long still reaches every range after it
// starts.
func TestIcalDurationHoldsALengthPastTheLongest(t *testing.T) {
	if got := (ical_duration{days: 200000}).length(); got != math.MaxInt64 {
		t.Errorf("THE POINT: 200,000 days are %v long", got)
	}
	if got := (ical_duration{days: -200000, exact: -time.Hour}).length(); got != math.MinInt64 {
		t.Errorf("THE POINT: 200,000 days back are %v long", got)
	}
	series := ical_test_component(t, "VEVENT", "DTSTART:20260101T090000Z\r\nDURATION:P200000D\r\nRRULE:FREQ=YEARLY;COUNT=2\r\n")
	from := time.Date(2100, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := ical_instances(context.Background(), series, from, from.AddDate(0, 0, 1), time.UTC, false); len(got) != 2 {
		t.Errorf("THE POINT: a series lasting 200,000 days listed %d occurrences in 2100, want 2", len(got))
	}
}

// ical_test_shuffled is the values from 0 up to count as a list part of a
// rule, in an order that is not sorted: stride and count share no factor.
func ical_test_shuffled(count, stride int) string {
	values := make([]string, count)
	for i := range values {
		values[i] = fmt.Sprint(i * stride % count)
	}
	return strings.Join(values, ",")
}

// A rule's times of day are built when it is first walked, a step each:
// building them when the rule was read cost no step, so an object of two
// hundred rules of every second of the day built and sorted seventeen million
// times for each listing and each query, however few steps were left. The
// listing leaves out what its budget cannot reach, the query counts it a
// match, and a series the query comes to with no steps left is not read.
func TestIcalChargesTheTimesARuleBuilds(t *testing.T) {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	rule := "RRULE:FREQ=DAILY;COUNT=1;BYHOUR=" + ical_test_shuffled(24, 7) + ";BYMINUTE=" + ical_test_shuffled(60, 37) + ";BYSECOND=" + ical_test_shuffled(60, 37) + "\r\n"
	for i := 0; i < 200; i++ {
		b.WriteString("BEGIN:VEVENT\r\nUID:t1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Europe/Berlin:20260101T000000\r\n" + rule + "END:VEVENT\r\n")
	}
	b.WriteString("END:VCALENDAR\r\n")
	cal, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	var listed []any
	work := ical_test_count(func() {
		listed = ical_instances(context.Background(), cal, time.Date(2025, 12, 31, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
	})
	ical_test_paid(t, "listing 200 rules of 86,400 times", work)
	if len(listed) == 0 || len(listed) >= 200 {
		t.Errorf("THE POINT: %d of 200 rules of 86,400 times listed from %d steps, want those the steps reach", len(listed), ical_budget_instances)
	}
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
		Name: ical.CompEvent, Start: time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), End: time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC),
	}}}}
	budget := ical_budget_query
	work = ical_test_count(func() {
		if !dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "t.ics", Data: cal}, &budget, time.UTC) {
			t.Error("an object whose steps ran out did not match")
		}
	})
	ical_test_paid(t, "querying 200 rules of 86,400 times", work)
	steps := 1
	q := ical_query_for(context.Background(), cal, &steps, time.UTC)
	if !q.matches(cal.Children[0], nil, time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, 1, 2, 0, 0, 0, 0, time.UTC)) {
		t.Error("a test with no steps left did not match")
	}
	if s := q.series[cal.Children[0]]; s == nil || s.ok {
		t.Error("THE POINT: a series was read with no steps left")
	}
}

// A listing whose steps have run out reads no further series that recurs:
// each was still read, its dates parsed twice, though no step was left to
// walk it, so six series of 100,000 periods after a rule that never matches
// took over a second.
func TestIcalInstancesStopOnceTheStepsRunOut(t *testing.T) {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	b.WriteString("BEGIN:VEVENT\r\nUID:r1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T000000Z\r\nRRULE:FREQ=DAILY;BYMONTH=2;BYMONTHDAY=30\r\nEND:VEVENT\r\n")
	periods := strings.TrimSuffix(strings.Repeat("20260101T000000Z/PT1H,", 100000), ",")
	for i := 0; i < 6; i++ {
		b.WriteString("BEGIN:VEVENT\r\nUID:r1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T000000Z\r\nRDATE;VALUE=PERIOD:" + periods + "\r\nEND:VEVENT\r\n")
	}
	b.WriteString("BEGIN:VEVENT\r\nUID:single\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260101T090000Z\r\nEND:VEVENT\r\n")
	b.WriteString("END:VCALENDAR\r\n")
	cal, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	var listed []any
	work := ical_test_count(func() {
		listed = ical_instances(context.Background(), cal, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), time.UTC, false)
	})
	if work.values != 0 {
		t.Errorf("THE POINT: the listing read %d dates of series its steps did not reach", work.values)
	}
	if len(listed) != 1 || listed[0].(map[string]any)["uid"] != "single" {
		t.Errorf("the listing = %v, want the event that does not recur", listed)
	}
}

// An hourly period's times are built before its days are tested, a step
// each: a rule that matches no day built 3,600 of them a day for three steps,
// so a listing walked a million days, minutes of one core. A step pays for
// each, whatever the budget, so a small one shows it.
func TestIcalChargesEachPeriodsTimes(t *testing.T) {
	cal := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:00010101T000000\r\nRRULE:FREQ=HOURLY;BYMONTH=2;BYMONTHDAY=30;BYMINUTE="+ical_test_shuffled(60, 37)+";BYSECOND="+ical_test_shuffled(60, 37)+"\r\n")
	steps := 100000
	work := ical_test_count(func() {
		if got := ical_listing(context.Background(), cal, time.Time{}, time.Time{}, time.UTC, false, &steps); len(got) != 0 {
			t.Errorf("a rule that never matches listed %d occurrences", len(got))
		}
	})
	ical_test_paid(t, "the listing", work)
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
		Name: ical.CompEvent, Start: time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC),
	}}}}
	budget := 100000
	work = ical_test_count(func() {
		if !dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "h.ics", Data: cal}, &budget, time.UTC) {
			t.Error("a walk its steps ran out on did not match")
		}
	})
	ical_test_paid(t, "the query", work)
}

// A date property's values are read by its name, VALUE and TZID alone, built
// once for the property: each of five thousand periods copied ten thousand
// parameters, a minute for an object of a megabyte in each listing, summary
// and query.
func TestIcalReadsAPropertysParametersOnce(t *testing.T) {
	var params, values strings.Builder
	for i := 0; i < 10000; i++ {
		fmt.Fprintf(&params, ";X%d=", i)
	}
	first := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	for i := 0; i < 5000; i++ {
		if i > 0 {
			values.WriteString(",")
		}
		values.WriteString(first.Add(time.Duration(i)*time.Hour).Format(ical_time_format) + "/PT1H")
	}
	cal := ical_test_component(t, "VEVENT", "DTSTART:20260101T090000Z\r\nDTEND:20260101T093000Z\r\nRDATE;VALUE=PERIOD"+params.String()+":"+values.String()+"\r\n")
	busy := ical_test_component(t, "VFREEBUSY", "FREEBUSY"+params.String()+":"+values.String()+"\r\n")
	for _, c := range []struct {
		name string
		run  func() bool
	}{
		{"summary", func() bool { return ical_summary(cal)["start"] == first.Unix() }},
		{"listing", func() bool {
			got := ical_instances(context.Background(), cal, time.Date(2026, 1, 2, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 3, 0, 0, 0, 0, time.UTC), time.UTC, false)
			return len(got) == 24 && got[0].(map[string]any)["finish"].(int64)-got[0].(map[string]any)["start"].(int64) == 3600
		}},
		{"query", func() bool {
			return ical_test_match(cal, cal.Children[0], nil, time.Date(2026, 3, 1, 0, 30, 0, 0, time.UTC), time.Date(2026, 3, 1, 0, 40, 0, 0, time.UTC))
		}},
		{"free time", func() bool {
			return !ical_test_match(busy, busy.Children[0], nil, time.Date(2027, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2027, 3, 2, 0, 0, 0, 0, time.UTC))
		}},
	} {
		work := ical_test_count(func() {
			if !c.run() {
				t.Errorf("%s: the periods were not read", c.name)
			}
		})
		// Each value is read with VALUE and TZID at most.
		if work.values == 0 || work.parameters > 2*work.values {
			t.Errorf("THE POINT: %s: %d values of a property of 10,000 parameters were read with %d parameters", c.name, work.values, work.parameters)
		}
	}
	// A query spends a step for each value each time it reads them: as
	// dates of the series, as periods, and as the dates the series sorts. A
	// range before them all is reached by the walk at once.
	steps := ical_budget_object
	ical_query_for(context.Background(), cal, &steps, time.UTC).matches(cal.Children[0], nil, time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 2, 0, 0, 0, 0, time.UTC))
	if spent := ical_budget_object - steps; spent < 3*5000 {
		t.Errorf("THE POINT: a test of 5,000 periods spent %d steps, want one for each value each time it is read", spent)
	}
}

// A query tests only the alarms the listing reads, the first twenty of a
// component, and reads a series' exception dates once: each of thousands of
// alarms walked the series again, sorting ten thousand exception dates and
// stepping past each, seconds for an object.
func TestIcalQueryBoundsItsAlarms(t *testing.T) {
	var b strings.Builder
	for i := 1; i <= 21; i++ {
		fmt.Fprintf(&b, "BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\nTRIGGER:-PT%dM\r\nEND:VALARM\r\n", i)
	}
	cal := ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\n"+b.String())
	at := func(hour, minute, second int) time.Time {
		return time.Date(2026, 9, 7, hour, minute, second, 0, time.UTC)
	}
	listed := ical_instances(context.Background(), cal, at(0, 0, 0), at(23, 0, 0), time.UTC, true)
	if len(listed) != 1 || len(listed[0].(map[string]any)["alarms"].([]any)) != 20 {
		t.Fatalf("the listing = %v, want one occurrence of twenty alarms", listed)
	}
	if !ical_test_match(cal, cal.Children[0].Children[19], nil, at(8, 39, 30), at(8, 40, 30)) {
		t.Error("the twentieth alarm did not match its trigger")
	}
	if ical_test_match(cal, cal.Children[0].Children[20], nil, at(8, 38, 30), at(8, 39, 30)) {
		t.Error("THE POINT: the twenty-first alarm, which the listing leaves out, matched its trigger")
	}

	var exceptions strings.Builder
	for i := 0; i < 10000; i++ {
		if i > 0 {
			exceptions.WriteString(",")
		}
		exceptions.WriteString(time.Date(1900, 1, 1, 9, 0, 0, 0, time.UTC).AddDate(0, 0, i).Format(ical_time_format))
	}
	alarm := "BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\nTRIGGER:-PT1M\r\nEND:VALARM\r\n"
	many, err := ical_decode(dav_query_object("VEVENT", "DTSTART:20260101T090000Z\r\nRRULE:FREQ=DAILY;COUNT=1\r\nEXDATE:"+exceptions.String()+"\r\n"+strings.Repeat(alarm, 3000)))
	if err != nil {
		t.Fatal(err)
	}
	query := &caldav.CalendarQuery{CompFilter: caldav.CompFilter{Name: ical.CompCalendar, Comps: []caldav.CompFilter{{
		Name: ical.CompEvent, Comps: []caldav.CompFilter{{Name: ical.CompAlarm, Start: time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC), End: time.Date(2026, 9, 2, 0, 0, 0, 0, time.UTC)}},
	}}}}
	budget := ical_budget_query
	work := ical_test_count(func() {
		if dav_query_matches(context.Background(), query, &caldav.CalendarObject{Path: "a.ics", Data: many}, &budget, time.UTC) {
			t.Error("an alarm matched a day none of its triggers falls on")
		}
	})
	if work.Walks == 0 || work.Walks > ical_alarms_maximum {
		t.Errorf("THE POINT: testing 3,000 alarms walked the series %d times, want once for each of the %d the listing reads", work.Walks, ical_alarms_maximum)
	}
	// The exception dates are sorted once for the object; each walk's own
	// work is a few units.
	if work.Work >= 2*10000 {
		t.Errorf("THE POINT: the walks did %d units of work, sorting 10,000 exception dates more than once", work.Work)
	}
	ical_test_paid(t, "the walks", work)
	if search := work.Read * int64(bits.Len(10000)+1); work.Read == 0 || work.Compared > search {
		t.Errorf("THE POINT: %d times read compared %d exception dates, want at most %d", work.Read, work.Compared, search)
	}
}

// Every alarm counts toward the cap, a repeat of an earlier one too, so the
// first twenty a component carries are read and no more: counting only the
// distinct ones read all of twenty thousand copies.
func TestIcalAlarmsCountEveryAlarmTowardTheCap(t *testing.T) {
	alarm := func(minutes int) string {
		return fmt.Sprintf("BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\nTRIGGER:-PT%dM\r\nEND:VALARM\r\n", minutes)
	}
	cal := ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\n"+strings.Repeat(alarm(1), 25)+alarm(5))
	read := map[*ical.Component]bool{}
	alarms := ical_alarms(cal.Children[0], time.UTC, read)
	if len(alarms) != 1 || len(read) != ical_alarms_maximum {
		t.Errorf("THE POINT: %d alarms listed and %d read from 25 copies and one more, want 1 and %d", len(alarms), len(read), ical_alarms_maximum)
	}
}

// A listing holds an object's overrides to the cap its series walk is held
// to: 150,000 of them were all listed, 951 MB in one call.
func TestIcalInstancesHoldOverridesToTheCap(t *testing.T) {
	var b strings.Builder
	b.WriteString("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n")
	first := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC)
	for i := 0; i < ical_instances_maximum+50; i++ {
		at := first.Add(time.Duration(i) * time.Hour).Format(ical_time_format)
		fmt.Fprintf(&b, "BEGIN:VEVENT\r\nUID:x\r\nDTSTAMP:20260101T000000Z\r\nRECURRENCE-ID:%s\r\nDTSTART:%s\r\nDURATION:PT30M\r\nEND:VEVENT\r\n", at, at)
	}
	b.WriteString("END:VCALENDAR\r\n")
	cal, err := ical_decode(b.String())
	if err != nil {
		t.Fatal(err)
	}
	if listed := ical_instances(context.Background(), cal, first, first.AddDate(5, 0, 0), time.UTC, false); len(listed) != ical_instances_maximum {
		t.Errorf("THE POINT: %d overrides listed, want the cap, %d", len(listed), ical_instances_maximum)
	}
}

// A rule's UNTIL without Z is a time in the series' zone, as its start is,
// and a date runs to the end of its day: read in UTC, as the library reads
// it, a weekly series in New York ending on 26 January 2026 lost the 26th.
func TestIcalUntilIsReadInTheSeriesZone(t *testing.T) {
	newyork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	text := ical_test_events(
		"UID:days\r\nDTSTART;VALUE=DATE:20260105\r\nRRULE:FREQ=WEEKLY;UNTIL=20260126",
		"UID:floating\r\nDTSTART:20260105T090000\r\nDURATION:PT1H\r\nRRULE:FREQ=WEEKLY;UNTIL=20260126T090000",
		"UID:zoned\r\nDTSTART;TZID=America/New_York:20260105T090000\r\nDURATION:PT1H\r\nRRULE:FREQ=WEEKLY;UNTIL=20260126",
		"UID:utc\r\nDTSTART:20260105T090000Z\r\nDURATION:PT1H\r\nRRULE:FREQ=WEEKLY;UNTIL=20260126T090000Z",
	)
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for _, value := range ical_instances(context.Background(), cal, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC), newyork, false) {
		counts[value.(map[string]any)["uid"].(string)]++
	}
	for _, uid := range []string{"days", "floating", "zoned", "utc"} {
		if counts[uid] != 4 {
			t.Errorf("THE POINT: %s: %d occurrences, want 4, the 26th included", uid, counts[uid])
		}
	}
	steps := ical_budget_object
	if !ical_query_for(context.Background(), cal, &steps, newyork).matches(cal.Children[0], nil, time.Date(2026, 1, 26, 5, 0, 0, 0, time.UTC), time.Date(2026, 1, 27, 5, 0, 0, 0, time.UTC)) {
		t.Error("THE POINT: a query of the 26th does not find the all-day series' last day")
	}
}

// ical_resolve looks a name up once a call, from the zone cache, and a name no
// zone source holds without the zone files: an object naming 100,000 zones
// that do not exist, on properties no date is read from, looked each up in
// the zone files, two seconds a read. What is counted is the zones loaded and
// the reads of the zone sources, not the time taken.
func TestIcalResolveBoundsItsLookups(t *testing.T) {
	var b strings.Builder
	prefix := fmt.Sprintf("Junk%d", time.Now().UnixNano())
	for i := 0; i < 100000; i++ {
		fmt.Fprintf(&b, "X-NAMED;TZID=%s/%d:v\r\n", prefix, i)
	}
	cal := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260907T090000\r\n"+b.String())
	for _, name := range []string{"Europe/Berlin", "America/Lima"} {
		if _, err := ical.LoadLocation(name); err != nil {
			t.Fatal(err)
		}
	}
	loads, reads := ical.Lookups()
	if got := ical_summary(cal); got == nil || got["start"] != time.Date(2026, 9, 7, 7, 0, 0, 0, time.UTC).Unix() {
		t.Errorf("the summary = %v", got)
	}
	if loaded, read := ical.Lookups(); loaded != loads || read != reads {
		t.Errorf("THE POINT: summarising an object naming 100,000 zones loaded %d zones and read the zone sources %d times", loaded-loads, read-reads)
	}
	known := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260907T090000\r\nDTEND;TZID=America/Lima:20260907T050000\r\n")
	loads, _ = ical.Lookups()
	for i := 0; i < 30000; i++ {
		if ical_resolve(known) != known {
			t.Fatal("an object naming zones the database holds was copied")
		}
	}
	if loaded, _ := ical.Lookups(); loaded != loads {
		t.Errorf("THE POINT: 30,000 reads of two known zones loaded %d zones", loaded-loads)
	}
}

// A series starts at its component's DTSTART: a DTSTART part some writers put
// inside RRULE, which RFC 5545's grammar has no place for, started it there
// instead, read in UTC, so the listing and the query found occurrences years
// before the start the summary gives the app.
func TestIcalStartsASeriesAtItsOwnStart(t *testing.T) {
	berlin, err := time.LoadLocation("Europe/Berlin")
	if err != nil {
		t.Fatal(err)
	}
	cal := ical_test_component(t, "VEVENT", "DTSTART;TZID=Europe/Berlin:20260105T090000\r\nDTEND;TZID=Europe/Berlin:20260105T100000\r\nRRULE:FREQ=WEEKLY;COUNT=3;DTSTART=20000103T090000Z\r\n")
	listed := ical_instances(context.Background(), cal, time.Time{}, time.Time{}, berlin, false)
	if len(listed) != 3 {
		t.Fatalf("THE POINT: %d occurrences listed, want 3 from the component's start", len(listed))
	}
	for i, item := range listed {
		if want := time.Date(2026, 1, 5+7*i, 9, 0, 0, 0, berlin).Unix(); item.(map[string]any)["start"] != want {
			t.Errorf("occurrence %d starts %v, want %v", i, item.(map[string]any)["start"], want)
		}
	}
	if ical_test_match(cal, cal.Children[0], nil, time.Date(2000, 1, 3, 0, 0, 0, 0, time.UTC), time.Date(2000, 1, 4, 0, 0, 0, 0, time.UTC)) {
		t.Error("THE POINT: the query matched a day of the rule's own DTSTART part")
	}
	if !ical_test_match(cal, cal.Children[0], nil, time.Date(2026, 1, 12, 0, 0, 0, 0, time.UTC), time.Date(2026, 1, 13, 0, 0, 0, 0, time.UTC)) {
		t.Error("the query did not match the second week")
	}
}

// A fault met in a query's test answers as a match, as a test the steps run
// out on does: the client fetches the object and reads it itself, where one
// left out tells a syncing client it is gone.
func TestIcalQueryCountsAFaultAsAMatch(t *testing.T) {
	cal := ical_test_component(t, "VEVENT", "DTSTART:20260907T090000Z\r\nDTEND:20260907T100000Z\r\n")
	steps := ical_budget_object
	q := ical_query_for(context.Background(), cal, &steps, time.UTC)
	// No input still faults the query, so one is made by hand: its record of
	// each component's periods is gone.
	q.periods = nil
	if !q.matches(cal.Children[0], nil, time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)) {
		t.Error("THE POINT: a test that faulted did not match")
	}
}

// An alarm related to the end of an occurrence that ends before it starts
// goes off from its start in the query, as in the listing, which reads such
// an end as the start: the query read the written end, an hour away.
func TestIcalAlarmsOfAnOccurrenceEndingBeforeItStarts(t *testing.T) {
	alarm := "BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Done\r\nTRIGGER;RELATED=END:PT0S\r\nEND:VALARM\r\n"
	at := func(hour, minute int) time.Time { return time.Date(2026, 9, 7, hour, minute, 0, 0, time.UTC) }
	event := ical_test_component(t, "VEVENT", "DTSTART:20260907T100000Z\r\nDTEND:20260907T090000Z\r\n"+alarm)
	listed := ical_instances(context.Background(), event, at(0, 0), at(23, 0), time.UTC, true)
	if len(listed) != 1 || listed[0].(map[string]any)["alarms"].([]any)[0].(map[string]any)["due"] != at(10, 0).Unix() {
		t.Fatalf("the listing = %v, want the alarm due at the start", listed)
	}
	todo := ical_test_component(t, "VTODO", "DTSTART:20260907T100000Z\r\nDUE:20260907T090000Z\r\n"+alarm)
	for name, cal := range map[string]*ical.Calendar{"event": event, "to-do": todo} {
		if !ical_test_match(cal, cal.Children[0].Children[0], nil, at(9, 30), at(10, 30)) {
			t.Errorf("THE POINT: %s: the alarm did not match the hour of its start", name)
		}
		if ical_test_match(cal, cal.Children[0].Children[0], nil, at(8, 30), at(9, 30)) {
			t.Errorf("%s: the alarm matched the hour of its written end", name)
		}
	}
}

// A whole-day event on a day Havana skips midnight on starts at 01:00, after
// the gap, and ends at the next midnight. Counted a day on from its 01:00
// start, it ended at 01:00 on the 11th and was listed on that day too.
func TestIcalInstancesEndAWholeDayAtThePlacedMidnight(t *testing.T) {
	havana, err := time.LoadLocation("America/Havana")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := ical_decode(ical_test_events(
		"UID:day\r\nDTSTART;VALUE=DATE:20240310\r\nDTEND;VALUE=DATE:20240311",
		"UID:daily\r\nDTSTART;VALUE=DATE:20240309\r\nDTEND;VALUE=DATE:20240310\r\nRRULE:FREQ=DAILY;COUNT=3",
	))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 4, 1, 0, 0, 0, 0, time.UTC), havana, false) {
		instance := value.(map[string]any)
		got = append(got, fmt.Sprintf("%s %s %s", instance["uid"], time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339), time.Unix(instance["finish"].(int64), 0).UTC().Format(time.RFC3339)))
	}
	sort.Strings(got)
	want := []string{
		"daily 2024-03-09T05:00:00Z 2024-03-10T05:00:00Z",
		"daily 2024-03-10T05:00:00Z 2024-03-11T04:00:00Z",
		"daily 2024-03-11T04:00:00Z 2024-03-12T04:00:00Z",
		"day 2024-03-10T05:00:00Z 2024-03-11T04:00:00Z",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if listed := ical_instances(context.Background(), cal, time.Date(2024, 3, 11, 4, 0, 0, 0, time.UTC), time.Date(2024, 3, 11, 5, 0, 0, 0, time.UTC), havana, false); len(listed) != 1 {
		t.Errorf("THE POINT: %d occurrences in the first hour of the 11th, want the series' alone", len(listed))
	}
}

// An UNTIL without Z bounds the clock readings a series is built at. Nuuk
// skips 23:00 to midnight on 30 March 2024, so the end of that day, placed
// after the gap, is 00:59:59 on the 31st, and a series until the 30th, a
// date or a reading, was listed on the 31st too. A reading of the 30th the
// zone skips is still the 30th's.
func TestIcalInstancesBoundALocalUntilByItsReadings(t *testing.T) {
	nuuk, err := time.LoadLocation("America/Nuuk")
	if err != nil {
		t.Fatal(err)
	}
	got := ical_test_listed(t, ical_test_events(
		"UID:days\r\nDTSTART;VALUE=DATE:20240328\r\nRRULE:FREQ=DAILY;UNTIL=20240330",
		"UID:timed\r\nDTSTART;TZID=America/Nuuk:20240328T003000\r\nDURATION:PT15M\r\nRRULE:FREQ=DAILY;UNTIL=20240330",
		"UID:late\r\nDTSTART;TZID=America/Nuuk:20240329T233000\r\nDURATION:PT15M\r\nRRULE:FREQ=DAILY;UNTIL=20240330",
		"UID:until\r\nDTSTART;TZID=America/Nuuk:20240328T003000\r\nDURATION:PT15M\r\nRRULE:FREQ=DAILY;UNTIL=20240330T233000",
	), nuuk)
	want := []string{
		"days 2024-03-28T02:00:00Z  2024-03-28",
		"days 2024-03-29T02:00:00Z  2024-03-29",
		"days 2024-03-30T02:00:00Z  2024-03-30",
		"late 2024-03-30T01:30:00Z  ",
		"late 2024-03-31T01:30:00Z 20240330T233000 ",
		"timed 2024-03-28T02:30:00Z  ",
		"timed 2024-03-29T02:30:00Z  ",
		"timed 2024-03-30T02:30:00Z  ",
		"until 2024-03-28T02:30:00Z  ",
		"until 2024-03-29T02:30:00Z  ",
		"until 2024-03-30T02:30:00Z  ",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// New York's skipped 02:15 falls after the gap at 07:15 UTC, where the 03:15
// the same rule builds falls: one occurrence, reading as written, listed once.
// Built in reading order, the rule handed its times on out of order, so each
// was listed twice, an EXDATE of one was lost, the repeats used up COUNT, and
// a skipped time past UNTIL ended the walk before an earlier one built later.
func TestIcalInstancesListEachTimeOfASkippedHourOnce(t *testing.T) {
	got := ical_test_listed(t, ical_test_events(
		"UID:pair\r\nDTSTART;TZID=America/New_York:20240309T021500\r\nDURATION:PT5M\r\nRRULE:FREQ=DAILY;BYHOUR=2,3;BYMINUTE=15,45;UNTIL=20240311T000000Z",
		"UID:positions\r\nDTSTART;TZID=America/New_York:20240309T021500\r\nDURATION:PT5M\r\nRRULE:FREQ=DAILY;BYHOUR=2,3;BYMINUTE=15,45;BYSETPOS=1,2,3,4;UNTIL=20240311T000000Z",
		"UID:except\r\nDTSTART;TZID=America/New_York:20240310T021500\r\nDURATION:PT5M\r\nRRULE:FREQ=DAILY;BYHOUR=2,3;BYMINUTE=15,45;UNTIL=20240311T000000Z\r\nEXDATE;TZID=America/New_York:20240310T031500",
		"UID:count\r\nDTSTART;TZID=America/New_York:20240310T013000\r\nDURATION:PT5M\r\nRRULE:FREQ=MINUTELY;INTERVAL=15;COUNT=12\r\nEXDATE;TZID=America/New_York:20240310T031500",
		"UID:until\r\nDTSTART;TZID=America/New_York:20240310T003000\r\nDURATION:PT5M\r\nRRULE:FREQ=MINUTELY;INTERVAL=50;UNTIL=20240310T070500Z",
	), time.UTC)
	want := []string{
		"count 2024-03-10T06:30:00Z  ",
		"count 2024-03-10T06:45:00Z  ",
		"count 2024-03-10T07:00:00Z  ",
		"count 2024-03-10T07:30:00Z  ",
		"count 2024-03-10T07:45:00Z  ",
		"count 2024-03-10T08:00:00Z  ",
		"count 2024-03-10T08:15:00Z  ",
		"count 2024-03-10T08:30:00Z  ",
		"count 2024-03-10T08:45:00Z  ",
		"count 2024-03-10T09:00:00Z  ",
		"count 2024-03-10T09:15:00Z  ",
		"except 2024-03-10T07:45:00Z  ",
		"pair 2024-03-09T07:15:00Z  ",
		"pair 2024-03-09T07:45:00Z  ",
		"pair 2024-03-09T08:15:00Z  ",
		"pair 2024-03-09T08:45:00Z  ",
		"pair 2024-03-10T07:15:00Z  ",
		"pair 2024-03-10T07:45:00Z  ",
		"positions 2024-03-09T07:15:00Z  ",
		"positions 2024-03-09T07:45:00Z  ",
		"positions 2024-03-09T08:15:00Z  ",
		"positions 2024-03-09T08:45:00Z  ",
		"positions 2024-03-10T07:15:00Z  ",
		"positions 2024-03-10T07:45:00Z  ",
		"until 2024-03-10T05:30:00Z  ",
		"until 2024-03-10T06:20:00Z  ",
		"until 2024-03-10T07:00:00Z  ",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// A DURATION's days run from the clock reading the occurrence is written at
// to the same reading days later, placed as a written one is: one the zone
// skips after the gap. Added by Go's calendar arithmetic, a day from 02:30 on
// 9 March ended at 01:30 on the 10th, an hour before a DTEND written then,
// and a day from a start the zone skips ran from 03:30, an hour too long.
func TestIcalInstancesCountADurationsDaysFromItsReading(t *testing.T) {
	cal, err := ical_decode(ical_test_events(
		"UID:before\r\nDTSTART;TZID=America/New_York:20240309T023000\r\nDURATION:P1D",
		"UID:skipped\r\nDTSTART;TZID=America/New_York:20240310T023000\r\nDURATION:P1D",
		"UID:daily\r\nDTSTART;TZID=America/New_York:20240308T023000\r\nDURATION:P1D\r\nRRULE:FREQ=DAILY;COUNT=3",
	))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 4, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
		instance := value.(map[string]any)
		got = append(got, fmt.Sprintf("%s %s %s", instance["uid"], time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339), time.Unix(instance["finish"].(int64), 0).UTC().Format(time.RFC3339)))
	}
	sort.Strings(got)
	want := []string{
		"before 2024-03-09T07:30:00Z 2024-03-10T07:30:00Z",
		"daily 2024-03-08T07:30:00Z 2024-03-09T07:30:00Z",
		"daily 2024-03-09T07:30:00Z 2024-03-10T07:30:00Z",
		"daily 2024-03-10T07:30:00Z 2024-03-11T06:30:00Z",
		"skipped 2024-03-10T07:30:00Z 2024-03-11T06:30:00Z",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// An alarm a day before an occurrence, and a repeat a day after an alarm,
// fall at the same clock reading that day, placed as a written one is: New
// York's 02:30 on 10 March 2024 after the gap, at 07:30 UTC, not at 06:30.
func TestIcalQueryPlacesAnAlarmsDaysAsWritten(t *testing.T) {
	at := func(hour, minute int) time.Time { return time.Date(2024, 3, 10, hour, minute, 0, 0, time.UTC) }
	event := func(alarm string) *ical.Calendar {
		return ical_test_component(t, "VEVENT", "DTSTART;TZID=America/New_York:20240311T023000\r\nDURATION:PT1H\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\n"+alarm+"END:VALARM\r\n")
	}
	alarm := func(cal *ical.Calendar, from, until time.Time) bool {
		return ical_test_match(cal, cal.Children[0].Children[0], nil, from, until)
	}
	before := event("TRIGGER:-P1D\r\n")
	if !alarm(before, at(7, 25), at(7, 35)) || alarm(before, at(6, 25), at(6, 35)) {
		t.Error("THE POINT: an alarm a day before was not at the day's 02:30, after the gap")
	}
	repeated := event("TRIGGER:-P2D\r\nREPEAT:1\r\nDURATION:P1D\r\n")
	if !alarm(repeated, at(7, 25), at(7, 35)) || alarm(repeated, at(6, 25), at(6, 35)) {
		t.Error("THE POINT: an alarm's repeat a day on was not at the day's 02:30, after the gap")
	}
}

// A time-range query counts a DURATION's days from the reading an occurrence
// is written at, as the listing does: a day from New York's skipped 02:30 on
// 10 March 2024 ends at 02:30 on the 11th, 06:30 UTC, for an event and a
// to-do alike. Counted from the 03:30 it is placed at, it ran an hour on.
func TestIcalQueryCountsADurationsDaysFromItsReading(t *testing.T) {
	at := func(hour, minute int) time.Time { return time.Date(2024, 3, 11, hour, minute, 0, 0, time.UTC) }
	for _, name := range []string{"VEVENT", "VTODO"} {
		cal := ical_test_component(t, name, "DTSTART;TZID=America/New_York:20240310T023000\r\nDURATION:P1D\r\n")
		comp := cal.Children[0]
		if !ical_test_match(cal, comp, nil, at(6, 15), at(6, 25)) {
			t.Errorf("%s: the last minutes before its end did not match", name)
		}
		if ical_test_match(cal, comp, nil, at(6, 45), at(7, 15)) {
			t.Errorf("THE POINT: %s: a range after its end, 02:30 on the 11th, matched", name)
		}
	}
}

// A rule whose every reading its zone skips is handed on as its walk goes: a
// yearly event at the moment New York's clocks go forward is listed beside an
// ordinary one, and bounded by its UNTIL, not walked until the steps run out.
// Held for a reading that exists, none was ever handed on, and one such event
// spent the calendar's whole budget, so the events after it were lost.
func TestIcalInstancesListARuleWhoseEveryReadingIsSkipped(t *testing.T) {
	steps := ical_budget_instances
	cal, err := ical_decode(ical_test_events(
		"UID:yearly\r\nDTSTART;TZID=America/New_York:20240310T023000\r\nDURATION:PT15M\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=2SU",
		"UID:until\r\nDTSTART;TZID=America/New_York:20240310T023000\r\nDURATION:PT15M\r\nRRULE:FREQ=YEARLY;BYMONTH=3;BYDAY=2SU;UNTIL=20260101T000000Z",
		"UID:weekly\r\nDTSTART:20250303T090000Z\r\nDURATION:PT15M\r\nRRULE:FREQ=WEEKLY;COUNT=10",
	))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, value := range ical_listing(context.Background(), cal, time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2025, 3, 31, 0, 0, 0, 0, time.UTC), time.UTC, false, &steps) {
		instance := value.(map[string]any)
		got = append(got, fmt.Sprintf("%s %s", instance["uid"], time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339)))
	}
	sort.Strings(got)
	want := []string{
		"until 2025-03-09T07:30:00Z",
		"weekly 2025-03-03T09:00:00Z",
		"weekly 2025-03-10T09:00:00Z",
		"weekly 2025-03-17T09:00:00Z",
		"weekly 2025-03-24T09:00:00Z",
		"yearly 2025-03-09T07:30:00Z",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if steps < ical_budget_instances/2 {
		t.Errorf("THE POINT: listing used %d of %d steps", ical_budget_instances-steps, ical_budget_instances)
	}
}

// A whole-day occurrence whose start its zone does not place at midnight ends
// its days later at the same time of day, as an all-day override of a timed
// series is, moved in the series' zone: the ends were at that zone's
// midnight, or before the start.
func TestIcalInstancesEndAWholeDayByItsOwnReading(t *testing.T) {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	for _, finish := range []string{"20240611", "20240610"} {
		cal, err := ical_decode(ical_test_events(
			"UID:weekly\r\nDTSTART;TZID=America/New_York:20240603T100000\r\nDURATION:PT1H\r\nRRULE:FREQ=WEEKLY;COUNT=4",
			"UID:weekly\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240610T100000\r\nDTSTART;VALUE=DATE:20240610\r\nDTEND;VALUE=DATE:"+finish,
		))
		if err != nil {
			t.Fatal(err)
		}
		for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 6, 8, 0, 0, 0, 0, time.UTC), time.Date(2024, 6, 30, 0, 0, 0, 0, time.UTC), london, false) {
			instance := value.(map[string]any)
			if instance["allday"] != true {
				continue
			}
			length := instance["finish"].(int64) - instance["start"].(int64)
			want := int64(24 * 3600)
			if finish == "20240610" {
				want = 0
			}
			if length != want {
				t.Errorf("THE POINT: DTEND %s: the whole day from %s lasts %ds, want %ds", finish, time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339), length, want)
			}
		}
	}
}

// A CalDAV query counts an override's DURATION from its own start, not from
// the series' skipped reading at that instant, and answers the same whether
// the series or the override is tested first.
func TestIcalQueryCountsAnOverridesDaysFromItsOwnStart(t *testing.T) {
	at := func(hour, minute int) time.Time { return time.Date(2024, 3, 11, hour, minute, 0, 0, time.UTC) }
	// Written in UTC, or in the series' zone at the 03:30 the skipped 02:30
	// is placed at: in either the day ends at 07:30.
	for _, dtstart := range []string{"DTSTART:20240310T073000Z", "DTSTART;TZID=America/New_York:20240310T033000"} {
		cal, err := ical_decode(ical_test_events(
			"UID:q1\r\nDTSTART;TZID=America/New_York:20240309T023000\r\nDURATION:P1D\r\nRRULE:FREQ=DAILY;COUNT=3",
			"UID:q1\r\nRECURRENCE-ID:20240310T073000Z\r\n"+dtstart+"\r\nDURATION:P1D",
		))
		if err != nil {
			t.Fatal(err)
		}
		master, override := cal.Children[0], cal.Children[1]
		for name, first := range map[string]*ical.Component{"alone": override, "after the series": master} {
			steps := ical_budget_object
			q := ical_query_for(context.Background(), cal, &steps, time.UTC)
			q.matches(first, nil, at(0, 0), at(0, 1))
			if !q.matches(override, nil, at(6, 45), at(7, 15)) {
				t.Errorf("THE POINT: %s, tested %s: the override, which ends at 07:30, did not match 06:45 to 07:15", dtstart, name)
			}
			if q.matches(override, nil, at(8, 0), at(9, 0)) {
				t.Errorf("%s, tested %s: the override matched after its end", dtstart, name)
			}
		}
	}
}

// A query ends a THISANDFUTURE override's moved occurrence where the listing
// does, counting its DURATION from the reading it is moved to: New York's
// skipped 02:30 on 10 March 2024, lasting a day, ends at 02:30 on the 11th.
func TestIcalQueryEndsAMovedOccurrenceFromItsReading(t *testing.T) {
	cal, err := ical_decode(ical_test_events(
		"UID:q1\r\nDTSTART;TZID=America/New_York:20240225T013000\r\nDURATION:P1D\r\nRRULE:FREQ=WEEKLY;COUNT=5",
		"UID:q1\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240303T013000\r\nDTSTART;TZID=America/New_York:20240303T023000\r\nDURATION:P1D",
	))
	if err != nil {
		t.Fatal(err)
	}
	override := cal.Children[1]
	at := func(hour, minute int) time.Time { return time.Date(2024, 3, 11, hour, minute, 0, 0, time.UTC) }
	if !ical_test_match(cal, override, nil, at(6, 0), at(6, 15)) {
		t.Error("the moved occurrence's last minutes did not match")
	}
	if ical_test_match(cal, override, nil, at(6, 45), at(7, 15)) {
		t.Error("THE POINT: the query matched after the moved occurrence's end, 06:30")
	}
}

// Readings are used only for the occurrence they are the reading of: an RDATE
// in UTC at the instant of a series' skipped occurrence does not take that
// occurrence's reading, written in the series' zone, for its own.
func TestIcalInstancesCountADurationByAReadingOfItsStart(t *testing.T) {
	cal, err := ical_decode(ical_test_events(
		"UID:q1\r\nDTSTART;TZID=America/New_York:20240309T023000\r\nDURATION:P1D\r\nRRULE:FREQ=DAILY;COUNT=3\r\nRDATE:20240309T120000Z,20240310T073000Z",
	))
	if err != nil {
		t.Fatal(err)
	}
	for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 4, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
		instance := value.(map[string]any)
		start, finish := instance["start"].(int64), instance["finish"].(int64)
		if length := finish - start; length < 23*3600 || length > 25*3600 {
			t.Errorf("THE POINT: the day from %s lasts %ds", time.Unix(start, 0).UTC().Format(time.RFC3339), length)
		}
	}
}

// A query ends a whole day with no DTEND as the listing does, at the next
// midnight its zone places, for an event and a journal entry: Havana skips
// midnight on 10 March 2024, so the day of the 9th ends at 01:00 there, 05:00
// UTC, and the 10th's starts then.
func TestIcalQueryEndsAWholeDayAsTheListingDoes(t *testing.T) {
	havana, err := time.LoadLocation("America/Havana")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"VEVENT", "VJOURNAL"} {
		ninth := ical_test_component(t, name, "DTSTART;VALUE=DATE:20240309\r\n")
		tenth := ical_test_component(t, name, "DTSTART;VALUE=DATE:20240310\r\n")
		at := func(day, hour, minute int) time.Time { return time.Date(2024, 3, day, hour, minute, 0, 0, time.UTC) }
		match := func(cal *ical.Calendar, from, until time.Time) bool {
			steps := ical_budget_object
			return ical_query_for(context.Background(), cal, &steps, havana).matches(cal.Children[0], nil, from, until)
		}
		if !match(ninth, at(10, 4, 15), at(10, 4, 45)) {
			t.Errorf("THE POINT: %s of the 9th, which ends at 05:00, did not match 04:15 to 04:45 on the 10th", name)
		}
		if match(tenth, at(11, 4, 15), at(11, 4, 45)) {
			t.Errorf("THE POINT: %s of the 10th, which ends at 04:00, matched 04:15 to 04:45 on the 11th", name)
		}
	}
}

// An alarm's days, and its repeats', run from the clock reading its base is
// written at: a day before New York's skipped 02:30 on 10 March 2024 is 02:30
// on the 9th, 07:30 UTC, and a repeat a day after 02:30 on the 10th is 02:30
// on the 11th, 06:30 UTC, in the query and in the listing.
func TestIcalAlarmsCountDaysFromTheWrittenReading(t *testing.T) {
	event := func(start, alarm string) *ical.Calendar {
		return ical_test_component(t, "VEVENT", "DTSTART;TZID=America/New_York:"+start+"\r\nDURATION:PT1H\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\n"+alarm+"END:VALARM\r\n")
	}
	before := event("20240310T023000", "TRIGGER:-P1D\r\n")
	at := func(day, hour, minute int) time.Time { return time.Date(2024, 3, day, hour, minute, 0, 0, time.UTC) }
	alarm := before.Children[0].Children[0]
	if !ical_test_match(before, alarm, nil, at(9, 7, 25), at(9, 7, 35)) || ical_test_match(before, alarm, nil, at(9, 8, 25), at(9, 8, 35)) {
		t.Error("THE POINT: an alarm a day before a skipped 02:30 was not at 02:30 the day before")
	}
	listed := ical_instances(context.Background(), before, time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 4, 1, 0, 0, 0, 0, time.UTC), time.UTC, true)
	if len(listed) != 1 {
		t.Fatal(listed)
	}
	if due := listed[0].(map[string]any)["alarms"].([]any)[0].(map[string]any)["due"]; due != at(9, 7, 30).Unix() {
		t.Errorf("THE POINT: the listing has the alarm due %v, want %v", due, at(9, 7, 30).Unix())
	}
	repeated := event("20240311T023000", "TRIGGER:-P1D\r\nREPEAT:1\r\nDURATION:P1D\r\n")
	alarm = repeated.Children[0].Children[0]
	if !ical_test_match(repeated, alarm, nil, at(11, 6, 25), at(11, 6, 35)) || ical_test_match(repeated, alarm, nil, at(11, 7, 25), at(11, 7, 35)) {
		t.Error("THE POINT: a repeat a day after the skipped 02:30 was not at 02:30 the next day")
	}
}

// The shape a client gives a series it cuts at the second of two readings the
// clocks repeat: the start's reading, which is the first of them, excluded,
// and the second's instant listed. London's series from the second 01:30 on 27
// October 2024, the hour the cut was made, lists that instant and the days
// after it, and no first 01:30.
func TestIcalInstancesListASeriesCutAtASecondReading(t *testing.T) {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	cal, err := ical_decode(ical_test_events(
		"UID:cut\r\nDTSTART;TZID=Europe/London:20241027T013000\r\nDURATION:PT1H\r\nRRULE:FREQ=DAILY;UNTIL=20241029T230000Z\r\nEXDATE;TZID=Europe/London:20241027T013000\r\nRDATE:20241027T013000Z",
	))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 10, 20, 0, 0, 0, 0, time.UTC), time.Date(2024, 11, 1, 0, 0, 0, 0, time.UTC), london, false) {
		instance := value.(map[string]any)
		got = append(got, fmt.Sprintf("%s %s", time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339), time.Unix(instance["finish"].(int64), 0).UTC().Format(time.RFC3339)))
	}
	sort.Strings(got)
	want := []string{
		"2024-10-27T01:30:00Z 2024-10-27T02:30:00Z",
		"2024-10-28T01:30:00Z 2024-10-28T02:30:00Z",
		"2024-10-29T01:30:00Z 2024-10-29T02:30:00Z",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// The occurrences a rule names that a client counting them relies on: a start
// the rule's BYDAY leaves out is neither listed nor counted in COUNT, and a
// start an EXDATE takes out is still counted, so a COUNT of three lists two.
func TestIcalInstancesCountOnlyTheStartsARuleGives(t *testing.T) {
	cal, err := ical_decode(ical_test_events(
		"UID:other\r\nDTSTART:20240303T090000Z\r\nDURATION:PT15M\r\nRRULE:FREQ=WEEKLY;BYDAY=MO;COUNT=3",
		"UID:excluded\r\nDTSTART:20240304T090000Z\r\nDURATION:PT15M\r\nRRULE:FREQ=DAILY;COUNT=3\r\nEXDATE:20240304T090000Z",
	))
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, value := range ical_instances(context.Background(), cal, time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 4, 1, 0, 0, 0, 0, time.UTC), time.UTC, false) {
		instance := value.(map[string]any)
		got = append(got, fmt.Sprintf("%s %s", instance["uid"], time.Unix(instance["start"].(int64), 0).UTC().Format(time.DateOnly)))
	}
	sort.Strings(got)
	want := []string{
		"excluded 2024-03-05",
		"excluded 2024-03-06",
		"other 2024-03-04",
		"other 2024-03-11",
		"other 2024-03-18",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// ical_test_spans lists text's occurrences from from to until, floating times
// read in loc, as "uid start finish reading date" lines, in UTC.
func ical_test_spans(t *testing.T, text string, from, until time.Time, loc *time.Location) []string {
	t.Helper()
	cal, err := ical_decode(text)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, value := range ical_instances(context.Background(), cal, from, until, loc, false) {
		instance := value.(map[string]any)
		reading, _ := instance["reading"].(string)
		date, _ := instance["date"].(string)
		out = append(out, fmt.Sprintf("%s %s %s %s %s", instance["uid"], time.Unix(instance["start"].(int64), 0).UTC().Format(time.RFC3339), time.Unix(instance["finish"].(int64), 0).UTC().Format(time.RFC3339), reading, date))
	}
	sort.Strings(out)
	return out
}

// A repeat with no offset and a day apart is at the next day's written
// reading: a day after New York's skipped 02:30 on 10 March 2024 is 02:30 on
// the 11th, 06:30 UTC, for a trigger at the start and one at the end.
func TestIcalQueryCountsAZeroOffsetAlarmsRepeatsFromTheReading(t *testing.T) {
	at := func(day, hour, minute int) time.Time { return time.Date(2024, 3, day, hour, minute, 0, 0, time.UTC) }
	cases := map[string]string{
		"start": "DTSTART;TZID=America/New_York:20240310T023000\r\nDURATION:PT1H\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Now\r\nTRIGGER:PT0S\r\nREPEAT:1\r\nDURATION:P1D\r\nEND:VALARM\r\n",
		"end":   "DTSTART;TZID=America/New_York:20240309T023000\r\nDURATION:P1D\r\nBEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Now\r\nTRIGGER;RELATED=END:PT0S\r\nREPEAT:1\r\nDURATION:P1D\r\nEND:VALARM\r\n",
	}
	for name, body := range cases {
		cal := ical_test_component(t, "VEVENT", body)
		alarm := cal.Children[0].Children[0]
		if !ical_test_match(cal, alarm, nil, at(11, 6, 25), at(11, 6, 35)) || ical_test_match(cal, alarm, nil, at(11, 7, 25), at(11, 7, 35)) {
			t.Errorf("THE POINT: %s: the repeat a day after the skipped 02:30 was not at 02:30 the next day", name)
		}
	}
}

// A whole day its zone skips, Apia's 30 December 2011, starts at the first
// moment after it and has no length; the query finds it where the listing
// lists it, at that moment, as it finds any occurrence with no length.
func TestIcalQueryFindsADayItsZoneSkipsWhereTheListingDoes(t *testing.T) {
	apia, err := time.LoadLocation("Pacific/Apia")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"VEVENT", "VJOURNAL"} {
		cal := ical_test_component(t, name, "DTSTART;VALUE=DATE:20111230\r\n")
		at := time.Date(2011, 12, 30, 10, 0, 0, 0, time.UTC)
		steps := ical_budget_object
		if !ical_query_for(context.Background(), cal, &steps, apia).matches(cal.Children[0], nil, at, at.Add(time.Minute)) {
			t.Errorf("THE POINT: %s: the skipped day, listed at 10:00, did not match 10:00 to 10:01", name)
		}
		if name == "VEVENT" {
			listed := ical_instances(context.Background(), cal, at.Add(-time.Hour), at.Add(time.Hour), apia, false)
			if len(listed) != 1 || listed[0].(map[string]any)["start"] != at.Unix() {
				t.Errorf("the listing does not have the skipped day at 10:00: %v", listed)
			}
		}
	}
}

// A reading the rule builds but never hands on, past its UNTIL, is no
// occurrence's: an extra date at that instant, written as it reads, carries no
// reading and lasts its day from its own 03:30.
func TestIcalInstancesKeepNoReadingOfAnOccurrenceNeverListed(t *testing.T) {
	got := ical_test_spans(t, ical_test_events(
		"UID:q1\r\nDTSTART;TZID=America/New_York:20240309T023000\r\nDURATION:P1D\r\nRRULE:FREQ=DAILY;UNTIL=20240310T070000Z\r\nRDATE;TZID=America/New_York:20240310T033000",
	), time.Date(2024, 3, 1, 0, 0, 0, 0, time.UTC), time.Date(2024, 4, 1, 0, 0, 0, 0, time.UTC), time.UTC)
	want := []string{
		"q1 2024-03-09T07:30:00Z 2024-03-10T07:30:00Z  ",
		"q1 2024-03-10T07:30:00Z 2024-03-11T07:30:00Z  ",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}

// Two values naming one instant, one written at a reading its zone skips and
// one that reads as written, are one occurrence written at the one that reads
// as written: it carries no reading and lasts its day from 03:30, in the
// listing and the query alike, whichever of the start, the rule and an extra
// date the two are.
func TestIcalInstancesLetTheValueWrittenAsItReadsWin(t *testing.T) {
	cases := map[string]string{
		"start and date": "UID:q1\r\nDTSTART;TZID=America/New_York:20240310T033000\r\nDURATION:P1D\r\nRDATE;TZID=America/New_York:20240310T023000",
		"rule and date":  "UID:q1\r\nDTSTART;TZID=America/New_York:20240308T033000\r\nDURATION:P1D\r\nRRULE:FREQ=DAILY;COUNT=4\r\nRDATE;TZID=America/New_York:20240310T023000",
		"date and start": "UID:q1\r\nDTSTART;TZID=America/New_York:20240310T023000\r\nDURATION:P1D\r\nRDATE;TZID=America/New_York:20240310T033000",
	}
	at := func(day, hour, minute int) time.Time { return time.Date(2024, 3, day, hour, minute, 0, 0, time.UTC) }
	for name, body := range cases {
		text := ical_test_events(body)
		found := false
		for _, line := range ical_test_spans(t, text, at(10, 0, 0), at(11, 0, 0), time.UTC) {
			if !strings.HasPrefix(line, "q1 2024-03-10T") {
				continue
			}
			found = true
			if line != "q1 2024-03-10T07:30:00Z 2024-03-11T07:30:00Z  " {
				t.Errorf("THE POINT: %s: listed %q, want the 10th from 07:30 to 07:30, no reading", name, line)
			}
		}
		if !found {
			t.Errorf("%s: no occurrence on the 10th", name)
		}
		cal, err := ical_decode(text)
		if err != nil {
			t.Fatal(err)
		}
		if !ical_test_match(cal, cal.Children[0], nil, at(11, 6, 45), at(11, 7, 15)) {
			t.Errorf("THE POINT: %s: the query ends the occurrence before 07:15 on the 11th", name)
		}
	}
}

// A whole day lasts the days its dates name, however long a change of clocks
// makes it: Kwajalein's 30 September 1969 ran 47 hours, and ends at the next
// day's start, not a day later, written with DTEND, a DURATION or neither.
func TestIcalInstancesCountAWholeDayByItsDates(t *testing.T) {
	kwajalein, err := time.LoadLocation("Pacific/Kwajalein")
	if err != nil {
		t.Fatal(err)
	}
	from, until := time.Date(1969, 9, 28, 0, 0, 0, 0, time.UTC), time.Date(1969, 10, 4, 0, 0, 0, 0, time.UTC)
	for _, body := range []string{"DTSTART;VALUE=DATE:19690930", "DTSTART;VALUE=DATE:19690930\r\nDTEND;VALUE=DATE:19691001", "DTSTART;VALUE=DATE:19690930\r\nDURATION:P1D"} {
		got := ical_test_spans(t, ical_test_events("UID:q1\r\n"+body), from, until, kwajalein)
		if len(got) != 1 || !strings.Contains(got[0], " 1969-10-01T12:00:00Z ") {
			t.Errorf("THE POINT: %q lists %v, want it to end at 1969-10-01T12:00Z", body, got)
		}
		cal, err := ical_decode(ical_test_events("UID:q1\r\n" + body))
		if err != nil {
			t.Fatal(err)
		}
		steps := ical_budget_object
		if ical_query_for(context.Background(), cal, &steps, kwajalein).matches(cal.Children[0], nil, time.Date(1969, 10, 1, 13, 0, 0, 0, time.UTC), time.Date(1969, 10, 1, 14, 0, 0, 0, time.UTC)) {
			t.Errorf("THE POINT: %q matched the day after its end", body)
		}
	}
}

// An UNTIL without Z bounds the readings a series is built at however far off
// it is, as one in UTC does: a yearly series until 2400 has its 2350.
func TestIcalInstancesReachAFarUntil(t *testing.T) {
	for _, until := range []string{"24001231", "24001231T235959", "24001231T235959Z"} {
		got := ical_test_spans(t, ical_test_events("UID:q1\r\nDTSTART;TZID=America/New_York:20240310T100000\r\nRRULE:FREQ=YEARLY;UNTIL="+until), time.Date(2350, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2351, 1, 1, 0, 0, 0, 0, time.UTC), time.UTC)
		if len(got) != 1 {
			t.Errorf("THE POINT: UNTIL=%s: 2350 lists %v, want one occurrence", until, got)
		}
	}
}

// A whole-day override of a timed series, moved in the series' zone, is
// dated by its own calendar: for a London reader its occurrence spanning the
// 17th of June is dated the 17th, not by New York's clock the 16th.
func TestIcalInstancesDateAMovedWholeDayByItsOwnZone(t *testing.T) {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	got := ical_test_spans(t, ical_test_events(
		"UID:weekly\r\nDTSTART;TZID=America/New_York:20240603T100000\r\nDURATION:PT1H\r\nRRULE:FREQ=WEEKLY;COUNT=4",
		"UID:weekly\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=America/New_York:20240610T100000\r\nDTSTART;VALUE=DATE:20240610\r\nDTEND;VALUE=DATE:20240611",
	), time.Date(2024, 6, 15, 0, 0, 0, 0, time.UTC), time.Date(2024, 6, 19, 0, 0, 0, 0, time.UTC), london)
	want := []string{"weekly 2024-06-16T23:00:00Z 2024-06-17T23:00:00Z  2024-06-17"}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: occurrences\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
}
