// Mochi server: tests for the calendar editor's mochi.ical builtins
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
	sl "go.starlark.net/starlark"
)

// A weekly series in London with an exception and an override, and a
// one-off event.
const ical_series_test_weekly = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
	"BEGIN:VEVENT\r\nUID:w1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/London:20260901T090000\r\nDTEND;TZID=Europe/London:20260901T100000\r\nSUMMARY:Weekly\r\nRRULE:FREQ=WEEKLY\r\nEXDATE;TZID=Europe/London:20260915T090000\r\nEND:VEVENT\r\n" +
	"BEGIN:VEVENT\r\nUID:w1\r\nRECURRENCE-ID;TZID=Europe/London:20260922T090000\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/London:20260922T100000\r\nDTEND;TZID=Europe/London:20260922T110000\r\nSUMMARY:Weekly (moved)\r\nEND:VEVENT\r\n" +
	"END:VCALENDAR\r\n"

const ical_series_test_single = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
	"BEGIN:VEVENT\r\nUID:s1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260916T090000Z\r\nDTEND:20260916T100000Z\r\nSUMMARY:Dentist\r\nEND:VEVENT\r\n" +
	"END:VCALENDAR\r\n"

// A monthly series on the 31st, whose day of the month cannot move a day.
const ical_series_test_monthly = "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
	"BEGIN:VEVENT\r\nUID:m1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART;TZID=Europe/London:20260131T090000\r\nDTEND;TZID=Europe/London:20260131T100000\r\nSUMMARY:Month end\r\nRRULE:FREQ=MONTHLY;BYMONTHDAY=31\r\nEND:VEVENT\r\n" +
	"END:VCALENDAR\r\n"

// ical_series_test_london is an instant on London's clock.
func ical_series_test_london(t *testing.T, day, hour int, month time.Month) int64 {
	london, err := time.LoadLocation("Europe/London")
	if err != nil {
		t.Fatal(err)
	}
	return time.Date(2026, month, day, hour, 0, 0, 0, london).Unix()
}

// ical_series_test_call calls a builtin, answering its dict.
func ical_series_test_call(t *testing.T, name string, function func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args []any, kwargs map[string]any) map[string]any {
	t.Helper()
	tuple := make(sl.Tuple, len(args))
	for i, value := range args {
		tuple[i] = sl_encode(value)
	}
	var keywords []sl.Tuple
	for key, value := range kwargs {
		keywords = append(keywords, sl.Tuple{sl.String(key), sl_encode(value)})
	}
	got, err := sl.Call(&sl.Thread{Name: "test"}, sl.NewBuiltin(name, function), tuple, keywords)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	out, ok := sl_decode(got).(map[string]any)
	if !ok {
		t.Fatalf("%s answered %v, not a dict", name, got)
	}
	return out
}

// ical_series_test_refused checks an answer is the error named.
func ical_series_test_refused(t *testing.T, answer map[string]any, want string) {
	t.Helper()
	if len(answer) != 1 || answer["error"] != want {
		t.Fatalf("answer %v, want {\"error\": %q}", answer, want)
	}
}

// ical_series_test_events parses an answer's text, answering its events.
func ical_series_test_events(t *testing.T, text any) []*ical.Component {
	t.Helper()
	written, ok := text.(string)
	if !ok {
		t.Fatalf("text %v is not a string", text)
	}
	cal, err := ical_decode(written)
	if err != nil {
		t.Fatalf("unreadable text: %v\n%s", err, written)
	}
	var events []*ical.Component
	for _, child := range cal.Children {
		if child.Name == ical.CompEvent {
			if child.Props.Get(ical.PropUID) == nil || child.Props.Get(ical.PropDateTimeStamp) == nil {
				t.Fatalf("an event without UID or DTSTAMP:\n%s", written)
			}
			events = append(events, child)
		}
	}
	return events
}

// ical_series_test_master is the event of a text with no RECURRENCE-ID.
func ical_series_test_master(t *testing.T, text any) *ical.Component {
	t.Helper()
	for _, event := range ical_series_test_events(t, text) {
		if event.Props.Get(ical.PropRecurrenceID) == nil {
			return event
		}
	}
	t.Fatalf("no master in %v", text)
	return nil
}

// ical_series_test_raw is a property's value as written, "" for none.
func ical_series_test_raw(event *ical.Component, name string) string {
	if prop := event.Props.Get(name); prop != nil {
		return prop.Value
	}
	return ""
}

// ical_series_test_draft is the draft of an event, as mochi.ical.draft
// gives it.
func ical_series_test_draft(t *testing.T, text, zone string, kwargs map[string]any) map[string]any {
	t.Helper()
	return ical_series_test_call(t, "mochi.ical.draft", api_ical_draft, []any{text, zone}, kwargs)
}

func TestIcalDraftBuiltin(t *testing.T) {
	master := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"calendar": "c1"})
	if master["title"] != "Weekly" || master["start"] != "2026-09-01" || master["startTime"] != int64(540) || master["calendar"] != "c1" {
		t.Fatalf("master draft %v", master)
	}
	if repeat := master["repeat"].(map[string]any); repeat["rule"] != "FREQ=WEEKLY" || repeat["frequency"] != "weekly" || repeat["interval"] != int64(1) {
		t.Fatalf("master repeat %v", repeat)
	}
	if zone := master["zone"].(map[string]any); zone["start"] != "Europe/London" || zone["finish"] != "Europe/London" {
		t.Fatalf("master zones %v", zone)
	}

	// An occurrence opens at its own day, the series' repeat kept.
	second := ical_series_test_london(t, 8, 9, time.September)
	opened := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"occurrence": second})
	if opened["start"] != "2026-09-08" || opened["startTime"] != int64(540) || opened["repeat"].(map[string]any)["rule"] != "FREQ=WEEKLY" {
		t.Fatalf("occurrence draft %v", opened)
	}
	// One with an override opens on the override.
	moved := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"occurrence": ical_series_test_london(t, 22, 9, time.September)})
	if moved["title"] != "Weekly (moved)" || moved["startTime"] != int64(600) || moved["repeat"].(map[string]any)["rule"] != "FREQ=WEEKLY" {
		t.Fatalf("override draft %v", moved)
	}
	// An override for this and future occurrences governing one opens it
	// there, given as {override, start}.
	governed := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{
		"occurrence": ical_series_test_london(t, 29, 9, time.September),
		"governing":  map[string]any{"override": ical_series_test_london(t, 22, 9, time.September), "start": ical_series_test_london(t, 29, 10, time.September)},
	})
	if governed["title"] != "Weekly (moved)" || governed["start"] != "2026-09-29" || governed["startTime"] != int64(600) {
		t.Fatalf("governed draft %v", governed)
	}

	// A copy of one occurrence repeats no more; of the whole series, the
	// master's. True copies the whole series.
	one := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"occurrence": second, "copy": "one"})
	if one["start"] != "2026-09-08" || one["repeat"].(map[string]any)["frequency"] != "never" {
		t.Fatalf("copy of one %v", one)
	}
	for _, copied := range []any{"all", true} {
		all := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"occurrence": second, "copy": copied})
		if all["start"] != "2026-09-01" || all["repeat"].(map[string]any)["rule"] != "FREQ=WEEKLY" {
			t.Fatalf("copy of all (%v) %v", copied, all)
		}
	}
	// The editor's unsaved form, copied as one occurrence, is that form
	// alone.
	form := map[string]any{}
	for key, value := range opened {
		form[key] = value
	}
	form["title"] = "Typed"
	typed := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"occurrence": second, "copy": "one", "form": form})
	if typed["title"] != "Typed" || typed["repeat"].(map[string]any)["frequency"] != "never" {
		t.Fatalf("copy of the form %v", typed)
	}

	// The caller's own zone is read for "", UTC without a caller.
	plain := ical_series_test_draft(t, ical_series_test_single, "", nil)
	if plain["start"] != "2026-09-16" || plain["startTime"] != int64(540) || plain["zone"].(map[string]any)["start"] != "UTC" {
		t.Fatalf("one-off draft %v", plain)
	}

	// A copy of the series moved a day off its 31st cannot be written.
	month := ical_series_test_draft(t, ical_series_test_monthly, "Europe/London", nil)
	month["start"], month["finish"] = "2026-02-01", "2026-02-01"
	ical_series_test_refused(t, ical_series_test_draft(t, ical_series_test_monthly, "Europe/London", map[string]any{
		"occurrence": ical_series_test_london(t, 31, 9, time.January), "copy": "all", "form": month,
	}), "unmovable")

	for _, bad := range []map[string]any{
		{"copy": "some"},
		{"copy": int64(1)},
		{"governing": map[string]any{"start": int64(1)}},
		{"copy": "one", "form": map[string]any{"title": "no days"}},
	} {
		ical_series_test_refused(t, ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", bad), "invalid")
	}
	ical_series_test_refused(t, ical_series_test_draft(t, "not a calendar", "UTC", nil), "invalid")
	ical_series_test_refused(t, ical_series_test_draft(t, "", "UTC", nil), "invalid")
}

func TestIcalSaveBuiltin(t *testing.T) {
	save := func(args []any, kwargs map[string]any) map[string]any {
		return ical_series_test_call(t, "mochi.ical.save", api_ical_save, args, kwargs)
	}

	// A new event is written whole, under a new UID.
	draft := ical_series_test_draft(t, ical_series_test_single, "UTC", map[string]any{"calendar": "c1"})
	draft["title"] = "Checkup"
	created := save([]any{"", draft, "UTC"}, nil)
	if len(created) != 2 || created["start"] != ical_series_test_london(t, 16, 10, time.September) {
		t.Fatalf("new event %v", created)
	}
	events := ical_series_test_events(t, created["ics"])
	if len(events) != 1 || ical_test_value(t, events[0], ical.PropSummary) != "Checkup" || !strings.HasSuffix(ical_test_value(t, events[0], ical.PropUID), "@mochi") {
		t.Fatalf("new event text %v", created["ics"])
	}

	// A one-off keeps its UID, and says where it now starts.
	draft["startTime"], draft["finishTime"] = int64(660), int64(720)
	changed := save([]any{ical_series_test_single, draft, "UTC"}, map[string]any{"calendar": "c1"})
	event := ical_series_test_master(t, changed["ics"])
	if ical_test_value(t, event, ical.PropUID) != "s1" || ical_series_test_raw(event, ical.PropDateTimeStart) != "20260916T110000Z" {
		t.Fatalf("one-off text %v", changed["ics"])
	}
	if changed["start"] != ical_series_test_london(t, 16, 12, time.September) || changed["occurrence"] != changed["start"] {
		t.Fatalf("one-off answer %v", changed)
	}

	// "All events" of a series answers the form it goes on as, and names
	// each zone the event uses.
	second := ical_series_test_london(t, 8, 9, time.September)
	opened := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"occurrence": second, "calendar": "c1"})
	opened["title"] = "Weekly, renamed"
	all := save([]any{ical_series_test_weekly, opened, "Europe/London"}, map[string]any{"occurrence": second, "calendar": "c1"})
	if all["draft"] == nil || all["start"] != second || all["draft"].(map[string]any)["title"] != "Weekly, renamed" {
		t.Fatalf("all answer %v", all)
	}
	if !strings.Contains(all["ics"].(string), "BEGIN:VTIMEZONE\r\nTZID:Europe/London") {
		t.Fatalf("no zone in %v", all["ics"])
	}
	if master := ical_series_test_master(t, all["ics"]); ical_test_value(t, master, ical.PropSummary) != "Weekly, renamed" || ical_test_value(t, master, ical.PropUID) != "w1" {
		t.Fatalf("all text %v", all["ics"])
	}
	if events := ical_series_test_events(t, all["ics"]); len(events) != 2 {
		t.Fatalf("all kept %d events, want the master and its override", len(events))
	}

	// "This and following" cuts the series in two, the new one under a new
	// UID.
	following := save([]any{ical_series_test_weekly, opened, "Europe/London"}, map[string]any{"scope": "following", "occurrence": second, "calendar": "c1"})
	if following["before"] == nil || following["after"] == nil || following["start"] != second || following["occurrence"] != second {
		t.Fatalf("following answer %v", following)
	}
	before := ical_series_test_master(t, following["before"])
	after := ical_series_test_master(t, following["after"])
	if !strings.Contains(ical_series_test_raw(before, ical.PropRecurrenceRule), "UNTIL=20260908T075959Z") || ical_test_value(t, before, ical.PropUID) != "w1" {
		t.Fatalf("before %v", following["before"])
	}
	if ical_test_value(t, after, ical.PropSummary) != "Weekly, renamed" || ical_test_value(t, after, ical.PropUID) == "w1" {
		t.Fatalf("after %v", following["after"])
	}

	// One occurrence saved to another calendar leaves the series as an
	// exception and becomes an event there.
	opened["calendar"] = "c2"
	taken := save([]any{ical_series_test_weekly, opened, "Europe/London"}, map[string]any{"scope": "one", "occurrence": second, "calendar": "c1"})
	if taken["series"] == nil || taken["single"] == nil || taken["start"] != second {
		t.Fatalf("taken answer %v", taken)
	}
	if exdates := ical_series_test_master(t, taken["series"]).Props[ical.PropExceptionDates]; len(exdates) != 2 {
		t.Fatalf("series keeps %d exclusions, want 2", len(exdates))
	}
	if single := ical_series_test_events(t, taken["single"]); len(single) != 1 || single[0].Props.Get(ical.PropRecurrenceRule) != nil {
		t.Fatalf("single %v", taken["single"])
	}

	// "This event" writes an override, and goes on as the occurrence it
	// replaces.
	opened["calendar"] = "c1"
	opened["startTime"], opened["finishTime"] = int64(780), int64(840)
	one := save([]any{ical_series_test_weekly, opened, "Europe/London"}, map[string]any{"scope": "one", "occurrence": second, "calendar": "c1"})
	if one["occurrence"] != second || one["start"] != ical_series_test_london(t, 8, 13, time.September) || len(ical_series_test_events(t, one["ics"])) != 3 {
		t.Fatalf("one answer %v", one)
	}

	// A move the series' rule cannot carry is refused.
	month := ical_series_test_draft(t, ical_series_test_monthly, "Europe/London", nil)
	month["start"], month["finish"] = "2026-02-01", "2026-02-01"
	ical_series_test_refused(t, save([]any{ical_series_test_monthly, month, "Europe/London"}, map[string]any{"occurrence": ical_series_test_london(t, 31, 9, time.January)}), "unmovable")

	for _, bad := range []struct {
		text   string
		draft  any
		kwargs map[string]any
	}{
		{ical_series_test_weekly, opened, map[string]any{"scope": "some"}},
		{ical_series_test_weekly, map[string]any{"title": "no days"}, nil},
		{ical_series_test_weekly, "a draft", nil},
		{"not a calendar", opened, nil},
		{ical_series_test_weekly, opened, map[string]any{"governing": map[string]any{"start": int64(1)}}},
	} {
		ical_series_test_refused(t, save([]any{bad.text, bad.draft, "Europe/London"}, bad.kwargs), "invalid")
	}
}

func TestIcalMoveBuiltin(t *testing.T) {
	move := func(text string, drop, instance map[string]any, kwargs map[string]any) map[string]any {
		return ical_series_test_call(t, "mochi.ical.move", api_ical_move, []any{text, drop, instance, "Europe/London"}, kwargs)
	}
	second := ical_series_test_london(t, 8, 9, time.September)
	instance := map[string]any{
		"start": second, "finish": second + 3600, "allday": false, "recurring": true, "calendar": "c1",
		"zone": map[string]any{"start": "Europe/London", "finish": "Europe/London"},
	}

	// The series moved whole a day later.
	day := map[string]any{"kind": "day", "day": "2026-09-09"}
	all := move(ical_series_test_weekly, day, instance, nil)
	if len(all) != 1 || ical_series_test_raw(ical_series_test_master(t, all["ics"]), ical.PropDateTimeStart) != "20260902T090000" {
		t.Fatalf("all answer %v", all)
	}

	// One occurrence moved an hour, as an override.
	time_ := map[string]any{"kind": "time", "start": second + 3600, "finish": second + 7200, "reading": map[string]any{"day": "2026-09-08", "minutes": int64(600)}}
	one := move(ical_series_test_weekly, time_, instance, map[string]any{"scope": "one"})
	if events := ical_series_test_events(t, one["ics"]); len(events) != 3 {
		t.Fatalf("one answer %v", one)
	}

	// This and following cut there; a resize keeps the start.
	following := move(ical_series_test_weekly, map[string]any{"kind": "time", "start": second, "finish": second + 5400}, instance, map[string]any{"scope": "following"})
	if following["before"] == nil || following["after"] == nil {
		t.Fatalf("following answer %v", following)
	}
	if after := ical_series_test_master(t, following["after"]); ical_series_test_raw(after, ical.PropDateTimeStart) != "20260908T090000" || ical_series_test_raw(after, ical.PropDateTimeEnd) != "20260908T103000" {
		t.Fatalf("after %v", following["after"])
	}

	// A copy is a new event; one occurrence dropped on another calendar
	// leaves the series.
	copied := move(ical_series_test_weekly, day, instance, map[string]any{"scope": "one", "copy": true})
	if len(copied) != 1 || len(ical_series_test_events(t, copied["create"])) != 1 {
		t.Fatalf("copy answer %v", copied)
	}
	taken := move(ical_series_test_weekly, map[string]any{"kind": "calendar"}, instance, map[string]any{"scope": "one", "calendar": "c2"})
	if taken["series"] == nil || taken["single"] == nil {
		t.Fatalf("calendar answer %v", taken)
	}

	// Into the all-day band, with the views drawing events in their zones.
	allday := move(ical_series_test_single, map[string]any{"kind": "allday", "day": "2026-09-17"}, map[string]any{
		"start": ical_series_test_london(t, 16, 10, time.September), "finish": ical_series_test_london(t, 16, 11, time.September),
		"allday": false, "recurring": false, "calendar": "c1", "zone": map[string]any{"start": "UTC", "finish": "UTC"},
	}, map[string]any{"zones": true})
	if start := ical_series_test_master(t, allday["ics"]).Props.Get(ical.PropDateTimeStart); start.Value != "20260917" {
		t.Fatalf("all-day answer %v", allday)
	}

	// A move a day off the 31st of a monthly series cannot be written.
	month := ical_series_test_london(t, 31, 9, time.January)
	ical_series_test_refused(t, move(ical_series_test_monthly, map[string]any{"kind": "day", "day": "2026-02-01"}, map[string]any{
		"start": month, "finish": month + 3600, "allday": false, "recurring": true, "calendar": "c1",
	}, nil), "unmovable")

	for _, bad := range []struct {
		text     string
		drop     map[string]any
		instance map[string]any
		kwargs   map[string]any
	}{
		{ical_series_test_weekly, map[string]any{"kind": "somewhere"}, instance, nil},
		{ical_series_test_weekly, map[string]any{"kind": "day", "day": "9 September"}, instance, nil},
		{ical_series_test_weekly, map[string]any{"kind": "time", "start": second}, instance, nil},
		{ical_series_test_weekly, day, map[string]any{"finish": second}, nil},
		{ical_series_test_weekly, day, instance, map[string]any{"scope": "some"}},
		{"not a calendar", day, instance, nil},
	} {
		ical_series_test_refused(t, move(bad.text, bad.drop, bad.instance, bad.kwargs), "invalid")
	}
}

// A rule whose next occurrence lies further than the walk's bound is taken
// to have none, rather than holding the request while it walks: a secondly
// rule counted from 1970, and a count from the year 1000.
func TestIcalWalksAreBounded(t *testing.T) {
	secondly := &ical_block{name: "VEVENT", properties: []*ical_line{
		ical_plain_line("DTSTART", "19700101T000000Z"),
		ical_plain_line("RRULE", "FREQ=SECONDLY;COUNT=999999999"),
	}}
	begun := time.Now()
	if next := ical_following(ical_budget_of(context.Background()), secondly, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix(), "UTC", "UTC"); next != 0 {
		t.Fatalf("following = %d, want the series' start", next)
	}
	daily := &ical_block{name: "VEVENT", properties: []*ical_line{
		ical_plain_line("DTSTART", "10000101T090000Z"),
		ical_plain_line("RRULE", "FREQ=DAILY;COUNT=999999"),
	}}
	if ical_spent(ical_budget_of(context.Background()), daily, 999999, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix(), "UTC", "UTC") {
		t.Fatal("a count walked past its bound was spent")
	}
	if took := time.Since(begun); took > 20*time.Second {
		t.Fatalf("the walks took %v", took)
	}
}

func TestIcalRemoveBuiltin(t *testing.T) {
	remove := func(text, scope string, occurrence int64, kwargs map[string]any) map[string]any {
		return ical_series_test_call(t, "mochi.ical.remove", api_ical_remove, []any{text, "Europe/London", scope, occurrence}, kwargs)
	}
	first := ical_series_test_london(t, 1, 9, time.September)
	second := ical_series_test_london(t, 8, 9, time.September)

	// One occurrence goes as an exclusion.
	one := remove(ical_series_test_weekly, "one", second, nil)
	if exdates := ical_series_test_master(t, one["ics"]).Props[ical.PropExceptionDates]; len(exdates) != 2 || exdates[1].Value != "20260908T090000" {
		t.Fatalf("one answer %v", one)
	}
	// This and following cut the series before it, its override going.
	following := remove(ical_series_test_weekly, "following", second, map[string]any{"given": ""})
	if !strings.Contains(ical_series_test_raw(ical_series_test_master(t, following["ics"]), ical.PropRecurrenceRule), "UNTIL=20260908T075959Z") || len(ical_series_test_events(t, following["ics"])) != 1 {
		t.Fatalf("following answer %v", following)
	}
	// Nothing is left of a cut at the first, of the whole series, and of a
	// one-off.
	for _, gone := range []map[string]any{
		remove(ical_series_test_weekly, "following", first, nil),
		remove(ical_series_test_weekly, "all", second, nil),
		remove(ical_series_test_single, "one", ical_series_test_london(t, 16, 10, time.September), nil),
	} {
		if len(gone) != 1 || gone["ics"] != "" {
			t.Fatalf("answer %v, want {\"ics\": \"\"}", gone)
		}
	}
	ical_series_test_refused(t, remove(ical_series_test_weekly, "some", second, nil), "invalid")
	ical_series_test_refused(t, remove("not a calendar", "one", second, nil), "invalid")
}

// An occurrence of 0, which a client holding none sends for an event it
// opened as one-time and a save made repeat, names a series' first: an "All
// events" save, a deletion and a copy act on it as on the first occurrence,
// timed or all day, and the series stays where it was.
func TestIcalNoOccurrenceIsTheFirst(t *testing.T) {
	daily := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:d1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;VALUE=DATE:20260901\r\nDTEND;VALUE=DATE:20260902\r\nSUMMARY:Holiday\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	for _, c := range []struct {
		name, text, dtstart string
	}{
		{"timed", ical_series_test_weekly, "20260901T090000"},
		{"all day", daily, "20260901"},
	} {
		t.Run(c.name, func(t *testing.T) {
			opened := ical_series_test_draft(t, c.text, "Europe/London", map[string]any{"calendar": "c1"})
			opened["title"] = "Renamed"
			all := ical_series_test_call(t, "mochi.ical.save", api_ical_save, []any{c.text, opened, "Europe/London"}, map[string]any{"calendar": "c1", "scope": "all", "occurrence": int64(0)})
			master := ical_series_test_master(t, all["ics"])
			if ical_series_test_raw(master, ical.PropDateTimeStart) != c.dtstart || ical_series_test_raw(master, ical.PropSummary) != "Renamed" {
				t.Fatalf("all events with no occurrence wrote %v", all["ics"])
			}

			one := ical_series_test_call(t, "mochi.ical.remove", api_ical_remove, []any{c.text, "Europe/London", "one", int64(0)}, nil)
			exdates := ical_series_test_master(t, one["ics"]).Props[ical.PropExceptionDates]
			if len(exdates) == 0 || exdates[len(exdates)-1].Value != c.dtstart {
				t.Fatalf("deleting one with no occurrence wrote %v", one["ics"])
			}

			copied := ical_series_test_draft(t, c.text, "Europe/London", map[string]any{"calendar": "c1", "copy": "one"})
			if copied["error"] != nil || copied["start"] != opened["start"] {
				t.Fatalf("copy with no occurrence %v, want it on %v", copied, opened["start"])
			}
		})
	}
}

// A copy of one occurrence an override for this and future occurrences
// governs opens on what the editor shows of it: that override moved onto the
// occurrence, with no repeat, never the series' own details.
func TestIcalCopyOfAGovernedOccurrence(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" +
		"BEGIN:VEVENT\r\nUID:g1\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/London:20260901T090000\r\nDTEND;TZID=Europe/London:20260901T100000\r\nSUMMARY:Weekly\r\nRRULE:FREQ=WEEKLY\r\nEND:VEVENT\r\n" +
		"BEGIN:VEVENT\r\nUID:g1\r\nRECURRENCE-ID;RANGE=THISANDFUTURE;TZID=Europe/London:20260915T090000\r\nDTSTAMP:20260901T000000Z\r\nDTSTART;TZID=Europe/London:20260915T110000\r\nDTEND;TZID=Europe/London:20260915T120000\r\nSUMMARY:Weekly, later\r\nEND:VEVENT\r\n" +
		"END:VCALENDAR\r\n"
	occurrence := ical_series_test_london(t, 22, 9, time.September)
	governing := map[string]any{"override": ical_series_test_london(t, 15, 9, time.September), "start": ical_series_test_london(t, 22, 11, time.September)}
	opened := ical_series_test_draft(t, text, "Europe/London", map[string]any{"calendar": "c1", "occurrence": occurrence, "governing": governing})
	if opened["title"] != "Weekly, later" || opened["startTime"] != int64(660) {
		t.Fatalf("the governed occurrence opens as %v", opened)
	}
	copied := ical_series_test_draft(t, text, "Europe/London", map[string]any{"calendar": "c1", "occurrence": occurrence, "governing": governing, "copy": "one"})
	repeat, _ := copied["repeat"].(map[string]any)
	if copied["title"] != "Weekly, later" || copied["startTime"] != int64(660) || copied["start"] != "2026-09-22" || repeat["frequency"] != "never" {
		t.Fatalf("a copy of the governed occurrence opens as %v", copied)
	}
}
