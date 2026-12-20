// Mochi server: tests that the calendar editor's work on any one call is bounded
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
	sl "go.starlark.net/starlark"
)

// Any signed-in user writes the drafts, drops and listings the editor's
// builtins read, and the events they read come from their own clients and
// from feeds they subscribe to: each test here gives one call input made to
// cost it as much as it can, and checks the work it does stays small.

// ical_bounds_allocated is the bytes work allocates.
func ical_bounds_allocated(work func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	work()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// ical_bounds_cycle is a list of count values, 0 to most-1 over and over.
func ical_bounds_cycle(count, most int) string {
	values := make([]string, count)
	for i := range values {
		values[i] = strconv.Itoa(i % most)
	}
	return strings.Join(values, ",")
}

// ical_bounds_calendar is a calendar of one event's lines.
func ical_bounds_calendar(lines ...string) string {
	return "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:b1\r\nDTSTAMP:20260101T000000Z\r\n" +
		strings.Join(lines, "\r\n") + "\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
}

// ical_bounds_save calls mochi.ical.save.
func ical_bounds_save(t *testing.T, args []any, kwargs map[string]any) map[string]any {
	t.Helper()
	return ical_series_test_call(t, "mochi.ical.save", api_ical_save, args, kwargs)
}

// Hours, minutes and seconds a rule lists are each combination of them, a
// cube of the lists: more than 1,440 combinations of the values they name
// are refused before any is built, whether a draft names them, a stored
// series does, or a walk reads them where no other check comes first; a
// value named twice gives its times once.
func TestIcalCrowdedTimesAreRefused(t *testing.T) {
	// Every hour, minute and second: 86,400 combinations, in a rule under
	// the editor's length limit.
	crowded := "BYHOUR=" + ical_bounds_cycle(24, 24) + ";BYMINUTE=" + ical_bounds_cycle(60, 60) + ";BYSECOND=" + ical_bounds_cycle(60, 60)

	// A draft naming them, saved an hour later, is refused as a rule the
	// series cannot be moved by.
	draft := ical_series_test_draft(t, ical_series_test_weekly, "Europe/London", map[string]any{"calendar": "c1"})
	draft["repeat"].(map[string]any)["rule"] = "FREQ=DAILY;" + crowded
	draft["startTime"], draft["finishTime"] = draft["startTime"].(int64)+60, draft["finishTime"].(int64)+60
	var answer map[string]any
	allocated := ical_bounds_allocated(func() {
		answer = ical_bounds_save(t, []any{ical_series_test_weekly, draft, "Europe/London"}, map[string]any{"calendar": "c1"})
	})
	if allocated > 16<<20 {
		t.Errorf("THE POINT: saving a draft naming crowded times allocated %d MB", allocated>>20)
	}
	if answer["error"] != "unmovable" {
		t.Errorf("saving a draft naming crowded times answered %v, want unmovable", answer["error"])
	}

	// A stored series naming them, whose start its rule does not give,
	// dragged a day: no walk or move builds them.
	stored := ical_bounds_calendar("DTSTART;TZID=Europe/London:20260114T090000", "DTEND;TZID=Europe/London:20260114T100000",
		"SUMMARY:Monthly", "RRULE:FREQ=MONTHLY;BYMONTHDAY=15;"+crowded)
	occurrence := ical_series_test_london(t, 15, 9, time.February)
	instance := map[string]any{"start": occurrence, "finish": occurrence + 3600, "allday": false, "recurring": true, "calendar": "c1",
		"zone": map[string]any{"start": "Europe/London", "finish": "Europe/London"}}
	allocated = ical_bounds_allocated(func() {
		answer = ical_series_test_call(t, "mochi.ical.move", api_ical_move, []any{stored, map[string]any{"kind": "day", "day": "2026-02-16"}, instance, "Europe/London"}, nil)
	})
	if allocated > 16<<20 {
		t.Errorf("THE POINT: dragging a series naming crowded times allocated %d MB", allocated>>20)
	}
	if answer["error"] != "unmovable" {
		t.Errorf("dragging a series naming crowded times answered %v, want unmovable", answer["error"])
	}

	// A walk of one gives none, where no other check comes first, while one
	// naming a time for every minute of the day walks.
	first := ical_clocked("2026-01-01", 540)
	allocated = ical_bounds_allocated(func() {
		if _, ok := ical_upcoming(ical_budget_of(context.Background()), "FREQ=DAILY;"+crowded, first, first, "UTC", "UTC", nil); ok {
			t.Error("a walk of crowded times gave an occurrence")
		}
	})
	if allocated > 1<<20 {
		t.Errorf("THE POINT: a walk of crowded times allocated %d MB", allocated>>20)
	}
	minutes := "FREQ=DAILY;BYHOUR=" + ical_bounds_cycle(24, 24) + ";BYMINUTE=" + ical_bounds_cycle(60, 60)
	if next, ok := ical_upcoming(ical_budget_of(context.Background()), minutes, first, first, "UTC", "UTC", nil); !ok || next != first+60 {
		t.Errorf("a walk of every minute gave %d, %v, want %d", next, ok, first+60)
	}

	// 150 values in each list, ten each fifteen times over: 3,375,000
	// combinations as written, a thousand times of day as read.
	repeated := "FREQ=DAILY;BYHOUR=" + ical_bounds_cycle(150, 10) + ";BYMINUTE=" + ical_bounds_cycle(150, 10) + ";BYSECOND=" + ical_bounds_cycle(150, 10)
	allocated = ical_bounds_allocated(func() {
		if next, ok := ical_upcoming(ical_budget_of(context.Background()), repeated, first, first, "UTC", "UTC", nil); !ok || next != first+1 {
			t.Errorf("THE POINT: a walk of times named over and over gave %d, %v, want %d", next, ok, first+1)
		}
	})
	if allocated > 1<<20 {
		t.Errorf("THE POINT: a walk of times named over and over allocated %d MB", allocated>>20)
	}
	draft["repeat"].(map[string]any)["rule"] = repeated
	allocated = ical_bounds_allocated(func() {
		ical_bounds_save(t, []any{ical_series_test_weekly, draft, "Europe/London"}, map[string]any{"calendar": "c1"})
	})
	if allocated > 16<<20 {
		t.Errorf("THE POINT: saving a draft naming times over and over allocated %d MB", allocated>>20)
	}
	once, ok := ical_upcoming(ical_budget_of(context.Background()), "FREQ=DAILY;BYHOUR=9", first, first, "UTC", "UTC", nil)
	if twice, fine := ical_upcoming(ical_budget_of(context.Background()), "FREQ=DAILY;BYHOUR=9,09", first, first, "UTC", "UTC", nil); !ok || !fine || twice != once {
		t.Errorf("THE POINT: a walk of 9 named twice gave %d, %v, where 9 named once gives %d", twice, fine, once)
	}

	for rule, want := range map[string]bool{
		"FREQ=DAILY;BYHOUR=9,9":               false,
		"FREQ=DAILY;BYHOUR=9;BYMINUTE=0,30,0": false,
		repeated:                              false,
		"FREQ=DAILY;" + crowded:               true,
		minutes:                               false,
		minutes + ";BYSECOND=0,30":            true,
		"FREQ=WEEKLY;BYDAY=MO;BYHOUR=9,17;BYSECOND=0": false,
	} {
		if got := ical_malformed(rule); got != want {
			t.Errorf("ical_malformed(%.60q) = %v, want %v", rule, got, want)
		}
	}
}

// A rule longer than any a client writes does not read as a rule: a draft
// or a stored event naming one is input the builtins cannot read.
func TestIcalRuleLengthIsCapped(t *testing.T) {
	// A rule of length characters, listing January over and over, the last
	// written 10 where one character is wanting.
	rule := func(length int) string {
		out := "FREQ=DAILY;BYMONTH=1"
		for len(out)+2 <= length {
			out += ",1"
		}
		if len(out) < length {
			out = out[:len(out)-1] + "10"
		}
		return out
	}
	longest, longer := rule(ical_rule_maximum), rule(ical_rule_maximum+1)
	stored := func(rule string) string {
		return ical_bounds_calendar("DTSTART:20260101T090000Z", "DTEND:20260101T100000Z", "SUMMARY:Long", "RRULE:"+rule)
	}
	if draft := ical_series_test_draft(t, stored(longest), "UTC", nil); draft["error"] != nil {
		t.Fatalf("an event whose rule is %d characters answered %v", len(longest), draft)
	}
	ical_series_test_refused(t, ical_series_test_draft(t, stored(longer), "UTC", nil), "invalid")
	ical_series_test_refused(t, ical_series_test_call(t, "mochi.ical.remove", api_ical_remove, []any{stored(longer), "UTC", "one", time.Date(2026, 1, 2, 9, 0, 0, 0, time.UTC).Unix()}, nil), "invalid")

	draft := ical_series_test_draft(t, ical_series_test_single, "UTC", nil)
	draft["repeat"].(map[string]any)["rule"] = longest
	if saved := ical_bounds_save(t, []any{"", draft, "UTC"}, nil); saved["ics"] == nil {
		t.Fatalf("a draft whose rule is %d characters answered %v", len(longest), saved)
	}
	draft["repeat"].(map[string]any)["rule"] = longer
	ical_series_test_refused(t, ical_bounds_save(t, []any{"", draft, "UTC"}, nil), "invalid")
	if !ical_malformed(longer) || ical_pattern_read(longer).gives(0, 0) != ical_unread {
		t.Errorf("a rule of %d characters reads", len(longer))
	}

	// A save that would write a longer rule than it read writes nothing, as
	// the event could not then be read: the longest rule naming nine
	// o'clock, its series saved an hour later, would name ten.
	nine := "FREQ=DAILY;BYHOUR=9;BYMONTH=1"
	for len(nine)+2 <= ical_rule_maximum {
		nine += ",1"
	}
	if len(nine) < ical_rule_maximum {
		nine = nine[:len(nine)-1] + "10"
	}
	draft = ical_series_test_draft(t, stored(nine), "UTC", nil)
	draft["startTime"], draft["finishTime"] = draft["startTime"].(int64)+60, draft["finishTime"].(int64)+60
	saved := ical_bounds_save(t, []any{stored(nine), draft, "UTC"}, nil)
	if written, ok := saved["ics"].(string); ok {
		t.Fatalf("THE POINT: a series whose rule is %d characters, saved an hour later, wrote %d characters", len(nine), len(written))
	}
	ical_series_test_refused(t, saved, "invalid")
}

// A walk reads its rule once: the work of each step is the same for a rule
// listing hundreds of months as for one listing two.
func TestIcalWalkStepsDoNotGrowWithTheRule(t *testing.T) {
	months := "1,2,3,4,5,6,7,8,9,10,11,12"
	long := months
	for len(long) < 900 {
		long += "," + months
	}
	walk := func(list string) uint64 {
		rule := "FREQ=DAILY;COUNT=999999;BYMONTH=" + list
		master := &ical_block{name: "VEVENT", properties: []*ical_line{ical_plain_line("DTSTART", "20000101T090000Z"), ical_plain_line("RRULE", rule)}}
		first := ical_clocked("2000-01-01", 540)
		after := time.Date(2010, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
		return ical_bounds_allocated(func() {
			// Ten years of days, counted from the start, each walk.
			if ical_spent(ical_budget_of(context.Background()), master, 999999, after, "UTC", "UTC") {
				t.Error("a count of 999,999 was spent in ten years")
			}
			if _, ok := ical_upcoming(ical_budget_of(context.Background()), rule, first, after, "UTC", "UTC", nil); !ok {
				t.Error("the walk found no occurrence")
			}
		})
	}
	short, many := walk("1,2,3,4,5,6,7,8,9,10,11,12"), walk(long)
	if many > 2*short+(1<<20) {
		t.Errorf("THE POINT: walking a rule listing %d months allocated %d MB, one listing 12 %d MB", strings.Count(long, ",")+1, many>>20, short>>20)
	}
}

// ical_bounds_runaway is a series no walk reaches the end of: a secondly
// rule counted from 1970.
var ical_bounds_runaway = "FREQ=SECONDLY;COUNT=999999999"

// The walks of one call share one budget: once a walk has spent it, the
// next in the call gives none without walking.
func TestIcalCallSharesOneBudget(t *testing.T) {
	budget := ical_budget_of(context.Background())
	after := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	if _, ok := ical_upcoming(budget, ical_bounds_runaway, 0, after, "UTC", "UTC", nil); ok {
		t.Fatal("a secondly rule from 1970 walked to 2026")
	}
	if budget.steps != 0 {
		t.Fatalf("THE POINT: a walk cut off left the call %d of its %d steps", budget.steps, ical_budget_call)
	}
	if !budget.exhausted {
		t.Error("THE POINT: a walk cut off left its budget unmarked")
	}
	daily := &ical_block{name: "VEVENT", properties: []*ical_line{ical_plain_line("DTSTART", "20250101T090000Z"), ical_plain_line("RRULE", "FREQ=DAILY;COUNT=10")}}
	if ical_spent(budget, daily, 10, after, "UTC", "UTC") {
		t.Error("THE POINT: a second walk in the call walked once the budget was spent")
	}
	walked := ical_budget_of(context.Background())
	if !ical_spent(walked, daily, 10, after, "UTC", "UTC") || walked.exhausted {
		t.Error("ten days were not spent in a year, given a budget, or the walk ran out")
	}
}

// A call whose context ends stops walking within a thousand steps, and the
// builtin answers its context's error rather than work cut short.
func TestIcalCallEndsWithItsContext(t *testing.T) {
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	budget := ical_budget_of(ended)
	if _, ok := ical_upcoming(budget, ical_bounds_runaway, 0, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).Unix(), "UTC", "UTC", nil); ok {
		t.Fatal("a walk under an ended context found an occurrence")
	}
	if spent := ical_budget_call - budget.steps; spent > 1024 || !budget.ended || budget.spend() {
		t.Errorf("THE POINT: a walk under an ended context took %d steps, and its budget goes on", spent)
	}
	if budget.exhausted {
		t.Error("a walk its context ended was marked as having run out")
	}

	text := ical_bounds_calendar("DTSTART:19700101T000000Z", "DTEND:19700101T000001Z", "SUMMARY:Runaway", "RRULE:"+ical_bounds_runaway)
	occurrence := time.Date(1970, 1, 1, 0, 0, 5, 0, time.UTC).Unix()
	draft := ical_series_test_draft(t, text, "UTC", nil)
	instance := map[string]any{"start": occurrence, "finish": occurrence + 1, "allday": false, "recurring": true, "calendar": "c1", "zone": map[string]any{"start": "UTC", "finish": "UTC"}}
	for name, call := range map[string]struct {
		function func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error)
		args     []any
		kwargs   map[string]any
	}{
		"draft":  {api_ical_draft, []any{text, "UTC"}, map[string]any{"occurrence": occurrence, "copy": "all", "form": draft}},
		"save":   {api_ical_save, []any{text, draft, "UTC"}, map[string]any{"occurrence": occurrence}},
		"move":   {api_ical_move, []any{text, map[string]any{"kind": "day", "day": "1970-01-02"}, instance, "UTC"}, nil},
		"remove": {api_ical_remove, []any{text, "UTC", "one", occurrence}, nil},
	} {
		thread := &sl.Thread{Name: "test"}
		thread.SetLocal("context", ended)
		args := make(sl.Tuple, len(call.args))
		for i, value := range call.args {
			args[i] = sl_encode(value)
		}
		var keywords []sl.Tuple
		for key, value := range call.kwargs {
			keywords = append(keywords, sl.Tuple{sl.String(key), sl_encode(value)})
		}
		if got, err := sl.Call(thread, sl.NewBuiltin("mochi.ical."+name, call.function), args, keywords); err == nil {
			t.Errorf("THE POINT: mochi.ical.%s under an ended context answered %v", name, sl_decode(got))
		}
	}
}

// A call whose walk runs out of its steps answers invalid rather than what
// the walk reached. Saving, dragging or deleting the occurrence an override
// for this and future occurrences names moves the override on to the next
// occurrence, walking a counted series from its start: a minutely one a
// year in takes 525,600 steps, and one cut off at 300,000 dropped the
// override. A copy or a save of a series whose rule does not give its
// start, moved within its day, walks to its first occurrence: 334 days of
// 1,440 times. Ten days in, each answers as its walk finds.
func TestIcalCallRefusesOnceItsWalkRunsOut(t *testing.T) {
	every := "BYHOUR=" + ical_bounds_cycle(24, 24) + ";BYMINUTE=" + ical_bounds_cycle(60, 60)
	for _, at := range []struct {
		name     string
		start    time.Time
		december time.Time
		walked   bool
	}{
		{"ten days in", time.Date(2025, 12, 22, 9, 0, 0, 0, time.UTC), time.Date(2025, 11, 22, 9, 0, 0, 0, time.UTC), false},
		{"a year in", time.Date(2025, 1, 1, 9, 0, 0, 0, time.UTC), time.Date(2025, 1, 1, 9, 0, 0, 0, time.UTC), true},
	} {
		t.Run(at.name, func(t *testing.T) {
			occurrence := time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC).Unix()
			opens := at.start.Format("20060102T150405Z")
			governed := ical_bounds_calendar("DTSTART:"+opens, "DTEND:"+at.start.Add(time.Minute).Format("20060102T150405Z"), "SUMMARY:Minutely", "RRULE:FREQ=MINUTELY;COUNT=2000000",
				"END:VEVENT", "BEGIN:VEVENT", "UID:b1", "DTSTAMP:20260101T000000Z", "RECURRENCE-ID;RANGE=THISANDFUTURE:20260101T090000Z",
				"DTSTART:20260101T090030Z", "DTEND:20260101T090130Z", "SUMMARY:Later")
			own := ical_series_test_draft(t, governed, "UTC", map[string]any{"occurrence": occurrence})
			own["title"] = "Just this"
			instance := map[string]any{"start": occurrence + 30, "finish": occurrence + 90, "allday": false, "recurring": true, "calendar": "c1", "zone": map[string]any{"start": "UTC", "finish": "UTC"}, "occurrence": occurrence, "override": occurrence}

			// December's every minute, from a start in another month.
			later := time.Date(2025, 12, 1, 0, 0, 0, 0, time.UTC)
			december := ical_bounds_calendar("DTSTART:"+at.december.Format("20060102T150405Z"), "DTEND:"+at.december.Add(time.Minute).Format("20060102T150405Z"), "SUMMARY:December", "RRULE:FREQ=DAILY;BYMONTH=12;"+every)
			moved := ical_series_test_draft(t, december, "UTC", map[string]any{"occurrence": later.Unix()})
			moved["startTime"], moved["finishTime"] = int64(30), int64(31)

			for name, answer := range map[string]map[string]any{
				"save one":   ical_bounds_save(t, []any{governed, own, "UTC"}, map[string]any{"occurrence": occurrence, "scope": "one"}),
				"move one":   ical_series_test_call(t, "mochi.ical.move", api_ical_move, []any{governed, map[string]any{"kind": "day", "day": "2026-01-02"}, instance, "UTC"}, map[string]any{"scope": "one"}),
				"remove one": ical_series_test_call(t, "mochi.ical.remove", api_ical_remove, []any{governed, "UTC", "one", occurrence}, nil),
				"draft copy": ical_series_test_draft(t, december, "UTC", map[string]any{"occurrence": later.Unix(), "copy": "all", "form": moved}),
				"save all":   ical_bounds_save(t, []any{december, moved, "UTC"}, map[string]any{"occurrence": later.Unix()}),
			} {
				if at.walked && (len(answer) != 1 || answer["error"] != "invalid") {
					t.Errorf("THE POINT: %s %s answered %.300v", name, at.name, answer)
				}
				if !at.walked && answer["error"] == "invalid" {
					t.Errorf("%s %s answered %v", name, at.name, answer)
				}
			}
		})
	}
}

// Deleting one occurrence an override for this and future occurrences
// names moves that override on to the next occurrence no override names,
// walking the series once however many overrides it passes on the way: a
// walk for each, of a series counted from 1900, ran out of the call's
// budget and dropped the override's changes.
func TestIcalReanchoredWalksOnce(t *testing.T) {
	lines := []string{"DTSTART:19000101T090000Z", "DTEND:19000101T100000Z", "SUMMARY:Daily", "RRULE:FREQ=DAILY;COUNT=100000",
		"END:VEVENT", "BEGIN:VEVENT", "UID:b1", "DTSTAMP:20260101T000000Z", "RECURRENCE-ID;RANGE=THISANDFUTURE:20260101T090000Z",
		"DTSTART:20260101T100000Z", "DTEND:20260101T110000Z", "SUMMARY:Later"}
	day := time.Date(2026, 1, 2, 9, 0, 0, 0, time.UTC)
	for i := 0; i < 40; i++ {
		at := day.AddDate(0, 0, i)
		lines = append(lines, "END:VEVENT", "BEGIN:VEVENT", "UID:b1", "DTSTAMP:20260101T000000Z", "RECURRENCE-ID:"+at.Format("20060102T150405Z"),
			"DTSTART:"+at.Add(30*time.Minute).Format("20060102T150405Z"), "DTEND:"+at.Add(90*time.Minute).Format("20060102T150405Z"), "SUMMARY:Moved")
	}
	event, ok := ical_event_read(ical_bounds_calendar(lines...))
	if !ok {
		t.Fatal("unreadable event")
	}
	budget := ical_budget_of(context.Background())
	written, whole := ical_remove(budget, event.components, event.recurring, "one", time.Date(2026, 1, 1, 9, 0, 0, 0, time.UTC).Unix(), nil, "UTC")
	if whole || written == nil {
		t.Fatalf("removing one occurrence wrote %v, %v", written, whole)
	}
	var onward *ical_line
	for _, block := range written {
		if id := ical_property(block, "RECURRENCE-ID"); id != nil && ical_ranged(block) {
			onward = id
		}
	}
	if onward == nil || onward.value != "20260211T090000Z" {
		t.Errorf("THE POINT: the override for this and future occurrences went on at %v, want 20260211T090000Z", onward)
	}
	if spent := ical_budget_call - budget.steps; spent > ical_budget_call/2 {
		t.Errorf("THE POINT: moving the override on took %d steps", spent)
	}
}

// The dates a series lists are read once for each date it carries: a cut
// over 2,000 listed dates and 2,000 exclusions read each listed date for
// each exclusion; and in a zone that skipped a day, as Samoa skipped 30
// December 2011, naming each exclusion of that day read every listed date
// again.
func TestIcalListedDatesAreReadOnce(t *testing.T) {
	var listed, excluded []string
	day := time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 2000; i++ {
		on := day.AddDate(0, 0, i).Format("20060102")
		listed = append(listed, on+"T100000")
		excluded = append(excluded, on+"T090000")
	}
	text := ical_bounds_calendar("DTSTART;TZID=Europe/London:20260101T090000", "DTEND;TZID=Europe/London:20260101T100000", "SUMMARY:Daily",
		"RRULE:FREQ=DAILY", "RDATE;TZID=Europe/London:"+strings.Join(listed, ","), "EXDATE;TZID=Europe/London:"+strings.Join(excluded, ","))
	var answer map[string]any
	allocated := ical_bounds_allocated(func() {
		answer = ical_series_test_call(t, "mochi.ical.remove", api_ical_remove, []any{text, "Europe/London", "following", ical_series_test_london(t, 1, 9, time.June)}, nil)
	})
	master := ical_series_test_master(t, answer["ics"])
	if len(master.Props[ical.PropExceptionDates]) != 0 || len(master.Props[ical.PropRecurrenceDates]) != 0 || !strings.Contains(ical_series_test_raw(master, ical.PropRecurrenceRule), "UNTIL=") {
		t.Errorf("the cut kept %d exclusions and %d listed dates", len(master.Props[ical.PropExceptionDates]), len(master.Props[ical.PropRecurrenceDates]))
	}
	if allocated > 64<<20 {
		t.Errorf("THE POINT: cutting a series of 2,000 listed dates and 2,000 exclusions allocated %d MB", allocated>>20)
	}
	opened := ical_series_test_draft(t, text, "Europe/London", map[string]any{"calendar": "c1"})
	opened["startTime"], opened["finishTime"] = opened["startTime"].(int64)+60, opened["finishTime"].(int64)+60
	allocated = ical_bounds_allocated(func() {
		answer = ical_bounds_save(t, []any{text, opened, "Europe/London"}, map[string]any{"calendar": "c1"})
	})
	if exclusions := ical_series_test_master(t, answer["ics"]).Props[ical.PropExceptionDates]; len(exclusions) != 2000 || exclusions[0].Value != "20260701T100000" {
		t.Errorf("moving the series an hour kept %d exclusions", len(exclusions))
	}
	if allocated > 96<<20 {
		t.Errorf("THE POINT: moving a series of 2,000 listed dates and 2,000 exclusions allocated %d MB", allocated>>20)
	}

	// Samoa: 2,000 exclusions of the day it skipped, of a series listing
	// 2,000 dates, cut there and moved an hour.
	listed = nil
	day = time.Date(2012, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := 0; i < 2000; i++ {
		listed = append(listed, day.AddDate(0, 0, i).Format("20060102")+"T120000")
	}
	samoa := ical_bounds_calendar("DTSTART;TZID=Pacific/Apia:20111201T140000", "DTEND;TZID=Pacific/Apia:20111201T150000", "SUMMARY:Daily",
		"RRULE:FREQ=DAILY", "RDATE;TZID=Pacific/Apia:"+strings.Join(listed, ","), "EXDATE;VALUE=DATE:"+strings.TrimSuffix(strings.Repeat("20111231,", 2000), ","))
	at := time.Date(2011, 12, 15, 0, 0, 0, 0, time.UTC).Unix()
	cut := ical_series_test_draft(t, samoa, "UTC", map[string]any{"calendar": "c1", "occurrence": at})
	cut["startTime"], cut["finishTime"] = cut["startTime"].(int64)+60, cut["finishTime"].(int64)+60
	allocated = ical_bounds_allocated(func() {
		answer = ical_bounds_save(t, []any{samoa, cut, "UTC"}, map[string]any{"calendar": "c1", "scope": "following", "occurrence": at})
	})
	if answer["after"] == nil {
		t.Fatalf("the Samoa cut answered %v", answer)
	}
	if allocated > 128<<20 {
		t.Errorf("THE POINT: cutting a Samoa series of 2,000 listed dates and 2,000 exclusions of its skipped day allocated %d MB", allocated>>20)
	}
}

// The zone cache keeps only names that load: names that are not zones,
// and spellings of one the file system alone would find, add nothing.
func TestIcalZoneCacheHoldsOnlyZones(t *testing.T) {
	held := func() int {
		count := 0
		ical_locations.Range(func(_, _ any) bool {
			count++
			return true
		})
		return count
	}
	if ical_location("Europe/London") == nil {
		t.Fatal("Europe/London does not load")
	}
	before := held()
	for i := 0; i < 5000; i++ {
		ical_location(fmt.Sprintf("Nowhere/Zone%d", i))
		ical_location("Europe/" + strings.Repeat("./", i%25+1) + "London")
		ical_location(strings.Repeat("./", i%25+1) + "Europe/London")
		// Each casing of europe/london but the database's own.
		spelt := []byte("europe/london")
		for at, bit := 0, 0; at < len(spelt); at++ {
			if spelt[at] != '/' {
				if i>>bit&1 == 1 {
					spelt[at] -= 'a' - 'A'
				}
				bit++
			}
		}
		if ical_location(string(spelt)) == nil {
			t.Fatalf("%s does not load", spelt)
		}
	}
	if grown := held() - before; grown > 0 {
		t.Errorf("THE POINT: 20,000 names that are not zones as the database spells them grew the zone cache by %d", grown)
	}
	if ical_location("Europe/London") == nil || ical_location("Asia/Kolkata") == nil {
		t.Error("a zone no longer loads")
	}
}

// The zone cache is emptied at each tick of its manager, so a zone is read
// from the zone database again: one kept for the life of the process hid
// go-ical's hourly reload, and an upgraded database went unseen until a
// restart.
func TestIcalZoneCacheIsEmptiedEachHour(t *testing.T) {
	ical_forget()
	original := ical_loader
	t.Cleanup(func() {
		ical_loader = original
		ical_forget()
	})
	loads := 0
	ical_loader = func(name string) (*time.Location, error) {
		loads++
		return time.FixedZone(name, loads*3600), nil
	}
	first := ical_location("Europe/London")
	if ical_location("Europe/London") != first || loads != 1 {
		t.Fatalf("a zone was loaded %d times before any tick", loads)
	}
	ticks, done := make(chan time.Time), make(chan struct{})
	go func() {
		ical_locations_emptying(ticks)
		close(done)
	}()
	ticks <- time.Now()
	close(ticks)
	<-done
	if again := ical_location("Europe/London"); loads != 2 || again == first {
		t.Errorf("THE POINT: after a tick the zone was loaded %d times, the first location kept: %v", loads, again == first)
	}
}

// An alarm whose trigger is too long to read is one the reminder setting
// cannot say, kept as it is, as any such alarm is; and a form that cannot
// be written answers invalid, never None.
func TestIcalUnreadableTriggerIsKept(t *testing.T) {
	nines := "-P" + strings.Repeat("9", 400) + "D"
	text := ical_bounds_calendar("DTSTART:20260916T090000Z", "DTEND:20260916T100000Z", "SUMMARY:Alarm",
		"BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Far", "TRIGGER:"+nines, "END:VALARM",
		"BEGIN:VALARM", "ACTION:DISPLAY", "DESCRIPTION:Near", "TRIGGER:-PT15M", "END:VALARM")
	draft := ical_series_test_draft(t, text, "UTC", nil)
	if reminders, ok := draft["reminders"].([]any); !ok || len(reminders) != 1 || reminders[0] != int64(15) {
		t.Fatalf("THE POINT: the draft of an event with an unreadable trigger is %v", draft)
	}
	draft["title"] = "Renamed"
	saved := ical_bounds_save(t, []any{text, draft, "UTC"}, nil)
	written, _ := saved["ics"].(string)
	if !strings.Contains(written, "TRIGGER:"+nines[:60]) || !strings.Contains(written, "TRIGGER:-PT15M") || !strings.Contains(written, "SUMMARY:Renamed") {
		t.Errorf("saving it wrote %v", saved)
	}
	if _, ok := (&ical_form{Reminders: []float64{math.Inf(1)}}).tree(); ok {
		t.Error("THE POINT: a form holding a number that is not finite was written")
	}
}

// What a builtin writes is a calendar written afresh: a stored one's own
// properties, which may be ones the encoder refuses, as two PRODIDs, are
// not copied.
func TestIcalWrapperIsWrittenAfresh(t *testing.T) {
	text := "BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//One//EN\r\nPRODID:-//Two//EN\r\nX-WR-CALNAME:Mine\r\n" +
		"BEGIN:VEVENT\r\nUID:p1\r\nDTSTAMP:20260101T000000Z\r\nDTSTART:20260916T090000Z\r\nDTEND:20260916T100000Z\r\nSUMMARY:Twice\r\nRRULE:FREQ=DAILY\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n"
	answer := ical_series_test_call(t, "mochi.ical.remove", api_ical_remove, []any{text, "UTC", "one", time.Date(2026, 9, 17, 9, 0, 0, 0, time.UTC).Unix()}, nil)
	written, ok := answer["ics"].(string)
	if !ok {
		t.Fatalf("THE POINT: removing one occurrence answered %v", answer)
	}
	cal, err := ical_decode(written)
	if err != nil {
		t.Fatal(err)
	}
	if ids := cal.Props[ical.PropProductID]; len(ids) != 1 || ids[0].Value != "-//Mochisoft//Mochi//EN" || cal.Props.Get("X-WR-CALNAME") != nil || cal.Props.Get(ical.PropVersion).Value != "2.0" {
		t.Errorf("the calendar written is %v", cal.Props)
	}
	draft := ical_series_test_draft(t, text, "UTC", nil)
	draft["title"] = "Once"
	if saved := ical_bounds_save(t, []any{text, draft, "UTC"}, nil); saved["ics"] == nil {
		t.Errorf("saving it answered %v", saved)
	}
}
