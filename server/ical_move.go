// Mochi server: what the calendar editor's saves and a drag write
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"strconv"
	"strings"
)

// The write paths around the port of lib/ical.ts (see ical_form.go): the web
// client's drag of an occurrence (use-event-move.ts: perform, and the change
// toTime, toDay, toAllday and toCalendar make of the draft), its editor's
// save (editor.tsx: write), its delete and the form an event opens on.

// ical_listed is an occurrence as the listing gives it (Instance).
type ical_listed struct {
	start      int64
	finish     int64
	allday     bool
	date       *string
	zone       *ical_pair
	reading    *string
	recurring  bool
	exception  bool
	occurrence *int64
	override   *int64
	calendar   string
}

// ical_row is the clock reading a block was dropped at, with the zone it was
// read in (Dropped).
type ical_row struct {
	day     string
	minutes int64
	zone    string
}

// ical_drop is a drag as the move hook is called with it: a block moved or
// resized in the day and week grids to a span, with the reading it was
// dropped at for a move; a chip dragged to another day; a block dragged into
// the all-day band; or one dropped on another calendar.
type ical_drop struct {
	kind    string
	start   int64
	finish  int64
	reading *ical_row
	day     string
}

// ical_change is what a move makes of the draft it starts from, given the
// occurrence dragged as the editor opens it, and its day and time of day on
// the clock its series repeats on (Change).
type ical_change func(draft, opened *ical_form, slot *ical_slot) *ical_form

// ical_write is what a write sends: an event rewritten, a series cut in two,
// an event created, or one occurrence of a series taken to another calendar,
// the series keeping an exception for it.
type ical_write struct {
	kind       string
	components []*ical_block
	before     []*ical_block
	after      []*ical_block
	single     *ical_block
	calendar   string
	start      int64
}

// === Reading the wire forms ===

// ical_integer_of is a number as JSON or Starlark decodes one, where it is
// a whole one.
func ical_integer_of(value any) (int64, bool) {
	switch number := value.(type) {
	case int64:
		return number, true
	case int:
		return int64(number), true
	case float64:
		if ical_integer(number) {
			return int64(number), true
		}
	case json.Number:
		if parsed, err := strconv.ParseInt(string(number), 10, 64); err == nil {
			return parsed, true
		}
	}
	return 0, false
}

// ical_text_field is a string field of a dict, nil where it has none.
func ical_text_field(m map[string]any, name string) *string {
	if text, ok := m[name].(string); ok {
		return &text
	}
	return nil
}

// ical_number_field is a whole-number field of a dict, nil where it has
// none.
func ical_number_field(m map[string]any, name string) *int64 {
	if number, ok := ical_integer_of(m[name]); ok {
		return &number
	}
	return nil
}

// ical_listed_read reads an occurrence as the listing gives it.
func ical_listed_read(value any) (*ical_listed, bool) {
	m, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	start, ok := ical_integer_of(m["start"])
	if !ok {
		return nil, false
	}
	finish, ok := ical_integer_of(m["finish"])
	if !ok {
		return nil, false
	}
	instance := &ical_listed{start: start, finish: finish}
	instance.allday, _ = m["allday"].(bool)
	instance.recurring, _ = m["recurring"].(bool)
	instance.exception, _ = m["exception"].(bool)
	instance.calendar, _ = m["calendar"].(string)
	instance.date = ical_text_field(m, "date")
	instance.reading = ical_text_field(m, "reading")
	instance.occurrence = ical_number_field(m, "occurrence")
	instance.override = ical_number_field(m, "override")
	if zone, ok := m["zone"].(map[string]any); ok {
		pair := &ical_pair{}
		pair.Start, _ = zone["start"].(string)
		pair.Finish, _ = zone["finish"].(string)
		instance.zone = pair
	}
	return instance, true
}

// ical_row_read reads the clock reading a block was dropped at, nil for
// none.
func ical_row_read(value any) (*ical_row, bool) {
	if value == nil {
		return nil, true
	}
	m, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	day, ok := m["day"].(string)
	if !ok {
		return nil, false
	}
	minutes, ok := ical_integer_of(m["minutes"])
	if !ok {
		return nil, false
	}
	zone, _ := m["zone"].(string)
	return &ical_row{day: day, minutes: minutes, zone: zone}, true
}

// ical_drop_read reads a drop: {"kind": "time", "start", "finish",
// "reading"?}, {"kind": "day" | "allday", "day"} or {"kind": "calendar"}.
func ical_drop_read(value any) (*ical_drop, bool) {
	m, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	drop := &ical_drop{}
	drop.kind, _ = m["kind"].(string)
	switch drop.kind {
	case "time":
		if drop.start, ok = ical_integer_of(m["start"]); !ok {
			return nil, false
		}
		if drop.finish, ok = ical_integer_of(m["finish"]); !ok {
			return nil, false
		}
		if drop.reading, ok = ical_row_read(m["reading"]); !ok {
			return nil, false
		}
	case "day", "allday":
		if drop.day, ok = m["day"].(string); !ok || !ical_day_written.MatchString(drop.day) {
			return nil, false
		}
	case "calendar":
	default:
		return nil, false
	}
	return drop, true
}

// ical_ruler_read reads an override governing an occurrence:
// {"override", "start"}, nil for none.
func ical_ruler_read(value any) (*ical_ruler, bool) {
	if value == nil {
		return nil, true
	}
	m, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	override, ok := ical_integer_of(m["override"])
	if !ok {
		return nil, false
	}
	start, _ := ical_integer_of(m["start"])
	return &ical_ruler{override: override, start: start}, true
}

// === Dragging an occurrence ===

// ical_drawn_day (the move hook's drawn) is the day an occurrence is drawn
// on: in its own zone when events show in their own zones, else in the
// user's. One written in UTC is drawn in the user's (regional).
func ical_drawn_day(seconds int64, own string, zones bool, timezone string) string {
	if zones && ical_regional(own) != "" {
		return ical_day_in(seconds, own)
	}
	return ical_day_in(seconds, timezone)
}

// ical_alone (alone) is whether a move takes one occurrence alone: an event
// that does not repeat, or "This event".
func ical_alone(instance *ical_listed, scope string) bool {
	return !instance.recurring || scope == "one"
}

// ical_governor (governor) is the override for this and future occurrences
// governing an occurrence the listing gives, nil for none: one an override
// of its own does not name.
func ical_governor(instance *ical_listed) *int64 {
	occurrence := instance.start
	if instance.occurrence != nil {
		occurrence = *instance.occurrence
	}
	if instance.override != nil && *instance.override != occurrence {
		return instance.override
	}
	return nil
}

// ical_single (single) is a component describing one occurrence alone, with
// nothing of a series on it.
func ical_single(draft *ical_form, previous *ical_block) *ical_block {
	component := ical_compose(ical_lone(draft), previous)
	out := &ical_block{name: component.name, components: component.components, properties: []*ical_line{}}
	for _, item := range component.properties {
		if !ical_series_names[item.name] {
			out.properties = append(out.properties, item)
		}
	}
	return out
}

// ical_leaves (leavesSeries) is whether a write takes one occurrence of a
// series into another calendar.
func ical_leaves(recurring bool, scope, from, to string) bool {
	return scope == "one" && recurring && to != "" && to != from
}

// ical_dragged (the move hook's clock) is seconds moved by the wall-clock
// change from from to to, read in zone: by whole days, then by the change in
// the time of day, so a move across a change of clocks keeps the time it was
// dropped at, and its own seconds. seconds and from are read as the readings
// the listing gives them, own and opened, where their zone skips the ones
// their instants read; to as the reading it was dropped at, row, on a grid
// of zone's clock, where that reading names it.
func ical_dragged(seconds, from, to int64, zone string, own, opened *string, row *ical_row) int64 {
	read := func(value int64, given *string) ical_slot {
		if stated := ical_parse_reading(given); stated != nil {
			return ical_slot{Day: stated.Day, Minutes: stated.Minutes}
		}
		return ical_slot{Day: ical_day_in(value, zone), Minutes: ical_minutes_in(value, zone)}
	}
	moving := read(seconds, own)
	dragged := read(from, opened)
	dropped := read(to, nil)
	if row != nil && ical_current(row.zone) == ical_current(zone) && ical_at(row.day, row.minutes, zone) == to {
		dropped = ical_slot{Day: row.day, Minutes: row.minutes}
	}
	days := ical_between(dragged.Day, dropped.Day)
	minutes := moving.Minutes + dropped.Minutes - dragged.Minutes
	// Whole days carried out of the minutes, which are then within the day.
	carry := ical_floor(minutes, 1440)
	// The seconds it starts at it keeps, as the write does.
	second := ical_modulo(seconds, 60)
	if stated := ical_parse_reading(own); stated != nil {
		second = stated.Seconds
	}
	return ical_at(ical_add(moving.Day, days+carry), minutes-carry*1440, zone) + second
}

// ical_travel (the move hook's travel) is the days an occurrence drawn on
// first moves when it is dropped on day: from the day it is drawn on, or for
// one written at from on zone's clock, from the day it is written on, so it
// lands on the day dropped on; measured from the day it is drawn on where
// only that lands it there, or a day either side where the offset between
// its zone and the view's changes on the way.
func ical_travel(first, day string, from *ical_slot, zone string, zones bool, timezone string) int64 {
	drawing := ical_between(first, day)
	if from == nil {
		return drawing
	}
	writing := ical_between(from.Day, day)
	within := zone
	if within == "" {
		within = timezone
	}
	for _, days := range []int64{writing, drawing, writing - 1, writing + 1} {
		if ical_drawn_day(ical_at(ical_add(from.Day, days), from.Minutes, within), zone, zones, timezone) == day {
			return days
		}
	}
	return drawing
}

// ical_reads_as (the move hook's reads) is whether start reads as at on
// zone's clock, which skips at where it does not.
func ical_reads_as(start int64, at ical_slot, zone string) bool {
	return ical_day_in(start, zone) == at.Day && ical_minutes_in(start, zone) == at.Minutes
}

// ical_skips (the move hook's skipped) is the reading a draft's start is
// written at, where its zone skips it; nil otherwise.
func ical_skips(draft *ical_form) *ical_slot {
	from := ical_slot{Day: draft.Start, Minutes: draft.StartTime}
	start, _ := ical_instants(draft)
	if draft.Allday || ical_reads_as(start, from, draft.Zone.Start) {
		return nil
	}
	return &from
}

// ical_onset (the move hook's opening) is the day a draft begins on as the
// grid draws it: its own date when it is all-day, else its start read as
// the occurrences are.
func ical_onset(draft *ical_form, zones bool, timezone string) string {
	if draft.Allday {
		return draft.Start
	}
	start, _ := ical_instants(draft)
	return ical_drawn_day(start, draft.Zone.Start, zones, timezone)
}

// ical_stated (the move hook's stated) is the reading the listing gives an
// occurrence where a move of it goes from that reading, where it is written:
// as its series writes it, with series, or alone, as a component of its own
// does.
func ical_stated(instance *ical_listed, series bool) *ical_dial {
	if instance.allday || !(series || instance.exception || !instance.recurring) {
		return nil
	}
	return ical_parse_reading(instance.reading)
}

// ical_repeating (the move hook's repeating) is the zone the series of the
// occurrence dragged repeats on, as the listing gives an occurrence of its
// series' own, never an override, which may be written in another zone or
// none; the user's for a series all day or floating.
func ical_repeating(instance *ical_listed, components []*ical_block, timezone string) string {
	if !instance.exception {
		if !instance.allday && instance.zone != nil && instance.zone.Start != "" {
			return instance.zone.Start
		}
		return timezone
	}
	dtstart := ical_property(ical_master(components), "DTSTART")
	if dtstart == nil || ical_whole(ical_trim(dtstart.value)) {
		return timezone
	}
	if zone := dtstart.zone(); zone != "" {
		return zone
	}
	if strings.HasSuffix(ical_trim(dtstart.value), "Z") {
		return "UTC"
	}
	return timezone
}

// ical_to_time (toTime) is what a block dragged or resized in the day and
// week views makes of the draft: to the span start to finish, with reading,
// the clock reading a block moved within the grid was dropped at; a resize,
// which keeps the start, has none. The draft moves by as much as the
// occurrence did, so a whole series shifts rather than jumping onto the
// occurrence, and takes the new length.
func ical_to_time(budget *ical_budget, instance *ical_listed, start, finish int64, reading *ical_row, scope, timezone string) ical_change {
	var row *ical_row
	if reading != nil {
		within := *reading
		if within.zone == "" {
			within.zone = timezone
		}
		row = &within
	}
	// A resize hands over the occurrence's own start, and keeps each
	// occurrence's start as it is. An override keeps its own length.
	resize := reading == nil && start == instance.start
	alone := ical_alone(instance, scope)
	// An override dragged or resized for its series leaves the series as
	// long as it is, or makes it as much longer or shorter as the resize
	// makes the override.
	aside := instance.exception && !alone
	change := finish - start - (instance.finish - instance.start)
	// Where the occurrence dragged moves from: an all-day override of its
	// series from its occurrence's time of day on its own day, read on the
	// clock of the grid it was dropped on.
	grid := timezone
	if row != nil {
		grid = row.zone
	}
	dragged := instance.start
	if aside && instance.allday && instance.date != nil && *instance.date != "" && instance.occurrence != nil {
		dragged = ical_at(*instance.date, ical_minutes_in(*instance.occurrence, grid), grid)
	}
	// The occurrence dragged keeps its seconds.
	second := int64(0)
	if !resize {
		second = ical_modulo(instance.start, 60)
	}
	return func(draft, opened *ical_form, slot *ical_slot) *ical_form {
		// A series moves by the days and time of day the clock moved the
		// occurrence dragged, from its reading in the series to the one it
		// was dropped at, in the zone the series is written in. A resize
		// keeps the series' start as it is written.
		if !alone && !draft.Allday && !opened.Allday {
			opens, closes := ical_instants(draft)
			if resize {
				length := finish - start
				if aside {
					length = closes - opens + change
				}
				return ical_resized(draft, length)
			}
			length := finish - start
			if aside {
				length = closes - opens
			}
			var placed *ical_slot
			if instance.exception {
				placed = slot
			}
			return ical_dropped(budget, draft, opened, start, length, row, placed)
		}
		// The draft starts at the occurrence dragged, which lands where it
		// was dropped, or at the first of a series moved whole, which moves
		// by the same days and time of day in the zone it is written in.
		opens, closes := ical_instants(draft)
		written := draft.Zone.Start
		begins := start + second
		if !alone && opens != instance.start {
			begins = ical_dragged(opens, dragged, start, written, nil, nil, row)
		}
		moving := draft
		if !alone {
			// A monthly or yearly series moves by the months and day of the
			// month its rule carries the occurrence dragged (carriedDraft),
			// at the time of day it was dropped at.
			at := begins
			lands := ical_day_in(at, written)
			days := ical_between(draft.Start, lands)
			minutes := slot.Minutes
			carried := ical_carry(budget, draft, slot.Day, ical_add(slot.Day, days), &minutes)
			if carried.Carried != nil {
				// The days its rule carries the start further than the drag.
				further := ical_between(ical_add(draft.Start, days), carried.Start)
				begins = ical_at(ical_add(lands, further), ical_minutes_in(at, written), written) + ical_modulo(begins, 60)
				moving = draft.copy()
				moving.Carried = carried.Carried
			}
		}
		// Each end held at its instant where that is the second time its
		// reading comes round. An override all day where its series is not,
		// or timed where it is all day, leaves the series as long as it is.
		length := finish - start
		if aside {
			length = closes - opens
			if resize {
				length += change
			}
		}
		out := moving.copy()
		out.Allday = false
		return ical_spanned(out, begins, begins+length)
	}
}

// ical_to_day (toDay) is what a chip dragged onto another day in the month
// and multiweek views makes of the draft.
func ical_to_day(budget *ical_budget, instance *ical_listed, day, scope string, components []*ical_block, zones bool, timezone string) ical_change {
	drawn := func(seconds int64, own string) string { return ical_drawn_day(seconds, own, zones, timezone) }
	single := ical_alone(instance, scope)
	// A series' occurrences move on the clock it repeats on, the one dragged
	// from its reading there to the day it was dropped on as the view draws
	// it.
	clocks := ical_repeating(instance, components, timezone)
	first, _ := ical_covered(instance, drawn)
	var days int64
	if single {
		var from *ical_slot
		if stated := ical_stated(instance, false); stated != nil {
			from = &ical_slot{Day: stated.Day, Minutes: stated.Minutes}
		}
		zone := ""
		if instance.zone != nil {
			zone = instance.zone.Start
		}
		days = ical_travel(first, day, from, zone, zones, timezone)
	} else {
		var from *ical_slot
		if !instance.allday {
			if stated := ical_stated(instance, true); stated != nil {
				from = &ical_slot{Day: stated.Day, Minutes: stated.Minutes}
			} else {
				from = &ical_slot{Day: ical_day_in(instance.start, clocks), Minutes: ical_minutes_in(instance.start, clocks)}
			}
		}
		days = ical_travel(first, day, from, clocks, zones, timezone)
	}
	return func(draft, _ *ical_form, slot *ical_slot) *ical_form {
		shift := days
		if single {
			shift = ical_travel(ical_onset(draft, zones, timezone), day, ical_skips(draft), draft.Zone.Start, zones, timezone)
		}
		if shift == 0 {
			return draft
		}
		// One occurrence alone written in UTC moves by the user's clock,
		// keeping the time of day it is drawn at across a change of clocks.
		if single && !draft.Allday {
			return ical_advanced(draft, shift, timezone)
		}
		if single {
			return ical_restarted(draft, ical_add(draft.Start, shift), draft.StartTime)
		}
		// A series moves its start by days, a monthly or yearly one's by the
		// months and day of the month its rule carries it (carriedDraft).
		minutes := slot.Minutes
		return ical_carry(budget, draft, slot.Day, ical_add(slot.Day, shift), &minutes)
	}
}

// ical_to_allday (toAllday) is what a block dragged into the all-day band
// makes of the draft: all-day on that day, covering as many days as it did.
func ical_to_allday(budget *ical_budget, instance *ical_listed, day, scope string, zones bool, timezone string) ical_change {
	drawn := func(seconds int64, own string) string { return ical_drawn_day(seconds, own, zones, timezone) }
	alone := ical_alone(instance, scope)
	// An override dragged for its series leaves the series as many days long
	// as it is.
	aside := instance.exception && !alone
	return func(draft, _ *ical_form, slot *ical_slot) *ical_form {
		covered, _ := ical_covered(instance, drawn)
		// The days the draft covers, all day or timed, as the grid draws
		// them, where an override is dragged for its series; else those the
		// occurrence dragged covers.
		opening, closing := ical_instants(draft)
		first, last := ical_covered(instance, drawn)
		if aside {
			spanned := &ical_listed{allday: draft.Allday, start: opening, finish: closing, zone: &draft.Zone}
			if draft.Allday {
				spanned.date = ical_text_of(draft.Start)
			}
			first, last = ical_covered(spanned, drawn)
		}
		length := max(0, ical_between(first, last))
		if alone {
			out := draft.copy()
			out.Allday = true
			out.Start = day
			out.Finish = ical_add(day, length)
			return out
		}
		// The occurrence dragged moves from its day on the clock its series
		// repeats on to the day it lands on all day: the day dropped on, or
		// for an override as many days on as it is drawn.
		lands := day
		if aside {
			lands = ical_add(slot.Day, ical_between(covered, day))
		}
		minutes := slot.Minutes
		carried := ical_carry(budget, draft, slot.Day, lands, &minutes)
		out := draft.copy()
		if carried.Carried != nil {
			out.Carried = carried.Carried
		}
		out.Allday = true
		out.Start = carried.Start
		out.Finish = ical_add(carried.Start, length)
		return out
	}
}

// ical_to_calendar (toCalendar) is what a block dropped on a calendar's row
// makes of the draft: nothing, as it moves there as it is.
func ical_to_calendar(draft, _ *ical_form, _ *ical_slot) *ical_form {
	return draft
}

// ical_move is what a drag writes (perform): the stored event read first,
// so a move rewrites the same component the editor would, a series keeping
// its rule and an override being an override. instance is the occurrence
// dragged as the listing gave it, calendar the one it was dropped on, ""
// for its own, and zones whether the views draw each event in its own zone.
// Nil where nothing is written: an event with no master. ical_unmovable for
// a move the series' rule cannot carry. Its walks spend budget.
func ical_move(budget *ical_budget, components []*ical_block, recurring bool, drop *ical_drop, instance *ical_listed, scope, calendar string, copied, zones bool, timezone string) (*ical_write, error) {
	return ical_guard(func() *ical_write {
		var change ical_change
		switch drop.kind {
		case "time":
			change = ical_to_time(budget, instance, drop.start, drop.finish, drop.reading, scope, timezone)
		case "day":
			change = ical_to_day(budget, instance, drop.day, scope, components, zones, timezone)
		case "allday":
			change = ical_to_allday(budget, instance, drop.day, scope, zones, timezone)
		default:
			change = ical_to_calendar
		}
		return ical_perform(budget, components, recurring, instance, scope, change, calendar, copied, timezone)
	})
}

// ical_perform (perform) writes a move of instance, of scope, the change
// making the draft it moves to.
func ical_perform(budget *ical_budget, components []*ical_block, recurring bool, instance *ical_listed, scope string, change ical_change, calendar string, copied bool, zone string) *ical_write {
	master := ical_master(components)
	if master == nil {
		return nil
	}
	// The occurrence dragged, as its series names it: an override's is the
	// one it replaces, wherever it was moved to.
	start := instance.start
	if instance.occurrence != nil {
		start = *instance.occurrence
	}
	override := ical_override(components, start, zone)
	target := instance.calendar
	if calendar != "" {
		target = calendar
	}
	// The reading the listing gives the occurrence dragged where its zone
	// skips the one its start reads, or an all-day one's date; an
	// override's are its own start's.
	var given *string
	if !instance.exception {
		given = instance.reading
		if given == nil {
			given = instance.date
		}
	}
	// An occurrence an override for this and future occurrences governs is
	// dragged as that override places it (governedDraft).
	var governing *ical_ruler
	if ruling := ical_governor(instance); ruling != nil {
		governing = &ical_ruler{override: *ruling, start: instance.start}
	}
	var governed *ical_form
	if recurring {
		governed = ical_governed(components, start, target, zone, governing)
	}
	var ruled *ical_ruler
	if governed != nil {
		ruled = governing
	}
	// The component a write of this occurrence alone keeps what the draft
	// does not hold from.
	own := override
	if own == nil && ruled != nil {
		own = ical_override(components, ruled.override, zone)
	}
	if own == nil {
		own = master
	}
	opened := ical_opened(components, start, target, zone, recurring, given, governing)
	if opened == nil {
		opened = ical_draft(master, target, zone)
	}
	// The occurrence dragged on its series' clock, as the series names it.
	slot := ical_situated(components, start, zone, given)
	if slot == nil {
		slot = &ical_slot{Day: opened.Start, Minutes: opened.StartTime}
	}
	// This occurrence and the ones after it: the series is cut there. The
	// first occurrence has nothing before it, so that is the whole series.
	if scope == "following" && recurring {
		base := governed
		if base == nil {
			base = ical_occurrence(master, start, target, zone, given)
		}
		draft := change(base, opened, slot)
		if split := ical_split(budget, components, draft, start, zone, given, ruled); split != nil {
			return &ical_write{kind: "split", before: split.before, after: split.after, calendar: target, start: start}
		}
		scope = "all"
	}
	// The draft a change starts from: the whole series reads from its
	// master, one occurrence from its own override or, failing one, from the
	// master moved onto it as it is drawn (drawnDraft).
	var base *ical_form
	switch {
	case scope == "all" || !recurring:
		base = ical_draft(master, target, zone)
	case override != nil:
		base = ical_draft(override, target, zone)
	case governed != nil:
		base = ical_lone(governed)
	default:
		base = ical_lone(ical_drawn(master, start, target, zone, given))
	}
	draft := change(base, opened, slot)
	if copied {
		// A copy of this occurrence alone, or of the whole series.
		if scope == "all" && recurring {
			return &ical_write{kind: "create", components: ical_edited(budget, components, draft, "all", start, zone, nil, nil), calendar: target}
		}
		return &ical_write{kind: "create", components: []*ical_block{ical_single(draft, own)}, calendar: target}
	}
	// One occurrence of a series moved to another calendar leaves the series
	// behind as an exception and becomes an event of its own there.
	if ical_leaves(recurring, scope, instance.calendar, calendar) {
		return ical_taken(budget, components, start, draft, target, zone, given, ruled)
	}
	written := []*ical_block{ical_compose(draft, own)}
	if recurring {
		written = ical_edited(budget, components, draft, scope, start, zone, given, ruled)
	}
	return &ical_write{kind: "update", components: written, calendar: target}
}

// ical_taken (useOccurrenceMove) is one occurrence of a series moved to
// another calendar: it becomes an event of its own there, and the series
// keeps an exception for it. The copy keeps what the form does not hold
// from the occurrence's own override, else from the override for this and
// future occurrences governing it, else from the master. Nil without a
// master.
func ical_taken(budget *ical_budget, components []*ical_block, start int64, draft *ical_form, target, zone string, given *string, governing *ical_ruler) *ical_write {
	master := ical_master(components)
	series := ical_deleted(budget, components, start, zone, given)
	if master == nil || series == nil {
		return nil
	}
	own := ical_override(components, start, zone)
	if own == nil && governing != nil {
		own = ical_override(components, governing.override, zone)
	}
	if own == nil {
		own = master
	}
	return &ical_write{kind: "occurrence", components: series, single: ical_single(draft, own), calendar: target}
}

// === The editor's save ===

// ical_saving is what an editor's save writes, where the occurrence it was
// open on now is, the occurrence the editor goes on as and the override
// governing it, and the form it goes on as where "All events" sets one.
type ical_saving struct {
	write    *ical_write
	start    int64
	opened   int64
	override *int64
	next     *ical_form
}

// ical_save (the editor's write) is what saving the editor's draft for
// scope writes, for the occurrence at occurrence of an event in calendar.
// given is what the listing gives the occurrence, governing the override
// for this and future occurrences the form was opened from. Nil without an
// event to write; ical_unmovable for a move the series' rule cannot carry.
// Its walks spend budget.
func ical_save(budget *ical_budget, components []*ical_block, recurring bool, calendar string, draft *ical_form, scope string, occurrence int64, given *string, governing *ical_ruler, timezone string) (*ical_saving, error) {
	return ical_guard(func() *ical_saving {
		start := ical_meant(components, recurring, occurrence, timezone)
		// The form as "All events" leaves the occurrence it is open on, which
		// the write may put elsewhere than the form did (savedDraft).
		saved := draft
		if recurring && scope == "all" {
			saved = ical_continued(budget, components, draft, start, timezone, given, governing)
		}
		landing := "all"
		if recurring {
			landing = scope
		}
		moved := ical_landed(saved, landing)
		master := ical_master(components)
		// This occurrence and the ones after it become a series of their own,
		// starting where this one now falls. The first occurrence has nothing
		// before it, so that is the whole series.
		if recurring && scope == "following" && master != nil {
			if split := ical_halved(budget, components, draft, start, timezone, given, governing); split != nil {
				return &ical_saving{write: &ical_write{kind: "split", before: split.before, after: split.after, calendar: draft.Calendar, start: start}, start: moved, opened: moved}
			}
			scope = "all"
		}
		// One occurrence taken to another calendar leaves the series behind
		// and becomes an event of its own there.
		if ical_leaves(recurring, scope, calendar, draft.Calendar) {
			taken := ical_taken(budget, components, start, draft, draft.Calendar, timezone, given, governing)
			if taken == nil {
				return nil
			}
			return &ical_saving{write: taken, start: moved, opened: moved}
		}
		written := []*ical_block{ical_compose(draft, master)}
		if recurring {
			written = ical_saved(budget, components, draft, scope, start, timezone, given, governing)
		}
		out := &ical_saving{write: &ical_write{kind: "update", components: written, calendar: draft.Calendar}, start: moved, opened: moved}
		// The form goes on as reading the event again would give it: with
		// the rule "All events" wrote, which moves its weekdays with its
		// start, at the occurrence where the written series has it.
		if head := ical_master(written); recurring && scope == "all" && head != nil {
			repeat := ical_draft(head, draft.Calendar, timezone).Repeat
			changed := ical_join(repeat.Weekdays) != ical_join(draft.Repeat.Weekdays)
			if draft.Repeat.Rule != "" {
				changed = repeat.Rule != draft.Repeat.Rule
			}
			out.next = saved
			if changed {
				out.next = saved.copy()
				out.next.Repeat = repeat
			}
		}
		// The occurrence "This event" moved goes on as the one its override
		// replaces, and one an override for this and future occurrences
		// governs as that override, wherever "All events" moved it.
		if recurring && scope == "one" {
			out.opened = start
		}
		if recurring && scope == "all" {
			if opened, override, ok := ical_successor(components, written, draft, start, moved, timezone, given, governing); ok {
				out.opened = opened
				out.override = ical_number_of(override)
			}
		}
		return out
	})
}

// ical_meant is the occurrence a client means, where 0, naming none, is
// a series' first, its master's start, as the form an event opens on with
// none is the master's (ical_open). A client holds none for an event it
// opened as one-time and a save made repeat, and a save to the whole series
// measured from 0 would move it by decades.
func ical_meant(components []*ical_block, recurring bool, occurrence int64, timezone string) int64 {
	if occurrence != 0 || !recurring {
		return occurrence
	}
	if master := ical_master(components); master != nil {
		if first, ok := ical_beginning(master, timezone); ok {
			return first
		}
	}
	return occurrence
}

// ical_join is weekdays as the web's join writes them.
func ical_join(values []int64) string {
	texts := make([]string, len(values))
	for i, value := range values {
		texts[i] = strconv.FormatInt(value, 10)
	}
	return strings.Join(texts, ",")
}

// === Deleting and opening ===

// ical_remove is what deleting the occurrence at occurrence for scope
// writes: the series with an exception for it ("one"), or cut before it
// ("following"); nil, with whole true, where the whole event goes, as for
// "all", an event that does not repeat, or a cut at its first occurrence.
// Nil, with whole false, where there is no master to change. Its walks spend
// budget.
func ical_remove(budget *ical_budget, components []*ical_block, recurring bool, scope string, occurrence int64, given *string, timezone string) ([]*ical_block, bool) {
	occurrence = ical_meant(components, recurring, occurrence, timezone)
	var shortened []*ical_block
	if scope == "following" && recurring {
		shortened = ical_truncated(components, occurrence, timezone, given)
	}
	if scope == "all" || !recurring || (scope == "following" && shortened == nil) {
		return nil, true
	}
	if shortened != nil {
		return shortened, false
	}
	return ical_deleted(budget, components, occurrence, timezone, given), false
}

// ical_open is the form an event opens on: the master's for occurrence 0,
// else the occurrence's (openedDraft); for a copy, of scope "one" or "all",
// the form the copy opens on, or with form, the editor's unsaved form, what
// that copies as. Nil without a master; ical_unmovable where a copy of a
// series moved is one its rule cannot carry. Its walks spend budget.
func ical_open(budget *ical_budget, components []*ical_block, recurring bool, calendar string, occurrence int64, given *string, governing *ical_ruler, copied string, form *ical_form, timezone string) (*ical_form, error) {
	return ical_guard(func() *ical_form {
		if copied != "" {
			occurrence = ical_meant(components, recurring, occurrence, timezone)
			if form != nil {
				if ical_master(components) == nil {
					return nil
				}
				return ical_duplicate(budget, form, components, occurrence, timezone, copied, recurring, given)
			}
			return ical_copied(components, occurrence, calendar, timezone, copied, given, governing)
		}
		if occurrence == 0 {
			master := ical_master(components)
			if master == nil {
				return nil
			}
			return ical_draft(master, calendar, timezone)
		}
		return ical_opened(components, occurrence, calendar, timezone, recurring, given, governing)
	})
}
