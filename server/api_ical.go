// Mochi server: iCalendar and vCard for apps
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/emersion/go-ical"
	"github.com/teambition/rrule-go"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/image/colornames"
)

// Apps store calendar objects as iCalendar text and never parse it themselves:
// these functions turn the text into a component tree, expand recurrences for
// a range, and write a tree back out. A component is
//
//	{"name": "VEVENT", "properties": [{"name", "params", "value"}, ...], "components": [...]}
//
// with every parameter a list of strings, the same shape a card's property
// list has, so the two formats look alike to an app.

var api_ical = sls.FromStringDict(sl.String("mochi.ical"), sl.StringDict{
	"draft":     sl.NewBuiltin("mochi.ical.draft", api_ical_draft),
	"format":    sl.NewBuiltin("mochi.ical.format", api_ical_format),
	"instances": sl.NewBuiltin("mochi.ical.instances", api_ical_instances),
	"move":      sl.NewBuiltin("mochi.ical.move", api_ical_move),
	"parse":     sl.NewBuiltin("mochi.ical.parse", api_ical_parse),
	"plain":     sl.NewBuiltin("mochi.ical.plain", api_ical_plain),
	"remove":    sl.NewBuiltin("mochi.ical.remove", api_ical_remove),
	"resolve":   sl.NewBuiltin("mochi.ical.resolve", api_ical_resolve),
	"save":      sl.NewBuiltin("mochi.ical.save", api_ical_save),
	"summary":   sl.NewBuiltin("mochi.ical.summary", api_ical_summary),
	"timezone":  sl.NewBuiltin("mochi.ical.timezone", api_ical_timezone),
})

var api_vcard = sls.FromStringDict(sl.String("mochi.vcard"), sl.StringDict{
	"format": sl.NewBuiltin("mochi.vcard.format", api_vcard_format),
})

// ical_text_maximum caps the text an app hands over to parse: a subscribed
// calendar can be large, and the parser holds it all.
const ical_text_maximum = 16 << 20

// ical_instances_maximum caps the occurrences one expansion returns, so a
// daily rule over a decade asked about with no finish cannot fill memory.
const ical_instances_maximum = 10000

// A recurrence is walked from its first occurrence, so the cost of reaching a
// range is set by the rule, not the range: a secondly rule from 1970 is two
// billion steps from today, and one that never matches walks to the year 9999
// looking for its first. These budgets count steps, not results, across one
// call, each spent before the work it pays for: the iterator (rrule-go's
// Bounded) spends one for each period of a rule, each day it examines within
// one, each candidate time and each time tried on the way to the next, each
// time of day it builds for the rule or for an hourly or minutely period, and
// each extra and exception date it sorts; the caller spends one for each
// occurrence it reads, and for each series it reads, each extra and exception
// date it reads and each extra date it reads as a period. A query also spends
// one for each test it answers and for each override of a series it reads.
// A step is a fraction of a microsecond: a daily rule spends four an
// occurrence, a weekly one about ten and a yearly one a year's days. What a
// budget cuts off is left out of a listing; a query counts it as a match,
// since a client fetches what it is told matches and reads it itself, and
// takes one left out as gone.
const ical_budget_instances = 3000000
const ical_budget_query = 6000000

// ical_budget_object caps one object's share of a query budget, so a single
// runaway rule is left out without starving the ordinary events after it.
const ical_budget_object = 300000

// ical_counting is set while a test counts the work reading a calendar does,
// in ical_counts, so that what the budgets and the reads done once bound is
// checked by the work done rather than the time it took. While it is not, a
// unit of work costs a load.
var ical_counting atomic.Bool

// ical_counts is that work: the date values read, the parameters each was
// read with, the series a query read, and the occurrences whose governing
// override was looked for, with the overrides compared on the way.
var ical_counts struct {
	values     atomic.Int64
	parameters atomic.Int64
	series     atomic.Int64
	governed   atomic.Int64
	probes     atomic.Int64
}

// ical_tally adds count to a counter of ical_counts while counting.
func ical_tally(counter *atomic.Int64, count int) {
	if ical_counting.Load() {
		counter.Add(int64(count))
	}
}

// ical_time_format is the iCalendar UTC form of a timestamp, exposed to apps
// as mochi.time's "ical" format.
const ical_time_format = "20060102T150405Z"

// === Trees ===

func ical_params(params ical.Params) map[string]any {
	out := map[string]any{}
	for k, v := range params {
		values := make([]any, len(v))
		for i, s := range v {
			values[i] = s
		}
		out[k] = values
	}
	return out
}

// Free text a person reads and writes: the tree carries these as the text
// itself, and ical_component escapes them again, so an app never sees or
// writes iCalendar's backslashes. Lists (CATEGORIES, RESOURCES) and tokens
// keep their written form.
var ical_prose = map[string]bool{
	ical.PropSummary:     true,
	ical.PropDescription: true,
	ical.PropLocation:    true,
	ical.PropComment:     true,
	ical.PropContact:     true,
	ical.PropName:        true,
	"X-WR-CALNAME":       true,
	"X-WR-CALDESC":       true,
}

// ical_prosaic says a property is free text, and not written as another type.
func ical_prosaic(prop *ical.Prop) bool {
	if !ical_prose[strings.ToUpper(prop.Name)] {
		return false
	}
	kind := prop.ValueType()
	return kind == ical.ValueText || kind == ical.ValueDefault
}

// ical_unescape reads a text value. A comma or semicolon written without its
// backslash is kept, so a value another client wrote loosely still reads
// whole, and a backslash before anything else is kept as it is.
func ical_unescape(value string) string {
	if !strings.Contains(value, "\\") {
		return value
	}
	var out strings.Builder
	for i := 0; i < len(value); i++ {
		if value[i] == '\\' && i+1 < len(value) {
			switch next := value[i+1]; next {
			case '\\', ';', ',':
				out.WriteByte(next)
				i++
				continue
			case 'n', 'N':
				out.WriteByte('\n')
				i++
				continue
			}
		}
		out.WriteByte(value[i])
	}
	return out.String()
}

var ical_escaper = strings.NewReplacer("\\", "\\\\", ";", "\\;", ",", "\\,", "\r\n", "\\n", "\n", "\\n", "\r", "\\n")

// ical_escape writes text as a text value: backslash, semicolon and comma
// escaped, and each line break as \n.
func ical_escape(text string) string {
	return ical_escaper.Replace(text)
}

// ical_tree turns a component into the dict apps see.
func ical_tree(comp *ical.Component) map[string]any {
	names := make([]string, 0, len(comp.Props))
	for name := range comp.Props {
		names = append(names, name)
	}
	sort.Strings(names)
	properties := make([]any, 0, len(names))
	for _, name := range names {
		for _, prop := range comp.Props[name] {
			value := prop.Value
			if ical_prosaic(&prop) {
				value = ical_unescape(value)
			}
			properties = append(properties, map[string]any{"name": prop.Name, "params": ical_params(prop.Params), "value": value})
		}
	}
	children := make([]any, 0, len(comp.Children))
	for _, child := range comp.Children {
		children = append(children, ical_tree(child))
	}
	return map[string]any{"name": comp.Name, "properties": properties, "components": children}
}

// ical_component is the inverse of ical_tree.
func ical_component(v any) (*ical.Component, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, errors.New("component is not a dict")
	}
	name := strings.ToUpper(strings.TrimSpace(dav_string(m["name"])))
	if name == "" {
		return nil, errors.New("component has no name")
	}
	comp := ical.NewComponent(name)
	if properties, ok := m["properties"].([]any); ok {
		for _, item := range properties {
			pm, ok := item.(map[string]any)
			if !ok {
				continue
			}
			pname := strings.ToUpper(strings.TrimSpace(dav_string(pm["name"])))
			if pname == "" {
				continue
			}
			prop := ical.NewProp(pname)
			prop.Value = dav_string(pm["value"])
			if params, ok := pm["params"].(map[string]any); ok {
				for k, pv := range params {
					key := strings.ToUpper(k)
					switch x := pv.(type) {
					case []any:
						for _, e := range x {
							prop.Params[key] = append(prop.Params[key], dav_string(e))
						}
					case string:
						prop.Params[key] = append(prop.Params[key], x)
					}
				}
			}
			if ical_prosaic(prop) {
				prop.Value = ical_escape(prop.Value)
			}
			comp.Props.Add(prop)
		}
	}
	if children, ok := m["components"].([]any); ok {
		for _, item := range children {
			child, err := ical_component(item)
			if err != nil {
				return nil, err
			}
			comp.Children = append(comp.Children, child)
		}
	}
	return comp, nil
}

// ical_depth_maximum bounds how deeply components may nest. iCalendar needs
// three levels (VCALENDAR, VEVENT or VTIMEZONE, VALARM or STANDARD); the rest
// is room for extensions. The decoder and every walker of the tree recurse
// once a level, and a text of nothing but BEGIN lines is over a million deep.
const ical_depth_maximum = 8

// The decoded tree, and the one mochi.ical.parse makes of it, cost about a
// kilobyte for each content line whatever its length, so sixteen megabytes of
// three-byte lines would take four gigabytes. These bound the content lines
// and the components of a text above what a real calendar of the largest size
// holds: sixteen megabytes of exported events have about 600,000 lines and
// 60,000 components, and of the shortest birthday entries 920,000 lines and
// 130,000 components.
const ical_lines_maximum = 1000000
const ical_components_maximum = 250000

// ical_decode reads iCalendar text, refusing a text too large, too long or
// nested too deeply. The decoder panics on some malformed parameters (a line
// that ends inside them, a quoted value followed by text); that is a parse
// failure too.
func ical_decode(text string) (cal *ical.Calendar, err error) {
	if len(text) > ical_text_maximum {
		return nil, errors.New("calendar too large")
	}
	shape := ical_measure(text)
	if shape.depth > ical_depth_maximum {
		return nil, errors.New("calendar nested too deeply")
	}
	if shape.lines > ical_lines_maximum || shape.components > ical_components_maximum {
		return nil, errors.New("calendar too long")
	}
	defer func() {
		if failure := recover(); failure != nil {
			cal, err = nil, fmt.Errorf("calendar unreadable: %v", failure)
		}
	}()
	return ical.NewDecoder(strings.NewReader(text)).Decode()
}

// ical_shape is what one pass over iCalendar text finds, counted as the
// decoder reads it: lines unfolded, empty ones skipped, BEGIN and END matched
// whatever their case, until the first component closes.
type ical_shape struct {
	depth      int // how deeply its components nest
	lines      int // its content lines
	components int // its components
}

// ical_measure is the shape of iCalendar text. Counting stops once a count
// passes its maximum.
func ical_measure(text string) ical_shape {
	var shape ical_shape
	depth := 0
	// The first bytes of the logical line being read, enough for its name.
	head := make([]byte, 0, 16)
	finish := func() bool {
		shape.lines++
		switch {
		case ical_named(head, "BEGIN"):
			depth++
			shape.components++
			shape.depth = max(shape.depth, depth)
		case ical_named(head, "END") && depth > 0:
			depth--
			if depth == 0 {
				return true
			}
		}
		return shape.depth > ical_depth_maximum || shape.lines > ical_lines_maximum || shape.components > ical_components_maximum
	}
	add := func(s string) {
		if room := cap(head) - len(head); room > 0 {
			head = append(head, s[:min(room, len(s))]...)
		}
	}
	// A logical line is open once a physical line has begun one; the
	// decoder skips an empty one, and a fold continues it.
	open, empty := false, true
	for len(text) > 0 {
		physical, rest, _ := strings.Cut(text, "\n")
		text = rest
		physical = strings.TrimSuffix(physical, "\r")
		if open && physical != "" && (physical[0] == ' ' || physical[0] == '\t') {
			add(physical[1:])
			empty = empty && len(physical) == 1
			continue
		}
		if open && !empty && finish() {
			return shape
		}
		open, empty = true, physical == ""
		head = head[:0]
		add(physical)
	}
	if open && !empty {
		finish()
	}
	return shape
}

// ical_named says a content line beginning with head names the property, as
// the decoder reads a name: up to the first semicolon or colon, upper-cased,
// so "begın" (a dotless i) is BEGIN too.
func ical_named(head []byte, name string) bool {
	end := bytes.IndexAny(head, ";:")
	return end > 0 && strings.ToUpper(string(head[:end])) == name
}

func ical_encode(cal *ical.Calendar) (string, error) {
	var buf bytes.Buffer
	if err := ical.NewEncoder(&buf).Encode(cal); err != nil {
		return "", err
	}
	return buf.String(), nil
}

// === Events ===

// ical_span reads a component's start and how long it lasts. An all-day
// event spans whole days in the given zone; an event with neither DTEND nor
// DURATION lasts no time, or its day when it lasts whole days.
func ical_span(comp *ical.Component, loc *time.Location) (start time.Time, length ical_duration, allday bool, err error) {
	dtstart := comp.Props.Get(ical.PropDateTimeStart)
	if dtstart == nil {
		return start, length, false, errors.New("no DTSTART")
	}
	allday = dtstart.ValueType() == ical.ValueDate
	start, err = dtstart.DateTime(loc)
	if err != nil {
		return start, length, allday, err
	}
	if dtend := comp.Props.Get(ical.PropDateTimeEnd); dtend != nil {
		finish, err := dtend.DateTime(loc)
		if days, ok := ical_dated(comp); ok && err == nil {
			return start, days, allday, nil
		}
		return start, ical_exact(finish.Sub(start)), allday, err
	}
	if duration := comp.Props.Get(ical.PropDuration); duration != nil {
		length, err = ical_nominal(duration)
		return start, length, allday, err
	}
	if allday {
		return start, ical_duration{days: 1}, allday, nil
	}
	return start, length, allday, nil
}

// ical_dated is a whole day's length when both its DTSTART and its DTEND are
// dates: the days between the two by the calendar, not their span, which a
// change of clocks lengthens or shortens (Kwajalein's 30 September 1969 ran
// 47 hours, and counted by the clock was two).
func ical_dated(comp *ical.Component) (ical_duration, bool) {
	dtstart, dtend := comp.Props.Get(ical.PropDateTimeStart), comp.Props.Get(ical.PropDateTimeEnd)
	if dtstart == nil || dtend == nil || dtstart.ValueType() != ical.ValueDate || dtend.ValueType() != ical.ValueDate {
		return ical_duration{}, false
	}
	from, err := time.Parse("20060102", strings.TrimSpace(dtstart.Value))
	if err != nil {
		return ical_duration{}, false
	}
	to, err := time.Parse("20060102", strings.TrimSpace(dtend.Value))
	if err != nil {
		return ical_duration{}, false
	}
	return ical_duration{days: int(to.Sub(from).Hours() / 24)}, true
}

// ical_duration is how long an occurrence lasts, as RFC 5545 3.3.6 counts a
// DURATION: its days, a week being seven, are nominal, each running to the
// same time of day by the clock of the zone the occurrence starts in however
// long a daylight-saving change makes it, and the rest is exact. A DTEND's
// length is exact alone, the same for every occurrence (RFC 5545 3.8.5.3).
type ical_duration struct {
	days  int
	exact time.Duration
}

// ical_exact is a length of exact time alone.
func ical_exact(length time.Duration) ical_duration {
	return ical_duration{exact: length}
}

// after is when the duration ends counted from start, written at the clock
// reading reading (a time in UTC that reads it, start's own but where start's
// zone skips the one written): its days by the calendar from that reading, the
// reading they reach placed as a written one is (rrule.Wall), so one that
// zone skips falls after the gap, and the rest exact.
func (d ical_duration) after(start, reading time.Time) time.Time {
	if d.days == 0 {
		return start.Add(d.exact)
	}
	reading = ical_reads(start, reading)
	year, month, day := reading.Date()
	hour, minute, second := reading.Clock()
	return rrule.Wall(year, month, day+d.days, hour, minute, second, reading.Nanosecond(), start.Location()).Add(d.exact)
}

// length is the duration with each of its days taken as 24 hours: from any
// start it is within a daylight-saving change, under a day, of the truth. Days
// past what a time.Duration holds are held at the longest either way.
func (d ical_duration) length() time.Duration {
	const day = 24 * time.Hour
	days := time.Duration(math.MaxInt64)
	if d.days < 0 {
		days = math.MinInt64
	}
	if limit := int(math.MaxInt64 / day); d.days <= limit && d.days >= -limit {
		days = time.Duration(d.days) * day
	}
	return ical_sum(days, d.exact)
}

// ical_days_maximum bounds the days a duration counts, past every date a
// calendar holds, so a count of billions cannot overflow the arithmetic of
// dates.
const ical_days_maximum = 4000000

// ical_nominal reads a DURATION value as ical_duration counts it. It takes
// what the library's Duration takes: a sign, P, then counts of weeks and days,
// and after a T counts of hours, minutes and seconds; an exact part too long
// for a time.Duration is held at the longest.
func ical_nominal(prop *ical.Prop) (ical_duration, error) {
	var d ical_duration
	if kind := prop.ValueType(); kind != ical.ValueDefault && kind != ical.ValueDuration {
		return d, fmt.Errorf("ical: property %q: expected type %q, got %q", prop.Name, ical.ValueDuration, kind)
	}
	s := strings.ToUpper(prop.Value)
	negative := strings.HasPrefix(s, "-")
	if negative || strings.HasPrefix(s, "+") {
		s = s[1:]
	}
	if !strings.HasPrefix(s, "P") {
		return d, errors.New("ical: invalid duration: expected 'P'")
	}
	s = s[1:]
	days := uint64(0)
	clock := false
	for s != "" {
		if s[0] == 'T' {
			clock = true
			s = s[1:]
		}
		i := strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' })
		if i < 0 {
			i = len(s)
		}
		count, err := strconv.ParseUint(s[:i], 10, 64)
		if err != nil {
			return d, fmt.Errorf("ical: invalid duration: %v", err)
		}
		s = s[i:]
		if s == "" {
			return d, errors.New("ical: invalid duration: expected a unit")
		}
		unit := time.Duration(0)
		switch {
		case !clock && s[0] == 'D':
			days += min(count, ical_days_maximum)
		case !clock && s[0] == 'W':
			days += 7 * min(count, ical_days_maximum)
		case clock && s[0] == 'H':
			unit = time.Hour
		case clock && s[0] == 'M':
			unit = time.Minute
		case clock && s[0] == 'S':
			unit = time.Second
		default:
			return d, fmt.Errorf("ical: invalid duration: unexpected %q", s[0])
		}
		if unit != 0 {
			part := time.Duration(math.MaxInt64)
			if count <= uint64(math.MaxInt64/unit) {
				part = time.Duration(count) * unit
			}
			d.exact = ical_sum(d.exact, part)
		}
		days = min(days, ical_days_maximum)
		s = s[1:]
	}
	d.days = int(days)
	if negative {
		d.days, d.exact = -d.days, -d.exact
	}
	return d, nil
}

// ical_recurrence builds the recurrence set of a component from its RRULE,
// RDATE and EXDATE properties, or nil when it does not recur. Unlike the
// library's own, a component with dates but no rule still recurs, its start
// the first of its occurrences, as a rule's is. A rule's series starts at
// start whatever the rule says: the library reads a DTSTART part inside
// RRULE, which RFC 5545's grammar has no place for, as the series' start, in
// UTC, so its occurrences fell before the start the summary gives.
func ical_recurrence(comp *ical.Component, start time.Time, loc *time.Location) (*rrule.Set, error) {
	option, err := comp.Props.RecurrenceRule()
	if err != nil {
		return nil, err
	}
	if option == nil && len(comp.Props[ical.PropRecurrenceDates]) == 0 {
		return nil, nil
	}
	set := &rrule.Set{}
	set.DTStart(start)
	if option != nil {
		// A rule made with its start is not made again when the set takes
		// it, as one without is. A start written at a reading its zone
		// skips builds the rule from that reading, its times of day and
		// days, not from the time it resolved to.
		option.Dtstart = start
		if dtstart := comp.Props.Get(ical.PropDateTimeStart); dtstart != nil {
			if reading, skipped := ical_skipped(dtstart.Value, start); skipped {
				option.Reading = reading
			}
		}
		// An UNTIL without Z is a clock reading in the series' zone, as
		// its start is (RFC 5545 3.3.10), and a date names every reading
		// of its day. The library reads both in UTC, so an all-day series
		// ending on a date lost its last day for a zone west of UTC. Each
		// bounds the readings the rule builds at (rrule's Through), not
		// the time a reading resolves to: placed after a gap, the end of a
		// day Nuuk skips 23:00 to midnight on is 00:59:59 the next day, so
		// a daily 00:30 series was listed a day past its UNTIL.
		if until := ical_rule_part(comp.Props.Get(ical.PropRecurrenceRule).Value, "UNTIL"); until != "" && !strings.HasSuffix(strings.ToUpper(until), "Z") {
			if reading, err := time.Parse("20060102T150405", until); err == nil {
				option.Until, option.Through = time.Time{}, reading
			} else if date, err := time.Parse("20060102", until); err == nil {
				option.Until, option.Through = time.Time{}, date.Add(24*time.Hour-time.Second)
			}
		}
		rule, err := rrule.NewRRule(*option)
		if err != nil {
			return nil, err
		}
		set.RRule(rule)
	} else {
		set.RDate(start)
	}
	for _, prop := range comp.Props[ical.PropExceptionDates] {
		for _, value := range ical_dates(&prop, loc) {
			set.ExDate(value)
		}
	}
	for _, prop := range comp.Props[ical.PropRecurrenceDates] {
		for _, value := range ical_dates(&prop, loc) {
			set.RDate(value)
		}
	}
	return set, nil
}

// ical_rule_part is the value of the part called name in an RRULE's text,
// or "" when it has none.
func ical_rule_part(rule, name string) string {
	for _, part := range strings.Split(rule, ";") {
		if key, value, ok := strings.Cut(part, "="); ok && strings.EqualFold(strings.TrimSpace(key), name) {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// ical_wall is the clock reading of t, as a time in UTC that reads it.
func ical_wall(t time.Time) time.Time {
	year, month, day := t.Date()
	hour, minute, second := t.Clock()
	return time.Date(year, month, day, hour, minute, second, t.Nanosecond(), time.UTC)
}

// ical_reading_of is the clock reading a DURATION's days, or a whole-day end,
// are counted from for an occurrence at s, read by clock where it is wanted,
// else the one s itself reads.
func ical_reading_of(s time.Time, wanted bool, clock func() time.Time) time.Time {
	if wanted {
		return clock()
	}
	return ical_wall(s)
}

// ical_reads is reading where it is the one start is written at, the clock
// reading start's zone places at start (rrule.Wall), else start's own: an
// occurrence named by two values at one instant, an RDATE in UTC at a series'
// skipped occurrence say, carries the reading of another zone.
func ical_reads(start, reading time.Time) time.Time {
	year, month, day := reading.Date()
	hour, minute, second := reading.Clock()
	if rrule.Wall(year, month, day, hour, minute, second, reading.Nanosecond(), start.Location()).Equal(start) {
		return reading
	}
	return ical_wall(start)
}

// ical_clock is the clock reading t is written at: reading where its zone
// skips it (skipped), else t's own.
func ical_clock(reading time.Time, skipped bool, t time.Time) time.Time {
	if skipped {
		return reading
	}
	return ical_wall(t)
}

// ical_skipped is the clock reading value, a date-time as written, names,
// as a time in UTC that reads it, when t, the time it was read as, reads
// otherwise: a reading t's zone skips, its clocks going forward over it. A
// value in UTC form, a date, or one that reads as written answers false. A
// period is read by its start.
func ical_skipped(value string, t time.Time) (time.Time, bool) {
	value, _, _ = strings.Cut(strings.TrimSpace(value), "/")
	reading, err := time.ParseInLocation("20060102T150405", value, time.UTC)
	if err != nil {
		// A date is read at its midnight, which a zone that skips
		// midnight places after the gap, later in the day.
		reading, err = time.ParseInLocation("20060102", value, time.UTC)
	}
	if err != nil || ical_wall(t).Equal(reading) {
		return time.Time{}, false
	}
	return reading, true
}

// ical_reading_format is how an occurrence's written reading is given to
// apps, as the date-time of its iCalendar text reads.
const ical_reading_format = "20060102T150405"

// ical_written marks an occurrence listed at a reading its zone skips with
// what it is written at: a timed one's reading, and a whole-day one's date,
// whose midnight its zone skips, so that its start, placed after the gap,
// reads later that day.
func ical_written(instance map[string]any, reading time.Time, skipped bool) {
	if !skipped {
		return
	}
	if instance["allday"] == true {
		instance["date"] = reading.Format(time.DateOnly)
		return
	}
	instance["reading"] = reading.Format(ical_reading_format)
}

// ical_readings finds the clock reading each occurrence of a series is
// written at where its zone skips it: the reading the series' rule built it
// at, else the one its start or an extra date is written at, those read once
// and only when first needed, charged to steps a step a date.
type ical_readings struct {
	master *ical.Component
	rule   *rrule.RRule
	zone   *time.Location
	steps  *int
	// done closes when the walk's caller has gone, which a walk of the rule
	// then sees within a few steps (rrule's BoundedUntil).
	done  <-chan struct{}
	dates map[int64]time.Time // nil until read
	// The times the start or an extra date names as written, and, of the
	// times a value written at a skipped reading names, whether the rule
	// builds one there that reads as written: one occurrence, which the
	// value that reads as written names.
	plain   map[int64]bool
	checked map[int64]bool
}

// reading is the reading occurrence is written at, when its zone skips it.
// Where values name it twice, at a skipped reading and at one that reads as
// written, it is one occurrence, written at the one that reads as written,
// as the rule hands on its own.
func (r *ical_readings) reading(occurrence time.Time) (time.Time, bool) {
	if r == nil {
		return time.Time{}, false
	}
	r.read()
	if r.plain[occurrence.Unix()] {
		return time.Time{}, false
	}
	if r.rule != nil {
		if reading, ok := r.rule.Reading(occurrence); ok {
			return reading, true
		}
	}
	reading, ok := r.dates[occurrence.Unix()]
	if ok && r.written(occurrence) {
		return time.Time{}, false
	}
	return reading, ok
}

// written reports whether the series' rule builds an occurrence at t that
// reads as written, walking it from its start within the steps; asked only of
// a time a value written at a skipped reading names, once each.
func (r *ical_readings) written(t time.Time) bool {
	if r.rule == nil {
		return false
	}
	if answer, ok := r.checked[t.Unix()]; ok {
		return answer
	}
	answer := false
	next := r.rule.BoundedUntil(r.steps, r.done)
	for {
		occurrence, ok := next()
		if !ok || occurrence.After(t) {
			break
		}
		if occurrence.Equal(t) {
			_, skipped := r.rule.Reading(t)
			answer = !skipped
			break
		}
	}
	if r.checked == nil {
		r.checked = map[int64]bool{}
	}
	r.checked[t.Unix()] = answer
	return answer
}

// read reads the readings the start and the extra dates are written at, once.
func (r *ical_readings) read() {
	if r.dates == nil {
		r.dates = map[int64]time.Time{}
		r.plain = map[int64]bool{}
		if dtstart := r.master.Props.Get(ical.PropDateTimeStart); dtstart != nil {
			if t, err := dtstart.DateTime(r.zone); err == nil {
				if reading, ok := ical_skipped(dtstart.Value, t); ok {
					r.dates[t.Unix()] = reading
				} else {
					r.plain[t.Unix()] = true
				}
			}
		}
		count := ical_count(r.master, ical.PropRecurrenceDates)
		if r.steps == nil || *r.steps >= count {
			if r.steps != nil {
				*r.steps -= count
			}
			for _, prop := range r.master.Props[ical.PropRecurrenceDates] {
				reader := ical_read(&prop)
				for _, value := range strings.Split(prop.Value, ",") {
					if t, _, err := reader.read(value, r.zone); err == nil {
						if reading, ok := ical_skipped(value, t); ok {
							r.dates[t.Unix()] = reading
						} else {
							r.plain[t.Unix()] = true
						}
					}
				}
			}
		}
	}
}

// clock is the reading occurrence is written at: the one its zone skips, or
// the one it reads at.
func (r *ical_readings) clock(occurrence time.Time) time.Time {
	if reading, ok := r.reading(occurrence); ok {
		return reading
	}
	return ical_wall(occurrence)
}

// ical_count is how many values the properties of comp called names carry,
// each property a comma list.
func ical_count(comp *ical.Component, names ...string) int {
	count := 0
	for _, name := range names {
		for _, prop := range comp.Props[name] {
			count += strings.Count(prop.Value, ",") + 1
		}
	}
	return count
}

// ical_dates reads a date property that may carry several comma-separated
// values, as RDATE and EXDATE do. A period is read as its start.
func ical_dates(prop *ical.Prop, loc *time.Location) []time.Time {
	reader := ical_read(prop)
	var out []time.Time
	for _, value := range strings.Split(prop.Value, ",") {
		if t, _, err := reader.read(value, loc); err == nil {
			out = append(out, t)
		}
	}
	return out
}

// ical_reader reads the values of one date property by the only parts of it
// a value is read by, its name and its VALUE and TZID parameters, made once
// for the property: a property may carry a hundred thousand parameters beside
// thousands of values, and a copy of them all for each value was minutes of
// map entries.
type ical_reader struct {
	single ical.Prop // a value, of the type the property gives it
	period ical.Prop // each end of a period, read as the date-time it is
}

// ical_read makes the reader of prop's values.
func ical_read(prop *ical.Prop) *ical_reader {
	r := &ical_reader{single: ical.Prop{Name: prop.Name, Params: ical.Params{}}, period: ical.Prop{Name: prop.Name, Params: ical.Params{}}}
	if kind := prop.Params.Get(ical.ParamValue); kind != "" {
		r.single.Params.Set(ical.ParamValue, kind)
	}
	if zone := prop.Params.Get(ical.ParamTimezoneID); zone != "" {
		r.single.Params.Set(ical.ParamTimezoneID, zone)
		r.period.Params.Set(ical.ParamTimezoneID, zone)
	}
	r.period.Params.Set(ical.ParamValue, string(ical.ValueDateTime))
	return r
}

// read reads one value of the property: a date, a date-time, or a period
// (RDATE;VALUE=PERIOD, FREEBUSY), a start with its end or its duration, whose
// days are counted by the clock of the start's zone. length is how long a
// period lasts, 0 for a value that is not one or whose end cannot be read.
// Each value read is counted, with the parameters it is read with; see
// ical_counts.
func (r *ical_reader) read(value string, loc *time.Location) (start time.Time, length time.Duration, err error) {
	value = strings.TrimSpace(value)
	head, tail, period := strings.Cut(value, "/")
	ical_tally(&ical_counts.values, 1)
	if !period {
		single := r.single
		single.Value = value
		ical_tally(&ical_counts.parameters, len(single.Params))
		start, err = single.DateTime(loc)
		return start, 0, err
	}
	single := r.period
	single.Value = head
	ical_tally(&ical_counts.parameters, len(single.Params))
	if start, err = single.DateTime(loc); err != nil {
		return start, 0, err
	}
	if strings.HasPrefix(strings.TrimLeft(tail, "+-"), "P") {
		duration := ical.NewProp(ical.PropDuration)
		duration.Value = tail
		var d ical_duration
		if d, err = ical_nominal(duration); err == nil {
			reading, skipped := ical_skipped(head, start)
			if !skipped {
				reading = ical_wall(start)
			}
			length = d.after(start, reading).Sub(start)
		}
	} else {
		single.Value = tail
		var finish time.Time
		finish, err = single.DateTime(loc)
		length = finish.Sub(start)
	}
	if err != nil || length < 0 {
		return start, 0, nil
	}
	return start, length, nil
}

// ical_periods is how long each of a component's periods lasts, by the Unix
// time of its start, for the RDATE values written as periods; any other
// occurrence lasts as long as the component.
func ical_periods(comp *ical.Component, loc *time.Location) map[int64]time.Duration {
	var out map[int64]time.Duration
	for _, prop := range comp.Props[ical.PropRecurrenceDates] {
		reader := ical_read(&prop)
		for _, value := range strings.Split(prop.Value, ",") {
			if !strings.Contains(value, "/") {
				continue
			}
			if start, length, err := reader.read(value, loc); err == nil && length > 0 {
				if out == nil {
					out = map[int64]time.Duration{}
				}
				out[start.Unix()] = length
			}
		}
	}
	return out
}

func ical_overlaps(start, finish, from, until time.Time) bool {
	if !until.IsZero() && !start.Before(until) {
		return false
	}
	if !from.IsZero() {
		if finish.After(start) {
			return finish.After(from)
		}
		return !start.Before(from)
	}
	return true
}

func ical_text(comp *ical.Component, name string) string {
	prop := comp.Props.Get(name)
	if prop == nil {
		return ""
	}
	return ical_unescape(prop.Value)
}

// ical_shared is what every occurrence of a component has in common as apps
// see it, read once for them all: a long description unescaped for each of
// ten thousand occurrences was a copy each. An override also names the
// occurrence it replaces, its RECURRENCE-ID read in loc as a start is, since
// it is listed at its own start: a moved occurrence is otherwise found only by
// where it now falls. It names itself too (override, the same RECURRENCE-ID),
// which each later occurrence a RANGE=THISANDFUTURE override governs carries
// beside the series occurrence it stands for, so a client opens and rewrites
// that occurrence from the override in force rather than from the master.
type ical_shared struct {
	fields map[string]any
	zone   map[string]any // each end's zone (ical_zone), for a timed occurrence
	alarms []ical_alarm   // its alarms, when asked for
	ending *time.Location // the zone its occurrences end in, nil for the one they start in
}

// ical_share reads what a component's occurrences share, its alarms and the
// zone they end in too when asked for.
func ical_share(comp *ical.Component, loc *time.Location, alarms bool) *ical_shared {
	fields := map[string]any{
		"uid":         ical_text(comp, ical.PropUID),
		"component":   comp.Name,
		"summary":     ical_text(comp, ical.PropSummary),
		"location":    ical_text(comp, ical.PropLocation),
		"description": ical_text(comp, ical.PropDescription),
		"status":      ical_text(comp, ical.PropStatus),
	}
	if rid := comp.Props.Get(ical.PropRecurrenceID); rid != nil {
		fields["exception"] = true
		if replaced, err := rid.DateTime(loc); err == nil {
			fields["occurrence"] = replaced.Unix()
			fields["override"] = replaced.Unix()
		}
	}
	if ical_alarmed(comp) {
		fields["alarm"] = true
	}
	if colour := ical_colour(comp); colour != "" {
		fields["colour"] = colour
	}
	shared := &ical_shared{fields: fields, zone: map[string]any{
		"start":  ical_zone(comp, ical.PropDateTimeStart),
		"finish": ical_zone(comp, ical.PropDateTimeEnd),
	}}
	if alarms {
		shared.alarms = ical_alarms(comp, loc, nil)
		shared.ending = ical_ending(comp, loc)
	}
	return shared
}

// ical_instance is one occurrence as apps see it. period says it is one of
// the component's periods, which ends in the zone it starts in.
func ical_instance(shared *ical_shared, extent ical_extent, allday bool, recurring bool, period bool) map[string]any {
	out := make(map[string]any, len(shared.fields)+6)
	maps.Copy(out, shared.fields)
	start := extent.start
	out["start"] = start.Unix()
	out["finish"] = extent.finish.Unix()
	out["allday"] = allday
	out["recurring"] = recurring
	if allday {
		out["date"] = start.Format(time.DateOnly)
	} else {
		out["zone"] = shared.zone
	}
	if shared.alarms != nil {
		out["alarms"] = ical_triggers(shared, extent, period)
	}
	return out
}

// ical_colour is the occurrence's own colour as "#rrggbb", or "" for none.
// RFC 7986 names a CSS colour; a hex value, which some clients write, is
// accepted too.
func ical_colour(comp *ical.Component) string {
	value := strings.ToLower(strings.TrimSpace(ical_text(comp, ical.PropColor)))
	if value == "" {
		return ""
	}
	if hex, ok := strings.CutPrefix(value, "#"); ok {
		if len(hex) == 3 {
			hex = string([]byte{hex[0], hex[0], hex[1], hex[1], hex[2], hex[2]})
		}
		if len(hex) != 6 || strings.Trim(hex, "0123456789abcdef") != "" {
			return ""
		}
		return "#" + hex
	}
	named, ok := colornames.Map[value]
	if !ok {
		return ""
	}
	return fmt.Sprintf("#%02x%02x%02x", named.R, named.G, named.B)
}

// ical_alarms_maximum caps the alarms one component lists, its first: a
// person sets a reminder a few times at most, and each occurrence carries the
// list, so twenty thousand alarms on a minutely event filled memory.
const ical_alarms_maximum = 20

// ical_alarm is one of a component's alarms: a trigger relative to each
// occurrence's start or end, or one at a fixed time.
type ical_alarm struct {
	related string        // "start" or "end", "" for a fixed time
	offset  ical_duration // the trigger, its days nominal
	seconds int64         // the trigger with each day taken as 86,400 seconds
	at      int64         // the fixed time, Unix seconds
}

// ical_alarms is a component's alarms, once each, and at most
// ical_alarms_maximum of them. Each child read for them is put in read when it
// is not nil: those holding an alarm up to the last one kept, a repeat of an
// earlier one among them.
func ical_alarms(comp *ical.Component, loc *time.Location, read map[*ical.Component]bool) []ical_alarm {
	out := []ical_alarm{}
	seen := map[ical_alarm]bool{}
	// Every alarm counts toward the cap, a repeat of an earlier one too:
	// counting only the distinct ones read all of twenty thousand copies.
	taken := 0
	for _, child := range comp.Children {
		if taken >= ical_alarms_maximum {
			break
		}
		if child.Name != ical.CompAlarm {
			continue
		}
		taken++
		trigger := child.Props.Get(ical.PropTrigger)
		if trigger == nil {
			continue
		}
		var alarm ical_alarm
		if offset, seconds, ok := ical_relative(trigger); ok {
			alarm = ical_alarm{related: "start", offset: offset, seconds: seconds}
			if strings.EqualFold(trigger.Params.Get(ical.ParamRelated), "END") {
				alarm.related = "end"
			}
		} else if at, err := trigger.DateTime(loc); err == nil {
			// A fixed time, whether its VALUE parameter says so or not.
			alarm = ical_alarm{at: at.Unix()}
		} else {
			continue
		}
		if read != nil {
			read[child] = true
		}
		if !seen[alarm] {
			seen[alarm] = true
			out = append(out, alarm)
		}
	}
	return out
}

// ical_relative reads a TRIGGER set off from each occurrence: as RFC 5545
// 3.3.6 counts it, its days and weeks nominal, and in seconds with each day
// taken as 86,400, as apps were first given it. ok is false for a fixed time.
func ical_relative(trigger *ical.Prop) (offset ical_duration, seconds int64, ok bool) {
	if strings.EqualFold(trigger.Params.Get(ical.ParamValue), "DATE-TIME") {
		return offset, 0, false
	}
	exact, err := trigger.Duration()
	if err != nil {
		return offset, 0, false
	}
	if offset, err = ical_nominal(trigger); err != nil {
		offset = ical_exact(exact)
	}
	return offset, int64(exact / time.Second), true
}

// ical_trigger is when an alarm set off by offset from base, written at
// reading, goes off, and the clock reading that is: the offset's days by the
// clock of zone, the zone of the time it is relative to, counted from the
// reading it is written at, so one day before 09:00 is 09:00 the day before
// however long that day, and the rest exact.
func ical_trigger(base, reading time.Time, offset ical_duration, zone *time.Location) (time.Time, time.Time) {
	base = base.In(zone)
	reading = ical_reads(base, reading)
	fires := offset.after(base, reading)
	if offset.exact == 0 {
		return fires, reading.AddDate(0, 0, offset.days)
	}
	return fires, ical_wall(fires)
}

// ical_ending is the zone each occurrence of comp ends in, by whose clock a
// trigger relative to its end counts its days: its DTEND's, or a to-do's
// DUE's, else nil, for one that ends in the zone it starts in.
func ical_ending(comp *ical.Component, loc *time.Location) *time.Location {
	for _, name := range []string{ical.PropDateTimeEnd, ical.PropDue} {
		if end, present, err := ical_moment(comp, name, loc); present {
			if err != nil {
				return nil
			}
			return end.Location()
		}
	}
	return nil
}

// ical_triggers is a component's alarms as an occurrence from start to finish
// lists them: {related, offset, due} for each relative one, due when it goes
// off for the occurrence, and {at} for each at a fixed time. A trigger related
// to the end counts its days by the clock of the end's zone, unless the
// occurrence is a period, which ends in the zone it starts in.
func ical_triggers(shared *ical_shared, extent ical_extent, period bool) []any {
	out := make([]any, 0, len(shared.alarms))
	for _, alarm := range shared.alarms {
		if alarm.related == "" {
			// Apps compare a fixed alarm with {"at": at} whole.
			out = append(out, map[string]any{"at": alarm.at})
			continue
		}
		base, reading, zone := extent.start, extent.begun, extent.start.Location()
		if alarm.related == "end" {
			base, reading, zone = extent.finish, extent.ended, extent.finish.Location()
			if shared.ending != nil && !period {
				zone = shared.ending
			}
		}
		due, _ := ical_trigger(base, reading, alarm.offset, zone)
		out = append(out, map[string]any{"related": alarm.related, "offset": alarm.seconds, "due": due.Unix()})
	}
	return out
}

// ical_alarmed says the event carries a reminder of its own: a changed
// occurrence answers for itself, not for its series.
func ical_alarmed(comp *ical.Component) bool {
	for _, child := range comp.Children {
		if child.Name == ical.CompAlarm {
			return true
		}
	}
	return false
}

// ical_zone is the zone a date-time property is written in: the TZID it
// names, "UTC" for a value in UTC form, "" for a floating value. A series
// stored in UTC recurs on UTC's clock, so a client moving it must know that
// its start is not floating. An event with no DTEND, one with a DURATION or
// none, ends in the zone it starts in.
func ical_zone(comp *ical.Component, name string) string {
	prop := comp.Props.Get(name)
	if prop == nil && name == ical.PropDateTimeEnd {
		prop = comp.Props.Get(ical.PropDateTimeStart)
	}
	if prop == nil {
		return ""
	}
	if zone := prop.Params.Get(ical.ParamTimezoneID); zone != "" {
		return zone
	}
	if strings.HasSuffix(prop.Value, "Z") {
		return "UTC"
	}
	return ""
}

// ical_day is the number of a time's date by its own clock, counted in days
// from 1 January 1970.
func ical_day(t time.Time) int64 {
	year, month, day := t.Date()
	return time.Date(year, month, day, 0, 0, 0, 0, time.UTC).Unix() / 86400
}

// ical_daytime is a time's time of day by its own clock, in seconds.
func ical_daytime(t time.Time) int {
	hour, minute, second := t.Clock()
	return hour*3600 + minute*60 + second
}

// ical_days is a whole-day event's length in days: its length to the nearest
// day, since one spanning a daylight-saving change is an hour off a multiple,
// and any length at all its day.
func ical_days(length time.Duration) int {
	const day = 24 * time.Hour
	if length <= 0 {
		return 0
	}
	days := length / day
	if length%day >= day/2 || days == 0 {
		days++
	}
	return int(days)
}

// ical_end is when an occurrence starting at start, written at the clock
// reading reading (see after), and lasting length ends: a whole-day one at the
// midnight its days reach by the calendar from its start's day, placed as a
// written one is (rrule.Wall), so one on a day a daylight-saving change
// shortens or lengthens still ends at midnight, and one starting at 01:00 on a
// day its zone skips midnight on ends at the next midnight, not at 01:00 the
// day after; any other one its length later, its days by the clock. A length
// below zero, an end written before the start, is none.
func ical_end(start, reading time.Time, length ical_duration, allday bool) time.Time {
	return ical_finish(start, reading, length, allday).finish
}

// ical_extent is when an occurrence starts and finishes, and the clock reading
// each is written at.
type ical_extent struct {
	start, finish time.Time
	begun, ended  time.Time
}

// ical_finish is the extent of an occurrence starting at start, written at the
// clock reading reading, and lasting length: ical_end's, with the readings. A
// whole-day one ends at the reading its days reach by the calendar from the
// one it starts at (00:00, or the time of day its zone places it at, as one
// an override moves in its series' zone is at), not at that zone's midnight.
func ical_finish(start, reading time.Time, length ical_duration, allday bool) ical_extent {
	reading = ical_reads(start, reading)
	end := length.after(start, reading)
	if allday {
		year, month, day := reading.Date()
		hour, minute, second := reading.Clock()
		// Days written as days are counted as days, not from the span
		// they run, which a change of clocks makes longer or shorter.
		if length.exact == 0 {
			day += max(length.days, 0)
		} else {
			day += ical_days(end.Sub(start))
		}
		finish := rrule.Wall(year, month, day, hour, minute, second, reading.Nanosecond(), start.Location())
		ended := time.Date(year, month, day, hour, minute, second, reading.Nanosecond(), time.UTC)
		if finish.Before(start) {
			return ical_extent{start, start, reading, reading}
		}
		return ical_extent{start, finish, reading, ended}
	}
	if end.Before(start) {
		return ical_extent{start, start, reading, reading}
	}
	if length.exact == 0 {
		return ical_extent{start, end, reading, reading.AddDate(0, 0, length.days)}
	}
	return ical_extent{start, end, reading, ical_wall(end)}
}

// ical_sum is a + b, held at the longest duration either way rather than
// wrapping round.
func ical_sum(a, b time.Duration) time.Duration {
	sum := a + b
	switch {
	case a > 0 && b > 0 && sum < 0:
		return math.MaxInt64
	case a < 0 && b < 0 && sum >= 0:
		return math.MinInt64
	}
	return sum
}

// ical_margin widens the window a series is walked through for its overrides
// and whole days: a move or a day by the clock differs from the same interval
// by at most the change of offset it crosses, under a day.
const ical_margin = 24 * time.Hour

// ical_future is an override written RECURRENCE-ID;RANGE=THISANDFUTURE: it
// takes the place of the occurrence it names, at, and of each later one of its
// series until another override takes over, each moved as it moved its own and
// lasting as long as it does, a DURATION's days counted from each one's own
// start. The move is by the clock of the series' zone, days and a change in
// the time of day, so a weekly 10:00 moved a day later stays at 10:00 across
// a daylight-saving change; shift is the same move as an interval, near enough
// to bound a walk by.
type ical_future struct {
	component *ical.Component
	at        time.Time
	days      int
	clock     int // seconds
	shift     time.Duration
	duration  ical_duration
	allday    bool
	// The zone the override's own start is in, by whose calendar a
	// whole-day one's occurrences are dated.
	zone *time.Location
}

// move is where the override puts an occurrence of its series, written at
// reading (ical_readings.clock), and the reading it puts it at, as a time in
// UTC that reads it. The move is from the reading, not from the time it
// resolved to: an occurrence written at a reading its zone skips reads an
// hour off it.
func (f *ical_future) move(occurrence, reading time.Time) (time.Time, time.Time) {
	year, month, day := reading.Date()
	hour, minute, second := reading.Clock()
	moved := time.Date(year, month, day+f.days, hour, minute, second+f.clock, reading.Nanosecond(), time.UTC)
	year, month, day = moved.Date()
	hour, minute, second = moved.Clock()
	return rrule.Wall(year, month, day, hour, minute, second, moved.Nanosecond(), occurrence.Location()), moved
}

// ical_overrides sorts a series' overrides, their times read in loc: single
// holds the start of every occurrence one of them names, and futures those
// whose range runs on, in the order of what they name, each move read by the
// clock of zone, where the series' occurrences fall. An override whose times
// cannot be read replaces nothing.
func ical_overrides(overrides []*ical.Component, loc, zone *time.Location) (single map[int64]bool, futures []ical_future) {
	single = map[int64]bool{}
	for _, o := range overrides {
		rid := o.Props.Get(ical.PropRecurrenceID)
		at, err := rid.DateTime(loc)
		if err != nil {
			continue
		}
		single[at.Unix()] = true
		if !strings.EqualFold(rid.Params.Get(ical.ParamRange), "THISANDFUTURE") {
			continue
		}
		start, length, allday, err := ical_span(o, loc)
		if err != nil {
			continue
		}
		// The move is read between the readings the two are written at,
		// where each is written in the series' zone: one its zone skips
		// reads an hour off.
		named, moved := ical_wall(at.In(zone)), ical_wall(start.In(zone))
		if at.Location().String() == zone.String() {
			if reading, skipped := ical_skipped(rid.Value, at); skipped {
				named = reading
			}
		}
		if dtstart := o.Props.Get(ical.PropDateTimeStart); dtstart != nil && start.Location().String() == zone.String() {
			if reading, skipped := ical_skipped(dtstart.Value, start); skipped {
				moved = reading
			}
		}
		futures = append(futures, ical_future{
			component: o,
			at:        at,
			days:      int(ical_day(moved) - ical_day(named)),
			clock:     ical_daytime(moved) - ical_daytime(named),
			shift:     start.Sub(at),
			duration:  length,
			allday:    allday,
			zone:      start.Location(),
		})
	}
	sort.SliceStable(futures, func(i, j int) bool { return futures[i].at.Before(futures[j].at) })
	return single, futures
}

// ical_governing is the override in force at an occurrence of a series that
// no override names: the future one naming the latest time before it, or nil.
// The futures are in order, so it is found by a search: a scan of them all for
// each occurrence a walk reads was ten thousand overrides times millions.
func ical_governing(futures []ical_future, occurrence time.Time) *ical_future {
	ical_tally(&ical_counts.governed, 1)
	i := sort.Search(len(futures), func(i int) bool {
		ical_tally(&ical_counts.probes, 1)
		return futures[i].at.After(occurrence)
	})
	if i == 0 {
		return nil
	}
	return &futures[i-1]
}

// ical_group is a series: an event, task or journal entry with the overrides
// (RECURRENCE-ID) that change it.
type ical_group struct {
	master    *ical.Component
	overrides []*ical.Component
}

// ical_groups groups the components called name among children into series
// by UID, as both the listing and the query read them. A component with no
// UID is a group of its own, and a second one without RECURRENCE-ID for a UID
// whose group already has one starts another, so neither replaces the one
// before it; an override joins the latest group of its UID.
func ical_groups(children []*ical.Component, name string) []*ical_group {
	var groups []*ical_group
	latest := map[string]*ical_group{}
	for _, child := range children {
		if child.Name != name {
			continue
		}
		uid := ical_text(child, ical.PropUID)
		override := child.Props.Get(ical.PropRecurrenceID) != nil
		g := latest[uid]
		if uid == "" || g == nil || (!override && g.master != nil) {
			g = &ical_group{}
			groups = append(groups, g)
			if uid != "" {
				latest[uid] = g
			}
		}
		if override {
			g.overrides = append(g.overrides, child)
		} else {
			g.master = child
		}
	}
	return groups
}

// ical_instances expands the events of a calendar into the occurrences that
// overlap [from, until). A recurring event's overrides (RECURRENCE-ID) replace
// the occurrences they name; one whose range is THISANDFUTURE replaces each
// later occurrence too, moved as it moved its own, until another override
// takes over. Floating times are read in loc. A series the recurrence library
// fails on is left out, and the rest still listed. Once ctx is done the
// listing stops where it is, its answer unfinished, for a caller that has
// gone.
func ical_instances(ctx context.Context, cal *ical.Calendar, from, until time.Time, loc *time.Location, alarms bool) []any {
	steps := ical_budget_instances
	return ical_listing(ctx, cal, from, until, loc, alarms, &steps)
}

// ical_cancelled reports whether done, a context's Done channel or nil for
// one never cancelled, is closed. The walks that spend a budget's steps ask
// it as they spend them, so a listing or query whose caller has gone stops
// rather than running to the end of its budget.
func ical_cancelled(done <-chan struct{}) bool {
	select {
	case <-done:
		return true
	default:
		return false
	}
}

// ical_listing is ical_instances spending the steps given rather than a
// budget of its own, leaving what it does not spend; all of them once ctx is
// done.
func ical_listing(ctx context.Context, cal *ical.Calendar, from, until time.Time, loc *time.Location, alarms bool, steps *int) []any {
	done := ctx.Done()
	cal = ical_resolve(cal)
	groups := ical_groups(cal.Children, ical.CompEvent)

	out := []any{}
	shared := map[*ical.Component]*ical_shared{}
	// An occurrence, with its own component's alarms when asked for: an
	// override's for the occurrence it changes, the event's for the rest.
	emit := func(comp *ical.Component, extent ical_extent, allday, recurring, period bool) map[string]any {
		s, ok := shared[comp]
		if !ok {
			s = ical_share(comp, loc, alarms)
			shared[comp] = s
		}
		instance := ical_instance(s, extent, allday, recurring, period)
		out = append(out, instance)
		return instance
	}
	expand := func(g *ical_group) {
		zone := loc
		var start time.Time
		var length ical_duration
		var allday bool
		var unreadable error
		if g.master != nil {
			start, length, allday, unreadable = ical_span(g.master, loc)
			if unreadable == nil {
				zone = start.Location()
			}
		}
		overridden, futures := ical_overrides(g.overrides, loc, zone)
		for _, o := range g.overrides {
			// The overrides are held to the cap the walk below is: an object
			// of 150,000 of them listed them all.
			if len(out) >= ical_instances_maximum {
				return
			}
			s, l, a, err := ical_span(o, loc)
			if err != nil {
				continue
			}
			reading, skipped := ical_skipped(o.Props.Get(ical.PropDateTimeStart).Value, s)
			extent := ical_finish(s, ical_clock(reading, skipped, s), l, a)
			if ical_overlaps(s, extent.finish, from, until) {
				ical_written(emit(o, extent, a, true, false), reading, skipped)
			}
		}
		if g.master == nil || unreadable != nil {
			return
		}
		// A series that recurs is read only with steps left for it: one for
		// the series, one for each exception and extra date it reads, and
		// one for each extra date it reads again as a period. One the steps
		// do not reach is left out, as is each recurring one after it; an
		// event that does not recur is still listed.
		if g.master.Props.Get(ical.PropRecurrenceRule) != nil || g.master.Props.Get(ical.PropRecurrenceDates) != nil {
			cost := 1 + ical_count(g.master, ical.PropExceptionDates) + 2*ical_count(g.master, ical.PropRecurrenceDates)
			if *steps < cost {
				*steps = 0
				return
			}
			*steps -= cost
		}
		set, err := ical_recurrence(g.master, start, loc)
		if err != nil || set == nil {
			reading, skipped := ical_skipped(g.master.Props.Get(ical.PropDateTimeStart).Value, start)
			extent := ical_finish(start, ical_clock(reading, skipped, start), length, allday)
			if !overridden[start.Unix()] && ical_overlaps(start, extent.finish, from, until) {
				ical_written(emit(g.master, extent, allday, false, false), reading, skipped)
			}
			return
		}
		readings := &ical_readings{master: g.master, rule: set.GetRRule(), zone: loc, steps: steps, done: done}
		periods := ical_periods(g.master, loc)
		// An occurrence that started before the range can still reach into
		// it, so the window opens one duration early, the longest period's
		// when the event has longer ones, and by how far a future override
		// moves an occurrence on and stretches it; and it closes as much later
		// as one moves an occurrence back. Each end is a margin wider for
		// moves and days by the clock.
		reach := max(length.length(), 0)
		for _, period := range periods {
			reach = max(reach, period)
		}
		late := time.Duration(0)
		for _, f := range futures {
			reach = max(reach, ical_sum(f.shift, max(f.duration.length(), 0)))
			if f.shift == math.MinInt64 {
				late = math.MaxInt64
			} else {
				late = max(late, -f.shift)
			}
		}
		after := from.Add(-ical_sum(reach, ical_margin))
		if from.IsZero() {
			after = start.AddDate(-1, 0, 0)
		}
		before := until
		if until.IsZero() {
			before = time.Now().AddDate(1, 0, 0)
		}
		before = before.Add(ical_sum(late, ical_margin))
		next := set.BoundedUntil(steps, done)
		for *steps > 0 && len(out) < ical_instances_maximum {
			if ical_cancelled(done) {
				*steps = 0
				break
			}
			*steps--
			occurrence, ok := next()
			if !ok || occurrence.After(before) {
				break
			}
			if occurrence.Before(after) || overridden[occurrence.Unix()] {
				continue
			}
			if f := ical_governing(futures, occurrence); f != nil {
				moved, reading := f.move(occurrence, readings.clock(occurrence))
				if extent := ical_finish(moved, reading, f.duration, f.allday); ical_overlaps(moved, extent.finish, from, until) {
					instance := emit(f.component, extent, f.allday, true, false)
					if f.allday {
						// Dated by the override's own calendar, not the
						// series' zone it was moved in.
						instance["date"] = moved.In(f.zone).Format(time.DateOnly)
					}
					instance["occurrence"] = occurrence.Unix()
					ical_written(instance, reading, !ical_wall(moved).Equal(reading))
				}
				continue
			}
			lasting := length
			period, dated := periods[occurrence.Unix()]
			if dated {
				lasting = ical_exact(period)
			}
			reading, skipped := readings.reading(occurrence)
			extent := ical_finish(occurrence, ical_clock(reading, skipped, occurrence), lasting, allday)
			if ical_overlaps(occurrence, extent.finish, from, until) {
				ical_written(emit(g.master, extent, allday, true, dated), reading, skipped)
			}
		}
	}
	for _, g := range groups {
		if ical_cancelled(done) {
			*steps = 0
			break
		}
		func() {
			listed := len(out)
			defer func() {
				if failure := recover(); failure != nil {
					debug("Calendar series left out of a listing: %v", failure)
					out = out[:listed]
				}
			}()
			expand(g)
		}()
		if len(out) >= ical_instances_maximum {
			break
		}
	}
	sort.SliceStable(out, func(i, j int) bool {
		return out[i].(map[string]any)["start"].(int64) < out[j].(map[string]any)["start"].(int64)
	})
	return out
}

// ical_bounds is a CalDAV time range, either end zero where it is open. Its
// tests are the comparisons RFC 4791 9.9 writes with the range's start and
// end, each true at an open end.
type ical_bounds struct {
	from  time.Time
	until time.Time
}

// early is start <= t.
func (b ical_bounds) early(t time.Time) bool { return b.from.IsZero() || !b.from.After(t) }

// before is start < t.
func (b ical_bounds) before(t time.Time) bool { return b.from.IsZero() || b.from.Before(t) }

// after is end > t.
func (b ical_bounds) after(t time.Time) bool { return b.until.IsZero() || b.until.After(t) }

// reach is end >= t.
func (b ical_bounds) reach(t time.Time) bool { return b.until.IsZero() || !b.until.Before(t) }

// ical_query answers the CalDAV time-range tests (RFC 4791 9.9) for the
// components of one calendar object, spending one allowance of steps on the
// tests it answers, the series it reads and the recurrences it walks; each
// series is read once for the object, however many components and alarms are
// tested against it. Floating times and dates are read in loc, the zone of the
// calendar's owner, as the listing reads them. A test the steps run out on is
// a match: the client fetches the object and reads it itself, where leaving it
// out tells the client it is gone. A time that cannot be read is no match, and
// a fault in the recurrence library is a match for the test it is met in
// alone, as running out of steps is, so one object never fails a whole query.
type ical_query struct {
	parents map[*ical.Component]*ical.Component
	steps   *int
	// done closes when the query's caller has gone, and the steps left are
	// then all taken.
	done <-chan struct{}
	zone *time.Location
	// Each component's series, a parent's components of one name grouped at
	// the first test of one of them, each component's periods, and the
	// alarms of each the listing reads.
	series  map[*ical.Component]*ical_series
	grouped map[ical_siblings]bool
	periods map[*ical.Component]map[int64]time.Duration
	alarms  map[*ical.Component]map[*ical.Component]bool
}

// ical_siblings names the components of one name beside each other.
type ical_siblings struct {
	parent *ical.Component
	name   string
}

// ical_series is a series as a query reads it, once for the object: its
// overrides as ical_overrides sorts them, own indexing the futures by override,
// and its master's start and recurrence.
type ical_series struct {
	group   *ical_group
	read    bool // whether the rest has been read
	ok      bool // whether the steps sufficed to read it
	single  map[int64]bool
	futures []ical_future
	own     map[*ical.Component]*ical_future
	started bool // whether the master's start could be read
	start   time.Time
	set     *rrule.Set // nil for a master that does not recur, or whose rule cannot be read
	// The readings its occurrences are written at where their zone skips
	// them, which a future override moves them from; nil without set.
	readings *ical_readings
}

// ical_query_for prepares the tests of a calendar object, floating times and
// dates read in loc, for a caller that goes when ctx is done.
func ical_query_for(ctx context.Context, cal *ical.Calendar, steps *int, loc *time.Location) *ical_query {
	q := &ical_query{
		parents: map[*ical.Component]*ical.Component{},
		steps:   steps,
		done:    ctx.Done(),
		zone:    loc,
		series:  map[*ical.Component]*ical_series{},
		grouped: map[ical_siblings]bool{},
		periods: map[*ical.Component]map[int64]time.Duration{},
		alarms:  map[*ical.Component]map[*ical.Component]bool{},
	}
	var walk func(comp *ical.Component)
	walk = func(comp *ical.Component) {
		for _, child := range comp.Children {
			q.parents[child] = comp
			walk(child)
		}
	}
	if cal != nil && cal.Component != nil {
		walk(cal.Component)
	}
	return q
}

// spend takes count steps from the allowance, reporting whether there were
// so many left; when there were not, none are, nor once the caller has gone.
func (q *ical_query) spend(count int) bool {
	if *q.steps < count || ical_cancelled(q.done) {
		*q.steps = 0
		return false
	}
	*q.steps -= count
	return true
}

// matches is the test for comp, or for its property prop when prop is not
// nil: one of the property's values lies in the range from from to until; or
// one of the component's occurrences overlaps it, by the rule 9.9 gives the
// component. An occurrence an override replaces is not one of them. The test
// is a step and each value of the property one, so a query of thousands of
// filters spends the allowance as fast as it costs.
func (q *ical_query) matches(comp *ical.Component, prop *ical.Prop, from, until time.Time) (matched bool) {
	defer func() {
		if failure := recover(); failure != nil {
			debug("Calendar query test of a %s counted as a match: %v", comp.Name, failure)
			matched = true
		}
	}()
	if !q.spend(1) {
		return true
	}
	b := ical_bounds{from: from, until: until}
	if prop != nil {
		if !q.spend(strings.Count(prop.Value, ",") + 1) {
			return true
		}
		for _, t := range ical_dates(prop, q.zone) {
			if b.early(t) && b.after(t) {
				return true
			}
		}
		return false
	}
	switch comp.Name {
	case ical.CompEvent:
		return q.event(comp, b)
	case ical.CompToDo:
		return q.todo(comp, b)
	case ical.CompJournal:
		return q.journal(comp, b)
	case ical.CompFreeBusy:
		return q.freebusy(comp, b)
	case ical.CompAlarm:
		return q.alarm(comp, b)
	}
	return false
}

// ical_moment reads a date or date-time property of a component, a floating
// one in loc: present says it has one, err that it could not be read.
func ical_moment(comp *ical.Component, name string, loc *time.Location) (t time.Time, present bool, err error) {
	prop := comp.Props.Get(name)
	if prop == nil {
		return t, false, nil
	}
	t, err = prop.DateTime(loc)
	return t, true, err
}

// lengths is how long each of comp's periods lasts, read once for the object
// for a step for each of its extra dates; ok is false when the steps did not
// suffice.
func (q *ical_query) lengths(comp *ical.Component) (periods map[int64]time.Duration, ok bool) {
	periods, ok = q.periods[comp]
	if !ok {
		if !q.spend(ical_count(comp, ical.PropRecurrenceDates)) {
			return nil, false
		}
		periods = ical_periods(comp, q.zone)
		q.periods[comp] = periods
	}
	return periods, true
}

// event: the range starts before an occurrence's end and ends after its
// start; one with no length must start in the range, and a whole day's with
// none written lasts the day. A DURATION's days are counted from each
// occurrence's own start.
func (q *ical_query) event(comp *ical.Component, b ical_bounds) bool {
	start, present, err := ical_moment(comp, ical.PropDateTimeStart, q.zone)
	if !present || err != nil {
		return false
	}
	date := comp.Props.Get(ical.PropDateTimeStart).ValueType() == ical.ValueDate
	end, ended, err := ical_moment(comp, ical.PropDateTimeEnd, q.zone)
	if err != nil {
		return false
	}
	var length ical_duration
	duration := comp.Props.Get(ical.PropDuration)
	if days, ok := ical_dated(comp); ok && ended {
		length = days
	} else if ended {
		length = ical_exact(end.Sub(start))
	} else if duration != nil {
		if length, err = ical_nominal(duration); err != nil {
			return false
		}
	}
	periods, ok := q.lengths(comp)
	if !ok {
		return true
	}
	return q.each(comp, start, b.until, func(s time.Time, clock func() time.Time) bool {
		if period, ok := periods[s.Unix()]; ok {
			return b.before(s.Add(period)) && b.after(s)
		}
		// A DTEND at the start is no length, as a zero DURATION is: read by
		// 9.9's start < DTEND it would fall outside both ranges either side
		// of its moment, and the calendar's own listing counts it in the
		// range it starts.
		switch finish := ical_end(s, ical_reading_of(s, date || length.days != 0, clock), length, date); {
		case finish.After(s) && (ended || duration != nil):
			return b.before(finish) && b.after(s)
		case !ended && duration == nil && date:
			// A day its zone skips has no length, and is tested as an
			// instant is, as the listing tests it.
			if finish := ical_end(s, clock(), ical_duration{days: 1}, true); finish.After(s) {
				return b.before(finish) && b.after(s)
			}
		}
		return b.early(s) && b.after(s)
	})
}

// todo: by its start with its duration or its due time, its start alone, its
// due time alone, or when it was completed or created; a to-do with none of
// these overlaps every range. Each row reads only the properties it uses: one
// another row would read cannot make the to-do unreadable. A duration's days
// are counted from each occurrence's own start.
func (q *ical_query) todo(comp *ical.Component, b ical_bounds) bool {
	start, started, err := ical_moment(comp, ical.PropDateTimeStart, q.zone)
	if err != nil {
		return false
	}
	duration := comp.Props.Get(ical.PropDuration)
	dated := comp.Props.Get(ical.PropDue) != nil
	if !started {
		if dated {
			due, _, err := ical_moment(comp, ical.PropDue, q.zone)
			return err == nil && b.before(due) && b.reach(due)
		}
		completed, done, err := ical_moment(comp, ical.PropCompleted, q.zone)
		if err != nil {
			return false
		}
		created, made, err := ical_moment(comp, ical.PropCreated, q.zone)
		if err != nil {
			return false
		}
		switch {
		case done && made:
			return (b.early(created) || b.early(completed)) && (b.reach(created) || b.reach(completed))
		case done:
			return b.early(completed) && b.reach(completed)
		case made:
			return b.after(created)
		}
		return true
	}
	switch {
	case duration != nil:
		length, err := ical_nominal(duration)
		if err != nil {
			return false
		}
		return q.each(comp, start, b.until, func(s time.Time, clock func() time.Time) bool {
			finish := length.after(s, ical_reading_of(s, length.days != 0, clock))
			return b.early(finish) && (b.after(s) || b.reach(finish))
		})
	case dated:
		due, _, err := ical_moment(comp, ical.PropDue, q.zone)
		if err != nil {
			return false
		}
		return q.each(comp, start, b.until, func(s time.Time, _ func() time.Time) bool {
			finish := s.Add(due.Sub(start))
			return (b.before(finish) || b.early(s)) && (b.after(s) || b.reach(finish))
		})
	}
	return q.each(comp, start, b.until, func(s time.Time, _ func() time.Time) bool {
		return b.early(s) && b.after(s)
	})
}

// journal: an entry's start lies in the range, or a whole day's entry's day
// overlaps it; an entry with no start never does.
func (q *ical_query) journal(comp *ical.Component, b ical_bounds) bool {
	start, present, err := ical_moment(comp, ical.PropDateTimeStart, q.zone)
	if !present || err != nil {
		return false
	}
	date := comp.Props.Get(ical.PropDateTimeStart).ValueType() == ical.ValueDate
	return q.each(comp, start, b.until, func(s time.Time, clock func() time.Time) bool {
		if date {
			if finish := ical_end(s, clock(), ical_duration{days: 1}, true); finish.After(s) {
				return b.before(finish) && b.after(s)
			}
		}
		return b.early(s) && b.after(s)
	})
}

// freebusy: the span its start and end give overlaps the range, or with
// neither one of its FREEBUSY periods does.
func (q *ical_query) freebusy(comp *ical.Component, b ical_bounds) bool {
	start, started, err := ical_moment(comp, ical.PropDateTimeStart, q.zone)
	if err != nil {
		return false
	}
	end, ended, err := ical_moment(comp, ical.PropDateTimeEnd, q.zone)
	if err != nil {
		return false
	}
	if started && ended {
		return b.early(end) && b.after(start)
	}
	for _, prop := range comp.Props[ical.PropFreeBusy] {
		if !q.spend(strings.Count(prop.Value, ",") + 1) {
			return true
		}
		reader := ical_read(&prop)
		for _, value := range strings.Split(prop.Value, ",") {
			if s, length, err := reader.read(value, q.zone); err == nil && b.before(s.Add(length)) && b.after(s) {
				return true
			}
		}
	}
	return false
}

// ical_repeats_maximum holds the times an alarm goes off again: a reminder
// sounding every minute for a year does it half a million times, and a count
// of billions only walks its repeats past every date.
const ical_repeats_maximum = 1000000

// alarm: one of its triggers lies in the range. A trigger is a fixed time, or
// a distance from the start, or the end, of each occurrence of the event or
// to-do holding the alarm, its days by the clock of that time's zone, as the
// listing counts them; with REPEAT and DURATION it goes off again that many
// times, that far apart, the duration's days by the clock of the trigger's
// zone. Only the alarms the listing reads are tested, the first twenty of the
// component, as the listing lists no other.
func (q *ical_query) alarm(comp *ical.Component, b ical_bounds) bool {
	trigger := comp.Props.Get(ical.PropTrigger)
	parent := q.parents[comp]
	if trigger == nil || parent == nil || (parent.Name != ical.CompEvent && parent.Name != ical.CompToDo) || !q.listed(parent, comp) {
		return false
	}
	repeats, interval := int64(0), ical_duration{}
	if repeat := comp.Props.Get(ical.PropRepeat); repeat != nil {
		count, err := strconv.ParseInt(strings.TrimSpace(repeat.Value), 10, 64)
		if duration := comp.Props.Get(ical.PropDuration); err == nil && count > 0 && duration != nil {
			if apart, err := ical_nominal(duration); err == nil && apart.length() > 0 {
				repeats, interval = min(count, ical_repeats_maximum), apart
			}
		}
	}
	// The repeats are counted in whole seconds, where a count of them times
	// their interval cannot overflow as a time.Duration's nanoseconds do
	// past 292 years.
	seconds, nanoseconds := int64(interval.exact/time.Second), int64(interval.exact%time.Second)
	step := max(int64(interval.days)*86400+seconds, 1)
	// fires says one of the triggers that begin at first lies in the range:
	// the first of them at or after the range's start does, before its end.
	// Counted in days of 24 hours, the repeats are a daylight-saving change
	// from where they fall, so the count is put right by a step or two, each
	// spent from the allowance; one the allowance does not settle is a match.
	fires := func(first, reading time.Time) bool {
		at := func(n int64) time.Time {
			t := ical_duration{days: int(n) * interval.days}.after(first, reading)
			return time.Unix(t.Unix()+n*seconds, int64(t.Nanosecond())+n*nanoseconds).In(t.Location())
		}
		next := int64(0)
		if !b.from.IsZero() && first.Before(b.from) {
			if repeats == 0 {
				return false
			}
			next = min((b.from.Unix()-first.Unix())/step, repeats)
			for next > 0 && !at(next-1).Before(b.from) {
				if !q.spend(1) {
					return true
				}
				next--
			}
			for at(next).Before(b.from) {
				if next == repeats {
					return false
				}
				if !q.spend(1) {
					return true
				}
				next++
			}
		}
		return b.after(at(next))
	}
	if offset, _, ok := ical_relative(trigger); ok {
		return q.relative(parent, offset, strings.EqualFold(trigger.Params.Get(ical.ParamRelated), "END"), b, fires)
	}
	// A fixed time, whether its VALUE parameter says so or not.
	at, err := trigger.DateTime(q.zone)
	if err != nil {
		return false
	}
	reading, skipped := ical_skipped(trigger.Value, at)
	return fires(at, ical_clock(reading, skipped, at))
}

// listed says alarm is one of the alarms of parent the listing reads, its
// first twenty, a repeat of one of them among them: a query testing each of
// twelve thousand alarms walked the series for each.
func (q *ical_query) listed(parent, alarm *ical.Component) bool {
	read, ok := q.alarms[parent]
	if !ok {
		read = map[*ical.Component]bool{}
		ical_alarms(parent, q.zone, read)
		q.alarms[parent] = read
	}
	return read[alarm]
}

// relative tests an alarm set off by offset from each occurrence of parent:
// from its start, or, related to the end, from its end, which for a to-do is
// when it is due, the offset's days by the clock of that end's zone. An end
// before the start is read as the start, as the listing reads it.
func (q *ical_query) relative(parent *ical.Component, offset ical_duration, end bool, b ical_bounds, fires func(time.Time, time.Time) bool) bool {
	start, started, err := ical_moment(parent, ical.PropDateTimeStart, q.zone)
	if err != nil {
		return false
	}
	due, dated, err := ical_moment(parent, ical.PropDue, q.zone)
	if err != nil {
		return false
	}
	if !started {
		if !end || !dated {
			return false
		}
		reading, skipped := ical_skipped(parent.Props.Get(ical.PropDue).Value, due)
		return fires(ical_trigger(due, ical_clock(reading, skipped, due), offset, due.Location()))
	}
	var length ical_duration
	periods := map[int64]time.Duration{}
	// A whole-day event's end is a midnight by the calendar.
	date := false
	var ending *time.Location
	if end {
		ending = ical_ending(parent, q.zone)
		if dated {
			length = ical_exact(due.Sub(start))
		} else {
			_, lasting, allday, err := ical_span(parent, q.zone)
			if err != nil {
				return false
			}
			length, date = lasting, allday
			var ok bool
			if periods, ok = q.lengths(parent); !ok {
				return true
			}
		}
	}
	// Every trigger of an occurrence is at or after its first, so once an
	// occurrence starts past the range's end less the shortest distance to a
	// first trigger, none of the later ones can reach the range; a margin
	// later for an end by the calendar, or a duration's or the trigger's days
	// by the clock. A distance too far back to subtract leaves the walk to
	// its steps.
	shortest := max(length.length(), 0)
	for _, period := range periods {
		shortest = min(shortest, period)
	}
	limit := b.until
	if !limit.IsZero() {
		if distance := ical_sum(shortest, offset.length()); distance == math.MinInt64 {
			limit = time.Time{}
		} else {
			limit = limit.Add(-distance)
			if date || length.days != 0 || offset.days != 0 {
				limit = limit.Add(ical_margin)
			}
		}
	}
	return q.each(parent, start, limit, func(s time.Time, clock func() time.Time) bool {
		if period, ok := periods[s.Unix()]; ok {
			finish := s.Add(period)
			return fires(ical_trigger(finish, ical_wall(finish), offset, s.Location()))
		}
		extent := ical_finish(s, clock(), length, date)
		if date {
			return fires(ical_trigger(extent.finish, extent.ended, offset, s.Location()))
		}
		zone := s.Location()
		if ending != nil {
			zone = ending
		}
		return fires(ical_trigger(extent.finish, extent.ended, offset, zone))
	})
}

// each calls visit with the start of each of comp's occurrences, its start
// first, in order, and a function giving the clock reading that occurrence is
// written at, as the listing reads it, until one answers true, or until they
// pass limit when it is not zero. A series passes over each occurrence an override replaces, as
// ical_instances does. An override's occurrence is its own; one whose range
// is THISANDFUTURE has, besides, each later occurrence of its series until
// another override takes over, moved as it moved its own.
func (q *ical_query) each(comp *ical.Component, start, limit time.Time, visit func(time.Time, func() time.Time) bool) bool {
	s := q.family(comp)
	if !q.read(s) {
		return true
	}
	// The clock reading comp's own start is written at.
	own := func() time.Time {
		if dtstart := comp.Props.Get(ical.PropDateTimeStart); dtstart != nil {
			if reading, skipped := ical_skipped(dtstart.Value, start); skipped {
				return reading
			}
		}
		return ical_wall(start)
	}
	if comp.Props.Get(ical.PropRecurrenceID) != nil {
		if visit(start, own) {
			return true
		}
		future := s.own[comp]
		if future == nil || !s.started {
			return false
		}
		return q.walk(s, func(occurrence time.Time) (bool, bool) {
			moved, reading := future.move(occurrence, s.readings.clock(occurrence))
			if ical_governing(s.futures, occurrence) != future || (!limit.IsZero() && moved.After(limit)) {
				return false, !occurrence.After(future.at)
			}
			return !s.single[occurrence.Unix()] && visit(moved, func() time.Time { return reading }), true
		})
	}
	if !s.started {
		return visit(start, own)
	}
	return q.walk(s, func(occurrence time.Time) (bool, bool) {
		// From the first time a future override names, every occurrence is
		// one of its, or of a later one's.
		if (!limit.IsZero() && occurrence.After(limit)) || ical_governing(s.futures, occurrence) != nil {
			return false, false
		}
		if s.single[occurrence.Unix()] {
			return false, true
		}
		return visit(occurrence, func() time.Time {
			// As the listing reads it: through the series' readings, or,
			// for an event that does not recur, whose readings are none,
			// its start's own.
			if s.readings == nil {
				return own()
			}
			return s.readings.clock(occurrence)
		}), true
	})
}

// walk calls step with each occurrence of a series from its start, in order,
// while the steps last: step answers whether the walk has found what it looks
// for, and whether to go on. A series that does not recur, or whose rule the
// library cannot read, occurs at its start alone, as the listing reads it. A
// walk the steps run out on answers true: whether it would have found an
// occurrence is not known.
func (q *ical_query) walk(s *ical_series, step func(time.Time) (bool, bool)) bool {
	if s.set == nil {
		found, _ := step(s.start)
		return found
	}
	if *q.steps <= 0 {
		return true
	}
	next := s.set.BoundedUntil(q.steps, q.done)
	for *q.steps > 0 {
		if ical_cancelled(q.done) {
			*q.steps = 0
			break
		}
		*q.steps--
		occurrence, ok := next()
		if !ok {
			// The iterator ends as the rule does, or once it has no steps.
			return *q.steps <= 0
		}
		found, more := step(occurrence)
		if found || !more {
			return found
		}
	}
	return true
}

// family finds comp's series in its object, grouping the components of its
// name beside it by ical_groups, as the listing does, the first time one of
// them is tested.
func (q *ical_query) family(comp *ical.Component) *ical_series {
	if s, ok := q.series[comp]; ok {
		return s
	}
	if parent := q.parents[comp]; parent != nil {
		key := ical_siblings{parent: parent, name: comp.Name}
		if !q.grouped[key] {
			q.grouped[key] = true
			for _, g := range ical_groups(parent.Children, comp.Name) {
				s := &ical_series{group: g}
				if g.master != nil {
					q.series[g.master] = s
				}
				for _, o := range g.overrides {
					q.series[o] = s
				}
			}
		}
	}
	s, ok := q.series[comp]
	if !ok {
		// The calendar itself, which has no parent, is a series alone.
		s = &ical_series{group: &ical_group{master: comp}}
		q.series[comp] = s
	}
	return s
}

// read reads a series once for the object, a step for it, for each of its
// overrides and for each exception and extra date of its master, and answers
// whether the steps sufficed: a series is not read once they have run out.
// The futures' moves are by the clock of the master's start, where its
// occurrences fall.
func (q *ical_query) read(s *ical_series) bool {
	if s.read {
		return s.ok
	}
	s.read = true
	master := s.group.master
	cost := 1 + len(s.group.overrides)
	if master != nil {
		cost += ical_count(master, ical.PropExceptionDates, ical.PropRecurrenceDates)
	}
	if !q.spend(cost) {
		return false
	}
	ical_tally(&ical_counts.series, 1)
	zone := q.zone
	if master != nil && master.Props.Get(ical.PropRecurrenceID) == nil {
		if start, present, err := ical_moment(master, ical.PropDateTimeStart, q.zone); present && err == nil {
			s.started, s.start, zone = true, start, start.Location()
			// A rule the library cannot read leaves set nil.
			if set, err := ical_recurrence(master, start, q.zone); err == nil && set != nil {
				s.set = set
				s.readings = &ical_readings{master: master, rule: set.GetRRule(), zone: q.zone, steps: q.steps, done: q.done}
			}
		}
	}
	s.single, s.futures = ical_overrides(s.group.overrides, q.zone, zone)
	s.own = map[*ical.Component]*ical_future{}
	for i := range s.futures {
		s.own[s.futures[i].component] = &s.futures[i]
	}
	s.ok = true
	return true
}

// ical_summary reads what an app keeps beside the text of a calendar object:
// the columns it lists and prefilters by. uid, component, summary, allday and
// recurring are those of the series of its first event, task or journal
// entry: the first of that kind without RECURRENCE-ID, or the first override
// when there is none, so an override listed before its series does not stand
// for it. start and finish span every occurrence the object holds, of each of
// its series and kinds, read as ical_span reads them in UTC, so a range an app
// prefilters by them leaves out no object with an occurrence in it: start is
// the earliest start, and finish the latest end, never before start, or 0,
// meaning open-ended, when any series in it recurs or an override's range
// runs on, since its last occurrence is a matter of expansion. A to-do or
// journal entry with no start has no occurrence: as the entry summarised it
// neither recurs nor lasts whole days, and an object holding nothing with a
// start has start and finish 0, open-ended. nil when the entry summarised is
// an event with no start, or its start cannot be read.
func ical_summary(cal *ical.Calendar) Map {
	cal = ical_resolve(cal)
	out := Map{"uid": "", "component": "", "summary": "", "start": int64(0), "finish": int64(0), "allday": false, "recurring": false}
	entry := func(c *ical.Component) bool {
		return c.Name == ical.CompEvent || c.Name == ical.CompToDo || c.Name == "VJOURNAL"
	}
	var chosen *ical.Component
	for _, child := range cal.Children {
		if !entry(child) {
			continue
		}
		if chosen == nil {
			chosen = child
		}
		if child.Name == chosen.Name && child.Props.Get(ical.PropRecurrenceID) == nil {
			chosen = child
			break
		}
	}
	if chosen == nil {
		return out
	}
	out["uid"] = ical_text(chosen, ical.PropUID)
	out["component"] = chosen.Name
	out["summary"] = ical_text(chosen, ical.PropSummary)
	// A to-do or journal entry may carry no start (RFC 5545 3.6.2, 3.6.3): a
	// task for some day, a note of no date. It has no occurrence to span, and
	// no recurrence without a start to follow.
	dated := chosen.Name == ical.CompEvent || chosen.Props.Get(ical.PropDateTimeStart) != nil
	var first, last time.Time
	allday, timed := false, false
	if dated {
		start, length, a, err := ical_span(chosen, time.UTC)
		if err != nil {
			// An event with no start, or an entry whose start cannot be
			// read, would never expand into a listing; refusing it here
			// keeps such an object out of storage.
			return nil
		}
		reading, skipped := time.Time{}, false
		if dtstart := chosen.Props.Get(ical.PropDateTimeStart); dtstart != nil {
			reading, skipped = ical_skipped(dtstart.Value, start)
		}
		first, last, allday, timed = start, ical_end(start, ical_clock(reading, skipped, start), length, a), a, true
	}
	open := false
	for _, child := range cal.Children {
		if !entry(child) {
			continue
		}
		// A component whose times cannot be read, or that has none, lists
		// nothing.
		s, l, a, err := ical_span(child, time.UTC)
		if err != nil {
			continue
		}
		if !timed || s.Before(first) {
			first = s
		}
		reading, skipped := time.Time{}, false
		if dtstart := child.Props.Get(ical.PropDateTimeStart); dtstart != nil {
			reading, skipped = ical_skipped(dtstart.Value, s)
		}
		if end := ical_end(s, ical_clock(reading, skipped, s), l, a); !timed || end.After(last) {
			last = end
		}
		timed = true
		if rid := child.Props.Get(ical.PropRecurrenceID); rid != nil {
			if strings.EqualFold(rid.Params.Get(ical.ParamRange), "THISANDFUTURE") {
				// It moves each later occurrence of its series by the clock
				// of the series' zone, which a daylight-saving change can put
				// before its own start, by less than a margin.
				open = true
				if early := s.Add(-ical_margin); early.Before(first) {
					first = early
				}
			}
			continue
		}
		if child.Props.Get(ical.PropRecurrenceRule) != nil || child.Props.Get(ical.PropRecurrenceDates) != nil {
			// A rule's occurrences follow its start; an extra date can come
			// before it.
			open = true
			for _, prop := range child.Props[ical.PropRecurrenceDates] {
				for _, t := range ical_dates(&prop, time.UTC) {
					if t.Before(first) {
						first = t
					}
				}
			}
		}
	}
	// An object of no times at all starts at 0 and is open-ended: a to-do
	// with none overlaps every range (RFC 4791 9.9).
	if timed {
		out["start"] = first.Unix()
		out["finish"] = last.Unix()
	}
	if open {
		out["finish"] = int64(0)
	}
	out["allday"] = allday
	out["recurring"] = dated && (chosen.Props.Get(ical.PropRecurrenceRule) != nil || chosen.Props.Get(ical.PropRecurrenceDates) != nil)
	return out
}

// === Starlark ===

// mochi.ical.parse(text) -> dict | None: Parse iCalendar text into a component
// tree, the VCALENDAR at the top. None when the text does not parse; every
// mochi.ical function reads text over 16 MiB, with components nested more
// than eight deep, or with more than 1,000,000 content lines or 250,000
// components, as text that does not parse.
func api_ical_parse(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "text", &text); err != nil {
		return nil, err
	}
	cal, err := ical_decode(text)
	if err != nil {
		return sl.None, nil
	}
	return sl_encode(ical_tree(cal.Component)), nil
}

// mochi.ical.format(component) -> string | None: Write a component tree as
// iCalendar text. The tree must be a VCALENDAR carrying VERSION and PRODID,
// and every VEVENT exactly one UID and DTSTAMP, as the format requires. None
// when the tree cannot be written: a component with no name, or one the
// format refuses (two UIDs or SUMMARYs, both DTEND and DURATION, a parameter
// value holding a double quote, and so on).
func api_ical_format(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var component sl.Value
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "component", &component); err != nil {
		return nil, err
	}
	comp, err := ical_component(sl_decode(component))
	if err != nil {
		return sl.None, nil
	}
	text, err := ical_encode(&ical.Calendar{Component: comp})
	if err != nil {
		return sl.None, nil
	}
	return sl.String(text), nil
}

// mochi.ical.instances(text, start?, finish?, timezone?, alarms?) -> list:
// Expand the events in iCalendar text into the occurrences overlapping
// [start, finish), Unix seconds, sorted by start. Each is {uid, component,
// summary, location, description, status, start, finish, allday, date?,
// zone?, reading?, recurring, exception?, occurrence?, override?, alarms?}; zone is
// {start, finish}, the TZID each end of a timed occurrence was written in,
// "UTC" for a value in UTC form, "" for a floating value. reading is the clock
// reading, YYYYMMDDTHHMMSS, a timed occurrence's start is written at when its
// zone skips that reading, so that start reads otherwise there: it is placed
// after the gap, as RFC 5545 3.3.5 says (New York's 02:30 on 10 March 2024 is
// listed at 07:30Z, 03:30 EDT, with reading 20240310T023000);
// it is absent for every other occurrence. A whole-day occurrence's date is
// the one it is written at, where its zone skips that midnight too. A series
// is expanded from the readings it is written at, and an override for this
// and future occurrences moves each later one from its reading. An override,
// exception, is listed at its own start, and occurrence is the start of the
// occurrence it replaces, read as a start is: for a whole-day one, the
// midnight of its date. override names the override that governs an
// occurrence, by its RECURRENCE-ID read as occurrence is: an override's own,
// and for each later occurrence an override for this and future occurrences
// takes, that override's, where occurrence is the series occurrence it stands
// for. With alarms=True, alarms is
// the occurrence's own: its override's when it has one, else the event's, the
// first twenty an event carries, each {related, offset, due} for a trigger
// relative to the start or end, or {at} for a fixed time. offset is the
// trigger in seconds, each day taken as 86,400; due is when it goes off for
// the occurrence, Unix seconds, its days and weeks counted by the clock of the
// zone of the time it is relative to and the rest exact, so -P1D before 09:00
// falls at 09:00 the day before across a daylight-saving change. Floating
// times are read in timezone (IANA name), else the user's zone: the timezone
// preference, or the zone the user's device last reported. An event with no
// UID stands alone, as does a second event sharing another's UID; an override
// belongs to the latest event of its UID, and one for this and future
// occurrences moves each later one as it moved its own, by the clock of the
// event's zone. A whole-day occurrence ends at midnight however long its days,
// and a DURATION's days and weeks count by the clock of the event's zone from
// each occurrence's own start, so P1D from 09:00 ends at 09:00 the next day
// across a daylight-saving change, where a DTEND's length is the same for
// every occurrence. The answer holds at most 10,000 occurrences, and the
// expansion is bounded by the work it takes, not only by what it finds: a
// rule that would take longer than that to walk, such as one that never
// matches, is left out from where the bound stops it, and an event whose rule
// the recurrence library fails on is left out whole. Text that does not parse
// has no occurrences: the list is empty.
func api_ical_instances(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text, timezone string
	var start, finish int64
	var alarms bool
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "text", &text, "start?", &start, "finish?", &finish, "timezone?", &timezone, "alarms?", &alarms); err != nil {
		return nil, err
	}
	cal, err := ical_decode(text)
	if err != nil {
		// As parse and summary answer None: an error is one the app cannot
		// catch, and one stored object it cannot read, perhaps stored by a
		// core that read more, would fail every listing covering it.
		return sl_encode([]any{}), nil
	}
	loc := user_timezone(principal_caller(t))
	if timezone != "" {
		l, err := time.LoadLocation(timezone)
		if err != nil || timezone == "Local" {
			l = time.UTC
		}
		loc = l
	}
	var from, until time.Time
	if start > 0 {
		from = time.Unix(start, 0)
	}
	if finish > 0 {
		until = time.Unix(finish, 0)
	}
	// The call's context, done when the call times out: a builtin is not
	// interrupted by the thread's cancellation, so the listing asks it.
	return sl_encode(ical_instances(starlark_context(t), cal, from, until, loc, alarms)), nil
}

// mochi.ical.summary(text) -> dict | None: What an app keeps beside the text
// of a calendar object: {uid, component, summary, start, finish, allday,
// recurring}. uid, component, summary, allday and recurring are those of the
// series of its first event, task or journal entry: the first of that kind
// without a RECURRENCE-ID, else the first override. start and finish, Unix
// seconds, span every occurrence of every event, task and journal entry in
// the object, overrides and extra dates included, floating times and dates
// read in UTC: start is the earliest start, and finish the latest end, never
// before start, or 0, meaning open-ended, when any of them recurs or an
// override's range runs on (THISANDFUTURE), so a time-range prefilter on them
// leaves out no object with an occurrence in the range. A DURATION's days
// count by the clock of the start's zone. A to-do or journal entry may have
// no start, as RFC 5545 allows, and then has no occurrence: as the first
// entry it neither recurs nor is all-day, and an object holding nothing with
// a start has start 0 and finish 0, open-ended, as a to-do with no times
// overlaps every range. The same values the CalDAV engine passes to dav/put.
// None when the text does not parse, or that entry is an event with no start
// or has a start that cannot be read.
func api_ical_summary(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "text", &text); err != nil {
		return nil, err
	}
	cal, err := ical_decode(text)
	if err != nil {
		return sl.None, nil
	}
	summary := ical_summary(cal)
	if summary == nil {
		return sl.None, nil
	}
	return sl_encode(map[string]any(summary)), nil
}

// ical_event is a stored event the calendar editor's work reads: its text
// parsed, its zone names resolved, its components but its zones as the
// editor reads them, and whether it repeats, as mochi.ical.summary says.
type ical_event struct {
	calendar   *ical.Calendar
	components []*ical_block
	recurring  bool
	uid        string
}

// ical_event_read reads a stored event's text; false for text that does not
// parse, or that holds a rule longer than any the editor reads
// (ical_rule_maximum).
func ical_event_read(text string) (*ical_event, bool) {
	cal, err := ical_decode(text)
	if err != nil {
		return nil, false
	}
	cal = ical_resolve(cal)
	event := &ical_event{calendar: cal, components: []*ical_block{}}
	tree := ical_tree(cal.Component)
	children, _ := tree["components"].([]any)
	for _, child := range children {
		block, ok := ical_block_read(child)
		if !ok {
			return nil, false
		}
		for _, line := range block.properties {
			if line.name == "RRULE" && len(line.value) > ical_rule_maximum {
				return nil, false
			}
		}
		if block.name != ical.CompTimezone {
			event.components = append(event.components, block)
		}
	}
	if summary := ical_summary(cal); summary != nil {
		event.recurring, _ = summary["recurring"].(bool)
	}
	event.uid = ical_value(ical_master(event.components), "UID")
	return event, true
}

// ical_event_text writes components as an event's text: in a calendar of
// its own, written afresh, as the app keeps only the events of what it is
// given and a stored calendar's own properties may be ones the encoder
// refuses, as two PRODIDs; each zone they name described, from the zone
// database or, for a name it does not know, as the event described it; and
// each event of it under uid, stamped now. False where the components
// cannot be written, or hold a rule longer than any the editor reads
// (ical_rule_maximum), as the event could not then be read back.
func ical_event_text(event *ical_event, components []*ical_block, uid string) (string, bool) {
	now := time.Now()
	root := ical.NewComponent(ical.CompCalendar)
	ical_raw(root, ical.PropVersion, "2.0")
	ical_raw(root, ical.PropProductID, "-//Mochisoft//Mochi//EN")
	var named []string
	seen := map[string]bool{}
	long := false
	var walk func(block *ical_block)
	walk = func(block *ical_block) {
		for _, line := range block.properties {
			if line.name == "RRULE" && len(line.value) > ical_rule_maximum {
				long = true
			}
			for _, zone := range line.parameters["TZID"] {
				if zone != "" && !seen[zone] {
					seen[zone] = true
					named = append(named, zone)
				}
			}
		}
		for _, child := range block.components {
			walk(child)
		}
	}
	for _, block := range components {
		walk(block)
	}
	if long {
		return "", false
	}
	for _, zone := range named {
		if described, err := ical_timezone(zone, now); err == nil {
			root.Children = append(root.Children, described)
			continue
		}
		if event == nil {
			continue
		}
		for _, child := range event.calendar.Children {
			if id := child.Props.Get(ical.PropTimezoneID); child.Name == ical.CompTimezone && id != nil && id.Value == zone {
				root.Children = append(root.Children, child)
				break
			}
		}
	}
	for _, block := range components {
		component, err := ical_component(block.tree())
		if err != nil {
			return "", false
		}
		if component.Name == ical.CompEvent {
			ical_raw(component, ical.PropUID, uid)
			ical_raw(component, ical.PropDateTimeStamp, now.UTC().Format(ical_time_format))
		}
		root.Children = append(root.Children, component)
	}
	text, err := ical_encode(&ical.Calendar{Component: root})
	if err != nil {
		return "", false
	}
	return text, true
}

// ical_answer_invalid and ical_answer_unmovable are the answers of the
// calendar editor's builtins for input they cannot read and for a move a
// series' rule cannot carry.
var ical_answer_invalid = map[string]any{"error": "invalid"}
var ical_answer_unmovable = map[string]any{"error": "unmovable"}

// ical_answer_refused is the answer for an error from the editor's work.
func ical_answer_refused(err error) sl.Value {
	if errors.Is(err, ical_unmovable) {
		return sl_encode(ical_answer_unmovable)
	}
	return sl_encode(ical_answer_invalid)
}

// ical_new_uid is the UID of an event a write creates.
func ical_new_uid() string {
	return uid() + "@mochi"
}

// ical_zone_or is the zone a builtin is given, else the caller's own.
func ical_zone_or(t *sl.Thread, zone string) string {
	if zone != "" {
		return zone
	}
	return user_timezone(principal_caller(t)).String()
}

// ical_given_of is what the listing gives an occurrence, nil for none.
func ical_given_of(given string) *string {
	if given == "" {
		return nil
	}
	return &given
}

// ical_form_valid reads a draft a builtin is given, false where it is not
// one, names a day that is not YYYY-MM-DD, or a rule longer than any the
// editor reads (ical_rule_maximum).
func ical_form_valid(value sl.Value) (*ical_form, bool) {
	form, ok := ical_form_read(sl_decode(value))
	if !ok || !ical_day_written.MatchString(form.Start) || !ical_day_written.MatchString(form.Finish) || len(form.Repeat.Rule) > ical_rule_maximum {
		return nil, false
	}
	return form, true
}

// ical_ended is the error a builtin answers once its call's context has
// ended, its work cut short by it: nil while it has not.
func ical_ended(budget *ical_budget) error {
	return budget.context.Err()
}

// ical_scope_valid is whether a scope is one of the three.
func ical_scope_valid(scope string) bool {
	return scope == "one" || scope == "all" || scope == "following"
}

// mochi.ical.draft(ics, zone, calendar="", occurrence=0, given="", governing=None, copy="", form=None) -> dict:
// The calendar editor's form (the web client's EventDraft) for the event
// in ics, read in zone, the IANA zone the client shows times in, the
// caller's own for "": the master's for occurrence 0, else the form the
// occurrence starting at occurrence opens on, unix seconds as the listing
// names it (an override's is the occurrence it replaces), its own override
// where it has one, else the series moved onto it. given is what the
// listing gives the occurrence: the reading its zone skips (reading), or an
// all-day one's date. governing is {override, start}, the override for this
// and future occurrences governing it and where the listing places it
// (override, start), which it then opens from. calendar is the calendar the
// form names. With copy, "one" or "all" (True for "all"), the form a copy
// of the occurrence alone or of the whole series opens on; with form as
// well, the editor's unsaved form, what that copies as. {"error":
// "invalid"} for text that does not parse or holds no event, a rule longer
// than 1,024 characters, or a series too long for one call to walk
// (ical_budget), {"error": "unmovable"} for a copy of a series moved where
// its rule cannot carry it. It fails once its call's time is up.
func api_ical_draft(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text, zone, calendar, given string
	var occurrence int64
	var governing, copied, form sl.Value = sl.None, sl.False, sl.None
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "ics", &text, "zone", &zone, "calendar?", &calendar, "occurrence?", &occurrence, "given?", &given, "governing?", &governing, "copy?", &copied, "form?", &form); err != nil {
		return nil, err
	}
	event, ok := ical_event_read(text)
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	ruling, ok := ical_ruler_read(sl_decode(governing))
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	scope := ""
	switch value := copied.(type) {
	case sl.Bool:
		if value {
			scope = "all"
		}
	case sl.String:
		scope = string(value)
		if scope != "" && scope != "one" && scope != "all" {
			return sl_encode(ical_answer_invalid), nil
		}
	default:
		return sl_encode(ical_answer_invalid), nil
	}
	var unsaved *ical_form
	if form != sl.None {
		if unsaved, ok = ical_form_valid(form); !ok {
			return sl_encode(ical_answer_invalid), nil
		}
	}
	budget := ical_budget_of(starlark_context(t))
	draft, err := ical_open(budget, event.components, event.recurring, calendar, occurrence, ical_given_of(given), ruling, scope, unsaved, ical_zone_or(t, zone))
	if ended := ical_ended(budget); ended != nil {
		return nil, ended
	}
	if budget.exhausted {
		return sl_encode(ical_answer_invalid), nil
	}
	if err != nil {
		return ical_answer_refused(err), nil
	}
	if draft == nil {
		return sl_encode(ical_answer_invalid), nil
	}
	tree, ok := draft.tree()
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	return sl_encode(tree), nil
}

// mochi.ical.save(ics, draft, zone, scope="all", occurrence=0, given="", governing=None, calendar="") -> dict:
// What saving the calendar editor's form, draft, writes over the event in
// ics, "" for a new one, for scope "one", "all" or "following", of the
// occurrence at occurrence; zone, given and governing as for
// mochi.ical.draft, calendar the calendar the event is in now, the form
// naming the one it is saved to. Answers {"ics"}, the event rewritten;
// {"before", "after"} for "This and following", the series cut before the
// occurrence and the new series from it; or {"series", "single"} for one
// occurrence taken to another calendar, the series with an exception for it
// and the event it becomes. Each answer for an event holds "start", where
// the occurrence now starts, and "occurrence", the occurrence the editor
// goes on as, with "override", the override for this and future
// occurrences governing it, where one does, and for "All events" of a
// series "draft", the form the editor goes on as. A new event answers
// {"ics", "start"}. Each text is a whole calendar, each event of it under
// the event's UID, a new one for a new event, and stamped now.
// {"error": "invalid"} for input it cannot read, a rule longer than 1,024
// characters among it, or a series too long for one call to walk,
// {"error": "unmovable"} for a move of a series its rule cannot carry. It
// fails once its call's time is up.
func api_ical_save(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text, zone, scope, given, calendar string
	var occurrence int64
	var form, governing sl.Value = sl.None, sl.None
	scope = "all"
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "ics", &text, "draft", &form, "zone", &zone, "scope?", &scope, "occurrence?", &occurrence, "given?", &given, "governing?", &governing, "calendar?", &calendar); err != nil {
		return nil, err
	}
	draft, ok := ical_form_valid(form)
	if !ok || !ical_scope_valid(scope) {
		return sl_encode(ical_answer_invalid), nil
	}
	if text == "" {
		written, ok := ical_event_text(nil, []*ical_block{ical_compose(draft, nil)}, ical_new_uid())
		if !ok {
			return sl_encode(ical_answer_invalid), nil
		}
		start, _ := ical_instants(draft)
		return sl_encode(map[string]any{"ics": written, "start": start}), nil
	}
	event, ok := ical_event_read(text)
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	ruling, ok := ical_ruler_read(sl_decode(governing))
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	budget := ical_budget_of(starlark_context(t))
	saving, err := ical_save(budget, event.components, event.recurring, calendar, draft, scope, occurrence, ical_given_of(given), ruling, ical_zone_or(t, zone))
	if ended := ical_ended(budget); ended != nil {
		return nil, ended
	}
	if budget.exhausted {
		return sl_encode(ical_answer_invalid), nil
	}
	if err != nil {
		return ical_answer_refused(err), nil
	}
	if saving == nil {
		return sl_encode(ical_answer_invalid), nil
	}
	out, ok := ical_texts(event, saving.write)
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	out["start"] = saving.start
	out["occurrence"] = saving.opened
	if saving.override != nil {
		out["override"] = *saving.override
	}
	if saving.next != nil {
		next, ok := saving.next.tree()
		if !ok {
			return sl_encode(ical_answer_invalid), nil
		}
		out["draft"] = next
	}
	return sl_encode(out), nil
}

// ical_texts is a write's texts: {"ics"}, {"before", "after"}, {"series",
// "single"} or {"create"}, the event's own under its UID and a new event
// under a new one.
func ical_texts(event *ical_event, write *ical_write) (map[string]any, bool) {
	own := event.uid
	if own == "" {
		own = ical_new_uid()
	}
	texts := map[string][]*ical_block{}
	uids := map[string]string{}
	switch write.kind {
	case "update":
		texts["ics"], uids["ics"] = write.components, own
	case "split":
		texts["before"], uids["before"] = write.before, own
		texts["after"], uids["after"] = write.after, ical_new_uid()
	case "occurrence":
		texts["series"], uids["series"] = write.components, own
		texts["single"], uids["single"] = []*ical_block{write.single}, ical_new_uid()
	case "create":
		texts["create"], uids["create"] = write.components, ical_new_uid()
	}
	out := map[string]any{}
	for key, components := range texts {
		text, ok := ical_event_text(event, components, uids[key])
		if !ok {
			return nil, false
		}
		out[key] = text
	}
	return out, true
}

// mochi.ical.move(ics, drop, instance, zone, scope="all", calendar="", copy=False, zones=False) -> dict:
// What dragging an occurrence of the event in ics writes, for scope "one",
// "all" or "following". drop is the drag: {"kind": "time", "start",
// "finish", "reading"?}, a block moved or resized in the day and week grids
// to a span in unix seconds, reading {"day", "minutes", "zone"?} the clock
// reading a block moved within the grid was dropped at, none for a resize;
// {"kind": "day", "day"}, a chip dragged to another day, YYYY-MM-DD;
// {"kind": "allday", "day"}, a block dragged into the all-day band; or
// {"kind": "calendar"}, dropped on another calendar. instance is the
// occurrence dragged as mochi.ical.instances listed it, with its calendar.
// calendar is the calendar it is dropped on, "" for its own; copy copies
// rather than moves; zones is whether the views draw each event in its own
// zone; zone as for mochi.ical.draft. Answers {"ics"}, the event rewritten;
// {"before", "after"} for "This and following", the series cut before the
// occurrence and the new series from it, of which a copy keeps only after;
// {"series", "single"} for one occurrence taken to another calendar; or
// {"create"}, the new event a copy is. Texts as for mochi.ical.save.
// {"error": "invalid"} for input it cannot read, an event with no master or
// a series too long for one call to walk, {"error": "unmovable"} for a move
// of a series its rule cannot carry. It fails once its call's time is up.
func api_ical_move(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text, zone, scope, calendar string
	var drop, instance sl.Value
	var copied, zones bool
	scope = "all"
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "ics", &text, "drop", &drop, "instance", &instance, "zone", &zone, "scope?", &scope, "calendar?", &calendar, "copy?", &copied, "zones?", &zones); err != nil {
		return nil, err
	}
	dropped, ok := ical_drop_read(sl_decode(drop))
	if !ok || !ical_scope_valid(scope) {
		return sl_encode(ical_answer_invalid), nil
	}
	listed, ok := ical_listed_read(sl_decode(instance))
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	event, ok := ical_event_read(text)
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	budget := ical_budget_of(starlark_context(t))
	write, err := ical_move(budget, event.components, event.recurring, dropped, listed, scope, calendar, copied, zones, ical_zone_or(t, zone))
	if ended := ical_ended(budget); ended != nil {
		return nil, ended
	}
	if budget.exhausted {
		return sl_encode(ical_answer_invalid), nil
	}
	if err != nil {
		return ical_answer_refused(err), nil
	}
	if write == nil {
		return sl_encode(ical_answer_invalid), nil
	}
	out, ok := ical_texts(event, write)
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	return sl_encode(out), nil
}

// mochi.ical.remove(ics, zone, scope, occurrence, given="") -> dict: What
// deleting the occurrence at occurrence of the event in ics writes: {"ics"},
// the series with the occurrence excluded for scope "one", or cut before it
// for "following"; {"ics": ""} where nothing is left: for "all", an event
// that does not repeat, or a cut at its first occurrence. zone and given as
// for mochi.ical.draft. {"error": "invalid"} for input it cannot read or a
// series too long for one call to walk. It fails once its call's time is
// up.
func api_ical_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text, zone, scope, given string
	var occurrence int64
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "ics", &text, "zone", &zone, "scope", &scope, "occurrence", &occurrence, "given?", &given); err != nil {
		return nil, err
	}
	if !ical_scope_valid(scope) {
		return sl_encode(ical_answer_invalid), nil
	}
	event, ok := ical_event_read(text)
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	budget := ical_budget_of(starlark_context(t))
	components, whole := ical_remove(budget, event.components, event.recurring, scope, occurrence, ical_given_of(given), ical_zone_or(t, zone))
	if ended := ical_ended(budget); ended != nil {
		return nil, ended
	}
	if budget.exhausted {
		return sl_encode(ical_answer_invalid), nil
	}
	if whole {
		return sl_encode(map[string]any{"ics": ""}), nil
	}
	if components == nil {
		return sl_encode(ical_answer_invalid), nil
	}
	out, ok := ical_texts(event, &ical_write{kind: "update", components: components})
	if !ok {
		return sl_encode(ical_answer_invalid), nil
	}
	return sl_encode(out), nil
}

// mochi.vcard.format(properties) -> string: Write a card's property list as
// vCard text: [{name, params, value, group?}, ...]. A list without VERSION is
// written as 3.0.
func api_vcard_format(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var properties sl.Value
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "properties", &properties); err != nil {
		return nil, err
	}
	text, err := dav_card_text(sl_decode(properties))
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.String(text), nil
}

// ical_time reads mochi.time's "ical" format: a UTC timestamp, or a date.
func ical_time(s string) (time.Time, error) {
	if t, err := time.Parse(ical_time_format, s); err == nil {
		return t, nil
	}
	if t, err := time.Parse("20060102", s); err == nil {
		return t, nil
	}
	return time.Time{}, fmt.Errorf("not an iCalendar time: %q", s)
}
