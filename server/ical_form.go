// Mochi server: the calendar editor's form and the events it writes
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The calendar clients keep only their editor form; core does the rest of
// their iCalendar work: opening an event or an occurrence into the form,
// building events from it, and every series rewrite a save, a drag, a copy
// or a delete makes. This is a port of the web client's lib/ical.ts and the
// write paths around it, one function for each of theirs, each saying which
// it ports (the name in parentheses), so the two read side by side.
//
// Everything here is pure: a day is YYYY-MM-DD as it reads in a named zone,
// a time of day is minutes since midnight, and an instant is unix seconds.

// ical_line is a property of an event's component tree (Property).
type ical_line struct {
	name       string
	parameters map[string][]string
	value      string
}

// ical_block is a component of an event's tree (Component): a VEVENT, its
// VALARMs.
type ical_block struct {
	name       string
	properties []*ical_line
	components []*ical_block
}

// ical_pair is a timed event's two zones, one for each end.
type ical_pair struct {
	Start  string `json:"start"`
	Finish string `json:"finish"`
}

// ical_ends is a number for either end of an event, or for neither.
type ical_ends struct {
	Start  *int64 `json:"start,omitempty"`
	Finish *int64 `json:"finish,omitempty"`
}

// ical_route is the days an occurrence was moved from and to.
type ical_route struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// ical_repeat is the editor's repeat settings (Repeat).
type ical_repeat struct {
	Frequency string  `json:"frequency"`
	Interval  float64 `json:"interval"`
	Weekdays  []int64 `json:"weekdays"`
	Ending    string  `json:"ending"`
	Until     string  `json:"until"`
	Count     float64 `json:"count"`
	Week      *string `json:"week,omitempty"`
	Rule      string  `json:"rule"`
}

// ical_form is the editor's model of an event (EventDraft), the wire form
// both clients send and are answered with. See lib/ical.ts for each field.
type ical_form struct {
	Title       string      `json:"title"`
	Calendar    string      `json:"calendar"`
	Allday      bool        `json:"allday"`
	Start       string      `json:"start"`
	StartTime   int64       `json:"startTime"`
	Finish      string      `json:"finish"`
	FinishTime  int64       `json:"finishTime"`
	Zone        ical_pair   `json:"zone"`
	Instants    *ical_ends  `json:"instants,omitempty"`
	Seconds     *ical_ends  `json:"seconds,omitempty"`
	Carried     *ical_route `json:"carried,omitempty"`
	Floating    *string     `json:"floating,omitempty"`
	Location    string      `json:"location"`
	Colour      *string     `json:"colour,omitempty"`
	URL         *string     `json:"url,omitempty"`
	Tentative   *bool       `json:"tentative,omitempty"`
	Description string      `json:"description"`
	Original    string      `json:"original"`
	Repeat      ical_repeat `json:"repeat"`
	Reminders   []float64   `json:"reminders"`
}

// ical_slot is a clock reading: a day and minutes past its midnight.
type ical_slot struct {
	Day     string `json:"day"`
	Minutes int64  `json:"minutes"`
}

// ical_dial is a clock reading to the second.
type ical_dial struct {
	Day     string `json:"day"`
	Minutes int64  `json:"minutes"`
	Seconds int64  `json:"seconds"`
}

// ical_point is the instant a date property names (propertyInstant).
type ical_point struct {
	seconds int64
	allday  bool
	zone    string
}

// ical_place is how an end at an instant reads on a zone's clock, with the
// instant where that reading places elsewhere (standing).
type ical_place struct {
	day     string
	minutes int64
	instant *int64
}

// ical_unmovable is a move of a series its rule cannot carry (Unmovable):
// "All events" and "This and following" refuse it, and write nothing.
var ical_unmovable = errors.New("unmovable")

// ical_refusal carries ical_unmovable up through the functions between the
// rule that refuses a move and the write that answers it, as the web's
// thrown Unmovable does.
type ical_refusal struct{}

// ical_refuse refuses the move under way (throw new Unmovable()).
func ical_refuse() {
	panic(ical_refusal{})
}

// ical_guard runs a write, answering ical_unmovable where a rule refused it.
func ical_guard[T any](write func() T) (result T, err error) {
	defer func() {
		if failure := recover(); failure != nil {
			if _, ok := failure.(ical_refusal); !ok {
				panic(failure)
			}
			err = ical_unmovable
		}
	}()
	return write(), nil
}

// ical_number_of is a pointer to a number, for an end that has one.
func ical_number_of(value int64) *int64 {
	return &value
}

// ical_text_of is a pointer to text, for a field that has it.
func ical_text_of(value string) *string {
	return &value
}

// === The tree ===

// ical_block_read reads a component tree as JSON or Starlark decodes it:
// {"name", "properties": [{"name", "params", "value"}], "components"}.
func ical_block_read(value any) (*ical_block, bool) {
	m, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	name, ok := m["name"].(string)
	if !ok {
		return nil, false
	}
	block := &ical_block{name: name, properties: []*ical_line{}, components: []*ical_block{}}
	if properties, ok := m["properties"].([]any); ok {
		for _, item := range properties {
			p, ok := item.(map[string]any)
			if !ok {
				return nil, false
			}
			line := &ical_line{parameters: map[string][]string{}}
			if line.name, ok = p["name"].(string); !ok {
				return nil, false
			}
			if p["value"] != nil {
				if line.value, ok = p["value"].(string); !ok {
					return nil, false
				}
			}
			if params, ok := p["params"].(map[string]any); ok {
				for key, list := range params {
					values, ok := list.([]any)
					if !ok {
						return nil, false
					}
					texts := make([]string, len(values))
					for i, v := range values {
						if texts[i], ok = v.(string); !ok {
							return nil, false
						}
					}
					line.parameters[key] = texts
				}
			}
			block.properties = append(block.properties, line)
		}
	}
	if components, ok := m["components"].([]any); ok {
		for _, item := range components {
			child, ok := ical_block_read(item)
			if !ok {
				return nil, false
			}
			block.components = append(block.components, child)
		}
	}
	return block, true
}

// ical_blocks_read reads a list of component trees.
func ical_blocks_read(value any) ([]*ical_block, bool) {
	list, ok := value.([]any)
	if !ok {
		return nil, false
	}
	out := make([]*ical_block, 0, len(list))
	for _, item := range list {
		block, ok := ical_block_read(item)
		if !ok {
			return nil, false
		}
		out = append(out, block)
	}
	return out, true
}

// tree is the component as the dict ical_block_read reads.
func (b *ical_block) tree() map[string]any {
	properties := make([]any, len(b.properties))
	for i, line := range b.properties {
		params := map[string]any{}
		for key, values := range line.parameters {
			list := make([]any, len(values))
			for j, v := range values {
				list[j] = v
			}
			params[key] = list
		}
		properties[i] = map[string]any{"name": line.name, "params": params, "value": line.value}
	}
	components := make([]any, len(b.components))
	for i, child := range b.components {
		components[i] = child.tree()
	}
	return map[string]any{"name": b.name, "properties": properties, "components": components}
}

// ical_trees is each component as a dict.
func ical_trees(blocks []*ical_block) []any {
	out := make([]any, len(blocks))
	for i, block := range blocks {
		out[i] = block.tree()
	}
	return out
}

// first is the first value of a parameter, where it has one.
func (l *ical_line) first(name string) (string, bool) {
	if l == nil {
		return "", false
	}
	values := l.parameters[name]
	if len(values) == 0 {
		return "", false
	}
	return values[0], true
}

// zone is the zone a property's TZID names, "" for none.
func (l *ical_line) zone() string {
	zone, _ := l.first("TZID")
	return zone
}

// valued is the property with another value ({ ...item, value }).
func (l *ical_line) valued(value string) *ical_line {
	return &ical_line{name: l.name, parameters: l.parameters, value: value}
}

// ical_plain_line is a property with no parameters.
func ical_plain_line(name, value string) *ical_line {
	return &ical_line{name: name, parameters: map[string][]string{}, value: value}
}

// ical_dated_line is a property holding a whole day.
func ical_dated_line(name, value string) *ical_line {
	return &ical_line{name: name, parameters: map[string][]string{"VALUE": {"DATE"}}, value: value}
}

// ical_form_read reads a draft as JSON or Starlark decodes it.
func ical_form_read(value any) (*ical_form, bool) {
	if _, ok := value.(map[string]any); !ok {
		return nil, false
	}
	text, err := json.Marshal(value)
	if err != nil {
		return nil, false
	}
	var form ical_form
	if err := json.Unmarshal(text, &form); err != nil {
		return nil, false
	}
	if form.Repeat.Weekdays == nil {
		form.Repeat.Weekdays = []int64{}
	}
	if form.Reminders == nil {
		form.Reminders = []float64{}
	}
	return &form, true
}

// tree is the draft as the dict ical_form_read reads, a whole number as an
// integer; false for one that cannot be written, as with a number that is
// not finite.
func (f *ical_form) tree() (map[string]any, bool) {
	text, err := json.Marshal(f)
	if err != nil {
		return nil, false
	}
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	var out map[string]any
	if err := decoder.Decode(&out); err != nil || out == nil {
		return nil, false
	}
	return ical_numbered(out).(map[string]any), true
}

// ical_numbered is a decoded value with each number an integer where it is a
// whole one, else a float.
func ical_numbered(value any) any {
	switch v := value.(type) {
	case map[string]any:
		for key, item := range v {
			v[key] = ical_numbered(item)
		}
	case []any:
		for i, item := range v {
			v[i] = ical_numbered(item)
		}
	case json.Number:
		if whole, err := v.Int64(); err == nil {
			return whole
		}
		number, _ := v.Float64()
		return number
	}
	return value
}

// copy is the draft as another value ({ ...draft }), its fields shared.
func (f *ical_form) copy() *ical_form {
	out := *f
	return &out
}

// === Reading and writing property values ===

var ical_weekdays = []string{"SU", "MO", "TU", "WE", "TH", "FR", "SA"}

// ical_weekday_index is where a weekday's two letters are among
// ical_weekdays, -1 for none (WEEKDAYS.indexOf).
func ical_weekday_index(token string) int64 {
	for i, day := range ical_weekdays {
		if day == token {
			return int64(i)
		}
	}
	return -1
}

// ical_managed names the properties the editor owns; anything else on an
// edited event is carried through untouched (MANAGED).
var ical_managed = map[string]bool{
	"SUMMARY": true, "DTSTART": true, "DTEND": true, "DURATION": true, "LOCATION": true, "COLOR": true,
	"URL": true, "DESCRIPTION": true, "RRULE": true, "UID": true, "DTSTAMP": true,
}

// ical_outside (outside) is whether a weekday's place in its week, moved by a
// signed number of days, leaves that week.
func ical_outside(place int64) bool {
	return place < 0 || place > 6
}

// ical_property (property) is a component's first property of a name.
func ical_property(block *ical_block, name string) *ical_line {
	if block == nil {
		return nil
	}
	for _, line := range block.properties {
		if line.name == name {
			return line
		}
	}
	return nil
}

// ical_value (propertyValue) is the value of a component's first property
// of a name, "" for none.
func ical_value(block *ical_block, name string) string {
	if line := ical_property(block, name); line != nil {
		return line.value
	}
	return ""
}

// ical_pad (pad) writes a number in at least two digits.
func ical_pad(value int64) string {
	// A whole number a float holds exactly is written as the float writes
	// it, without the float's formatting.
	written := strconv.FormatInt(value, 10)
	if value <= -(1<<53) || value >= 1<<53 {
		written = ical_string(float64(value))
	}
	if value < 10 {
		return "0" + written
	}
	return written
}

// ical_date (dateValue) is a DATE value: 20260916.
func ical_date(day string) string {
	return strings.ReplaceAll(day, "-", "")
}

// ical_datetime (dateTimeValue) is a local DATE-TIME value: 20260916T090000.
func ical_datetime(day string, minutes int64) string {
	hour := ical_floor(minutes, 60)
	return ical_date(day) + "T" + ical_pad(hour) + ical_pad(minutes%60) + "00"
}

var ical_whole_day = regexp.MustCompile(`^\d{8}$`)

// ical_whole is whether a value is a whole day, written as eight digits.
func ical_whole(value string) bool {
	return ical_whole_day.MatchString(value)
}

// ical_floating (isFloating) is whether a property is a floating DATE-TIME:
// no zone, not in UTC and not a whole day.
func ical_floating(line *ical_line) bool {
	if line == nil || line.value == "" {
		return false
	}
	value := ical_trim(line.value)
	zone, _ := line.first("TZID")
	return zone == "" && !ical_whole(value) && !strings.HasSuffix(value, "Z")
}

// ical_utc (utcValue) is a UTC DATE-TIME value: 20260916T080000Z.
func ical_utc(seconds int64) string {
	at := time.Unix(seconds, 0).UTC()
	return ical_string(float64(at.Year())) + ical_pad(int64(at.Month())) + ical_pad(int64(at.Day())) +
		"T" + ical_pad(int64(at.Hour())) + ical_pad(int64(at.Minute())) + ical_pad(int64(at.Second())) + "Z"
}

// ical_moment_utc is the instant a reading names in UTC, as the web's
// Date.UTC reads one: a part out of range carries, and a year from 0 to 99
// is the twentieth century's.
func ical_moment_utc(year, month, day, hour, minute, second int) int64 {
	if year >= 0 && year <= 99 {
		year += 1900
	}
	return time.Date(year, time.Month(month), day, hour, minute, second, 0, time.UTC).Unix()
}

var ical_datetime_value = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})(Z?)$`)

// ical_digits is decimal digits read as a number.
func ical_digits(text string) int {
	return int(ical_number(text))
}

// ical_instant (propertyInstant) is the instant a DTSTART-style property
// names, and whether it is a whole-day value. A floating time is read in
// timezone, as the server reads it.
func ical_instant(line *ical_line, timezone string) *ical_point {
	if line == nil || line.value == "" {
		return nil
	}
	value := ical_trim(line.value)
	zone, _ := line.first("TZID")
	if ical_whole(value) {
		day := value[0:4] + "-" + value[4:6] + "-" + value[6:8]
		return &ical_point{seconds: ical_at(day, 0, timezone), allday: true, zone: zone}
	}
	match := ical_datetime_value.FindStringSubmatch(value)
	if match == nil {
		return nil
	}
	year, month, day := match[1], match[2], match[3]
	hour, minute, second := ical_digits(match[4]), ical_digits(match[5]), ical_digits(match[6])
	if match[7] == "Z" {
		return &ical_point{seconds: ical_moment_utc(ical_digits(year), ical_digits(month), ical_digits(day), hour, minute, second)}
	}
	within := zone
	if within == "" {
		within = timezone
	}
	return &ical_point{seconds: ical_at(year+"-"+month+"-"+day, int64(hour*60+minute), within) + int64(second), zone: zone}
}

// === Repeat ===

// ical_unrepeated (emptyRepeat) is the repeat settings of an event that does
// not repeat.
func ical_unrepeated() ical_repeat {
	return ical_repeat{Frequency: "never", Interval: 1, Weekdays: []int64{}, Ending: "never", Until: "", Count: 10, Rule: ""}
}

// ical_rrule (repeatRule) is an RRULE value from the editor's repeat
// settings: the rule as it was read while the settings are untouched, else
// one built from them. A floating series ends floating, as its start is.
func ical_rrule(repeat ical_repeat, timezone string, allday, floating bool) string {
	if repeat.Rule != "" {
		return ical_preserved(repeat, timezone, allday, floating)
	}
	if repeat.Frequency == "never" {
		return ""
	}
	parts := []string{"FREQ=" + strings.ToUpper(repeat.Frequency)}
	if repeat.Interval > 1 {
		parts = append(parts, "INTERVAL="+ical_string(repeat.Interval))
	}
	if repeat.Frequency == "weekly" && len(repeat.Weekdays) > 0 {
		days := append([]int64{}, repeat.Weekdays...)
		sort.SliceStable(days, func(i, j int) bool { return days[i] < days[j] })
		names := make([]string, len(days))
		for i, day := range days {
			if day >= 0 && day < 7 {
				names[i] = ical_weekdays[day]
			}
		}
		parts = append(parts, "BYDAY="+strings.Join(names, ","))
	}
	if repeat.Ending == "until" && repeat.Until != "" {
		parts = append(parts, "UNTIL="+ical_until(repeat.Until, timezone, allday, floating))
	} else if repeat.Ending == "count" {
		count := math.Max(1, repeat.Count)
		if math.IsNaN(repeat.Count) {
			count = repeat.Count
		}
		parts = append(parts, "COUNT="+ical_string(count))
	}
	if repeat.Frequency == "weekly" && repeat.Week != nil && *repeat.Week != "" {
		parts = append(parts, "WKST="+*repeat.Week)
	}
	return strings.Join(parts, ";")
}

// ical_until (untilValue) is an end on day, which takes in the whole of it,
// in the form the series' start takes, as UNTIL must: the date itself for a
// whole-day series, else the last second of the day in timezone, in UTC, or
// as the clock reads then for a floating series.
func ical_until(day, timezone string, allday, floating bool) string {
	if allday {
		return ical_date(day)
	}
	if floating {
		return ical_date(day) + "T235959"
	}
	return ical_utc(ical_at(day, 1440, timezone) - 1)
}

var ical_until_part = regexp.MustCompile(`(?i)(^|;)UNTIL=([^;]*)`)

// ical_preserved (keptRule) is a rule kept as it was read, with its UNTIL
// rewritten in the other form when the series has turned all day or back,
// so a date never ends a timed series nor a time a whole-day one.
func ical_preserved(repeat ical_repeat, timezone string, allday, floating bool) string {
	until := ical_until_part.FindStringSubmatch(repeat.Rule)
	if until == nil || repeat.Until == "" {
		return repeat.Rule
	}
	if ical_whole(ical_trim(until[2])) == allday {
		return repeat.Rule
	}
	return strings.Replace(repeat.Rule, until[0], until[1]+"UNTIL="+ical_until(repeat.Until, timezone, allday, floating), 1)
}

// ical_fields reads a rule's parts as name and value, each trimmed and the
// name in capitals, a later part of a name over an earlier one; a part with
// no name is left out.
func ical_fields(rule string) (map[string]string, []string) {
	fields := map[string]string{}
	var order []string
	for _, part := range strings.Split(rule, ";") {
		at := strings.Index(part, "=")
		if at > 0 {
			name := strings.ToUpper(ical_trim(part[:at]))
			if _, ok := fields[name]; !ok {
				order = append(order, name)
			}
			fields[name] = ical_trim(part[at+1:])
		}
	}
	return fields, order
}

// ical_repetition (ruleRepeat) is the editor's repeat settings from an RRULE
// value. start is the series' own start for a timed series, nil for a
// whole-day one: an end that falls earlier in its day than the series
// starts lets in no occurrence that day, so the last day is the one before.
func ical_repetition(rule, timezone string, start *int64) ical_repeat {
	out := ical_unrepeated()
	if ical_trim(rule) == "" {
		return out
	}
	out.Rule = ical_trim(rule)
	fields, _ := ical_fields(rule)
	frequency := strings.ToLower(fields["FREQ"])
	if frequency == "daily" || frequency == "weekly" || frequency == "monthly" || frequency == "yearly" {
		out.Frequency = frequency
	}
	interval := 1.0
	if text, ok := fields["INTERVAL"]; ok {
		interval = ical_number(text)
	}
	if !math.IsNaN(interval) && !math.IsInf(interval, 0) && interval > 0 {
		out.Interval = interval
	}
	if byday := fields["BYDAY"]; byday != "" {
		weekdays := []int64{}
		seen := map[int64]bool{}
		for _, token := range strings.Split(byday, ",") {
			runes := []rune(ical_trim(token))
			if len(runes) > 2 {
				runes = runes[len(runes)-2:]
			}
			day := ical_weekday_index(strings.ToUpper(string(runes)))
			if day >= 0 && !seen[day] {
				seen[day] = true
				weekdays = append(weekdays, day)
			}
		}
		out.Weekdays = weekdays
	}
	if week := strings.ToUpper(ical_trim(fields["WKST"])); week != "" && ical_weekday_index(week) >= 0 {
		out.Week = ical_text_of(week)
	}
	if until := fields["UNTIL"]; until != "" {
		instant := ical_instant(ical_plain_line("UNTIL", until), timezone)
		if instant != nil {
			out.Ending = "until"
			var from *int64
			if !instant.allday {
				from = start
			}
			out.Until = ical_last(instant.seconds, timezone, from)
		}
	} else if fields["COUNT"] != "" {
		count := ical_number(fields["COUNT"])
		if !math.IsNaN(count) && !math.IsInf(count, 0) && count > 0 {
			out.Ending = "count"
			out.Count = count
		}
	}
	return out
}

// ical_last (lastDay) is the last day a series' UNTIL lets in, read in
// timezone: the day the end falls on, or the day before when its clock
// reads earlier than the series' start does. With no start, the day it
// falls on.
func ical_last(until int64, timezone string, start *int64) string {
	day := ical_day_in(until, timezone)
	if start == nil {
		return day
	}
	// Offsets from UTC are whole minutes, so the seconds need no zone.
	clock := func(seconds int64) int64 {
		return ical_minutes_in(seconds, timezone)*60 + ical_modulo(seconds, 60)
	}
	if clock(until) < clock(*start) {
		return ical_add(day, -1)
	}
	return day
}

// === Reminders ===

// ical_reminder (reminderTrigger) is a TRIGGER duration for a reminder that
// many minutes before the start.
func ical_reminder(minutes float64) string {
	if minutes <= 0 {
		return "PT0M"
	}
	if math.Mod(minutes, 1440) == 0 {
		return "-P" + ical_string(minutes/1440) + "D"
	}
	if math.Mod(minutes, 60) == 0 {
		return "-PT" + ical_string(minutes/60) + "H"
	}
	return "-PT" + ical_string(minutes) + "M"
}

// ical_measures is an iCalendar duration value read as its sign, its whole
// days (weeks counted as seven) and the exact seconds of its time part.
type ical_measures struct {
	negative bool
	days     float64
	seconds  float64
}

var ical_duration_value = regexp.MustCompile(`^([+-]?)P(?:(\d+)W)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$`)

// ical_parts (durationParts) reads an iCalendar duration value; nil when
// the value is not one.
func ical_parts(value string) *ical_measures {
	match := ical_duration_value.FindStringSubmatch(strings.ToUpper(ical_trim(value)))
	if match == nil {
		return nil
	}
	return &ical_measures{
		negative: match[1] == "-",
		days:     ical_number(match[2])*7 + ical_number(match[3]),
		seconds:  ical_number(match[4])*3600 + ical_number(match[5])*60 + ical_number(match[6]),
	}
}

// ical_minutes (triggerMinutes) is the minutes before the start a TRIGGER
// names; false when it is not one.
func ical_minutes(trigger string) (float64, bool) {
	parts := ical_parts(trigger)
	if parts == nil {
		return 0, false
	}
	total := parts.days*1440 + parts.seconds/60
	if total == 0 {
		return 0, true
	}
	if parts.negative {
		return total, true
	}
	return -total, true
}

// ical_lead (alarmMinutes) is the minutes before the start an alarm fires,
// where the reminder setting can say it: a duration relative to the start,
// at or before it. An alarm relative to the end, after the start or at a
// fixed time has none; the editor leaves it as it is. Nor does one too far
// before it to count, whose minutes are not finite, as a trigger of hundreds
// of digits reads.
func ical_lead(alarm *ical_block) (float64, bool) {
	trigger := ical_property(alarm, "TRIGGER")
	if trigger == nil {
		return 0, false
	}
	related, _ := trigger.first("RELATED")
	kind, _ := trigger.first("VALUE")
	if strings.ToUpper(related) == "END" || strings.ToUpper(kind) == "DATE-TIME" {
		return 0, false
	}
	minutes, ok := ical_minutes(trigger.value)
	if !ok || !(minutes >= 0) || math.IsInf(minutes, 0) {
		return 0, false
	}
	return minutes, true
}

// ical_alert (alarm) is a reminder that many minutes before the start.
func ical_alert(minutes float64, summary string) *ical_block {
	return &ical_block{
		name: "VALARM",
		properties: []*ical_line{
			ical_plain_line("ACTION", "DISPLAY"),
			ical_plain_line("DESCRIPTION", summary),
			ical_plain_line("TRIGGER", ical_reminder(minutes)),
		},
		components: []*ical_block{},
	}
}

// ical_same_number is whether two numbers are one, as a Set has them: NaN
// is itself.
func ical_same_number(a, b float64) bool {
	return a == b || (math.IsNaN(a) && math.IsNaN(b))
}

// ical_unique is each number once, in the order first found.
func ical_unique(values []float64) []float64 {
	out := []float64{}
	for _, value := range values {
		found := false
		for _, held := range out {
			if ical_same_number(held, value) {
				found = true
				break
			}
		}
		if !found {
			out = append(out, value)
		}
	}
	return out
}

// === Ends ===

// ical_standing (standing) is how an end at seconds reads on zone's clock,
// its day and minutes, with the instant itself where that reading places
// elsewhere: on the day the clocks go back, the second time a reading comes
// round, which the reading alone names the first of.
func ical_standing(seconds int64, zone string) ical_place {
	day := ical_day_in(seconds, zone)
	minutes := ical_minutes_in(seconds, zone)
	// To the minute, as a draft holds a reading.
	minute := seconds - ical_modulo(seconds, 60)
	if ical_at(day, minutes, zone) == minute {
		return ical_place{day: day, minutes: minutes}
	}
	return ical_place{day: day, minutes: minutes, instant: ical_number_of(seconds)}
}

// ical_bare (bare) is whether a draft's start is written at its reading,
// whatever instant it is shown at: a series', which repeats on its zone's
// clock, and a floating one, which names no zone.
func ical_bare(draft *ical_form) bool {
	return draft.Repeat.Rule != "" || draft.Repeat.Frequency != "never" || ical_floats(draft)
}

// ical_lone (lone) is a draft as one occurrence alone, with no repeat.
func ical_lone(draft *ical_form) *ical_form {
	out := draft.copy()
	out.Repeat = ical_unrepeated()
	return out
}

// ical_end_of is a draft's day, minutes and zone at one end.
func ical_end_of(draft *ical_form, start bool) (string, int64, string) {
	if start {
		return draft.Start, draft.StartTime, draft.Zone.Start
	}
	return draft.Finish, draft.FinishTime, draft.Zone.Finish
}

// ical_end_value is a number held for one end, nil for none.
func ical_end_value(ends *ical_ends, start bool) *int64 {
	if ends == nil {
		return nil
	}
	if start {
		return ends.Start
	}
	return ends.Finish
}

// ical_noted (noted) is the instant a draft shows an end at where that is
// not the one its reading names: the end is timed, and still at the reading
// it was read at in its zone. nil for an end its reading names.
func ical_noted(draft *ical_form, start bool) *int64 {
	instant := ical_end_value(draft.Instants, start)
	if instant == nil || draft.Allday {
		return nil
	}
	day, minutes, zone := ical_end_of(draft, start)
	read := ical_standing(*instant, zone)
	if read.instant != nil && read.day == day && read.minutes == minutes {
		return instant
	}
	return nil
}

// ical_held (held) is the instant an end of a draft is held at, written
// there rather than at the one its reading names; none for a start written
// at its reading (bare).
func ical_held(draft *ical_form, start bool) *int64 {
	if start && ical_bare(draft) {
		return nil
	}
	return ical_noted(draft, start)
}

// ical_seconds_of is the seconds past its minute a draft's end is written
// at, 0 for none.
func ical_seconds_of(draft *ical_form, start bool) int64 {
	if value := ical_end_value(draft.Seconds, start); value != nil {
		return *value
	}
	return 0
}

// ical_shown (shown) is the instants a timed draft's two ends are shown at.
func ical_shown(draft *ical_form) (int64, int64) {
	start := ical_noted(draft, true)
	finish := ical_noted(draft, false)
	var opens, closes int64
	if start != nil {
		opens = *start
	} else {
		opens = ical_at(draft.Start, draft.StartTime, draft.Zone.Start) + ical_seconds_of(draft, true)
	}
	if finish != nil {
		closes = *finish
	} else {
		closes = ical_at(draft.Finish, draft.FinishTime, draft.Zone.Finish) + ical_seconds_of(draft, false)
	}
	return opens, closes
}

// ical_settled (settled) is a draft with its ends where it writes them: a
// start shown at the second time its reading comes round, but written at
// that reading (bare), is at the first, and its end as long after that as
// the draft shows it to last.
func ical_settled(draft *ical_form) *ical_form {
	if !ical_bare(draft) || ical_noted(draft, true) == nil {
		return draft
	}
	start, finish := ical_shown(draft)
	begins := ical_at(draft.Start, draft.StartTime, draft.Zone.Start) + ical_seconds_of(draft, true)
	closes := ical_standing(begins+finish-start, draft.Zone.Finish)
	out := draft.copy()
	out.Finish, out.FinishTime = closes.day, closes.minutes
	return ical_holding(out, nil, closes.instant)
}

// ical_holding (holding) is a draft holding start and finish as the
// instants its ends were read at, and no others.
func ical_holding(draft *ical_form, start, finish *int64) *ical_form {
	out := draft.copy()
	out.Instants = nil
	if start == nil && finish == nil {
		return out
	}
	out.Instants = &ical_ends{Start: start, Finish: finish}
	return out
}

// ical_seconded (seconded) is a draft with the seconds past the minute of
// the instants its ends are at: none where both are on the minute.
func ical_seconded(draft *ical_form, start, finish int64) *ical_form {
	out := draft.copy()
	out.Seconds = nil
	opens, closes := ical_modulo(start, 60), ical_modulo(finish, 60)
	if opens != 0 || closes != 0 {
		out.Seconds = &ical_ends{Start: ical_number_of(opens), Finish: ical_number_of(closes)}
	}
	return out
}

// ical_spanned (spannedDraft) is a draft with its ends at the instants start
// and finish, each read in its own zone, seconds and all, and held where its
// reading places elsewhere (standing).
func ical_spanned(draft *ical_form, start, finish int64) *ical_form {
	opens := ical_standing(start, draft.Zone.Start)
	closes := ical_standing(finish, draft.Zone.Finish)
	out := draft.copy()
	out.Start, out.StartTime = opens.day, opens.minutes
	out.Finish, out.FinishTime = closes.day, closes.minutes
	return ical_holding(ical_seconded(out, start, finish), opens.instant, closes.instant)
}

// ical_instants (draftInstants) is the instants a draft's two ends are
// written at (settled), each read in its own zone, or held where it is
// still at the reading it was read at (noted).
func ical_instants(draft *ical_form) (int64, int64) {
	if draft.Allday {
		return ical_at(draft.Start, 0, draft.Zone.Start), ical_at(ical_add(draft.Finish, 1), 0, draft.Zone.Finish)
	}
	return ical_shown(ical_settled(draft))
}

// === Draft to components ===

// ical_floats (floats) is whether the draft is written floating: its times
// were read floating, and both its ends are still in the zone they were
// read in. RFC 5545 3.8.2.2: DTEND floats if and only if DTSTART does.
func ical_floats(draft *ical_form) bool {
	return draft.Floating != nil && *draft.Floating != "" && draft.Zone.Start == *draft.Floating && draft.Zone.Finish == *draft.Floating
}

// ical_stamped (stamped) is a timed end of the draft: floating while the
// draft floats; in UTC form in UTC; at instant, in UTC form, for an end at
// the second time its reading comes round (held); and otherwise under the
// zone's TZID.
func ical_stamped(name string, draft *ical_form, day string, minutes int64, zone string, instant *int64, seconds int64) *ical_line {
	written := ical_datetime(day, minutes)
	value := written[:len(written)-2] + ical_pad(seconds)
	if ical_floats(draft) {
		return ical_plain_line(name, value)
	}
	if instant != nil {
		return ical_plain_line(name, ical_utc(*instant))
	}
	if zone == "UTC" {
		return ical_plain_line(name, value+"Z")
	}
	return &ical_line{name: name, parameters: map[string][]string{"TZID": {zone}}, value: value}
}

// ical_starting (startProperty) is a draft's DTSTART. A series' start keeps
// the zone the series repeats in (bare): in UTC form it would repeat in UTC.
func ical_starting(draft *ical_form) *ical_line {
	if draft.Allday {
		return ical_dated_line("DTSTART", ical_date(draft.Start))
	}
	return ical_stamped("DTSTART", draft, draft.Start, draft.StartTime, draft.Zone.Start, ical_held(draft, true), ical_seconds_of(draft, true))
}

// ical_finishing (finishProperty) is a draft's end. DTEND is exclusive, so a
// one-day event ends on the following day. An end at the second time its
// reading comes round, which its reading would name the first of, is written
// as the time the event lasts where it ends in the zone it starts in; a
// floating end has no other form. One in another zone is written in UTC.
func ical_finishing(draft *ical_form) *ical_line {
	if draft.Allday {
		return ical_dated_line("DTEND", ical_date(ical_add(draft.Finish, 1)))
	}
	own := ical_settled(draft)
	instant := ical_held(own, false)
	if instant != nil && (ical_floats(own) || ical_current(own.Zone.Finish) == ical_current(own.Zone.Start)) {
		start, _ := ical_instants(own)
		return ical_plain_line("DURATION", ical_length(*instant-start))
	}
	return ical_stamped("DTEND", own, own.Finish, own.FinishTime, own.Zone.Finish, instant, ical_seconds_of(own, false))
}

// ical_length (durationValue) is an exact DURATION value of seconds, in
// hours, minutes and seconds.
func ical_length(seconds int64) string {
	total := max(0, seconds)
	hours := total / 3600
	minutes := (total % 3600) / 60
	rest := total % 60
	out := "PT"
	if hours != 0 {
		out += ical_string(float64(hours)) + "H"
	}
	if minutes != 0 {
		out += ical_string(float64(minutes)) + "M"
	}
	if rest != 0 || (hours == 0 && minutes == 0) {
		out += ical_string(float64(rest)) + "S"
	}
	return out
}

// ical_compose (draftComponent) is the VEVENT an editor draft describes.
// Properties the editor does not own are carried over from previous, as are
// its own sub-components. Its alarms are paired with the draft's reminders:
// one the reminder setting cannot say is kept, and so is each one it can
// whose reminder the draft still has; a reminder no alarm holds is a new one.
func ical_compose(draft *ical_form, previous *ical_block) *ical_block {
	// A description edited here leaves behind the rich copy another client
	// kept beside it, which would go on showing the old text there.
	edited := draft.Description != ical_description(draft.Original)
	// Tentative is the one status the editor sets. Turned off, it goes, and
	// a confirmed or cancelled event keeps its status.
	tentative := false
	if draft.Tentative != nil {
		tentative = *draft.Tentative
	} else if previous != nil {
		tentative = ical_tentative(previous)
	}
	rule := ical_rrule(draft.Repeat, draft.Zone.Start, draft.Allday, ical_floats(draft))
	// A series made not to repeat leaves its rule's exclusions and listed
	// dates behind, which would otherwise go on making it one. A series of
	// listed dates alone, with no rule, keeps them.
	unrepeated := rule == "" && previous != nil && ical_property(previous, "RRULE") != nil
	var kept []*ical_line
	if previous != nil {
		for _, item := range previous.properties {
			if ical_managed[item.name] ||
				(edited && strings.ToUpper(item.name) == ical_alternative) ||
				(item.name == "STATUS" && (tentative || strings.ToUpper(item.value) == "TENTATIVE")) ||
				(unrepeated && (item.name == "RDATE" || item.name == "EXDATE")) {
				continue
			}
			kept = append(kept, item)
		}
	}
	properties := []*ical_line{
		ical_plain_line("SUMMARY", draft.Title),
		ical_starting(draft),
		ical_finishing(draft),
	}
	if draft.Location != "" {
		properties = append(properties, ical_plain_line("LOCATION", draft.Location))
	}
	colour, url := "", ""
	if draft.Colour != nil {
		colour = *draft.Colour
	} else if previous != nil {
		colour = ical_value(previous, "COLOR")
	}
	if draft.URL != nil {
		url = *draft.URL
	} else if previous != nil {
		url = ical_value(previous, "URL")
	}
	if colour != "" {
		properties = append(properties, ical_plain_line("COLOR", colour))
	}
	if url != "" {
		properties = append(properties, ical_plain_line("URL", url))
	}
	if tentative {
		properties = append(properties, ical_plain_line("STATUS", "TENTATIVE"))
	}
	description := draft.Original
	if edited {
		description = draft.Description
	}
	if description != "" {
		properties = append(properties, ical_plain_line("DESCRIPTION", description))
	}
	if rule != "" {
		properties = append(properties, ical_plain_line("RRULE", rule))
	}
	components := []*ical_block{}
	var alarms []*ical_block
	if previous != nil {
		for _, item := range previous.components {
			if item.name == "VALARM" {
				alarms = append(alarms, item)
			} else {
				components = append(components, item)
			}
		}
	}
	components = append(components, ical_paired(alarms, draft.Reminders, draft.Title)...)
	return &ical_block{name: "VEVENT", properties: append(properties, kept...), components: components}
}

// ical_paired (pairedAlarms) is the alarms an event holds once its
// reminders are reminders, over the alarms it had. One with no trigger
// goes; one the reminder setting cannot say is kept as it is. Each one it
// can is kept whole while the reminders still hold its minutes, or dropped;
// a reminder no alarm holds becomes a new one, described by summary.
func ical_paired(held []*ical_block, reminders []float64, summary string) []*ical_block {
	wanted := ical_unique(reminders)
	out := []*ical_block{}
	var covered []float64
	for _, item := range held {
		if ical_property(item, "TRIGGER") == nil {
			continue
		}
		minutes, ok := ical_lead(item)
		if !ok {
			out = append(out, item)
		} else if ical_holds_number(wanted, minutes) {
			out = append(out, item)
			covered = append(covered, minutes)
		}
	}
	for _, minutes := range wanted {
		if !ical_holds_number(covered, minutes) {
			out = append(out, ical_alert(minutes, summary))
		}
	}
	return out
}

// ical_holds_number is whether a list holds a number, as a Set has it.
func ical_holds_number(list []float64, value float64) bool {
	for _, item := range list {
		if ical_same_number(item, value) {
			return true
		}
	}
	return false
}

// ical_lasted (durationFinish) is where an event written with a DURATION
// rather than a DTEND ends: the last second of an all-day event's last day.
// Weeks and days are calendar days in the start's zone; hours, minutes and
// seconds are exact. An event whose duration is missing or will not read
// ends where it starts, and an all-day one covers its first day.
func ical_lasted(start int64, value string, allday bool, zone string) int64 {
	var parts *ical_measures
	if value != "" {
		parts = ical_parts(value)
	}
	if parts == nil || parts.negative {
		return start
	}
	day := ical_day_in(start, zone)
	if allday {
		return ical_at(ical_add(day, int64(math.Max(parts.days, 1))), 0, zone) - 1
	}
	moved := start
	if parts.days != 0 {
		moved = ical_at(ical_add(day, int64(parts.days)), ical_minutes_in(start, zone), zone)
	}
	return moved + int64(parts.seconds)
}

// ical_now is the time a component without a start is read at.
var ical_now = func() int64 { return time.Now().Unix() }

// ical_draft (componentDraft) is the editor's draft for an existing VEVENT.
func ical_draft(component *ical_block, calendar, timezone string) *ical_form {
	dtstart := ical_property(component, "DTSTART")
	dtend := ical_property(component, "DTEND")
	start := ical_instant(dtstart, timezone)
	finish := ical_instant(dtend, timezone)
	// Each end's own zone. A start in UTC keeps UTC; a floating or
	// whole-day start is edited in the user's zone; and a DTEND without a
	// zone follows the start.
	zone, ok := dtstart.first("TZID")
	if !ok {
		zone = timezone
		if start != nil && !start.allday && strings.HasSuffix(ical_trim(dtstart.value), "Z") {
			zone = "UTC"
		}
	}
	finishing, ok := dtend.first("TZID")
	if !ok {
		finishing = zone
	}
	allday := start != nil && start.allday
	var opening int64
	if start != nil {
		opening = start.seconds
	} else {
		opening = ical_now()
	}
	// A whole-day DTEND is the day after the last. An event written with a
	// DURATION in its place ends that long after it starts, and one with
	// neither ends where it starts.
	var closing int64
	switch {
	case finish != nil && allday:
		closing = finish.seconds - 1
	case finish != nil:
		closing = finish.seconds
	default:
		closing = ical_lasted(opening, ical_value(component, "DURATION"), allday, zone)
	}
	description := ical_value(component, "DESCRIPTION")
	// The alarms the reminder setting can say; others are kept as they are.
	var leads []float64
	for _, item := range component.components {
		if item.name != "VALARM" {
			continue
		}
		if minutes, ok := ical_lead(item); ok {
			leads = append(leads, minutes)
		}
	}
	draft := &ical_form{
		Title:       ical_value(component, "SUMMARY"),
		Calendar:    calendar,
		Allday:      allday,
		Zone:        ical_pair{Start: zone, Finish: finishing},
		Location:    ical_value(component, "LOCATION"),
		Colour:      ical_text_of(ical_value(component, "COLOR")),
		URL:         ical_text_of(ical_value(component, "URL")),
		Description: ical_description(description),
		Original:    description,
		Reminders:   ical_unique(leads),
	}
	// A floating event's times are read in the user's zone, and are written
	// back floating while they stay in it.
	if ical_floating(dtstart) {
		draft.Floating = ical_text_of(timezone)
	}
	// Each timed end as it is written, so one at a time the clocks skip
	// opens, and saves, as it reads; an end that names no reading of its own
	// reads as its instant does, held where that is the second time its
	// reading comes round (standing).
	var opens, closes *ical_slot
	if !allday {
		opens = ical_stored(dtstart, zone, timezone)
		if finish != nil {
			closes = ical_stored(dtend, finishing, timezone)
		}
	}
	loose := allday || ical_floating(dtstart)
	var begins, ends *ical_place
	if !loose && opens == nil {
		place := ical_standing(opening, zone)
		begins = &place
	}
	if !allday && closes == nil {
		place := ical_standing(closing, finishing)
		ends = &place
	}
	var held ical_ends
	if begins != nil {
		held.Start = begins.instant
	}
	if ends != nil {
		held.Finish = ends.instant
	}
	if held.Start != nil || held.Finish != nil {
		draft.Instants = &held
	}
	// The seconds past its minute each timed end is written at.
	past := func(seconds int64) int64 {
		if allday || start == nil {
			return 0
		}
		return ical_modulo(seconds, 60)
	}
	if past(opening) != 0 || past(closing) != 0 {
		draft.Seconds = &ical_ends{}
		if past(opening) != 0 {
			draft.Seconds.Start = ical_number_of(past(opening))
		}
		if past(closing) != 0 {
			draft.Seconds.Finish = ical_number_of(past(closing))
		}
	}
	if opens != nil {
		draft.Start, draft.StartTime = opens.Day, opens.Minutes
	} else {
		draft.Start, draft.StartTime = ical_day_in(opening, zone), ical_minutes_in(opening, zone)
	}
	if closes != nil {
		draft.Finish, draft.FinishTime = closes.Day, closes.Minutes
	} else {
		draft.Finish, draft.FinishTime = ical_day_in(closing, finishing), ical_minutes_in(closing, finishing)
	}
	tentative := ical_tentative(component)
	draft.Tentative = &tentative
	var from *int64
	if !allday {
		from = ical_number_of(opening)
	}
	draft.Repeat = ical_repetition(ical_value(component, "RRULE"), zone, from)
	return draft
}

var ical_stored_value = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})\d{2}(Z?)$`)

// ical_stored (stored) is a date-time property's own clock reading, its day
// and minutes, when it is written in zone: its TZID's, UTC's for one in
// UTC, or for a floating one the user's timezone, which it is read in. A
// time the clocks skip reads as it is written, which no instant reads. nil
// for a date, a value that will not read, or one written in another zone.
func ical_stored(line *ical_line, zone, timezone string) *ical_slot {
	if line == nil {
		return nil
	}
	match := ical_stored_value.FindStringSubmatch(ical_trim(line.value))
	if match == nil {
		return nil
	}
	own, ok := line.first("TZID")
	if !ok {
		own = timezone
		if match[6] != "" {
			own = "UTC"
		}
	}
	if own != zone {
		return nil
	}
	return &ical_slot{Day: match[1] + "-" + match[2] + "-" + match[3], Minutes: int64(ical_digits(match[4])*60 + ical_digits(match[5]))}
}

// ical_tentative (isTentative) is whether a VEVENT is only tentative.
func ical_tentative(component *ical_block) bool {
	return strings.ToUpper(ical_value(component, "STATUS")) == "TENTATIVE"
}

// ical_master (masterComponent) is the master VEVENT of a stored event: the
// one with no RECURRENCE-ID, else the first.
func ical_master(components []*ical_block) *ical_block {
	for _, item := range components {
		if item.name == "VEVENT" && ical_property(item, "RECURRENCE-ID") == nil {
			return item
		}
	}
	for _, item := range components {
		if item.name == "VEVENT" {
			return item
		}
	}
	return nil
}

// ical_recurs (recurs) is whether a master repeats, by a rule or on dates it
// lists.
func ical_recurs(master *ical_block) bool {
	return ical_property(master, "RRULE") != nil || ical_property(master, "RDATE") != nil
}

// ical_override (overrideComponent) is the override of one occurrence, if
// the event already carries one.
func ical_override(components []*ical_block, start int64, timezone string) *ical_block {
	for _, item := range components {
		if item.name != "VEVENT" {
			continue
		}
		id := ical_property(item, "RECURRENCE-ID")
		if id == nil {
			continue
		}
		if instant := ical_instant(id, timezone); instant != nil && instant.seconds == start {
			return item
		}
	}
	return nil
}

// === Form helpers the series logic uses ===

// ical_restarted (shiftedStart) is the draft with its start moved to day at
// minutes, and its end moved by as much, so the event keeps its length. A
// timed event keeps the time it lasts, held where it ends at the second
// time its reading comes round (standing); an all-day one its days.
func ical_restarted(draft *ical_form, day string, minutes int64) *ical_form {
	if day == draft.Start && minutes == draft.StartTime {
		return draft
	}
	if !draft.Allday {
		start, finish := ical_instants(draft)
		begins := ical_at(day, minutes, draft.Zone.Start) + ical_seconds_of(draft, true)
		ends := ical_standing(begins+finish-start, draft.Zone.Finish)
		out := draft.copy()
		out.Start, out.StartTime = day, minutes
		out.Finish, out.FinishTime = ends.day, ends.minutes
		return ical_holding(out, nil, ends.instant)
	}
	end := draft.FinishTime + (minutes - draft.StartTime)
	carry := ical_floor(end, 1440)
	out := draft.copy()
	out.Start, out.StartTime = day, minutes
	out.Finish = ical_add(draft.Finish, ical_between(draft.Start, day)+carry)
	out.FinishTime = end - carry*1440
	return out
}

// ical_moved (movedDraft) is the draft with both ends moved by seconds, its
// length and zones kept.
func ical_moved(draft *ical_form, seconds int64) *ical_form {
	if seconds == 0 {
		return draft
	}
	return ical_shifted(draft, func(instant int64) int64 { return instant + seconds }, nil)
}

// ical_shifted (shiftedDraft) is the draft with each end moved as shift
// moves its instant, its end as ending does where given, then read in its
// own zone (spannedDraft). An all-day draft moves by whole days, as many as
// its first day moved.
func ical_shifted(draft *ical_form, shift func(int64) int64, ending func(int64) int64) *ical_form {
	if ending == nil {
		ending = shift
	}
	start, finish := ical_instants(draft)
	from := shift(start)
	if draft.Allday {
		days := ical_between(draft.Start, ical_day_in(from, draft.Zone.Start))
		out := draft.copy()
		out.Start = ical_add(draft.Start, days)
		out.Finish = ical_add(draft.Finish, days)
		return out
	}
	return ical_spanned(draft, shift(start), ending(finish))
}

// ical_advanced (clockedDraft) is the draft moved days days as one
// occurrence alone moves: a start written in UTC by timezone's clock, the
// user's, so it keeps the time of day it is drawn at across a change of
// clocks (regional), and any other by its own; the end follows by the time
// the event lasts.
func ical_advanced(draft *ical_form, days int64, timezone string) *ical_form {
	start, _ := ical_instants(draft)
	day, minutes := ical_add(draft.Start, days), draft.StartTime
	if ical_regional(draft.Zone.Start) == "" {
		moved := ical_at(ical_add(ical_day_in(start, timezone), days), ical_minutes_in(start, timezone), timezone)
		day, minutes = ical_day_in(moved, draft.Zone.Start), ical_minutes_in(moved, draft.Zone.Start)
	}
	return ical_restarted(draft, day, minutes)
}

// ical_landed (savedStart) is where saving the editor's draft for scope puts
// the occurrence open: "This event" where it writes it alone, "This and
// following" where the form shows it, and "All events" where its series has
// it (draftInstants).
func ical_landed(draft *ical_form, scope string) int64 {
	if scope == "one" {
		start, _ := ical_instants(ical_lone(draft))
		return start
	}
	if scope == "following" && !draft.Allday {
		start, _ := ical_shown(draft)
		return start
	}
	start, _ := ical_instants(draft)
	return start
}
