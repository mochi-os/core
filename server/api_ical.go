// Mochi server: iCalendar and vCard for apps
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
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
	"format":    sl.NewBuiltin("mochi.ical.format", api_ical_format),
	"instances": sl.NewBuiltin("mochi.ical.instances", api_ical_instances),
	"parse":     sl.NewBuiltin("mochi.ical.parse", api_ical_parse),
	"plain":     sl.NewBuiltin("mochi.ical.plain", api_ical_plain),
	"resolve":   sl.NewBuiltin("mochi.ical.resolve", api_ical_resolve),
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
// call: the iterator (rrule-go's Bounded) spends one for each period of a
// rule, each candidate time within one and each time tried on the way to the
// next, and the caller one for each occurrence it reads. A step is a fraction
// of a microsecond, and an ordinary rule spends three or four per occurrence.
// What a budget cuts off is left out of the answer rather than computed.
const ical_budget_instances = 3000000
const ical_budget_query = 6000000

// ical_budget_object caps one object's share of a query budget, so a single
// runaway rule is left out without starving the ordinary events after it.
const ical_budget_object = 300000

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

// ical_decode reads iCalendar text, refusing a text too large or nested too
// deeply. The decoder panics on some malformed parameters (a line that ends
// inside them, a quoted value followed by text); that is a parse failure too.
func ical_decode(text string) (cal *ical.Calendar, err error) {
	if len(text) > ical_text_maximum {
		return nil, errors.New("calendar too large")
	}
	if ical_depth(text) > ical_depth_maximum {
		return nil, errors.New("calendar nested too deeply")
	}
	defer func() {
		if failure := recover(); failure != nil {
			cal, err = nil, fmt.Errorf("calendar unreadable: %v", failure)
		}
	}()
	return ical.NewDecoder(strings.NewReader(text)).Decode()
}

// ical_depth is how deeply the components of iCalendar text nest, counted as
// the decoder reads it: lines unfolded, BEGIN and END matched whatever their
// case, until the first component closes. Counting stops once the depth
// passes ical_depth_maximum.
func ical_depth(text string) int {
	depth, deepest := 0, 0
	// The first bytes of the logical line being read, enough for its name.
	head := make([]byte, 0, 16)
	finish := func() bool {
		switch {
		case ical_named(head, "BEGIN"):
			depth++
			deepest = max(deepest, depth)
			return deepest > ical_depth_maximum
		case ical_named(head, "END") && depth > 0:
			depth--
			return depth == 0
		}
		return false
	}
	add := func(s string) {
		if room := cap(head) - len(head); room > 0 {
			head = append(head, s[:min(room, len(s))]...)
		}
	}
	first := true
	for len(text) > 0 {
		physical, rest, _ := strings.Cut(text, "\n")
		text = rest
		physical = strings.TrimSuffix(physical, "\r")
		if !first && physical != "" && (physical[0] == ' ' || physical[0] == '\t') {
			add(physical[1:])
			continue
		}
		if !first && finish() {
			return deepest
		}
		first = false
		head = head[:0]
		add(physical)
	}
	if !first {
		finish()
	}
	return deepest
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

// ical_span reads a component's start and finish. An all-day event spans
// whole days in the given zone; an event with neither DTEND nor DURATION
// ends when it starts.
func ical_span(comp *ical.Component, loc *time.Location) (start time.Time, finish time.Time, allday bool, err error) {
	dtstart := comp.Props.Get(ical.PropDateTimeStart)
	if dtstart == nil {
		return start, finish, false, errors.New("no DTSTART")
	}
	allday = dtstart.ValueType() == ical.ValueDate
	start, err = dtstart.DateTime(loc)
	if err != nil {
		return start, finish, allday, err
	}
	if dtend := comp.Props.Get(ical.PropDateTimeEnd); dtend != nil {
		finish, err = dtend.DateTime(loc)
		return start, finish, allday, err
	}
	if duration := comp.Props.Get(ical.PropDuration); duration != nil {
		d, err := duration.Duration()
		if err != nil {
			return start, finish, allday, err
		}
		return start, start.Add(d), allday, nil
	}
	if allday {
		return start, start.AddDate(0, 0, 1), allday, nil
	}
	return start, start, allday, nil
}

// ical_recurrence builds the recurrence set of a component from its RRULE,
// RDATE and EXDATE properties, or nil when it does not recur. Unlike the
// library's own, a component with dates but no rule still recurs, its start
// the first of its occurrences, as a rule's is.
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

// ical_dates reads a date property that may carry several comma-separated
// values, as RDATE and EXDATE do. A period is read as its start.
func ical_dates(prop *ical.Prop, loc *time.Location) []time.Time {
	var out []time.Time
	for _, value := range strings.Split(prop.Value, ",") {
		if t, _, err := ical_period(prop, value, loc); err == nil {
			out = append(out, t)
		}
	}
	return out
}

// ical_period reads one value of a date property: a date, a date-time, or a
// period (RDATE;VALUE=PERIOD, FREEBUSY), a start with its end or its duration.
// length is how long a period lasts, 0 for a value that is not one or whose
// end cannot be read.
func ical_period(prop *ical.Prop, value string, loc *time.Location) (start time.Time, length time.Duration, err error) {
	single := *prop
	single.Value = strings.TrimSpace(value)
	head, tail, period := strings.Cut(single.Value, "/")
	if !period {
		start, err = single.DateTime(loc)
		return start, 0, err
	}
	// Each end is read as the date-time it is, not as a period.
	single.Value = head
	single.Params = ical.Params{}
	maps.Copy(single.Params, prop.Params)
	single.Params.Set(ical.ParamValue, string(ical.ValueDateTime))
	if start, err = single.DateTime(loc); err != nil {
		return start, 0, err
	}
	if strings.HasPrefix(strings.TrimLeft(tail, "+-"), "P") {
		duration := ical.NewProp(ical.PropDuration)
		duration.Value = tail
		length, err = duration.Duration()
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
		for _, value := range strings.Split(prop.Value, ",") {
			if !strings.Contains(value, "/") {
				continue
			}
			if start, length, err := ical_period(&prop, value, loc); err == nil && length > 0 {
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

// ical_instance is one occurrence as apps see it. An override also names the
// occurrence it replaces, its RECURRENCE-ID read in loc as a start is, since
// it is listed at its own start: a moved occurrence is otherwise found only by
// where it now falls.
func ical_instance(comp *ical.Component, start, finish time.Time, allday bool, recurring bool, loc *time.Location) map[string]any {
	out := map[string]any{
		"uid":         ical_text(comp, ical.PropUID),
		"component":   comp.Name,
		"summary":     ical_text(comp, ical.PropSummary),
		"location":    ical_text(comp, ical.PropLocation),
		"description": ical_text(comp, ical.PropDescription),
		"status":      ical_text(comp, ical.PropStatus),
		"start":       start.Unix(),
		"finish":      finish.Unix(),
		"allday":      allday,
		"recurring":   recurring,
	}
	if allday {
		out["date"] = start.Format(time.DateOnly)
	} else {
		out["zone"] = map[string]any{
			"start":  ical_zone(comp, ical.PropDateTimeStart),
			"finish": ical_zone(comp, ical.PropDateTimeEnd),
		}
	}
	if rid := comp.Props.Get(ical.PropRecurrenceID); rid != nil {
		out["exception"] = true
		if replaced, err := rid.DateTime(loc); err == nil {
			out["occurrence"] = replaced.Unix()
		}
	}
	if ical_alarmed(comp) {
		out["alarm"] = true
	}
	if colour := ical_colour(comp); colour != "" {
		out["colour"] = colour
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

// ical_alarmed says the event carries a reminder of its own: a changed
// occurrence answers for itself, not for its series.
// ical_alarms is a component's alarms, each {"related": "start" or "end",
// "offset": seconds} for a trigger relative to an occurrence, or {"at":
// seconds} for one at a fixed time, once each.
func ical_alarms(comp *ical.Component, loc *time.Location) []any {
	out := []any{}
	seen := map[string]bool{}
	add := func(alarm map[string]any) {
		key := fmt.Sprint(alarm)
		if !seen[key] {
			seen[key] = true
			out = append(out, alarm)
		}
	}
	for _, child := range comp.Children {
		if child.Name != ical.CompAlarm {
			continue
		}
		trigger := child.Props.Get(ical.PropTrigger)
		if trigger == nil {
			continue
		}
		if !strings.EqualFold(trigger.Params.Get(ical.ParamValue), "DATE-TIME") {
			if offset, err := trigger.Duration(); err == nil {
				related := "start"
				if strings.EqualFold(trigger.Params.Get(ical.ParamRelated), "END") {
					related = "end"
				}
				add(map[string]any{"related": related, "offset": int64(offset / time.Second)})
				continue
			}
		}
		// A fixed time, whether its VALUE parameter says so or not.
		if at, err := trigger.DateTime(loc); err == nil {
			add(map[string]any{"at": at.Unix()})
		}
	}
	return out
}

func ical_alarmed(comp *ical.Component) bool {
	for _, child := range comp.Children {
		if child.Name == ical.CompAlarm {
			return true
		}
	}
	return false
}

// ical_zone is the TZID a date-time property names, "" for a UTC or floating
// value. An event with no DTEND, one with a DURATION or none, ends in the zone
// it starts in.
func ical_zone(comp *ical.Component, name string) string {
	prop := comp.Props.Get(name)
	if prop == nil && name == ical.PropDateTimeEnd {
		prop = comp.Props.Get(ical.PropDateTimeStart)
	}
	if prop == nil {
		return ""
	}
	return prop.Params.Get(ical.ParamTimezoneID)
}

// ical_future is an override written RECURRENCE-ID;RANGE=THISANDFUTURE: it
// takes the place of the occurrence it names, at, and of each later one of its
// series until another override takes over, each moved by shift, its own start
// less the time it names, and lasting as long as it does.
type ical_future struct {
	comp   *ical.Component
	at     time.Time
	shift  time.Duration
	length time.Duration
	allday bool
}

// ical_overrides sorts a series' overrides, their times read in loc: single
// holds the start of every occurrence one of them names, and futures those
// whose range runs on, in the order of what they name. An override whose
// times cannot be read replaces nothing.
func ical_overrides(overrides []*ical.Component, loc *time.Location) (single map[int64]bool, futures []ical_future) {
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
		start, finish, allday, err := ical_span(o, loc)
		if err != nil {
			continue
		}
		futures = append(futures, ical_future{comp: o, at: at, shift: start.Sub(at), length: finish.Sub(start), allday: allday})
	}
	sort.SliceStable(futures, func(i, j int) bool { return futures[i].at.Before(futures[j].at) })
	return single, futures
}

// ical_governing is the override in force at an occurrence of a series that
// no override names: the future one naming the latest time before it, or nil.
func ical_governing(futures []ical_future, occurrence time.Time) *ical_future {
	var out *ical_future
	for i := range futures {
		if futures[i].at.After(occurrence) {
			break
		}
		out = &futures[i]
	}
	return out
}

// ical_instances expands the events of a calendar into the occurrences that
// overlap [from, until). A recurring event's overrides (RECURRENCE-ID) replace
// the occurrences they name; one whose range is THISANDFUTURE replaces each
// later occurrence too, moved as it moved its own, until another override
// takes over. Floating times are read in loc.
func ical_instances(cal *ical.Calendar, from, until time.Time, loc *time.Location, alarms bool) []any {
	cal = ical_resolve(cal)
	// Events are grouped by UID, a series with the overrides that change it.
	// An event with no UID is a group of its own, and a second event for a UID
	// whose group already has one starts another, so neither replaces the
	// event before it; an override joins the latest group of its UID.
	type group struct {
		master    *ical.Component
		overrides []*ical.Component
	}
	var groups []*group
	latest := map[string]*group{}
	for _, child := range cal.Children {
		if child.Name != ical.CompEvent {
			continue
		}
		uid := ical_text(child, ical.PropUID)
		override := child.Props.Get(ical.PropRecurrenceID) != nil
		g := latest[uid]
		if uid == "" || g == nil || (!override && g.master != nil) {
			g = &group{}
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

	out := []any{}
	steps := ical_budget_instances
	// An occurrence, with its own component's alarms when asked for: an
	// override's for the occurrence it changes, the event's for the rest.
	emit := func(comp *ical.Component, start, finish time.Time, allday, recurring bool) map[string]any {
		instance := ical_instance(comp, start, finish, allday, recurring, loc)
		if alarms {
			instance["alarms"] = ical_alarms(comp, loc)
		}
		out = append(out, instance)
		return instance
	}
	expand := func(g *group) {
		overridden, futures := ical_overrides(g.overrides, loc)
		for _, o := range g.overrides {
			start, finish, allday, err := ical_span(o, loc)
			if err != nil {
				continue
			}
			if ical_overlaps(start, finish, from, until) {
				emit(o, start, finish, allday, true)
			}
		}
		if g.master == nil {
			return
		}
		start, finish, allday, err := ical_span(g.master, loc)
		if err != nil {
			return
		}
		set, err := ical_recurrence(g.master, start, loc)
		if err != nil || set == nil {
			if !overridden[start.Unix()] && ical_overlaps(start, finish, from, until) {
				emit(g.master, start, finish, allday, false)
			}
			return
		}
		duration := finish.Sub(start)
		periods := ical_periods(g.master, loc)
		// An occurrence that started before the range can still reach into
		// it, so the window opens one duration early, the longest period's
		// when the event has longer ones, and by how far a future override
		// moves an occurrence on and stretches it; and it closes as much later
		// as one moves an occurrence back.
		reach := duration
		for _, length := range periods {
			reach = max(reach, length)
		}
		lead := time.Duration(0)
		for _, f := range futures {
			reach = max(reach, f.shift+f.length)
			lead = min(lead, f.shift)
		}
		after := from.Add(-reach)
		if from.IsZero() {
			after = start.AddDate(-1, 0, 0)
		}
		before := until
		if until.IsZero() {
			before = time.Now().AddDate(1, 0, 0)
		}
		before = before.Add(-lead)
		next := set.Bounded(&steps)
		for steps > 0 && len(out) < ical_instances_maximum {
			steps--
			occurrence, ok := next()
			if !ok || occurrence.After(before) {
				break
			}
			if occurrence.Before(after) || overridden[occurrence.Unix()] {
				continue
			}
			if f := ical_governing(futures, occurrence); f != nil {
				moved := occurrence.Add(f.shift)
				if ical_overlaps(moved, moved.Add(f.length), from, until) {
					emit(f.comp, moved, moved.Add(f.length), f.allday, true)["occurrence"] = occurrence.Unix()
				}
				continue
			}
			length := duration
			if period, ok := periods[occurrence.Unix()]; ok {
				length = period
			}
			if ical_overlaps(occurrence, occurrence.Add(length), from, until) {
				emit(g.master, occurrence, occurrence.Add(length), allday, true)
			}
		}
	}
	for _, g := range groups {
		expand(g)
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
// recurrences it walks. Times are read in UTC, as a range is written. A walk
// the steps run out on, or a time that cannot be read, is no match, so one
// object never fails a whole query.
type ical_query struct {
	parents map[*ical.Component]*ical.Component
	steps   *int
}

// ical_query_for prepares the tests of a calendar object.
func ical_query_for(cal *ical.Calendar, steps *int) *ical_query {
	q := &ical_query{parents: map[*ical.Component]*ical.Component{}, steps: steps}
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

// matches is the test for comp, or for its property prop when prop is not
// nil: one of the property's values lies in the range from from to until; or
// one of the component's occurrences overlaps it, by the rule 9.9 gives the
// component. An occurrence an override replaces is not one of them.
func (q *ical_query) matches(comp *ical.Component, prop *ical.Prop, from, until time.Time) bool {
	b := ical_bounds{from: from, until: until}
	if prop != nil {
		for _, t := range ical_dates(prop, time.UTC) {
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

// ical_moment reads a date or date-time property of a component in UTC:
// present says it has one, err that it could not be read.
func ical_moment(comp *ical.Component, name string) (t time.Time, present bool, err error) {
	prop := comp.Props.Get(name)
	if prop == nil {
		return t, false, nil
	}
	t, err = prop.DateTime(time.UTC)
	return t, true, err
}

// event: the range starts before an occurrence's end and ends after its
// start; one with no length must start in the range, and a whole day's with
// none written lasts the day.
func (q *ical_query) event(comp *ical.Component, b ical_bounds) bool {
	start, present, err := ical_moment(comp, ical.PropDateTimeStart)
	if !present || err != nil {
		return false
	}
	date := comp.Props.Get(ical.PropDateTimeStart).ValueType() == ical.ValueDate
	end, ended, err := ical_moment(comp, ical.PropDateTimeEnd)
	if err != nil {
		return false
	}
	var length time.Duration
	duration := comp.Props.Get(ical.PropDuration)
	if ended {
		length = end.Sub(start)
	} else if duration != nil {
		if length, err = duration.Duration(); err != nil {
			return false
		}
	}
	periods := ical_periods(comp, time.UTC)
	return q.each(comp, start, b.until, func(s time.Time) bool {
		if period, ok := periods[s.Unix()]; ok {
			return b.before(s.Add(period)) && b.after(s)
		}
		// A DTEND at the start is no length, as a zero DURATION is: read by
		// 9.9's start < DTEND it would fall outside both ranges either side
		// of its moment, and the calendar's own listing counts it in the
		// range it starts.
		switch {
		case length > 0 && (ended || duration != nil):
			return b.before(s.Add(length)) && b.after(s)
		case !ended && duration == nil && date:
			return b.before(s.AddDate(0, 0, 1)) && b.after(s)
		}
		return b.early(s) && b.after(s)
	})
}

// todo: by its start with its duration or its due time, its start alone, its
// due time alone, or when it was completed or created; a to-do with none of
// these overlaps every range.
func (q *ical_query) todo(comp *ical.Component, b ical_bounds) bool {
	start, started, err := ical_moment(comp, ical.PropDateTimeStart)
	if err != nil {
		return false
	}
	due, dated, err := ical_moment(comp, ical.PropDue)
	if err != nil {
		return false
	}
	completed, done, err := ical_moment(comp, ical.PropCompleted)
	if err != nil {
		return false
	}
	created, made, err := ical_moment(comp, ical.PropCreated)
	if err != nil {
		return false
	}
	duration := comp.Props.Get(ical.PropDuration)
	var length time.Duration
	if duration != nil {
		if length, err = duration.Duration(); err != nil {
			return false
		}
	}
	if !started {
		switch {
		case dated:
			return b.before(due) && b.reach(due)
		case done && made:
			return (b.early(created) || b.early(completed)) && (b.reach(created) || b.reach(completed))
		case done:
			return b.early(completed) && b.reach(completed)
		case made:
			return b.after(created)
		}
		return true
	}
	return q.each(comp, start, b.until, func(s time.Time) bool {
		switch {
		case duration != nil:
			finish := s.Add(length)
			return b.early(finish) && (b.after(s) || b.reach(finish))
		case dated:
			finish := s.Add(due.Sub(start))
			return (b.before(finish) || b.early(s)) && (b.after(s) || b.reach(finish))
		}
		return b.early(s) && b.after(s)
	})
}

// journal: an entry's start lies in the range, or a whole day's entry's day
// overlaps it; an entry with no start never does.
func (q *ical_query) journal(comp *ical.Component, b ical_bounds) bool {
	start, present, err := ical_moment(comp, ical.PropDateTimeStart)
	if !present || err != nil {
		return false
	}
	date := comp.Props.Get(ical.PropDateTimeStart).ValueType() == ical.ValueDate
	return q.each(comp, start, b.until, func(s time.Time) bool {
		if date {
			return b.before(s.AddDate(0, 0, 1)) && b.after(s)
		}
		return b.early(s) && b.after(s)
	})
}

// freebusy: the span its start and end give overlaps the range, or with
// neither one of its FREEBUSY periods does.
func (q *ical_query) freebusy(comp *ical.Component, b ical_bounds) bool {
	start, started, err := ical_moment(comp, ical.PropDateTimeStart)
	if err != nil {
		return false
	}
	end, ended, err := ical_moment(comp, ical.PropDateTimeEnd)
	if err != nil {
		return false
	}
	if started && ended {
		return b.early(end) && b.after(start)
	}
	for _, prop := range comp.Props[ical.PropFreeBusy] {
		for _, value := range strings.Split(prop.Value, ",") {
			if s, length, err := ical_period(&prop, value, time.UTC); err == nil && b.before(s.Add(length)) && b.after(s) {
				return true
			}
		}
	}
	return false
}

// alarm: one of its triggers lies in the range. A trigger is a fixed time, or
// a distance from the start, or the end, of each occurrence of the event or
// to-do holding the alarm; with REPEAT and DURATION it goes off again that
// many times, that far apart.
func (q *ical_query) alarm(comp *ical.Component, b ical_bounds) bool {
	trigger := comp.Props.Get(ical.PropTrigger)
	parent := q.parents[comp]
	if trigger == nil || parent == nil || (parent.Name != ical.CompEvent && parent.Name != ical.CompToDo) {
		return false
	}
	repeats, interval := int64(0), time.Duration(0)
	if repeat := comp.Props.Get(ical.PropRepeat); repeat != nil {
		count, err := strconv.ParseInt(strings.TrimSpace(repeat.Value), 10, 64)
		if duration := comp.Props.Get(ical.PropDuration); err == nil && count > 0 && duration != nil {
			if apart, err := duration.Duration(); err == nil && apart > 0 {
				repeats, interval = count, apart
			}
		}
	}
	// fires says one of the triggers that begin at first lies in the range:
	// the first of them at or after the range's start does, before its end.
	fires := func(first time.Time) bool {
		next := int64(0)
		if !b.from.IsZero() && first.Before(b.from) {
			if repeats == 0 {
				return false
			}
			gap := b.from.Sub(first)
			next = int64(gap / interval)
			if gap%interval != 0 {
				next++
			}
			if next > repeats {
				return false
			}
		}
		return b.after(first.Add(time.Duration(next) * interval))
	}
	if !strings.EqualFold(trigger.Params.Get(ical.ParamValue), "DATE-TIME") {
		if offset, err := trigger.Duration(); err == nil {
			return q.relative(parent, offset, strings.EqualFold(trigger.Params.Get(ical.ParamRelated), "END"), b, fires)
		}
	}
	// A fixed time, whether its VALUE parameter says so or not.
	at, err := trigger.DateTime(time.UTC)
	return err == nil && fires(at)
}

// relative tests an alarm set off offset from each occurrence of parent: from
// its start, or, related to the end, from its end, which for a to-do is when
// it is due.
func (q *ical_query) relative(parent *ical.Component, offset time.Duration, end bool, b ical_bounds, fires func(time.Time) bool) bool {
	start, started, err := ical_moment(parent, ical.PropDateTimeStart)
	if err != nil {
		return false
	}
	due, dated, err := ical_moment(parent, ical.PropDue)
	if err != nil {
		return false
	}
	if !started {
		return end && dated && fires(due.Add(offset))
	}
	length := time.Duration(0)
	periods := map[int64]time.Duration{}
	if end {
		if dated {
			length = due.Sub(start)
		} else {
			_, finish, _, err := ical_span(parent, time.UTC)
			if err != nil {
				return false
			}
			length = finish.Sub(start)
			periods = ical_periods(parent, time.UTC)
		}
	}
	// Every trigger of an occurrence is at or after its first, so once an
	// occurrence starts past the range's end less the shortest distance to a
	// first trigger, none of the later ones can reach the range.
	shortest := length
	for _, period := range periods {
		shortest = min(shortest, period)
	}
	limit := b.until
	if !limit.IsZero() {
		limit = limit.Add(-(shortest + offset))
	}
	return q.each(parent, start, limit, func(s time.Time) bool {
		if period, ok := periods[s.Unix()]; ok {
			return fires(s.Add(period + offset))
		}
		return fires(s.Add(length + offset))
	})
}

// each calls visit with the start of each of comp's occurrences, its start
// first, in order, until one answers true, or until they pass limit when it is
// not zero. A series passes over each occurrence an override replaces, as
// ical_instances does. An override's occurrence is its own; one whose range
// is THISANDFUTURE has, besides, each later occurrence of its series until
// another override takes over, moved as it moved its own.
func (q *ical_query) each(comp *ical.Component, start, limit time.Time, visit func(time.Time) bool) bool {
	series, single, futures := q.family(comp)
	if comp.Props.Get(ical.PropRecurrenceID) != nil {
		if visit(start) {
			return true
		}
		var own *ical_future
		for i := range futures {
			if futures[i].comp == comp {
				own = &futures[i]
			}
		}
		if own == nil || series == nil {
			return false
		}
		first, present, err := ical_moment(series, ical.PropDateTimeStart)
		if !present || err != nil {
			return false
		}
		return q.walk(series, first, func(occurrence time.Time) (bool, bool) {
			moved := occurrence.Add(own.shift)
			if ical_governing(futures, occurrence) != own || (!limit.IsZero() && moved.After(limit)) {
				return false, !occurrence.After(own.at)
			}
			return !single[occurrence.Unix()] && visit(moved), true
		})
	}
	return q.walk(comp, start, func(occurrence time.Time) (bool, bool) {
		// From the first time a future override names, every occurrence is
		// one of its, or of a later one's.
		if (!limit.IsZero() && occurrence.After(limit)) || ical_governing(futures, occurrence) != nil {
			return false, false
		}
		if single[occurrence.Unix()] {
			return false, true
		}
		return visit(occurrence), true
	})
}

// walk calls step with each occurrence of comp from start, in order, while
// the steps last: step answers whether the walk has found what it looks for,
// and whether to go on.
func (q *ical_query) walk(comp *ical.Component, start time.Time, step func(time.Time) (bool, bool)) bool {
	set, err := ical_recurrence(comp, start, time.UTC)
	if err != nil {
		return false
	}
	if set == nil {
		found, _ := step(start)
		return found
	}
	next := set.Bounded(q.steps)
	for *q.steps > 0 {
		*q.steps--
		occurrence, ok := next()
		if !ok {
			return false
		}
		found, more := step(occurrence)
		if found || !more {
			return found
		}
	}
	return false
}

// family finds comp's series in its object: the first component beside it
// with its name and UID and no RECURRENCE-ID, and the overrides of that UID,
// sorted by ical_overrides with their times read in UTC.
func (q *ical_query) family(comp *ical.Component) (series *ical.Component, single map[int64]bool, futures []ical_future) {
	parent := q.parents[comp]
	if parent == nil {
		return nil, nil, nil
	}
	uid := ical_text(comp, ical.PropUID)
	var overrides []*ical.Component
	for _, sibling := range parent.Children {
		if sibling.Name != comp.Name || ical_text(sibling, ical.PropUID) != uid {
			continue
		}
		if sibling.Props.Get(ical.PropRecurrenceID) != nil {
			overrides = append(overrides, sibling)
		} else if series == nil {
			series = sibling
		}
	}
	single, futures = ical_overrides(overrides, time.UTC)
	return series, single, futures
}

// ical_summary reads what an app keeps beside the text of a calendar object:
// the columns it lists and prefilters by. A recurring object's finish is 0,
// meaning open-ended, since its last occurrence is a matter of expansion.
func ical_summary(cal *ical.Calendar) Map {
	cal = ical_resolve(cal)
	out := Map{"uid": "", "component": "", "summary": "", "start": int64(0), "finish": int64(0), "allday": false, "recurring": false}
	for _, child := range cal.Children {
		if child.Name != ical.CompEvent && child.Name != ical.CompToDo && child.Name != "VJOURNAL" {
			continue
		}
		if child.Props.Get(ical.PropRecurrenceID) != nil && out["uid"] != "" {
			continue
		}
		out["uid"] = ical_text(child, ical.PropUID)
		out["component"] = child.Name
		out["summary"] = ical_text(child, ical.PropSummary)
		start, finish, allday, err := ical_span(child, time.UTC)
		if err != nil {
			// An object whose start cannot be read would never expand into a
			// listing; refusing it here keeps such an object out of storage.
			return nil
		}
		out["start"] = start.Unix()
		out["finish"] = finish.Unix()
		out["allday"] = allday
		recurring := child.Props.Get(ical.PropRecurrenceRule) != nil || child.Props.Get(ical.PropRecurrenceDates) != nil
		out["recurring"] = recurring
		if recurring {
			out["finish"] = int64(0)
		}
		break
	}
	return out
}

// === Starlark ===

// mochi.ical.parse(text) -> dict | None: Parse iCalendar text into a component
// tree, the VCALENDAR at the top. None when the text does not parse; every
// mochi.ical function reads text over 16 MiB, or with components nested more
// than eight deep, as text that does not parse.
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
// zone?, recurring, exception?, occurrence?, alarms?}; zone is {start, finish},
// the TZID each end of a timed occurrence was written in, "" for UTC and
// floating values. An override, exception, is listed at its own start, and
// occurrence is the start of the occurrence it replaces, read as a start is:
// for a whole-day one, the midnight of its date. With alarms=True, alarms is
// the occurrence's own: its override's when it has one, else the event's, each
// {related, offset} for a trigger relative to the start or end in seconds, or
// {at} for a fixed time. Floating times are read in timezone (IANA name), else
// the user's zone: the timezone preference, or the zone the user's device last
// reported. An event with no UID stands alone, as does a second event sharing
// another's UID; an override belongs to the latest event of its UID. The
// answer holds at most 10,000 occurrences, and the expansion is bounded by
// the work it takes, not only by what it finds: a rule that would take longer
// than that to walk, such as one that never matches, is left out from where
// the bound stops it.
func api_ical_instances(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text, timezone string
	var start, finish int64
	var alarms bool
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "text", &text, "start?", &start, "finish?", &finish, "timezone?", &timezone, "alarms?", &alarms); err != nil {
		return nil, err
	}
	cal, err := ical_decode(text)
	if err != nil {
		return sl_error(fn, "%v", err)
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
	return sl_encode(ical_instances(cal, from, until, loc, alarms)), nil
}

// mochi.ical.summary(text) -> dict | None: What an app keeps beside the text
// of a calendar object: {uid, component, summary, start, finish, allday,
// recurring}, from its first event, task or journal entry. start and finish
// are Unix seconds; a recurring entry's finish is 0, meaning open-ended. The
// same values the CalDAV engine passes to dav/put. None when the text does not
// parse or its first entry has no readable start.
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
