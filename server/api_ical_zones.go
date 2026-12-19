// Mochi server: reading the zones an iCalendar text names that the zone
// database does not know.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/emersion/go-ical"
	sl "go.starlark.net/starlark"
)

// ical_windows maps the zone names Windows writes (Outlook, Exchange) to the
// IANA zone CLDR's windowsZones table gives each as its primary, written under
// its current name. Generated from Go's time/zoneinfo_abbrs_windows.go, which
// is itself generated from that table.
var ical_windows = map[string]string{
	"AUS Central Standard Time":       "Australia/Darwin",
	"AUS Eastern Standard Time":       "Australia/Sydney",
	"Afghanistan Standard Time":       "Asia/Kabul",
	"Alaskan Standard Time":           "America/Anchorage",
	"Aleutian Standard Time":          "America/Adak",
	"Altai Standard Time":             "Asia/Barnaul",
	"Arab Standard Time":              "Asia/Riyadh",
	"Arabian Standard Time":           "Asia/Dubai",
	"Arabic Standard Time":            "Asia/Baghdad",
	"Argentina Standard Time":         "America/Argentina/Buenos_Aires",
	"Astrakhan Standard Time":         "Europe/Astrakhan",
	"Atlantic Standard Time":          "America/Halifax",
	"Aus Central W. Standard Time":    "Australia/Eucla",
	"Azerbaijan Standard Time":        "Asia/Baku",
	"Azores Standard Time":            "Atlantic/Azores",
	"Bahia Standard Time":             "America/Bahia",
	"Bangladesh Standard Time":        "Asia/Dhaka",
	"Belarus Standard Time":           "Europe/Minsk",
	"Bougainville Standard Time":      "Pacific/Bougainville",
	"Canada Central Standard Time":    "America/Regina",
	"Cape Verde Standard Time":        "Atlantic/Cape_Verde",
	"Caucasus Standard Time":          "Asia/Yerevan",
	"Cen. Australia Standard Time":    "Australia/Adelaide",
	"Central America Standard Time":   "America/Guatemala",
	"Central Asia Standard Time":      "Asia/Bishkek",
	"Central Brazilian Standard Time": "America/Cuiaba",
	"Central Europe Standard Time":    "Europe/Budapest",
	"Central European Standard Time":  "Europe/Warsaw",
	"Central Pacific Standard Time":   "Pacific/Guadalcanal",
	"Central Standard Time":           "America/Chicago",
	"Central Standard Time (Mexico)":  "America/Mexico_City",
	"Chatham Islands Standard Time":   "Pacific/Chatham",
	"China Standard Time":             "Asia/Shanghai",
	"Cuba Standard Time":              "America/Havana",
	"Dateline Standard Time":          "Etc/GMT+12",
	"E. Africa Standard Time":         "Africa/Nairobi",
	"E. Australia Standard Time":      "Australia/Brisbane",
	"E. Europe Standard Time":         "Europe/Chisinau",
	"E. South America Standard Time":  "America/Sao_Paulo",
	"Easter Island Standard Time":     "Pacific/Easter",
	"Eastern Standard Time":           "America/New_York",
	"Eastern Standard Time (Mexico)":  "America/Cancun",
	"Egypt Standard Time":             "Africa/Cairo",
	"Ekaterinburg Standard Time":      "Asia/Yekaterinburg",
	"FLE Standard Time":               "Europe/Kyiv",
	"Fiji Standard Time":              "Pacific/Fiji",
	"GMT Standard Time":               "Europe/London",
	"GTB Standard Time":               "Europe/Bucharest",
	"Georgian Standard Time":          "Asia/Tbilisi",
	"Greenland Standard Time":         "America/Nuuk",
	"Greenwich Standard Time":         "Atlantic/Reykjavik",
	"Haiti Standard Time":             "America/Port-au-Prince",
	"Hawaiian Standard Time":          "Pacific/Honolulu",
	"India Standard Time":             "Asia/Kolkata",
	"Iran Standard Time":              "Asia/Tehran",
	"Israel Standard Time":            "Asia/Jerusalem",
	"Jordan Standard Time":            "Asia/Amman",
	"Kaliningrad Standard Time":       "Europe/Kaliningrad",
	"Korea Standard Time":             "Asia/Seoul",
	"Libya Standard Time":             "Africa/Tripoli",
	"Line Islands Standard Time":      "Pacific/Kiritimati",
	"Lord Howe Standard Time":         "Australia/Lord_Howe",
	"Magadan Standard Time":           "Asia/Magadan",
	"Magallanes Standard Time":        "America/Punta_Arenas",
	"Marquesas Standard Time":         "Pacific/Marquesas",
	"Mauritius Standard Time":         "Indian/Mauritius",
	"Middle East Standard Time":       "Asia/Beirut",
	"Montevideo Standard Time":        "America/Montevideo",
	"Morocco Standard Time":           "Africa/Casablanca",
	"Mountain Standard Time":          "America/Denver",
	"Mountain Standard Time (Mexico)": "America/Mazatlan",
	"Myanmar Standard Time":           "Asia/Yangon",
	"N. Central Asia Standard Time":   "Asia/Novosibirsk",
	"Namibia Standard Time":           "Africa/Windhoek",
	"Nepal Standard Time":             "Asia/Kathmandu",
	"New Zealand Standard Time":       "Pacific/Auckland",
	"Newfoundland Standard Time":      "America/St_Johns",
	"Norfolk Standard Time":           "Pacific/Norfolk",
	"North Asia East Standard Time":   "Asia/Irkutsk",
	"North Asia Standard Time":        "Asia/Krasnoyarsk",
	"North Korea Standard Time":       "Asia/Pyongyang",
	"Omsk Standard Time":              "Asia/Omsk",
	"Pacific SA Standard Time":        "America/Santiago",
	"Pacific Standard Time":           "America/Los_Angeles",
	"Pacific Standard Time (Mexico)":  "America/Tijuana",
	"Pakistan Standard Time":          "Asia/Karachi",
	"Paraguay Standard Time":          "America/Asuncion",
	"Qyzylorda Standard Time":         "Asia/Qyzylorda",
	"Romance Standard Time":           "Europe/Paris",
	"Russia Time Zone 10":             "Asia/Srednekolymsk",
	"Russia Time Zone 11":             "Asia/Kamchatka",
	"Russia Time Zone 3":              "Europe/Samara",
	"Russian Standard Time":           "Europe/Moscow",
	"SA Eastern Standard Time":        "America/Cayenne",
	"SA Pacific Standard Time":        "America/Bogota",
	"SA Western Standard Time":        "America/La_Paz",
	"SE Asia Standard Time":           "Asia/Bangkok",
	"Saint Pierre Standard Time":      "America/Miquelon",
	"Sakhalin Standard Time":          "Asia/Sakhalin",
	"Samoa Standard Time":             "Pacific/Apia",
	"Sao Tome Standard Time":          "Africa/Sao_Tome",
	"Saratov Standard Time":           "Europe/Saratov",
	"Singapore Standard Time":         "Asia/Singapore",
	"South Africa Standard Time":      "Africa/Johannesburg",
	"South Sudan Standard Time":       "Africa/Juba",
	"Sri Lanka Standard Time":         "Asia/Colombo",
	"Sudan Standard Time":             "Africa/Khartoum",
	"Syria Standard Time":             "Asia/Damascus",
	"Taipei Standard Time":            "Asia/Taipei",
	"Tasmania Standard Time":          "Australia/Hobart",
	"Tocantins Standard Time":         "America/Araguaina",
	"Tokyo Standard Time":             "Asia/Tokyo",
	"Tomsk Standard Time":             "Asia/Tomsk",
	"Tonga Standard Time":             "Pacific/Tongatapu",
	"Transbaikal Standard Time":       "Asia/Chita",
	"Turkey Standard Time":            "Europe/Istanbul",
	"Turks And Caicos Standard Time":  "America/Grand_Turk",
	"US Eastern Standard Time":        "America/Indiana/Indianapolis",
	"US Mountain Standard Time":       "America/Phoenix",
	"UTC":                             "Etc/UTC",
	"UTC+12":                          "Etc/GMT-12",
	"UTC+13":                          "Etc/GMT-13",
	"UTC-02":                          "Etc/GMT+2",
	"UTC-08":                          "Etc/GMT+8",
	"UTC-09":                          "Etc/GMT+9",
	"UTC-11":                          "Etc/GMT+11",
	"Ulaanbaatar Standard Time":       "Asia/Ulaanbaatar",
	"Venezuela Standard Time":         "America/Caracas",
	"Vladivostok Standard Time":       "Asia/Vladivostok",
	"Volgograd Standard Time":         "Europe/Volgograd",
	"W. Australia Standard Time":      "Australia/Perth",
	"W. Central Africa Standard Time": "Africa/Lagos",
	"W. Europe Standard Time":         "Europe/Berlin",
	"W. Mongolia Standard Time":       "Asia/Hovd",
	"West Asia Standard Time":         "Asia/Tashkent",
	"West Bank Standard Time":         "Asia/Hebron",
	"West Pacific Standard Time":      "Pacific/Port_Moresby",
	"Yakutsk Standard Time":           "Asia/Yakutsk",
	"Yukon Standard Time":             "America/Whitehorse",
}

// ical_seconds reads an iCalendar UTC offset (+0100, -0530, +053000) as
// seconds east of UTC, the inverse of ical_offset.
func ical_seconds(value string) (int, bool) {
	value = strings.TrimSpace(value)
	if len(value) != 5 && len(value) != 7 {
		return 0, false
	}
	sign := 1
	switch value[0] {
	case '+':
	case '-':
		sign = -1
	default:
		return 0, false
	}
	hours, err := strconv.Atoi(value[1:3])
	if err != nil {
		return 0, false
	}
	minutes, err := strconv.Atoi(value[3:5])
	if err != nil {
		return 0, false
	}
	seconds := 0
	if len(value) == 7 {
		if seconds, err = strconv.Atoi(value[5:7]); err != nil {
			return 0, false
		}
	}
	return sign * (hours*3600 + minutes*60 + seconds), true
}

// ical_standard is the offset a VTIMEZONE gives in its standard part, else in
// its first part, seconds east of UTC.
func ical_standard(zone *ical.Component) (int, bool) {
	var first *ical.Component
	for _, part := range zone.Children {
		if part.Props.Get("TZOFFSETTO") == nil {
			continue
		}
		if part.Name == "STANDARD" {
			return ical_seconds(part.Props.Get("TZOFFSETTO").Value)
		}
		if first == nil {
			first = part
		}
	}
	if first == nil {
		return 0, false
	}
	return ical_seconds(first.Props.Get("TZOFFSETTO").Value)
}

// ical_ruled maps each daylight-saving rule a zone ical_windows names keeps
// now (ical_rules) to one of those zones (ical_ruled_build); built the first
// time a calendar defines a zone the database does not know, and again once
// it is an hour old, as go-ical reads the zone database afresh.
var ical_ruled struct {
	sync.Mutex
	zones map[string]string
	built time.Time
}

// ical_changeover is how a zone keeping a yearly rule changes to standard time
// (kind STANDARD) or to daylight saving time (DAYLIGHT): the offsets either
// side, and the month (BYMONTH), weekday (BYDAY, without a plus) and clock
// time, HHMMSS read before the change, it falls on.
type ical_changeover struct {
	kind          string
	before, after int
	month, day    string
	clock         string
}

// at is the instant a change falls on in year, false where it does not fall
// in it, or its month, weekday or clock time is not one this reads: a single
// month, a weekday with its place in the month, the first to the fifth or
// the last to the fifth from last, and HHMMSS.
func (c ical_changeover) at(year int) (int64, bool) {
	month, err := strconv.Atoi(c.month)
	if err != nil || month < 1 || month > 12 || len(c.clock) != 6 {
		return 0, false
	}
	clock, err := strconv.Atoi(c.clock)
	if err != nil || clock < 0 {
		return 0, false
	}
	found := ical_byday_signed.FindStringSubmatch(c.day)
	if found == nil || found[1] == "" {
		return 0, false
	}
	place, err := strconv.Atoi(found[1])
	if err != nil || place == 0 || place > 5 || place < -5 {
		return 0, false
	}
	weekday := 0
	for i, name := range ical_weekdays {
		if name == found[2] {
			weekday = i
		}
	}
	first := time.Date(year, time.Month(month), 1, 0, 0, 0, 0, time.UTC)
	last := first.AddDate(0, 1, -1)
	day := 1 + (weekday-int(first.Weekday())+7)%7 + 7*(place-1)
	if place < 0 {
		day = last.Day() - (int(last.Weekday())-weekday+7)%7 + 7*(place+1)
	}
	if day < 1 || day > last.Day() {
		return 0, false
	}
	local := time.Date(year, time.Month(month), day, clock/10000, clock/100%100, clock%100, 0, time.UTC)
	return local.Unix() - int64(c.before), true
}

// ical_changeovers is the changes a zone keeping a yearly rule makes.
type ical_changeovers []ical_changeover

// text is changes as text that two zones keeping the same rule give alike.
func (c ical_changeovers) text() string {
	words := make([]string, len(c))
	for i, change := range c {
		words[i] = fmt.Sprintf("%s %d %d %s %s %s", change.kind, change.before, change.after, change.month, change.day, change.clock)
	}
	return strings.Join(words, ";")
}

// kept is how many years in a row, back from the one before now's, a zone
// changed as changes do, at their instants and to their offsets, and in no
// other way; counted until the first year it did not, or 1970.
func (c ical_changeovers) kept(loc *time.Location, now time.Time) int {
	kept := 0
	for year := now.Year() - 1; year >= 1970; year-- {
		from := time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)
		found := ical_transitions(loc, from, from.AddDate(1, 0, 0))
		if len(found) != len(c) {
			return kept
		}
		want := map[int64][2]int{}
		for _, change := range c {
			at, ok := change.at(year)
			if !ok {
				return kept
			}
			want[at] = [2]int{change.before, change.after}
		}
		for _, t := range found {
			if offsets, ok := want[t.at.Unix()]; !ok || offsets != [2]int{t.from, t.to} {
				return kept
			}
		}
		kept++
	}
	return kept
}

// ical_rules is the rule a VTIMEZONE keeps now: for its STANDARD and its
// DAYLIGHT part, the change it makes, read from the part of each kind whose
// yearly rule is still in force at now, the latest where several are. False
// for a zone without both, or whose changes no yearly rule describes.
func ical_rules(zone *ical.Component, now time.Time) (ical_changeovers, bool) {
	today := now.UTC().Format("20060102")
	var changes ical_changeovers
	for _, kind := range []string{ical.CompTimezoneStandard, ical.CompTimezoneDaylight} {
		var chosen *ical.Component
		var fields map[string]string
		begins := ""
		for _, part := range zone.Children {
			rule := part.Props.Get(ical.PropRecurrenceRule)
			start := part.Props.Get(ical.PropDateTimeStart)
			if part.Name != kind || rule == nil || start == nil {
				continue
			}
			read := map[string]string{}
			for _, item := range strings.Split(rule.Value, ";") {
				name, value, _ := strings.Cut(item, "=")
				read[strings.ToUpper(strings.TrimSpace(name))] = strings.ToUpper(strings.TrimSpace(value))
			}
			if until := read["UNTIL"]; until != "" && (len(until) < 8 || until[:8] < today) {
				continue
			}
			if read["FREQ"] != "YEARLY" || read["BYMONTH"] == "" || read["BYDAY"] == "" {
				continue
			}
			if chosen == nil || start.Value > begins {
				chosen, fields, begins = part, read, start.Value
			}
		}
		if chosen == nil || len(begins) < 15 || begins[8] != 'T' {
			return nil, false
		}
		from := chosen.Props.Get(ical.PropTimezoneOffsetFrom)
		to := chosen.Props.Get(ical.PropTimezoneOffsetTo)
		if from == nil || to == nil {
			return nil, false
		}
		before, ok := ical_seconds(from.Value)
		after, fine := ical_seconds(to.Value)
		if !ok || !fine {
			return nil, false
		}
		changes = append(changes, ical_changeover{kind: kind, before: before, after: after, month: fields["BYMONTH"], day: strings.TrimPrefix(fields["BYDAY"], "+"), clock: begins[9:15]})
	}
	return changes, true
}

// ical_ruled_build maps each rule a zone ical_windows names keeps at now to
// the zone that kept it the most years before (ical_changeovers.kept), whose
// times before then read as the rule's for longest; and where several kept
// it as long, to the one the first Windows name names, as Windows lists
// Sydney before Hobart and New York before Indianapolis.
func ical_ruled_build(now time.Time) map[string]string {
	windows := map[string]string{}
	for name, zone := range ical_windows {
		if first, ok := windows[zone]; !ok || name < first {
			windows[zone] = name
		}
	}
	type candidate struct {
		zone, windows string
		changes       ical_changeovers
		kept          int
	}
	groups := map[string][]candidate{}
	for zone, name := range windows {
		block, err := ical_timezone(zone, now)
		if err != nil {
			continue
		}
		if changes, ok := ical_rules(block, now); ok {
			key := changes.text()
			groups[key] = append(groups[key], candidate{zone: zone, windows: name, changes: changes})
		}
	}
	zones := map[string]string{}
	for key, group := range groups {
		best := 0
		for i := range group {
			if len(group) > 1 {
				if loc, err := time.LoadLocation(group[i].zone); err == nil {
					group[i].kept = group[i].changes.kept(loc, now)
				}
			}
			if i > 0 && (group[i].kept > group[best].kept || group[i].kept == group[best].kept && group[i].windows < group[best].windows) {
				best = i
			}
		}
		zones[key] = group[best].zone
	}
	return zones
}

// ical_matched is the zone the database knows that keeps the daylight-saving
// rule a VTIMEZONE keeps now, among the zones ical_windows names, which hold
// every rule Windows offers (ical_ruled); false for one keeping a rule none
// of them does, or none at all.
func ical_matched(zone *ical.Component) (string, bool) {
	now := time.Now()
	changes, ok := ical_rules(zone, now)
	if !ok {
		return "", false
	}
	ical_ruled.Lock()
	defer ical_ruled.Unlock()
	if ical_ruled.zones == nil || now.Sub(ical_ruled.built) > time.Hour {
		ical_ruled.zones, ical_ruled.built = ical_ruled_build(now), now
	}
	name, found := ical_ruled.zones[changes.text()]
	return name, found
}

// ical_matcher is ical_matched, as ical_resolve asks it, which a test counts.
var ical_matcher = ical_matched

// ical_loadable reports whether the zone database knows a TZID, in whatever
// case, answered from the zones the times read have loaded, and without a
// lookup for a name no zone source holds.
func ical_loadable(name string) bool {
	if name == "" || name == "Local" {
		return false
	}
	_, err := ical.LoadLocation(name)
	return err == nil
}

// mochi.ical.resolve(text) -> string | None: The text with every zone name the
// zone database cannot load replaced as the times are read: a Windows zone name
// by its IANA zone, a name the text defines with the daylight-saving rule of a
// zone the database knows by that zone, any other name the text defines by its
// times in UTC at that zone's standard offset. The text as given when no name needs replacing; None
// when it does not parse. For handing a client times it can read: the stored
// text keeps the names it was written with.
func api_ical_resolve(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var text string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "text", &text); err != nil {
		return nil, err
	}
	cal, err := ical_decode(text)
	if err != nil {
		return sl.None, nil
	}
	resolved := ical_resolve(cal)
	if resolved == cal {
		return sl.String(text), nil
	}
	// Written unchecked: a calendar that leaves out a property RFC 5545
	// requires, as some writers do, is handed over resolved in the shape it
	// was read.
	var out bytes.Buffer
	if err := ical.NewUncheckedEncoder(&out).Encode(resolved); err != nil {
		return sl.String(text), nil
	}
	return sl.String(out.String()), nil
}

// ical_resolve returns the calendar with every TZID the zone database cannot
// load replaced, for reading its times: a Windows zone name by its IANA zone,
// a name the calendar's own VTIMEZONE defines with a daylight-saving rule a
// zone the database knows keeps now by that zone (ical_matched), and any
// other name by the fixed offset that VTIMEZONE gives it, its local times
// written in UTC instead, so the event keeps its place with its
// daylight-saving shifts approximated. A name with neither is left,
// and its event is refused as before. Each name is looked up once, and a name
// no zone source holds costs no lookup, so every name is judged whatever the
// count or order of the others. The calendar passed in is not changed: when
// anything needs replacing the answer is a copy, made component by component
// rather than written out and read back, which refused a calendar missing a
// property RFC 5545 requires (DTSTAMP, PRODID) and left its names unresolved,
// so the text stored and served keeps the names it was written with.
func ical_resolve(cal *ical.Calendar) *ical.Calendar {
	if cal == nil || cal.Component == nil {
		return cal
	}
	offsets := map[string]int{}
	defined := map[string]*ical.Component{}
	for _, child := range cal.Children {
		if child.Name != ical.CompTimezone {
			continue
		}
		zone := child.Props.Get(ical.PropTimezoneID)
		if zone == nil {
			continue
		}
		if offset, ok := ical_standard(child); ok {
			// The TZID property is text, so a comma in it is escaped; the
			// parameters naming it carry it quoted instead.
			offsets[ical_unescape(zone.Value)] = offset
			defined[ical_unescape(zone.Value)] = child
		}
	}
	// A name the text defines with the daylight-saving rule a zone the
	// database knows keeps now reads as that zone, which keeps its changes,
	// where the offset alone would read summer times an hour out; matched
	// only for a name no zone source loads.
	matched := map[string]string{}
	known := map[string]bool{}
	replace := false
	var scan func(comp *ical.Component)
	scan = func(comp *ical.Component) {
		if comp.Name == ical.CompTimezone {
			return
		}
		for _, props := range comp.Props {
			for _, prop := range props {
				name := prop.Params.Get(ical.ParamTimezoneID)
				if name == "" {
					continue
				}
				loadable, seen := known[name]
				if !seen {
					loadable = ical_loadable(name)
					known[name] = loadable
				}
				if loadable {
					continue
				}
				_, windows := ical_windows[name]
				_, offset := offsets[name]
				if child, ok := defined[name]; ok && !windows {
					if _, done := matched[name]; !done {
						// Empty where none keeps its rule, so a name is
						// matched once however many properties name it.
						matched[name], _ = ical_matcher(child)
					}
				}
				if windows || offset {
					replace = true
				}
			}
		}
		for _, child := range comp.Children {
			scan(child)
		}
	}
	scan(cal.Component)
	if !replace {
		return cal
	}
	copied := &ical.Calendar{Component: ical_copy(cal.Component)}
	var rewrite func(comp *ical.Component)
	rewrite = func(comp *ical.Component) {
		if comp.Name == ical.CompTimezone {
			return
		}
		var started *time.Location
		for key, props := range comp.Props {
			for i := range props {
				prop := &props[i]
				name := prop.Params.Get(ical.ParamTimezoneID)
				if name == "" || known[name] {
					continue
				}
				if zone, ok := ical_windows[name]; ok {
					prop.Params.Set(ical.ParamTimezoneID, zone)
					continue
				}
				if zone := matched[name]; zone != "" {
					prop.Params.Set(ical.ParamTimezoneID, zone)
					continue
				}
				offset, ok := offsets[name]
				if !ok {
					continue
				}
				fixed := time.FixedZone(name, offset)
				value, ok := ical_fixed(prop.Value, fixed)
				if !ok {
					// A value it cannot place keeps the property's zone,
					// whose name no zone source loads, so the event is
					// refused rather than read in a zone it was not
					// written in.
					continue
				}
				prop.Value = value
				prop.Params.Del(ical.ParamTimezoneID)
				if key == ical.PropDateTimeStart && strings.HasSuffix(prop.Value, "Z") {
					started = fixed
				}
			}
			comp.Props[key] = props
		}
		// A start now in UTC takes its rule's end with it: an UNTIL without Z
		// is a time on the start's clock, and a date runs to the end of that
		// day there (ical_recurrence), so each is read at the zone's offset,
		// not in UTC, where it would lose or add the last occurrence.
		if started != nil {
			rules := comp.Props[ical.PropRecurrenceRule]
			for i := range rules {
				rules[i].Value = ical_until_fixed(rules[i].Value, started)
			}
		}
		for _, child := range comp.Children {
			rewrite(child)
		}
	}
	rewrite(copied.Component)
	return copied
}

// ical_fixed is a property's value, a list, with each local date-time in it
// read on fixed's clock and written in UTC instead: a date-time, both ends of
// a period (a duration left as written), while a date, which names no time,
// and a time already in UTC stay as they are. It answers false, and the value
// as written, when any part is none of these, for the property to keep the
// zone it was written in.
func ical_fixed(value string, fixed *time.Location) (string, bool) {
	values := strings.Split(value, ",")
	for j, item := range values {
		head, tail, period := strings.Cut(strings.TrimSpace(item), "/")
		start, ok := ical_fixed_time(head, fixed, !period)
		if !ok {
			return value, false
		}
		if period {
			end := tail
			if !strings.HasPrefix(strings.TrimLeft(tail, "+-"), "P") {
				if end, ok = ical_fixed_time(tail, fixed, false); !ok {
					return value, false
				}
			}
			start += "/" + end
		}
		values[j] = start
	}
	return strings.Join(values, ","), true
}

// ical_fixed_time is one date-time read on fixed's clock and written in UTC,
// one already in UTC as it is, and, where dates are allowed, a date as it is.
func ical_fixed_time(value string, fixed *time.Location, dated bool) (string, bool) {
	if t, err := time.ParseInLocation("20060102T150405", value, fixed); err == nil {
		return t.UTC().Format("20060102T150405Z"), true
	}
	if _, err := time.Parse("20060102T150405Z", value); err == nil {
		return value, true
	}
	if _, err := time.Parse("20060102", value); err == nil && dated {
		return value, true
	}
	return value, false
}

// ical_until_fixed is rule, an RRULE's text, with an UNTIL written without Z
// read on loc's clock and given in UTC form: a date-time as it reads there,
// and a date at the end of that day there. An UNTIL in UTC form, or none, is
// left as it is.
func ical_until_fixed(rule string, loc *time.Location) string {
	parts := strings.Split(rule, ";")
	for i, part := range parts {
		key, value, ok := strings.Cut(part, "=")
		if !ok || !strings.EqualFold(strings.TrimSpace(key), "UNTIL") {
			continue
		}
		value = strings.TrimSpace(value)
		if t, err := time.ParseInLocation("20060102T150405", value, loc); err == nil {
			parts[i] = key + "=" + t.UTC().Format("20060102T150405Z")
		} else if t, err := time.ParseInLocation("20060102", value, loc); err == nil {
			parts[i] = key + "=" + t.Add(24*time.Hour-time.Second).UTC().Format("20060102T150405Z")
		}
	}
	return strings.Join(parts, ";")
}

// ical_copy is a component copied whole, its properties, their parameters
// and its children, so the copy can be changed without changing it.
func ical_copy(comp *ical.Component) *ical.Component {
	copied := &ical.Component{Name: comp.Name, Props: make(ical.Props, len(comp.Props))}
	for key, props := range comp.Props {
		list := make([]ical.Prop, len(props))
		for i, prop := range props {
			params := make(ical.Params, len(prop.Params))
			for name, values := range prop.Params {
				params[name] = append([]string(nil), values...)
			}
			list[i] = ical.Prop{Name: prop.Name, Params: params, Value: prop.Value}
		}
		copied.Props[key] = list
	}
	for _, child := range comp.Children {
		copied.Children = append(copied.Children, ical_copy(child))
	}
	return copied
}
