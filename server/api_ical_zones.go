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
	"strconv"
	"strings"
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
// by its IANA zone, any other name the text defines by its times in UTC at that
// zone's standard offset. The text as given when no name needs replacing; None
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
// and any other name by the fixed offset the calendar's own VTIMEZONE gives
// it, its local times written in UTC instead, so the event keeps its place
// with its daylight-saving shifts approximated. A name with neither is left,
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
		}
	}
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
				_, defined := offsets[name]
				if windows || defined {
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
