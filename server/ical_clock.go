// Mochi server: clocks and days for the calendar editor's iCalendar work
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/emersion/go-ical"
)

// The calendar editor's iCalendar work (ical_form.go, ical_series.go,
// ical_move.go) is a port of the web client's, which reads its days and
// clocks through lib/web's locale-format.ts and layout.ts. These are those
// helpers: a day is YYYY-MM-DD as it reads in a named zone, a time of day is
// minutes since midnight, and an instant is unix seconds. Each function says
// which one it ports, so the two can be read side by side.

// ical_fallback is the zone a day or a clock is read in where the zone named
// is empty or not one the zone database knows, as the web reads it in the
// browser's own.
var ical_fallback = time.UTC

// ical_locations caches the location of each zone name that loads. Names
// come from drafts, drops, listings and stored events, any user's, so it
// keeps none that does not load, none spelt otherwise than the zone
// database spells it, though a name loads however its letters are cased,
// and at most ical_locations_maximum, where the database holds a few
// hundred. It is emptied each hour (ical_locations_manager), so a zone the
// zone database has since changed is read again.
var ical_locations sync.Map

// ical_locations_count is how many names ical_locations holds.
var ical_locations_count atomic.Int64

const ical_locations_maximum = 4096

// ical_loader reads a zone from the zone database, as the listing reads the
// zones an event names: go-ical's loader refuses a name no zone source holds
// without looking for it, rather than reading the zone files, so a walk
// asking for one at each of its steps is not held by them, and holds no
// spelling of a name the file system alone finds, as Europe/./London.
var ical_loader = ical.LoadLocation

// ical_unloaded names the zones the zone database holds that the web's does
// not, which it reads as no zone.
var ical_unloaded = map[string]bool{"Factory": true, "Local": true}

// ical_zone_longest is the longest name looked for, twice the zone
// database's longest.
const ical_zone_longest = 64

// ical_location is the zone a name names, nil for none.
func ical_location(zone string) *time.Location {
	if zone == "" || len(zone) > ical_zone_longest || ical_unloaded[zone] {
		return nil
	}
	if found, ok := ical_locations.Load(zone); ok {
		return found.(*time.Location)
	}
	loc, err := ical_loader(zone)
	if err != nil {
		return nil
	}
	// Kept only as the zone database spells it: the loader reads a name in
	// any case, and the spellings of one zone would otherwise fill the cache.
	if loc.String() == zone && ical_locations_count.Load() < ical_locations_maximum {
		if _, loaded := ical_locations.LoadOrStore(zone, loc); !loaded {
			ical_locations_count.Add(1)
		}
	}
	return loc
}

// ical_forget empties the zone cache, as a test does once it changes the
// zone database read.
func ical_forget() {
	ical_locations.Clear()
	ical_locations_count.Store(0)
}

// ical_locations_manager empties the zone cache each hour, as go-ical's
// loader reads each zone again an hour after it last did, so an upgraded
// zone database is seen without a restart and without a clock read on each
// lookup, which a walk makes at every step.
func ical_locations_manager() {
	ical_locations_emptying(time.Tick(time.Hour))
}

// ical_locations_emptying empties the zone cache at each tick, until ticks
// closes.
func ical_locations_emptying(ticks <-chan time.Time) {
	for range ticks {
		ical_forget()
	}
}

// ical_in is the instant at seconds as zone's clock reads it.
func ical_in(seconds int64, zone string) time.Time {
	loc := ical_location(zone)
	if loc == nil {
		loc = ical_fallback
	}
	return time.Unix(seconds, 0).In(loc)
}

// ical_day_in (zonedDay) is the day an instant falls on in zone.
func ical_day_in(seconds int64, zone string) string {
	at := ical_in(seconds, zone)
	return strconv.Itoa(at.Year()) + "-" + ical_pad(int64(at.Month())) + "-" + ical_pad(int64(at.Day()))
}

// ical_minutes_in (zonedMinutes) is the minutes past midnight an instant
// reads in zone.
func ical_minutes_in(seconds int64, zone string) int64 {
	at := ical_in(seconds, zone)
	return int64(at.Hour()*60 + at.Minute())
}

// ical_ahead (zoneOffset) is how far zone runs ahead of UTC at an instant,
// in seconds.
func ical_ahead(seconds int64, zone string) int64 {
	_, offset := ical_in(seconds, zone).Zone()
	return int64(offset)
}

// ical_civil is the instant midnight UTC begins a day, YYYY-MM-DD, as the
// web's Date.UTC reads it: a month or day out of range carries into the
// next, and a year from 0 to 99 is the twentieth century's.
func ical_civil(day string) int64 {
	// A day written YYYY-MM-DD, as days are written here, read without
	// splitting it, as the general reading below reads it.
	if len(day) == 10 && day[4] == '-' && day[7] == '-' {
		digits := func(text string) (int, bool) {
			value := 0
			for i := 0; i < len(text); i++ {
				if text[i] < '0' || text[i] > '9' {
					return 0, false
				}
				value = value*10 + int(text[i]-'0')
			}
			return value, true
		}
		year, a := digits(day[:4])
		month, b := digits(day[5:7])
		date, c := digits(day[8:])
		if a && b && c {
			if year <= 99 {
				year += 1900
			}
			return time.Date(year, time.Month(month), date, 0, 0, 0, 0, time.UTC).Unix()
		}
	}
	parts := strings.Split(day, "-")
	value := func(index int) int {
		if index >= len(parts) {
			return 0
		}
		number := ical_number(parts[index])
		if math.IsNaN(number) || math.IsInf(number, 0) {
			return 0
		}
		return int(number)
	}
	year := value(0)
	if year >= 0 && year <= 99 {
		year += 1900
	}
	return time.Date(year, time.Month(value(1)), value(2), 0, 0, 0, 0, time.UTC).Unix()
}

// ical_at (timestampAt) is the instant a clock reading, minutes past midnight
// on a day, falls at in zone. A reading the clocks skip is read at the offset
// in force before the gap, and one they repeat is the first of the two, as
// RFC 5545 3.3.5 says; minutes outside the day carry into the days beside it.
func ical_at(day string, minutes int64, zone string) int64 {
	wall := ical_civil(day) + minutes*60
	first := wall - ical_ahead(wall, zone)
	second := wall - ical_ahead(first, zone)
	offset := ical_ahead(second, zone)
	if second+offset == wall {
		// A reading the clocks repeat is its first occurrence, which east of
		// UTC second is not: read at the offset in force before the change
		// that began second's, the latest within the 26 hours a change of
		// offset can span.
		start := second - 93600
		if ical_ahead(start, zone) == offset {
			return second
		}
		before := ical_ahead_before(start, second, offset, zone)
		earlier := wall - before
		if earlier < second && earlier+ical_ahead(earlier, zone) == wall {
			return earlier
		}
		return second
	}
	return max(second, wall-offset)
}

// ical_ahead_before (offsetBefore) is the offset in force just before the
// latest change of offset between from, whose offset is not offset, and to,
// whose offset is, found by halving the span to the second.
func ical_ahead_before(from, to, offset int64, zone string) int64 {
	low, high := from, to
	for high-low > 1 {
		middle := ical_floor(low+high, 2)
		if ical_ahead(middle, zone) == offset {
			high = middle
		} else {
			low = middle
		}
	}
	return ical_ahead(low, zone)
}

// ical_aliases is each zone name the web's currentZone reads as another: an
// alias of a zone its time zone map draws, by that zone's name.
var ical_aliases = map[string]string{
	"Africa/Asmera":                    "Africa/Asmara",
	"Africa/Timbuktu":                  "Africa/Bamako",
	"America/Argentina/ComodRivadavia": "America/Argentina/Catamarca",
	"America/Atka":                     "America/Adak",
	"America/Buenos_Aires":             "America/Argentina/Buenos_Aires",
	"America/Catamarca":                "America/Argentina/Catamarca",
	"America/Coral_Harbour":            "America/Atikokan",
	"America/Cordoba":                  "America/Argentina/Cordoba",
	"America/Ensenada":                 "America/Tijuana",
	"America/Fort_Wayne":               "America/Indiana/Indianapolis",
	"America/Godthab":                  "America/Nuuk",
	"America/Indianapolis":             "America/Indiana/Indianapolis",
	"America/Jujuy":                    "America/Argentina/Jujuy",
	"America/Knox_IN":                  "America/Indiana/Knox",
	"America/Louisville":               "America/Kentucky/Louisville",
	"America/Mendoza":                  "America/Argentina/Mendoza",
	"America/Montreal":                 "America/Toronto",
	"America/Nipigon":                  "America/Toronto",
	"America/Pangnirtung":              "America/Iqaluit",
	"America/Porto_Acre":               "America/Rio_Branco",
	"America/Rainy_River":              "America/Winnipeg",
	"America/Rosario":                  "America/Argentina/Cordoba",
	"America/Santa_Isabel":             "America/Tijuana",
	"America/Shiprock":                 "America/Denver",
	"America/Thunder_Bay":              "America/Toronto",
	"America/Virgin":                   "America/St_Thomas",
	"America/Yellowknife":              "America/Edmonton",
	"Antarctica/South_Pole":            "Antarctica/McMurdo",
	"Asia/Ashkhabad":                   "Asia/Ashgabat",
	"Asia/Calcutta":                    "Asia/Kolkata",
	"Asia/Choibalsan":                  "Asia/Ulaanbaatar",
	"Asia/Chongqing":                   "Asia/Shanghai",
	"Asia/Chungking":                   "Asia/Shanghai",
	"Asia/Dacca":                       "Asia/Dhaka",
	"Asia/Harbin":                      "Asia/Shanghai",
	"Asia/Istanbul":                    "Europe/Istanbul",
	"Asia/Kashgar":                     "Asia/Urumqi",
	"Asia/Katmandu":                    "Asia/Kathmandu",
	"Asia/Macao":                       "Asia/Macau",
	"Asia/Rangoon":                     "Asia/Yangon",
	"Asia/Saigon":                      "Asia/Ho_Chi_Minh",
	"Asia/Tel_Aviv":                    "Asia/Jerusalem",
	"Asia/Thimbu":                      "Asia/Thimphu",
	"Asia/Ujung_Pandang":               "Asia/Makassar",
	"Asia/Ulan_Bator":                  "Asia/Ulaanbaatar",
	"Atlantic/Faeroe":                  "Atlantic/Faroe",
	"Atlantic/Jan_Mayen":               "Arctic/Longyearbyen",
	"Australia/ACT":                    "Australia/Sydney",
	"Australia/Canberra":               "Australia/Sydney",
	"Australia/Currie":                 "Australia/Hobart",
	"Australia/LHI":                    "Australia/Lord_Howe",
	"Australia/NSW":                    "Australia/Sydney",
	"Australia/North":                  "Australia/Darwin",
	"Australia/Queensland":             "Australia/Brisbane",
	"Australia/South":                  "Australia/Adelaide",
	"Australia/Tasmania":               "Australia/Hobart",
	"Australia/Victoria":               "Australia/Melbourne",
	"Australia/West":                   "Australia/Perth",
	"Australia/Yancowinna":             "Australia/Broken_Hill",
	"Brazil/Acre":                      "America/Rio_Branco",
	"Brazil/DeNoronha":                 "America/Noronha",
	"Brazil/East":                      "America/Sao_Paulo",
	"Brazil/West":                      "America/Manaus",
	"CET":                              "Europe/Brussels",
	"CST6CDT":                          "America/Chicago",
	"Canada/Atlantic":                  "America/Halifax",
	"Canada/Central":                   "America/Winnipeg",
	"Canada/Eastern":                   "America/Toronto",
	"Canada/Mountain":                  "America/Edmonton",
	"Canada/Newfoundland":              "America/St_Johns",
	"Canada/Pacific":                   "America/Vancouver",
	"Canada/Saskatchewan":              "America/Regina",
	"Canada/Yukon":                     "America/Whitehorse",
	"Chile/Continental":                "America/Santiago",
	"Chile/EasterIsland":               "Pacific/Easter",
	"Cuba":                             "America/Havana",
	"EET":                              "Europe/Athens",
	"EST":                              "America/Panama",
	"EST5EDT":                          "America/New_York",
	"Egypt":                            "Africa/Cairo",
	"Eire":                             "Europe/Dublin",
	"Europe/Belfast":                   "Europe/London",
	"Europe/Busingen":                  "Europe/Zurich",
	"Europe/Kiev":                      "Europe/Kyiv",
	"Europe/Nicosia":                   "Asia/Nicosia",
	"Europe/Tiraspol":                  "Europe/Chisinau",
	"Europe/Uzhgorod":                  "Europe/Kyiv",
	"Europe/Vatican":                   "Europe/Rome",
	"Europe/Zaporozhye":                "Europe/Kyiv",
	"GB":                               "Europe/London",
	"GB-Eire":                          "Europe/London",
	"HST":                              "Pacific/Honolulu",
	"Hongkong":                         "Asia/Hong_Kong",
	"Iceland":                          "Atlantic/Reykjavik",
	"Iran":                             "Asia/Tehran",
	"Israel":                           "Asia/Jerusalem",
	"Jamaica":                          "America/Jamaica",
	"Japan":                            "Asia/Tokyo",
	"Kwajalein":                        "Pacific/Kwajalein",
	"Libya":                            "Africa/Tripoli",
	"MET":                              "Europe/Brussels",
	"MST":                              "America/Phoenix",
	"MST7MDT":                          "America/Denver",
	"Mexico/BajaNorte":                 "America/Tijuana",
	"Mexico/BajaSur":                   "America/Mazatlan",
	"Mexico/General":                   "America/Mexico_City",
	"NZ":                               "Pacific/Auckland",
	"NZ-CHAT":                          "Pacific/Chatham",
	"Navajo":                           "America/Denver",
	"PRC":                              "Asia/Shanghai",
	"PST8PDT":                          "America/Los_Angeles",
	"Pacific/Enderbury":                "Pacific/Kanton",
	"Pacific/Johnston":                 "Pacific/Honolulu",
	"Pacific/Ponape":                   "Pacific/Pohnpei",
	"Pacific/Samoa":                    "Pacific/Pago_Pago",
	"Pacific/Truk":                     "Pacific/Chuuk",
	"Pacific/Yap":                      "Pacific/Chuuk",
	"Poland":                           "Europe/Warsaw",
	"Portugal":                         "Europe/Lisbon",
	"ROC":                              "Asia/Taipei",
	"ROK":                              "Asia/Seoul",
	"Singapore":                        "Asia/Singapore",
	"Turkey":                           "Europe/Istanbul",
	"US/Alaska":                        "America/Anchorage",
	"US/Aleutian":                      "America/Adak",
	"US/Arizona":                       "America/Phoenix",
	"US/Central":                       "America/Chicago",
	"US/East-Indiana":                  "America/Indiana/Indianapolis",
	"US/Eastern":                       "America/New_York",
	"US/Hawaii":                        "Pacific/Honolulu",
	"US/Indiana-Starke":                "America/Indiana/Knox",
	"US/Michigan":                      "America/Detroit",
	"US/Mountain":                      "America/Denver",
	"US/Pacific":                       "America/Los_Angeles",
	"US/Samoa":                         "Pacific/Pago_Pago",
	"W-SU":                             "Europe/Moscow",
	"WET":                              "Europe/Lisbon",
}

// ical_universal names each zone the web resolves to UTC.
var ical_universal = map[string]bool{
	"Etc/GMT": true, "Etc/GMT+0": true, "Etc/GMT-0": true, "Etc/GMT0": true, "Etc/Greenwich": true,
	"Etc/UCT": true, "Etc/UTC": true, "Etc/Universal": true, "Etc/Zulu": true, "GMT": true, "GMT+0": true,
	"GMT-0": true, "GMT0": true, "Greenwich": true, "UCT": true, "UTC": true, "Universal": true, "Zulu": true,
}

// ical_current (currentZone) is a zone's current name, the one the time zone
// map draws it by, so one zone compares equal under whichever name it was
// written: Asia/Kolkata for Asia/Calcutta. Any other name is as it is.
func ical_current(zone string) string {
	if current, ok := ical_aliases[zone]; ok {
		return current
	}
	return zone
}

// ical_regional (regional) is the zone an end written in zone is shown in
// apart from the user's own: zone itself, but "" for none or for any of
// UTC's names, as UTC is how a client writes an instant, not a place's
// clock.
func ical_regional(zone string) string {
	if zone == "" || ical_universal[zone] {
		return ""
	}
	return zone
}

// ical_key (layout.ts's key) is the day an instant at midnight UTC begins.
func ical_key(seconds int64) string {
	at := time.Unix(seconds, 0).UTC()
	return strconv.Itoa(at.Year()) + "-" + ical_pad(int64(at.Month())) + "-" + ical_pad(int64(at.Day()))
}

// ical_add (addDays) is the day count days after day; a negative count
// moves back.
func ical_add(day string, count int64) string {
	return ical_key(ical_civil(day) + count*86400)
}

// ical_between (daysBetween) is the whole days from one day to another,
// negative when to is earlier.
func ical_between(from, to string) int64 {
	return ical_round(float64(ical_civil(to)-ical_civil(from)) / 86400)
}

// ical_covered (coveredDays) is the first and last day an occurrence
// covers: an all-day one by its own date and whole-day count, a timed one by
// the days its instants fall on, each end read by day in its own zone, a
// finish on the stroke of midnight belonging to the day before.
func ical_covered(instance *ical_listed, day func(seconds int64, zone string) string) (string, string) {
	if instance.allday && instance.date != nil && *instance.date != "" {
		days := max(1, ical_round(float64(instance.finish-instance.start)/86400))
		return *instance.date, ical_add(*instance.date, days-1)
	}
	last := max(instance.start, instance.finish-1)
	var opens, closes string
	if instance.zone != nil {
		opens, closes = instance.zone.Start, instance.zone.Finish
	}
	start := day(instance.start, opens)
	finish := day(last, closes)
	if finish < start {
		finish = start
	}
	return start, finish
}

// ical_description (descriptionText) is the text of a description, whether
// it came as HTML or as plain text.
func ical_description(text string) string {
	if html_is(text) {
		return html_text(text)
	}
	return text
}

// === Numbers and text as the web reads them ===

// ical_floor is a divided by b, rounded down, as Math.floor reads it.
func ical_floor(a, b int64) int64 {
	quotient := a / b
	if (a%b != 0) && ((a < 0) != (b < 0)) {
		quotient--
	}
	return quotient
}

// ical_modulo is a modulo b, with b's sign: the seconds past a minute of a
// negative instant are positive.
func ical_modulo(a, b int64) int64 {
	return ((a % b) + b) % b
}

// ical_round rounds half up, as Math.round does.
func ical_round(value float64) int64 {
	return int64(math.Floor(value + 0.5))
}

// ical_space is whitespace as the web's trim and \s read it.
func ical_space(r rune) bool {
	switch r {
	case '\t', '\n', '\v', '\f', '\r', ' ', 0xa0, 0x1680, 0x2028, 0x2029, 0x202f, 0x205f, 0x3000, 0xfeff:
		return true
	}
	return r >= 0x2000 && r <= 0x200a
}

// ical_trim is text without the whitespace at either end.
func ical_trim(text string) string {
	return strings.TrimFunc(text, ical_space)
}

// ical_spaced is whether text holds whitespace.
func ical_spaced(text string) bool {
	return strings.IndexFunc(text, ical_space) >= 0
}

var ical_decimal = regexp.MustCompile(`^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$`)
var ical_radix = regexp.MustCompile(`^0([xX][0-9a-fA-F]+|[oO][0-7]+|[bB][01]+)$`)

// ical_number is text read as a number, as the web's Number reads it: blank
// is 0, and text that is not a number is NaN.
func ical_number(text string) float64 {
	text = ical_trim(text)
	// Digits alone, as the days and times a walk reads at each step are,
	// read without the patterns below: fifteen or fewer are a whole number
	// a float holds exactly, as ParseFloat reads them.
	if len(text) > 0 && len(text) <= 15 {
		whole := int64(0)
		digits := true
		for i := 0; i < len(text); i++ {
			if text[i] < '0' || text[i] > '9' {
				digits = false
				break
			}
			whole = whole*10 + int64(text[i]-'0')
		}
		if digits {
			return float64(whole)
		}
	}
	switch text {
	case "":
		return 0
	case "Infinity", "+Infinity":
		return math.Inf(1)
	case "-Infinity":
		return math.Inf(-1)
	}
	if ical_decimal.MatchString(text) {
		value, _ := strconv.ParseFloat(text, 64)
		return value
	}
	if ical_radix.MatchString(text) {
		base := map[byte]int{'x': 16, 'X': 16, 'o': 8, 'O': 8, 'b': 2, 'B': 2}[text[1]]
		value, err := strconv.ParseUint(text[2:], base, 64)
		if err != nil {
			return math.Inf(1)
		}
		return float64(value)
	}
	return math.NaN()
}

// ical_string is a number as the web writes it in text.
func ical_string(value float64) string {
	switch {
	case math.IsNaN(value):
		return "NaN"
	case math.IsInf(value, 1):
		return "Infinity"
	case math.IsInf(value, -1):
		return "-Infinity"
	case value == 0:
		return "0"
	}
	size := math.Abs(value)
	if size >= 1e-6 && size < 1e21 {
		return strconv.FormatFloat(value, 'f', -1, 64)
	}
	text := strconv.FormatFloat(value, 'e', -1, 64)
	mantissa, exponent, _ := strings.Cut(text, "e")
	sign := exponent[0]
	exponent = strings.TrimLeft(exponent[1:], "0")
	return mantissa + "e" + string(sign) + exponent
}

// ical_integer is whether a number is a whole one.
func ical_integer(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0) && value == math.Trunc(value)
}

// ical_numbers is a comma-separated list read as numbers.
func ical_numbers(list string) []float64 {
	parts := strings.Split(list, ",")
	out := make([]float64, len(parts))
	for i, part := range parts {
		out[i] = ical_number(part)
	}
	return out
}

// ical_holds is whether a list of numbers holds a value.
func ical_holds(list []float64, value float64) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}
