// Mochi server: the calendar editor's reading and moving of repeat rules
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The rule half of the port of the web client's lib/ical.ts (see
// ical_form.go): whether a rule gives an occurrence, how its days and times
// move with its series, and where it goes on.

// ical_verdict is an answer a rule may not give: yes, no, or unread for a
// rule the question cannot be put to.
type ical_verdict int8

const (
	ical_unread ical_verdict = iota
	ical_yes
	ical_no
)

// ical_verdict_of is a yes or no.
func ical_verdict_of(value bool) ical_verdict {
	if value {
		return ical_yes
	}
	return ical_no
}

// ical_times (TIMES) is the parts of a rule naming times of day, with the
// seconds each counts in and how many there are.
var ical_times = []struct {
	name string
	size int64
	most int64
}{
	{"BYHOUR", 3600, 24},
	{"BYMINUTE", 60, 60},
	{"BYSECOND", 1, 60},
}

// ical_time_named is whether a part's name names a time of day.
func ical_time_named(name string) bool {
	return name == "BYHOUR" || name == "BYMINUTE" || name == "BYSECOND"
}

// ical_steps is the seconds a rule repeating more often than daily steps
// by, 0 for any other.
func ical_steps(frequency string) int64 {
	switch frequency {
	case "HOURLY":
		return 3600
	case "MINUTELY":
		return 60
	case "SECONDLY":
		return 1
	}
	return 0
}

// ical_entries is a rule's parts by name, in the order first named, a later
// part of a name over an earlier one, as a Map built from them has them.
type ical_entries struct {
	names  []string
	values map[string]string
}

// set names a part.
func (e *ical_entries) set(name, value string) {
	if _, ok := e.values[name]; !ok {
		e.names = append(e.names, name)
	}
	e.values[name] = value
}

// get is a part's value.
func (e *ical_entries) get(name string) (string, bool) {
	value, ok := e.values[name]
	return value, ok
}

// remove takes a part away, answering whether it was there.
func (e *ical_entries) remove(name string) bool {
	if _, ok := e.values[name]; !ok {
		return false
	}
	delete(e.values, name)
	for i, held := range e.names {
		if held == name {
			e.names = append(e.names[:i:i], e.names[i+1:]...)
			break
		}
	}
	return true
}

// ical_pair_split is a part's name and value as destructuring its split at
// each "=" reads them: the text before the first and between the first and
// the second.
func ical_pair_split(part string) (string, string) {
	pieces := strings.Split(part, "=")
	if len(pieces) < 2 {
		return pieces[0], ""
	}
	return pieces[0], pieces[1]
}

// ical_split_entries reads a rule's parts as gives and generates read them:
// each name and value trimmed and in capitals.
func ical_split_entries(rule string) *ical_entries {
	out := &ical_entries{values: map[string]string{}}
	for _, part := range strings.Split(rule, ";") {
		name, value := ical_pair_split(part)
		out.set(strings.ToUpper(ical_trim(name)), strings.ToUpper(ical_trim(value)))
	}
	return out
}

// ical_named_part is a part's name as most of the rule logic reads it: the
// text before its first "=", trimmed and in capitals.
func ical_named_part(part string) string {
	name, _ := ical_pair_split(part)
	return strings.ToUpper(ical_trim(name))
}

var ical_byday_value = regexp.MustCompile(`^([+-]?\d{1,2})?(SU|MO|TU|WE|TH|FR|SA)$`)

// ical_weekday (weekdayOf) is the weekday of a day, 0 for Sunday.
func ical_weekday(day string) int64 {
	return int64(time.Unix(ical_civil(day), 0).UTC().Weekday())
}

// ical_month_length is the days in a month, January being 1.
func ical_month_length(year, month int64) int64 {
	return int64(time.Unix(ical_moment_utc(int(year), int(month)+1, 0, 0, 0, 0), 0).UTC().Day())
}

// ical_day_numbers is a day, YYYY-MM-DD, read as its numbers.
func ical_day_numbers(day string) []float64 {
	pieces := strings.Split(day, "-")
	out := make([]float64, len(pieces))
	for i, piece := range pieces {
		out[i] = ical_number(piece)
	}
	for len(out) < 3 {
		out = append(out, math.NaN())
	}
	return out
}

// ical_rule_maximum is the longest rule the calendar editor reads, ten times
// the longest any calendar client writes: one longer does not read as a
// rule, so no work on it grows with what a client or a feed stores.
const ical_rule_maximum = 1024

// ical_set is a list of numbers as a set, as ical_holds reads the list: a
// value is held where one equals it, so NaN never is.
type ical_set map[float64]bool

// ical_set_of is a list's set.
func ical_set_of(values []float64) ical_set {
	out := ical_set{}
	for _, value := range values {
		if !math.IsNaN(value) {
			out[value] = true
		}
	}
	return out
}

// ical_nth is a weekday a rule names, 0 for Sunday, with which such weekday
// of its month or year it is, 0 for every one.
type ical_nth struct {
	weekday int64
	nth     float64
}

// ical_monthdays is the days of the month a rule names, as generates reads
// them: a day is one where a value is its date, or where a value below 0 is
// its date counted from its month's end, length+n+1. A whole value counts
// so exactly, and is held by itself; any other is held by the date it
// counts to in a month of each length, 28 to 31 days.
type ical_monthdays struct {
	dates  ical_set
	ends   ical_set
	others map[[2]float64]bool
}

// ical_monthdays_of is a rule's days of the month.
func ical_monthdays_of(values []float64) ical_monthdays {
	out := ical_monthdays{dates: ical_set_of(values), ends: ical_set{}, others: map[[2]float64]bool{}}
	for _, n := range values {
		if !(n < 0) {
			continue
		}
		if ical_integer(n) && n > -(1<<53) {
			out.ends[n] = true
			continue
		}
		for length := 28.0; length <= 31; length++ {
			out.others[[2]float64{length, length + n + 1}] = true
		}
	}
	return out
}

// holds is whether the rule names the day of the month date, of a month
// length days long.
func (m ical_monthdays) holds(date, length float64) bool {
	return m.dates[date] || m.ends[date-length-1] || m.others[[2]float64{length, date}]
}

// ical_calendar is a rule read as generates reads it, once, for each day it is
// asked about: the months, days of the month and weekdays it names each a
// set, so a day's question does not grow with the rule.
type ical_calendar struct {
	// unread is a rule naming week numbers, days of the year, set positions
	// or times of day; strange, one naming a weekday it does not read.
	unread    bool
	strange   bool
	frequency string
	interval  float64
	weekly    bool
	weekdays  map[ical_nth]bool
	monthly   bool
	months    ical_set
	dated     bool
	monthdays ical_monthdays
	// week is the weekday its weeks begin on, WKST, Monday where it names
	// none.
	week int64
	// The first day last asked from, as each day a walk asks about is, read
	// once: where it begins, its numbers, its weekday, and the start of its
	// week.
	first   string
	begun   bool
	opening int64
	opens   []float64
	weekday int64
	back    string
}

// begin reads the first day a day is asked about from, where it is not the
// one last asked from.
func (d *ical_calendar) begin(first string) {
	if d.begun && d.first == first {
		return
	}
	d.begun, d.first = true, first
	d.opening = ical_civil(first)
	d.opens = ical_day_numbers(first)
	d.weekday = ical_weekday(first)
	d.back = ical_add(first, -((d.weekday - d.week + 7) % 7))
}

// ical_calendar_of reads a rule as generates reads it: one too long to read
// (ical_rule_maximum) reads as none.
func ical_calendar_of(rule string) *ical_calendar {
	if len(rule) > ical_rule_maximum {
		return &ical_calendar{unread: true}
	}
	return ical_calendar_read(ical_split_entries(rule))
}

// ical_calendar_read reads a rule's parts as generates reads them.
func ical_calendar_read(parts *ical_entries) *ical_calendar {
	out := &ical_calendar{}
	for _, name := range []string{"BYWEEKNO", "BYYEARDAY", "BYSETPOS", "BYHOUR", "BYMINUTE", "BYSECOND"} {
		if _, ok := parts.get(name); ok {
			out.unread = true
			return out
		}
	}
	list := func(name string) ([]string, bool) {
		value, ok := parts.get(name)
		if !ok {
			return nil, false
		}
		var items []string
		for _, item := range strings.Split(value, ",") {
			if item != "" {
				items = append(items, item)
			}
		}
		return items, true
	}
	numbers := func(name string) ([]float64, bool) {
		items, ok := list(name)
		if !ok {
			return nil, false
		}
		values := make([]float64, len(items))
		for i, item := range items {
			values[i] = ical_number(item)
		}
		return values, true
	}
	tokens, weekly := list("BYDAY")
	out.weekly = weekly
	out.weekdays = map[ical_nth]bool{}
	for _, token := range tokens {
		match := ical_byday_value.FindStringSubmatch(token)
		if match == nil {
			out.strange = true
			break
		}
		nth := 0.0
		if match[1] != "" {
			nth = ical_number(match[1])
		}
		out.weekdays[ical_nth{weekday: ical_weekday_index(match[2]), nth: nth}] = true
	}
	months, monthly := numbers("BYMONTH")
	out.monthly, out.months = monthly, ical_set_of(months)
	monthdays, dated := numbers("BYMONTHDAY")
	out.dated, out.monthdays = dated, ical_monthdays_of(monthdays)
	out.frequency, _ = parts.get("FREQ")
	interval := 1.0
	if text, ok := parts.get("INTERVAL"); ok {
		interval = ical_number(text)
	}
	if math.IsNaN(interval) || interval == 0 {
		interval = 1
	}
	out.interval = math.Max(1, interval)
	start := "MO"
	if text, ok := parts.get("WKST"); ok {
		start = text
	}
	out.week = ical_weekday_index(start)
	return out
}

// generates (generates) is whether the series whose rule was read and whose
// first day is first has an occurrence on day, both on the clock it repeats
// on: by its frequency and interval counted from the first day, and by the
// months, days of the month and weekdays the rule names, or the first day's
// where it names none (RFC 5545 3.3.10). Unread for a rule naming week
// numbers, days of the year, set positions or times of day.
func (d *ical_calendar) generates(first, day string) ical_verdict {
	if d.unread {
		return ical_unread
	}
	d.begin(first)
	// ical_between from first, read once.
	began := ical_round(float64(ical_civil(day)-d.opening) / 86400)
	if began < 0 {
		return ical_no
	}
	if d.strange {
		return ical_unread
	}
	numbered := ical_day_numbers(day)
	year, month, date := numbered[0], numbered[1], numbered[2]
	opens := d.opens
	weekday := ical_weekday(day)
	length := float64(ical_month_length(int64(year), int64(month)))
	if d.monthly && !d.months[month] {
		return ical_no
	}
	if d.dated && !d.monthdays.holds(date, length) {
		return ical_no
	}
	if d.weekly {
		// Which such weekday of the month, or of the year for a yearly rule
		// naming no month, from its start and from its end.
		yearly := d.frequency == "YEARLY" && !d.monthly
		position, count := date, length
		if yearly {
			opening := ical_string(year) + "-01-01"
			position = float64(ical_between(opening, day) + 1)
			count = float64(ical_between(opening, ical_string(year+1)+"-01-01"))
		}
		forward := math.Floor((position-1)/7) + 1
		backward := -(math.Floor((count-position)/7) + 1)
		counted := d.frequency == "MONTHLY" || d.frequency == "YEARLY"
		// Every such weekday, or, counted, this one from the start or the
		// end; neither is ever 0.
		named := d.weekdays[ical_nth{weekday: weekday}] ||
			(counted && (d.weekdays[ical_nth{weekday: weekday, nth: forward}] || d.weekdays[ical_nth{weekday: weekday, nth: backward}]))
		if !named {
			return ical_no
		}
	}
	switch d.frequency {
	case "DAILY":
		return ical_verdict_of(math.Mod(float64(began), d.interval) == 0)
	case "WEEKLY":
		// Weeks counted from the week the first day falls in, each beginning
		// on WKST.
		back := ical_add(day, -((weekday - d.week + 7) % 7))
		weeks := float64(ical_between(d.back, back)) / 7
		if math.Mod(weeks, d.interval) != 0 {
			return ical_no
		}
		if d.weekly {
			return ical_yes
		}
		return ical_verdict_of(weekday == d.weekday)
	case "MONTHLY":
		if math.Mod((year-opens[0])*12+month-opens[1], d.interval) != 0 {
			return ical_no
		}
		if d.weekly || d.dated {
			return ical_yes
		}
		return ical_verdict_of(date == opens[2])
	case "YEARLY":
		if math.Mod(year-opens[0], d.interval) != 0 {
			return ical_no
		}
		if d.weekly || d.dated {
			return ical_yes
		}
		return ical_verdict_of((d.monthly || month == opens[1]) && date == opens[2])
	}
	return ical_unread
}

// ical_pattern is a rule read once for the questions gives puts to it, as a
// walk puts them at each of its steps: the times of day it names each a set,
// and its days as generates reads them (ical_calendar), so a step's work does
// not grow with the rule's length.
type ical_pattern struct {
	// unread is a rule of a frequency gives does not read, or one too long
	// to read (ical_rule_maximum).
	unread bool
	step   int64
	// times is each part naming times of day, nil for one it does not name.
	times [3]ical_set
	// interval is the steps of one more often than daily.
	interval  float64
	positions bool
	days      *ical_calendar
	// The start last asked from, as a walk asks from one at each step, and
	// its day, read once.
	first   int64
	begun   bool
	opening string
}

// ical_gives (gives) is whether the series whose rule is rule and whose
// start reads first has an occurrence at the reading at, both as
// ical_reading counts them: on its day (generates), at the time of day the
// rule names, or the start's where it names none; for one more often than
// daily, on its steps from its start, at every hour, minute or second it
// steps by where it names none. Unread for a rule it does not read, one
// whose days it does not, though one naming positions has none on a day it
// would not have without them.
func ical_gives(rule string, first, at int64) ical_verdict {
	return ical_pattern_read(rule).gives(first, at)
}

// ical_pattern_read reads a rule as gives reads it.
func ical_pattern_read(rule string) *ical_pattern {
	if len(rule) > ical_rule_maximum {
		return &ical_pattern{unread: true}
	}
	parts := ical_split_entries(rule)
	frequency, _ := parts.get("FREQ")
	out := &ical_pattern{step: ical_steps(frequency)}
	if frequency != "DAILY" && frequency != "WEEKLY" && frequency != "MONTHLY" && frequency != "YEARLY" && out.step == 0 {
		out.unread = true
		return out
	}
	for i, unit := range ical_times {
		if text, ok := parts.get(unit.name); ok {
			out.times[i] = ical_set_of(ical_numbers(text))
		}
		parts.remove(unit.name)
	}
	// One more often than daily steps every so many hours, minutes or
	// seconds from its start, on any day the rest of it names, as a daily
	// rule names them.
	if out.step != 0 {
		interval := 1.0
		if text, ok := parts.get("INTERVAL"); ok {
			interval = ical_number(text)
		}
		if math.IsNaN(interval) || interval == 0 {
			interval = 1
		}
		out.interval = math.Max(1, interval)
		parts.remove("INTERVAL")
		parts.set("FREQ", "DAILY")
	}
	out.positions = parts.remove("BYSETPOS")
	out.days = ical_calendar_read(parts)
	return out
}

// gives is ical_gives of the rule read.
func (p *ical_pattern) gives(first, at int64) ical_verdict {
	if p.unread {
		return ical_unread
	}
	for i, unit := range ical_times {
		value := func(clock int64) float64 {
			return float64(ical_modulo(clock, 86400) / unit.size % unit.most)
		}
		// A part it does not name is its start's, but every value where it
		// steps by that part or a smaller one, as an hourly rule's hours.
		if p.times[i] != nil {
			if !p.times[i][value(at)] {
				return ical_no
			}
		} else if !(p.step != 0 && unit.size >= p.step) && value(at) != value(first) {
			return ical_no
		}
	}
	if p.step != 0 {
		taken := ical_floor(at, p.step) - ical_floor(first, p.step)
		if taken < 0 || math.Mod(float64(taken), p.interval) != 0 {
			return ical_no
		}
	}
	if !p.begun || p.first != first {
		p.begun, p.first = true, first
		p.opening, _ = ical_parted(first)
	}
	day, _ := ical_parted(at)
	found := p.days.generates(p.opening, day)
	if found == ical_yes && p.positions {
		return ical_unread
	}
	return found
}

// ical_minutely (minutely) is whether the series whose rule is rule and
// whose start reads first gives the date at the reading at, judged to the
// minute: at the start's seconds (gives), so a date listed at seconds past a
// minute the rule gives is the rule's own.
func ical_minutely(rule string, first, at int64) ical_verdict {
	return ical_pattern_read(rule).minutely(first, at)
}

// minutely is ical_minutely of the rule read.
func (p *ical_pattern) minutely(first, at int64) ical_verdict {
	return p.gives(first, at-ical_modulo(at, 60)+ical_modulo(first, 60))
}

var ical_count_part = regexp.MustCompile(`(?i)(?:^|;)` + ical_spacing + `*COUNT=(\d+)`)

// ical_spacing is a character class of whitespace as the web's \s reads it.
const ical_spacing = `[\t\n\v\f\r \x{a0}\x{1680}\x{2000}-\x{200a}\x{2028}\x{2029}\x{202f}\x{205f}\x{3000}\x{feff}]`

// ical_limit (limit) is the COUNT of a rule, false for one without.
func ical_limit(rule string) (float64, bool) {
	match := ical_count_part.FindStringSubmatch(rule)
	if match == nil {
		return 0, false
	}
	return ical_number(match[1]), true
}

var ical_count_whole = regexp.MustCompile(`(?i)^COUNT=(\d+)$`)

// ical_raised (raised) is a rule with its COUNT, where it has one, letting
// one more in.
func ical_raised(rule string) string {
	parts := strings.Split(rule, ";")
	for i, part := range parts {
		if count := ical_count_whole.FindStringSubmatch(ical_trim(part)); count != nil {
			parts[i] = "COUNT=" + ical_string(ical_number(count[1])+1)
		}
	}
	return strings.Join(parts, ";")
}

// ical_frequency (frequencyOf) is the frequency a rule names, in capitals:
// "" for none.
func ical_frequency(rule string) string {
	for _, part := range strings.Split(rule, ";") {
		if ical_named_part(part) == "FREQ" {
			return strings.ToUpper(ical_trim(part[strings.Index(part, "=")+1:]))
		}
	}
	return ""
}

var ical_signed_whole = regexp.MustCompile(`^[+-]?\d+$`)
var ical_unsigned_whole = regexp.MustCompile(`^\d+$`)

// ical_meaning (meaning) is what a rule gives, as text two rules giving the
// same share: its frequency, its interval, one where it names none, and
// each part picking days or times, its values in order. Its end and week
// start are left out.
func ical_meaning(rule string) string {
	fields := &ical_entries{values: map[string]string{}}
	fields.set("INTERVAL", "1")
	for _, part := range strings.Split(rule, ";") {
		at := strings.Index(part, "=")
		if at <= 0 {
			continue
		}
		name := strings.ToUpper(ical_trim(part[:at]))
		if name != "FREQ" && name != "INTERVAL" && !strings.HasPrefix(name, "BY") {
			continue
		}
		values := strings.Split(part[at+1:], ",")
		for i, item := range values {
			item = strings.ToUpper(ical_trim(item))
			if ical_signed_whole.MatchString(item) {
				item = ical_string(ical_number(item))
			}
			values[i] = item
		}
		sort.Strings(values)
		fields.set(name, strings.Join(values, ","))
	}
	names := append([]string{}, fields.names...)
	sort.Strings(names)
	out := make([]string, len(names))
	for i, name := range names {
		out[i] = name + "=" + fields.values[name]
	}
	return strings.Join(out, ";")
}

var ical_byday_signed = regexp.MustCompile(`^([+-]?\d+)?(SU|MO|TU|WE|TH|FR|SA)$`)

// ical_times_maximum is the most times of day a rule may name: one a
// minute, as combinations of the hours, minutes and seconds it lists.
const ical_times_maximum = 1440

// ical_crowded is whether the lists of hours, minutes and seconds a rule
// names (ical_named_times), nil for one it does not, name times no series
// has: more than ical_times_maximum combinations of them. A walk or a move
// builds every combination, which grow as the cube of the lists, so a rule
// naming such lists is refused before any is built.
func ical_crowded(lists ...[]float64) bool {
	combinations := 1
	for _, list := range lists {
		if list == nil {
			continue
		}
		if len(list) > ical_times_maximum {
			return true
		}
		combinations *= len(list)
		if combinations > ical_times_maximum {
			return true
		}
	}
	return false
}

// ical_named_times is the lists of hours, minutes and seconds a rule's parts
// name, read by value from a part's name, nil for one it does not name; each
// value once, in the order first named, as a value named twice gives its
// times once.
func ical_named_times(value func(name string) (string, bool)) [][]float64 {
	lists := make([][]float64, len(ical_times))
	for i, unit := range ical_times {
		text, ok := value(unit.name)
		if !ok {
			continue
		}
		lists[i] = []float64{}
		seen := ical_set{}
		unnumbered := false
		for _, number := range ical_numbers(text) {
			if math.IsNaN(number) {
				if unnumbered {
					continue
				}
				unnumbered = true
			} else {
				if seen[number] {
					continue
				}
				seen[number] = true
			}
			lists[i] = append(lists[i], number)
		}
	}
	return lists
}

// ical_malformed (malformed) is whether a rule does not read as a rule: one
// with a space within it, naming no frequency or one not of the seven, with
// an empty item in a list, a number that is not a whole number, or that is
// out of its part's range, or a weekday it does not know. An empty part
// names nothing. A move of its series is refused. So is one longer than
// ical_rule_maximum, and one naming times of day no series has
// (ical_crowded).
func ical_malformed(rule string) bool {
	if len(rule) > ical_rule_maximum || ical_spaced(ical_trim(rule)) {
		return true
	}
	fields := map[string]string{}
	for _, part := range strings.Split(ical_trim(rule), ";") {
		if part == "" {
			continue
		}
		at := strings.Index(part, "=")
		if at <= 0 {
			return true
		}
		fields[strings.ToUpper(part[:at])] = strings.ToUpper(part[at+1:])
	}
	switch fields["FREQ"] {
	case "SECONDLY", "MINUTELY", "HOURLY", "DAILY", "WEEKLY", "MONTHLY", "YEARLY":
	default:
		return true
	}
	// Each numbered part's least and most, and whether it counts from the end.
	ranges := []struct {
		name        string
		least, most float64
		signed      bool
	}{
		{"BYHOUR", 0, 23, false},
		{"BYMINUTE", 0, 59, false},
		{"BYSECOND", 0, 59, false},
		{"BYMONTH", 1, 12, false},
		{"BYMONTHDAY", 1, 31, true},
		{"BYYEARDAY", 1, 366, true},
		{"BYWEEKNO", 1, 53, true},
		{"BYSETPOS", 1, 366, true},
	}
	for _, limits := range ranges {
		value, ok := fields[limits.name]
		if !ok {
			continue
		}
		for _, item := range strings.Split(value, ",") {
			pattern := ical_unsigned_whole
			if limits.signed {
				pattern = ical_signed_whole
			}
			if !pattern.MatchString(item) {
				return true
			}
			size := math.Abs(ical_number(item))
			if size < limits.least || size > limits.most {
				return true
			}
		}
	}
	if byday, ok := fields["BYDAY"]; ok {
		for _, item := range strings.Split(byday, ",") {
			match := ical_byday_signed.FindStringSubmatch(item)
			if match == nil {
				return true
			}
			nth := 1.0
			if match[1] != "" {
				nth = math.Abs(ical_number(match[1]))
			}
			if nth < 1 || nth > 53 {
				return true
			}
		}
	}
	if week, ok := fields["WKST"]; ok && ical_weekday_index(week) < 0 {
		return true
	}
	for _, name := range []string{"INTERVAL", "COUNT"} {
		if value, ok := fields[name]; ok && (!ical_unsigned_whole.MatchString(value) || ical_number(value) < 1) {
			return true
		}
	}
	return ical_crowded(ical_named_times(func(name string) (string, bool) {
		value, ok := fields[name]
		return value, ok
	})...)
}

// ical_daylong (daylong) is a rule for a series made all day from one whose
// start reads start: without the times of day it names where they name the
// start's own alone, as a rule of whole days names none (RFC 5545 3.3.10);
// false where it names other times, or repeats more often than daily, which
// no series of whole days can. Without start, as for one begun at a date
// listed at another time, its own time is the rule's, which each part must
// then name alone.
func ical_daylong(rule string, start *int64) (string, bool) {
	if ical_steps(ical_frequency(rule)) != 0 {
		return "", false
	}
	parts := strings.Split(rule, ";")
	for _, unit := range ical_times {
		var part string
		found := false
		for _, item := range parts {
			if ical_named_part(item) == unit.name {
				part, found = item, true
				break
			}
		}
		if !found {
			continue
		}
		values := ical_numbers(part[strings.Index(part, "=")+1:])
		own := values[0]
		if start != nil {
			own = float64(ical_modulo(*start, 86400) / unit.size % unit.most)
		}
		for _, value := range values {
			if value != own {
				return "", false
			}
		}
	}
	var out []string
	for _, part := range parts {
		if !ical_time_named(ical_named_part(part)) {
			out = append(out, part)
		}
	}
	return strings.Join(out, ";"), true
}

// ical_clocking (clocking) is a rule with the times of day it names moved as
// far as its series' start moves, from the reading from to to, so each
// occurrence moves with it. A part it does not name is that of start, the
// reading its series' start is written at, and then of to; it is named where
// to would not give it. False where the times it would name cannot say so:
// where one lands on another day than from does while the rule picks its
// days, or where the moved times are not each hour at each minute and second
// it names: the move is then refused. A daily rule picking no days gives
// each time every day, so a time moved past midnight is its next day's. One
// repeating more often than daily gives every value of a part it does not
// name where it steps by that part or a smaller one, names none it did not,
// keeps its times on the steps it counts from its start, and is as it is
// moved whole days.
func ical_clocking(rule string, from, to, start int64) (string, bool) {
	parts := strings.Split(rule, ";")
	get := func(name string) (string, bool) {
		for _, part := range parts {
			if ical_named_part(part) == name {
				return ical_trim(part[strings.Index(part, "=")+1:]), true
			}
		}
		return "", false
	}
	distance := to - from
	frequency, _ := get("FREQ")
	frequency = strings.ToUpper(frequency)
	step := ical_steps(frequency)
	if step == 0 {
		named := false
		for _, unit := range ical_times {
			if _, ok := get(unit.name); ok {
				named = true
			}
		}
		if (frequency != "DAILY" && frequency != "WEEKLY" && frequency != "MONTHLY" && frequency != "YEARLY") || !named {
			return rule, true
		}
	} else if distance%86400 == 0 {
		return rule, true
	}
	// Its times are each combination of those it names, which it may not
	// name too many of.
	named := ical_named_times(get)
	if ical_crowded(named...) {
		return "", false
	}
	unit := func(clock, size, most int64) int64 {
		return ical_modulo(clock, 86400) / size % most
	}
	// Each time of day it gives: every hour at every minute and second.
	times := func(lists [][]int64) []int64 {
		var out []int64
		for _, hour := range lists[0] {
			for _, minute := range lists[1] {
				for _, second := range lists[2] {
					out = append(out, hour*3600+minute*60+second)
				}
			}
		}
		return out
	}
	every := func(size int64) bool { return step != 0 && size >= step }
	lists := make([][]int64, len(ical_times))
	for i, part := range ical_times {
		if named[i] != nil {
			for _, value := range named[i] {
				lists[i] = append(lists[i], int64(value))
			}
		} else if every(part.size) {
			for value := int64(0); value < part.most; value++ {
				lists[i] = append(lists[i], value)
			}
		} else {
			lists[i] = []int64{unit(start, part.size, part.most)}
		}
	}
	given := times(lists)
	// A time landing on another day than from does lands on another day
	// than the rule's, unless the rule takes every day: a daily one naming
	// no more than its times and its end, or one more often than daily that
	// names nothing else either.
	carry := func(clock int64) int64 { return ical_floor(clock+distance, 86400) }
	interval := 1.0
	if text, ok := get("INTERVAL"); ok {
		interval = ical_number(text)
	}
	free := step != 0 || (frequency == "DAILY" && interval == 1)
	if free {
		for _, part := range parts {
			name := ical_named_part(part)
			if ical_trim(part) == "" {
				continue
			}
			switch name {
			case "FREQ", "INTERVAL", "COUNT", "UNTIL", "WKST", "BYHOUR", "BYMINUTE", "BYSECOND":
			default:
				free = false
			}
		}
	}
	if !free {
		for _, clock := range given {
			if carry(clock) != carry(ical_modulo(from, 86400)) {
				return "", false
			}
		}
	}
	// One stepping every so many hours, minutes or seconds from its start
	// keeps each occurrence on its steps: one carried into the next step,
	// where others are not, falls off them.
	if step != 0 && interval > 1 {
		rest := ical_modulo(distance, step)
		across := map[int64]bool{}
		for _, clock := range given {
			across[(clock%step+rest)/step] = true
		}
		if len(across) > 1 {
			return "", false
		}
	}
	var moved []int64
	held := map[int64]bool{}
	for _, clock := range given {
		value := ical_modulo(clock+distance, 86400)
		if !held[value] {
			held[value] = true
			moved = append(moved, value)
		}
	}
	landed := make([][]int64, len(ical_times))
	for i, part := range ical_times {
		seen := map[int64]bool{}
		for _, clock := range moved {
			value := unit(clock, part.size, part.most)
			if !seen[value] {
				seen[value] = true
				landed[i] = append(landed[i], value)
			}
		}
		sort.Slice(landed[i], func(a, b int) bool { return landed[i][a] < landed[i][b] })
	}
	product := times(landed)
	if len(product) != len(moved) {
		return "", false
	}
	for _, clock := range product {
		if !held[clock] {
			return "", false
		}
	}
	// A part it does not name is named where its new start would not give
	// it, in a daily or longer rule; one more often than daily names none,
	// so it refuses a move that would need one.
	own := func(index int) bool {
		part := ical_times[index]
		if every(part.size) {
			return int64(len(landed[index])) == part.most
		}
		return len(landed[index]) == 1 && landed[index][0] == unit(to, part.size, part.most)
	}
	write := func(values []int64) string {
		texts := make([]string, len(values))
		for i, value := range values {
			texts[i] = strconv.FormatInt(value, 10)
		}
		return strings.Join(texts, ",")
	}
	var added []string
	for index, part := range ical_times {
		if _, ok := get(part.name); !ok && !own(index) {
			added = append(added, part.name+"="+write(landed[index]))
		}
	}
	if step != 0 && len(added) > 0 {
		return "", false
	}
	// Moved whole days, it is as written; a move of its time of day writes
	// its times sorted, as numbers, though they are the ones it had.
	if len(added) == 0 && distance%86400 == 0 {
		return rule, true
	}
	out := make([]string, 0, len(parts)+len(added))
	for _, part := range parts {
		index := -1
		for i, unit := range ical_times {
			if unit.name == ical_named_part(part) {
				index = i
				break
			}
		}
		if index < 0 {
			out = append(out, part)
		} else {
			name, _ := ical_pair_split(part)
			out = append(out, name+"="+write(landed[index]))
		}
	}
	return strings.Join(append(out, added...), ";"), true
}

// ical_ordinal (ordinalOf) is which such weekday a day is of its month, or
// of its year with yearly, counted from the first and from the last, as an
// ordinal BYDAY counts (RFC 5545 3.3.10).
func ical_ordinal(day string, yearly bool) (int64, int64) {
	numbers := ical_day_numbers(day)
	year, month, date := int64(numbers[0]), int64(numbers[1]), int64(numbers[2])
	at, count := date, ical_month_length(year, month)
	if yearly {
		opening := strconv.FormatInt(year, 10) + "-01-01"
		at = ical_between(opening, day) + 1
		count = ical_between(opening, strconv.FormatInt(year+1, 10)+"-01-01")
	}
	return ical_floor(at-1, 7) + 1, -(ical_floor(count-at, 7) + 1)
}

// ical_ordinal_day (ordinalDay) is the day the nth weekday (0 for Sunday)
// is of a month of a year, or of the year where month is 0, counted from
// the last where nth is negative. False where there is none, as for a fifth
// Monday.
func ical_ordinal_day(year, month, nth, weekday int64) (string, bool) {
	first := month
	if month == 0 {
		first = 1
	}
	opens := strconv.FormatInt(year, 10) + "-" + ical_pad(first) + "-01"
	closes := strconv.FormatInt(year+1, 10) + "-01-01"
	if month != 0 && month != 12 {
		closes = strconv.FormatInt(year, 10) + "-" + ical_pad(month+1) + "-01"
	}
	count := ical_between(opens, closes)
	var at int64
	if nth > 0 {
		at = (weekday-ical_weekday(opens)+7)%7 + 7*(nth-1)
	} else {
		at = count - 1 - (ical_weekday(ical_add(closes, -1))-weekday+7)%7 + 7*(nth+1)
	}
	if at >= 0 && at < count {
		return ical_add(opens, at), true
	}
	return "", false
}

// ical_turn is what ical_turned makes of a rule: the rule, and where it
// gives an occurrence on a day once moved, where that is not as many days
// on as the start; or refused.
type ical_turn struct {
	rule    string
	day     func(on string) (string, bool)
	refused bool
}

// ical_normal is a day written with its month and day of the month padded.
func ical_normal(on string) (string, bool) {
	numbers := ical_day_numbers(on)
	return ical_string(numbers[0]) + "-" + ical_pad_number(numbers[1]) + "-" + ical_pad_number(numbers[2]), true
}

// ical_pad_number is ical_pad of a number as the web reads one.
func ical_pad_number(value float64) string {
	if value < 10 {
		return "0" + ical_string(value)
	}
	return ical_string(value)
}

var ical_day_signed = regexp.MustCompile(`^(\d+)-(\d+)-(-?\d+)$`)
var ical_ordinal_value = regexp.MustCompile(`^([+-]?\d{1,2})(SU|MO|TU|WE|TH|FR|SA)$`)

// ical_turned (turned) is a rule with the days it names moved for a series
// whose start moves from the day from to the day to, on the clock it
// repeats on, so it goes on giving its start. Each weekday it names moves as
// many days, of its week, month or year; a weekly rule grouping its weekdays,
// every other week or by position, moves its WKST with them where one would
// cross it. Each day of the month it names moves as far as the day of the
// month does, one counted from the month's end as far as the day counted
// from it, while each that moves stays within the 28 every month has. One
// naming one weekday of its month or year, such as the second Tuesday,
// which the day moved is, names the one it is moved to, and day gives where
// an occurrence of it lands, as many months on, false where the month has
// none. A monthly or yearly one picking its days by day of the month lands
// each occurrence as many months on, on its day of the month moved as far,
// none in a month without it. One giving one day a month and naming from's
// month alone names to's. Refused where the rule names days the move cannot
// carry: days of the year, weeks, positions but within a week, several
// ordinal weekdays, one beside plain weekdays or days of the month, one the
// day moved is not, a day of the month past the 28 or across its start or
// end, weekdays beside days of the month, or a month other than one alone
// that its one day a month follows, for a move into another month, or
// weekdays of a rule repeating more often than daily. The day moved is from,
// or the occurrence across, from its day to its new one, where given: one
// moved within its day leaves the rule's days as written.
func ical_turned(rule, from, to string, across *ical_route) ical_turn {
	parts := strings.Split(rule, ";")
	get := func(name string) (string, bool) {
		for _, part := range parts {
			if ical_named_part(part) == name {
				return strings.ToUpper(ical_trim(part[strings.Index(part, "=")+1:])), true
			}
		}
		return "", false
	}
	// Each part changed where the rule has it, after them those it has not.
	type change struct{ name, value string }
	var changes []change
	set := func(name, value string) {
		for i := range changes {
			if changes[i].name == name {
				changes[i].value = value
				return
			}
		}
		changes = append(changes, change{name, value})
	}
	write := func() string {
		var out []string
		for _, part := range parts {
			name := ical_named_part(part)
			written := part
			for _, item := range changes {
				if item.name == name {
					head, _ := ical_pair_split(part)
					written = head + "=" + item.value
				}
			}
			out = append(out, written)
		}
		for _, item := range changes {
			found := false
			for _, part := range parts {
				if ical_named_part(part) == item.name {
					found = true
				}
			}
			if !found {
				out = append(out, item.name+"="+item.value)
			}
		}
		return strings.Join(out, ";")
	}
	// An occurrence moved within its day leaves the rule's days as they are,
	// each occurrence on its own day, though the start moves to its first.
	if across != nil && across.From == across.To {
		return ical_turn{rule: rule, day: ical_normal}
	}
	days := ical_between(from, to)
	if days == 0 {
		return ical_turn{rule: rule}
	}
	refused := ical_turn{rule: rule, refused: true}
	frequency, _ := get("FREQ")
	byday, _ := get("BYDAY")
	var tokens []string
	if byday != "" {
		for _, token := range strings.Split(byday, ",") {
			tokens = append(tokens, ical_trim(token))
		}
	}
	plain := true
	for _, token := range tokens {
		if ical_weekday_index(token) < 0 {
			plain = false
		}
	}
	weekly := frequency == "WEEKLY"
	// Days of the year or weeks of it cannot move, nor positions but in a
	// week whose start moves with its weekdays (below).
	_, yeardays := get("BYYEARDAY")
	_, weeknumbers := get("BYWEEKNO")
	_, positions := get("BYSETPOS")
	if yeardays || weeknumbers {
		return refused
	}
	if positions && !(weekly && len(tokens) > 0 && plain) {
		return refused
	}
	first := ical_day_numbers(from)[0]
	last := ical_day_numbers(to)[0]
	// The occurrence moved, from its day to its new one.
	opened, closed := from, to
	if across != nil {
		opened, closed = across.From, across.To
	}
	older, newer := ical_day_numbers(opened), ical_day_numbers(closed)
	monthly := frequency == "MONTHLY" || frequency == "YEARLY"
	// Days of the month move as far as the occurrence's day of the month
	// does, a monthly or yearly rule's, counted from its end for one counted
	// from it, a daily or weekly one's as many days.
	monthdays_text, dated := get("BYMONTHDAY")
	var monthdays []float64
	if dated {
		monthdays = ical_numbers(monthdays_text)
	}
	end := func(year, month, day float64) float64 {
		return day - float64(ical_month_length(int64(year), int64(month))) - 1
	}
	// Whether a day is one the rule counts from its month's end alone.
	counted := func(year, month, day float64) bool {
		return dated && !ical_holds(monthdays, day) && ical_holds(monthdays, end(year, month, day))
	}
	forward := float64(days)
	if monthly {
		forward = newer[2] - older[2]
	}
	backward := forward
	if monthly && counted(older[0], older[1], older[2]) {
		backward = end(newer[0], newer[1], newer[2]) - end(older[0], older[1], older[2])
	}
	within := func(value, sign float64) bool {
		if sign > 0 {
			return value >= 1 && value <= 28
		}
		return value >= -28 && value <= -1
	}
	if dated {
		shifted := make([]float64, len(monthdays))
		changed := false
		for i, value := range monthdays {
			if value > 0 {
				shifted[i] = value + forward
			} else {
				shifted[i] = value + backward
			}
			if shifted[i] != value {
				changed = true
			}
		}
		if changed {
			for i, value := range monthdays {
				sign := math.NaN()
				switch {
				case value > 0:
					sign = 1
				case value < 0:
					sign = -1
				case value == 0:
					sign = 0
				}
				if shifted[i] != value && (!within(value, sign) || !within(shifted[i], sign)) {
					return refused
				}
			}
			texts := make([]string, len(shifted))
			for i, value := range shifted {
				texts[i] = ical_string(value)
			}
			set("BYMONTHDAY", strings.Join(texts, ","))
		}
	}
	// A monthly or yearly rule giving one day of its month: one ordinal
	// weekday, one day of the month, or its start's day.
	ordinal := len(tokens) == 1 && !plain
	single := monthly && (ordinal || (len(tokens) == 0 && (!dated || len(monthdays) == 1)))
	// The months it moves its occurrences by.
	moved := (newer[0]-older[0])*12 + newer[1] - older[1]
	// Its one month, the occurrence's, follows a move into another, where it
	// gives one day of it.
	months_text, named := get("BYMONTH")
	var months []float64
	if named {
		months = ical_numbers(months_text)
	}
	if named && math.Mod(moved, 12) != 0 {
		if !single || len(months) != 1 || months[0] != older[1] {
			return refused
		}
		set("BYMONTH", ical_string(newer[1]))
	}
	// Weekdays beside days of the month, such as Friday the 13th, give other
	// days in another month.
	if dated && len(tokens) > 0 && moved != 0 {
		return refused
	}
	if len(tokens) == 0 {
		if !monthly || positions {
			return ical_turn{rule: write()}
		}
		// Each occurrence of a monthly or yearly one, on a day of the month
		// it names or its start's, lands in its month as many months on, on
		// that day moved as far as the start's, counted from the end for one
		// counted from it: none where that month has no such day. on may
		// name a day a short month lacks, counted from its end.
		day := func(on string) (string, bool) {
			match := ical_day_signed.FindStringSubmatch(on)
			if match == nil {
				return "", false
			}
			year, month, date := ical_number(match[1]), ical_number(match[2]), ical_number(match[3])
			index := int64(year*12 + month - 1 + moved)
			y, m := ical_floor(index, 12), index%12+1
			length := float64(ical_month_length(y, m))
			at := date + forward
			if counted(year, month, date) {
				at = length + 1 + end(year, month, date) + backward
			}
			if at >= 1 && at <= length {
				return strconv.FormatInt(y, 10) + "-" + ical_pad(m) + "-" + ical_pad_number(at), true
			}
			return "", false
		}
		return ical_turn{rule: write(), day: day}
	}
	// Weekdays of a rule repeating more often than daily are not moved.
	if frequency != "DAILY" && frequency != "WEEKLY" && frequency != "MONTHLY" && frequency != "YEARLY" {
		return refused
	}
	by := ical_modulo(days, 7)
	rotated := func(token string) string {
		index := (ical_weekday_index(token) + by) % 7
		if index < 0 {
			return "undefined"
		}
		return ical_weekdays[index]
	}
	// Every such weekday moves as many days, of its week, month or year.
	if plain {
		rotations := make([]string, len(tokens))
		for i, token := range tokens {
			rotations[i] = rotated(token)
		}
		set("BYDAY", strings.Join(rotations, ","))
		// Where its weeks group its weekdays, every other week or by their
		// position within the week, the week moves with them (WKST) once one
		// would cross its start, forward or back: each week keeps its days.
		interval := 1.0
		if text, ok := get("INTERVAL"); ok {
			interval = ical_number(text)
		}
		grouped := interval > 1 || positions
		start := "MO"
		if text, ok := get("WKST"); ok {
			start = text
		}
		week := ical_weekday_index(start)
		crosses := false
		for _, token := range tokens {
			if ical_outside((ical_weekday_index(token)-week+7)%7 + days%7) {
				crosses = true
			}
		}
		if weekly && grouped && crosses {
			set("WKST", rotated(start))
		}
		return ical_turn{rule: write()}
	}
	match := ical_ordinal_value.FindStringSubmatch(tokens[0])
	if (frequency != "MONTHLY" && frequency != "YEARLY") || len(tokens) != 1 || match == nil || ical_number(match[1]) == 0 || dated {
		return refused
	}
	nth := int64(ical_number(match[1]))
	yearly := frequency == "YEARLY" && !named
	// Judged on the occurrence moved, which the rule gives, where it is known.
	forth, back := ical_ordinal(opened, yearly)
	place := back
	if nth > 0 {
		place = forth
	}
	if ical_weekday(opened) != ical_weekday_index(match[2]) || place != nth {
		return refused
	}
	forth, back = ical_ordinal(closed, yearly)
	position := back
	if nth > 0 {
		position = forth
	}
	weekday := ical_weekday(closed)
	set("BYDAY", strconv.FormatInt(position, 10)+ical_weekdays[weekday])
	day := func(on string) (string, bool) {
		numbers := ical_day_numbers(on)
		year, month := int64(numbers[0]), int64(numbers[1])
		if frequency == "YEARLY" {
			// One counted within its year lands in the year as many on as
			// the occurrence's; one within a month, in the year its month
			// lands in.
			var inside int64
			if named {
				inside = month
				if math.Mod(moved, 12) != 0 {
					inside = int64(newer[1])
				}
			}
			var years int64
			switch {
			case yearly:
				years = int64(newer[0] - older[0])
			case across == nil:
				years = int64(last - first)
			default:
				years = ical_floor(month-1+int64(moved), 12)
			}
			return ical_ordinal_day(year+years, inside, position, weekday)
		}
		index := year*12 + month - 1 + int64(moved)
		return ical_ordinal_day(ical_floor(index, 12), index%12+1, position, weekday)
	}
	return ical_turn{rule: write(), day: day}
}

// ical_journey is where a move by months takes a series' start, and the
// days of the occurrence it was measured by.
type ical_journey struct {
	clock   int64
	carried ical_route
}

// ical_travelled (travelled) is where a monthly or yearly series by rule
// starting at the reading clock starts once its occurrence at from is moved
// to to, readings on the clock it repeats on, and that occurrence's days:
// where the rule, turned, carries its start, or its first occurrence where
// it does not give its start, as many months on, on its day of the month
// moved as far or the ordinal weekday the rule then names, at its time of
// day moved as far as from's; where that month has no such day, in the first
// month on that has it, by the rule's interval and among the months it
// names. A daily or weekly series whose rule does not give its start, its
// occurrence moved within its day, starts where its first occurrence lands,
// moved as far. Nil for any other rule or move, or where the rule does not
// give from, at its time of day to the minute: the start then moves as far
// as the occurrence did. Refused where no month in 120 of its steps has the
// day.
func ical_travelled(budget *ical_budget, rule string, from, to, clock int64) *ical_journey {
	frequency := ical_frequency(rule)
	daily := frequency == "DAILY" || frequency == "WEEKLY"
	if (!daily && frequency != "MONTHLY" && frequency != "YEARLY") || ical_malformed(rule) {
		return nil
	}
	value := func(name string) (string, bool) {
		for _, part := range strings.Split(rule, ";") {
			if ical_named_part(part) == name {
				pieces := strings.Split(part, "=")
				if len(pieces) < 2 {
					return "", false
				}
				return pieces[1], true
			}
		}
		return "", false
	}
	// Its rule gives the occurrence, at its time to the minute: one listed at
	// another time on a day the rule gives moves it by as many days.
	if ical_minutely(rule, clock, from) != ical_yes {
		return nil
	}
	// An occurrence that does not move leaves it as it is.
	if from == to {
		return nil
	}
	opened, _ := ical_parted(from)
	closed, _ := ical_parted(to)
	carried := ical_route{From: opened, To: closed}
	// A daily or weekly series moves by days, but one whose rule does not
	// give its start, moved within its day, moves it to where its first
	// occurrence lands, as a monthly or yearly one's does.
	if daily && (carried.From != carried.To || ical_gives(rule, clock, clock) == ical_yes) {
		return nil
	}
	// One moved within its day keeps the rule's days, a start it does not
	// give going to its first occurrence's day.
	turn := ical_turn{day: ical_normal}
	if carried.From != carried.To {
		turn = ical_turned(rule, carried.From, carried.To, nil)
	}
	if turn.refused || turn.day == nil {
		return nil
	}
	// A start its rule does not give goes where its first occurrence lands.
	real := clock
	if ical_gives(rule, clock, clock) != ical_yes {
		next, ok := ical_upcoming(budget, rule, clock, clock-1, "UTC", "UTC", nil)
		if !ok {
			return nil
		}
		real = next
	}
	interval := int64(1)
	if text, ok := value("INTERVAL"); ok {
		interval = int64(ical_number(text))
	}
	period := interval
	if frequency == "YEARLY" {
		period = 12 * interval
	}
	var months []float64
	if text, ok := value("BYMONTH"); ok && frequency == "MONTHLY" {
		months = ical_numbers(text)
	}
	limited := months != nil
	var monthdays []float64
	text, dated := value("BYMONTHDAY")
	if dated {
		monthdays = ical_numbers(text)
	}
	day, _ := ical_parted(real)
	numbers := ical_day_numbers(day)
	year, month, date := int64(numbers[0]), int64(numbers[1]), int64(numbers[2])
	// A start counted from its month's end, which its rule names so.
	counted := dated && !ical_holds(monthdays, float64(date)) && ical_holds(monthdays, float64(date-ical_month_length(year, month)-1))
	daytime := func(value int64) int64 { return ical_modulo(value, 86400) }
	for step := int64(0); step < 120; step++ {
		index := year*12 + month - 1 + step*period
		y, m := ical_floor(index, 12), index%12+1
		if limited && !ical_holds(months, float64(m)) {
			continue
		}
		on := date
		if counted {
			on = ical_month_length(y, m) + date - ical_month_length(year, month)
		}
		if landed, ok := turn.day(strconv.FormatInt(y, 10) + "-" + ical_pad(m) + "-" + strconv.FormatInt(on, 10)); ok {
			return &ical_journey{clock: ical_clocked(landed, 0) + daytime(real) + daytime(to) - daytime(from), carried: carried}
		}
	}
	ical_refuse()
	return nil
}

// ical_following (following) is the first occurrence a master's series has
// after the instant after: of those its rule gives on zone's clock, at each
// time of day it gives, none before its start, within its end and its
// count, which counts every one its rule gives from its start on; and of the
// dates it lists; but for those it excludes, which count. It looks ten
// years on, or two of its rule's periods where those are longer. Its start
// where none follows, or its rule does not read.
func ical_following(budget *ical_budget, master *ical_block, after int64, zone, timezone string) int64 {
	return ical_sequel_of(master, zone, timezone).following(budget, after)
}

// ical_sequel is a master read once for ical_following, for a caller asking
// for the occurrence after one instant and then after later ones: its dates
// read once, and its rule walked once (ical_walk).
type ical_sequel struct {
	begins int64
	known  bool
	// listed is each instant the master lists that it does not exclude, in
	// order.
	listed []int64
	// walk is its rule's, nil for a master with no rule or a start it does
	// not read.
	walk *ical_walk
}

// ical_sequel_of reads a master for ical_following.
func ical_sequel_of(master *ical_block, zone, timezone string) *ical_sequel {
	out := &ical_sequel{}
	first, opened := ical_opening(master, zone, timezone)
	out.begins, out.known = ical_beginning(master, timezone)
	if !out.known {
		return out
	}
	excluded := map[int64]bool{}
	for _, item := range master.properties {
		if item.name == "EXDATE" {
			for _, entry := range ical_list(item, timezone) {
				if entry.known {
					excluded[entry.seconds] = true
				}
			}
		}
	}
	for _, item := range master.properties {
		if item.name == "RDATE" {
			for _, entry := range ical_list(item, timezone) {
				if entry.known && !excluded[entry.seconds] {
					out.listed = append(out.listed, entry.seconds)
				}
			}
		}
	}
	sort.Slice(out.listed, func(a, b int) bool { return out.listed[a] < out.listed[b] })
	if rule := ical_value(master, "RRULE"); rule != "" && opened {
		out.walk = ical_walk_of(rule, first, zone, timezone, excluded)
	}
	return out
}

// following is ical_following of the master read, after an instant never
// earlier than one asked before.
func (s *ical_sequel) following(budget *ical_budget, after int64) int64 {
	if !s.known {
		return after
	}
	var least int64
	found := false
	if at := sort.Search(len(s.listed), func(i int) bool { return s.listed[i] > after }); at < len(s.listed) {
		least, found = s.listed[at], true
	}
	if s.walk != nil {
		if given, ok := s.walk.next(budget, after); ok && (!found || given < least) {
			least, found = given, true
		}
	}
	if !found {
		return s.begins
	}
	return least
}

// ical_budget is the walking one call of the calendar editor's builtins may
// do: steps shared by every walk the call makes (ical_walk, ical_spent), so
// a save, a drag or a delete making many walks takes no more than one
// budget's in all, and the call's context, whose end spends what is left. A
// step is a day or a time of day walked, a microsecond or so. A walk the
// budget cuts off gives none, as one walking a secondly rule counted from
// long ago, or one stepping centuries, would otherwise hold the request for
// as long as it walks; the builtin then answers invalid (exhausted), since
// what the walk did not reach it cannot know.
type ical_budget struct {
	context context.Context
	steps   int64
	// ended is a budget whose call's context has ended.
	ended bool
	// exhausted is a budget a walk ran out of, its steps all taken.
	exhausted bool
}

// ical_budget_call is the steps of one call: enough to walk a daily series
// counted from 1900 to today three times over.
const ical_budget_call = 300000

// ical_budget_of is the budget of one call under ctx.
func ical_budget_of(ctx context.Context) *ical_budget {
	return &ical_budget{context: ctx, steps: ical_budget_call}
}

// spend takes a step, false once none are left (exhausted) or the call has
// ended, which it asks every so many steps.
func (b *ical_budget) spend() bool {
	if b.ended {
		return false
	}
	if b.steps <= 0 {
		b.exhausted = true
		return false
	}
	b.steps--
	if b.steps%1024 == 0 && b.context.Err() != nil {
		b.ended = true
		return false
	}
	return true
}

// ical_upcoming (upcoming) is the first occurrence rule, from the reading
// first, gives after the instant after on zone's clock, but for those
// excluded, within its end and its count (following); false for none.
func ical_upcoming(budget *ical_budget, rule string, first, after int64, zone, timezone string, excluded map[int64]bool) (int64, bool) {
	return ical_walk_of(rule, first, zone, timezone, excluded).next(budget, after)
}

// ical_walk is ical_upcoming's walk of a rule, read once, day by day from
// its start or from the day it is asked after, and kept, so one asked for
// the occurrence after an instant and then after later ones goes on from
// where it stopped rather than walking from the start again. An occurrence
// an ask passed over, being at or before the instant it was asked after, or
// excluded, or not given, every later ask passes over too, and a count
// counts the same occurrences whichever ask counts them, so each answers as
// ical_upcoming would.
type ical_walk struct {
	// unread is a rule naming times of day no series has (ical_crowded),
	// which gives none.
	unread   bool
	rule     *ical_pattern
	first    int64
	zone     string
	excluded map[int64]bool
	ends     int64
	bounded  bool
	count    float64
	limited  bool
	step     int64
	interval float64
	span     float64
	opening  int64
	// times is the times of day a daily or longer rule gives; offsets, the
	// seconds into each step one more often than daily gives, on each day
	// daily gives.
	times   []float64
	offsets []float64
	daily   *ical_pattern
	// Where the last ask stopped: on day, at its place-th time, having
	// counted found occurrences before it; and that day's times, cached.
	started bool
	day     int64
	place   int
	found   float64
	cached  int64
	clocks  []float64
}

// ical_walk_of reads a rule for ical_upcoming.
func ical_walk_of(rule string, first int64, zone, timezone string, excluded map[int64]bool) *ical_walk {
	out := &ical_walk{rule: ical_pattern_read(rule), first: first, zone: zone, excluded: excluded}
	parts := &ical_entries{values: map[string]string{}}
	for _, part := range strings.Split(rule, ";") {
		at := strings.Index(part, "=")
		parts.set(strings.ToUpper(ical_trim(part[:max(at, 0)])), ical_trim(part[at+1:]))
	}
	if until, ok := parts.get("UNTIL"); ok && until != "" {
		if instant := ical_instant(ical_plain_line("UNTIL", until), timezone); instant != nil {
			out.ends, out.bounded = instant.seconds, true
		}
	}
	out.count, out.limited = ical_limit(rule)
	frequency, _ := parts.get("FREQ")
	frequency = strings.ToUpper(frequency)
	interval := 1.0
	if text, ok := parts.get("INTERVAL"); ok {
		interval = ical_number(text)
	}
	if math.IsNaN(interval) || interval == 0 {
		interval = 1
	}
	out.interval = math.Max(1, interval)
	out.step = ical_steps(frequency)
	lengths := map[string]float64{"YEARLY": 366, "MONTHLY": 31, "WEEKLY": 7}
	length, ok := lengths[frequency]
	if !ok {
		length = 1
	}
	out.span = math.Max(3660, 2*out.interval*length+1)
	out.opening = ical_floor(first, 86400)
	// The times of day it gives are each combination of those it names,
	// which it may not name too many of: none are built for one naming more.
	named := ical_named_times(parts.get)
	if ical_crowded(named...) {
		out.unread = true
		return out
	}
	// Each part's values, its start's where it names none. A value that is
	// not a whole number gives no time.
	values := make([][]float64, len(ical_times))
	for i, unit := range ical_times {
		values[i] = named[i]
		if values[i] == nil {
			values[i] = []float64{float64(ical_modulo(first, 86400) / unit.size % unit.most)}
		}
	}
	if out.step == 0 {
		// The times of day a daily or longer rule gives: each hour it names
		// at each minute and second.
		for _, hour := range values[0] {
			for _, minute := range values[1] {
				for _, second := range values[2] {
					out.times = append(out.times, hour*3600+minute*60+second)
				}
			}
		}
		out.times = ical_ordered(out.times)
		return out
	}
	// One more often than daily steps from its start, each step at every
	// minute and second within it the rule names, the start's where it names
	// none, on each day the rest of it names.
	offsets := []float64{0}
	for i, unit := range ical_times {
		if unit.size >= out.step {
			continue
		}
		var sums []float64
		for _, sum := range offsets {
			for _, value := range values[i] {
				sums = append(sums, sum+value*float64(unit.size))
			}
		}
		offsets = sums
	}
	var within []float64
	for _, offset := range offsets {
		if offset < float64(out.step) {
			within = append(within, offset)
		}
	}
	out.offsets = ical_ordered(within)
	var days []string
	for _, name := range parts.names {
		if strings.HasPrefix(name, "BY") && name != "BYHOUR" && name != "BYMINUTE" && name != "BYSECOND" && name != "BYSETPOS" {
			days = append(days, name+"="+parts.values[name])
		}
	}
	out.daily = ical_pattern_read(strings.Join(append([]string{"FREQ=DAILY"}, days...), ";"))
	return out
}

// on is the times the rule gives on a day, readings in order; none on a day
// one more often than daily does not give.
func (w *ical_walk) on(day int64) []float64 {
	if w.clocks != nil && w.cached == day {
		return w.clocks
	}
	var clocks []float64
	if w.step == 0 {
		clocks = make([]float64, len(w.times))
		for i, at := range w.times {
			clocks[i] = float64(day*86400) + at
		}
	} else if w.daily.gives(w.first, day*86400+ical_modulo(w.first, 86400)) != ical_no {
		// The steps of the day, every interval from the start's.
		each := float64(86400 / w.step)
		own := float64(ical_floor(w.first, w.step))
		opens := math.Max(own, own+math.Ceil((float64(day)*each-own)/w.interval)*w.interval)
		for at := opens; at < float64(day+1)*each; at += w.interval {
			for _, offset := range w.offsets {
				clocks = append(clocks, at*float64(w.step)+offset)
			}
		}
	}
	if clocks == nil {
		clocks = []float64{}
	}
	w.cached, w.clocks = day, clocks
	return clocks
}

// next is the occurrence the rule gives after the instant after
// (ical_upcoming), asked after an instant never earlier than one asked
// before. It walks from the day after falls on, or from the start for a rule
// with a count, which counts from the start on, an excluded occurrence too.
func (w *ical_walk) next(budget *ical_budget, after int64) (int64, bool) {
	if w.unread {
		return 0, false
	}
	today := ical_floor(ical_reading(after, w.zone), 86400)
	begins := max(today, w.opening)
	if w.limited {
		begins = w.opening
	}
	if !w.started || w.day < begins {
		w.started, w.day, w.place, w.found = true, begins, 0, 0
	}
	for ; float64(w.day) < float64(today)+w.span; w.day, w.place = w.day+1, 0 {
		if w.place == 0 && !budget.spend() {
			return 0, false
		}
		clocks := w.on(w.day)
		for ; w.place < len(clocks); w.place++ {
			if !budget.spend() {
				return 0, false
			}
			value := clocks[w.place]
			if !ical_integer(value) {
				continue
			}
			clock := int64(value)
			if clock < w.first {
				continue
			}
			instant := ical_placing(clock, w.zone)
			if w.bounded && instant > w.ends {
				return 0, false
			}
			given := w.rule.gives(w.first, clock)
			if given == ical_unread {
				return 0, false
			}
			if given == ical_no {
				continue
			}
			if w.limited && w.found+1 > w.count {
				return 0, false
			}
			if instant <= after || w.excluded[instant] {
				w.found++
				continue
			}
			return instant, true
		}
	}
	return 0, false
}

// ical_ordered is numbers sorted, as a sort by difference has them: a value
// that is not a number stays where it sorts least harm, at the end.
func ical_ordered(values []float64) []float64 {
	out := append([]float64{}, values...)
	sort.SliceStable(out, func(a, b int) bool {
		if math.IsNaN(out[a]) || math.IsNaN(out[b]) {
			return false
		}
		return out[a] < out[b]
	})
	return out
}

// ical_added (added) is whether the occurrence of a master's series at start
// is there by a date it lists alone, which its rule does not give, as one at
// another time of day, or at the second time its reading comes round.
func ical_added(master *ical_block, start int64, zone, timezone string, given *string) bool {
	first, opened := ical_opening(master, zone, timezone)
	listed := false
	for _, item := range master.properties {
		if item.name == "RDATE" {
			for _, entry := range ical_list(item, timezone) {
				if entry.known && entry.seconds == start {
					listed = true
				}
			}
		}
	}
	if !opened || !listed {
		return false
	}
	whole := ical_whole(ical_trim(ical_value(master, "DTSTART")))
	var clock int64
	if whole {
		clock = ical_clocked(ical_dating(start, zone, given), 0)
	} else if written, ok := ical_occurred(master, start, zone, timezone, given); ok {
		clock = written
	} else {
		clock = ical_reading(start, zone)
	}
	if !whole && ical_placing(clock, zone) != start {
		return true
	}
	return ical_gives(ical_value(master, "RRULE"), first, clock) != ical_yes
}

// ical_spent (spent) is whether the rule of a master's series gives count
// occurrences before start, so a COUNT of as many leaves none at or after
// it. Counted once a day, at the start's time of day, which is never too
// many; false for a rule whose days are not read.
func ical_spent(budget *ical_budget, master *ical_block, count float64, start int64, zone, timezone string) bool {
	rule := ical_value(master, "RRULE")
	first, opened := ical_opening(master, zone, timezone)
	limit, limited := ical_limit(rule)
	if !opened || (limited && count > limit) {
		return false
	}
	found := 0.0
	last := ical_reading(start, zone)
	read := ical_pattern_read(rule)
	// Bounded as ical_upcoming's walk is (ical_budget); one it cuts off has
	// not spent its count.
	for clock := first; clock <= last && found < count; clock += 86400 {
		if !budget.spend() {
			return false
		}
		given := read.gives(first, clock)
		if given == ical_unread {
			return false
		}
		if given == ical_yes && ical_placing(clock, zone) < start {
			found++
		}
	}
	return found >= count
}
