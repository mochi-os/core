// Mochi server: the calendar editor's series rewrites
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"math"
	"regexp"
	"strings"
)

// The series half of the port of the web client's lib/ical.ts (see
// ical_form.go): naming occurrences, carrying a series' dates and overrides
// along when it moves, cutting it in two, and the drafts an occurrence opens
// on.

// ical_ruler is an override for this and future occurrences governing
// an occurrence: its RECURRENCE-ID, and where the listing places the
// occurrence it governs.
type ical_ruler struct {
	override int64
	start    int64
}

// ical_zones is the zone a series repeated in and the one it repeats in.
type ical_zones struct {
	source string
	target string
}

// ical_bottom stands for a cut before every instant (-Infinity).
const ical_bottom = math.MinInt64

// === Clock readings ===

// ical_epoch is the day clock readings are counted from.
const ical_epoch = "1970-01-01"

// ical_reading (reading) is how the clock reads at seconds in zone, as
// seconds from midnight on 1 January 1970 by that clock.
func ical_reading(seconds int64, zone string) int64 {
	at := ical_in(seconds, zone)
	return ical_between(ical_epoch, ical_day_in(seconds, zone))*86400 + int64(at.Hour()*3600+at.Minute()*60) + ical_modulo(seconds, 60)
}

// ical_clocked (clocked) is a clock reading, day at minutes, as ical_reading
// counts it.
func ical_clocked(day string, minutes int64) int64 {
	return ical_between(ical_epoch, day)*86400 + minutes*60
}

// ical_parted (parted) is the day and minutes of a clock reading.
func ical_parted(clock int64) (string, int64) {
	return ical_add(ical_epoch, ical_floor(clock, 86400)), ical_modulo(clock, 86400) / 60
}

// ical_parted_slot is a clock reading as a slot.
func ical_parted_slot(clock int64) *ical_slot {
	day, minutes := ical_parted(clock)
	return &ical_slot{Day: day, Minutes: minutes}
}

// ical_parted_dial is a clock reading as a dial, to the second.
func ical_parted_dial(clock int64) *ical_dial {
	day, minutes := ical_parted(clock)
	return &ical_dial{Day: day, Minutes: minutes, Seconds: ical_modulo(clock, 60)}
}

// ical_placing (placing) is the instant a clock reading names in zone,
// where ical_at places it.
func ical_placing(clock int64, zone string) int64 {
	return ical_at(ical_epoch, ical_floor(clock, 60), zone) + ical_modulo(clock, 60)
}

// ical_midnight is the reading that begins a reading's day.
func ical_midnight(clock int64) int64 {
	day, _ := ical_parted(clock)
	return ical_clocked(day, 0)
}

var ical_day_written = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}$`)

// ical_dating (dated) is the date an all-day occurrence listed at start
// falls on: given, the date the listing gives it, where it is one; else the
// day of start in zone, where its midnight is placed.
func ical_dating(start int64, zone string, given *string) string {
	if given != nil {
		if date := ical_trim(*given); date != "" && ical_day_written.MatchString(date) {
			return date
		}
	}
	return ical_day_in(start, zone)
}

var ical_local_value = regexp.MustCompile(`^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})$`)

// ical_live (live) is the reading a date-time item is written at, where it
// is written on zone's clock (by its TZID, or floating in the user's
// timezone) and still names seconds there. False for a date, one in UTC,
// one written in another zone, and one whose reading no longer names its
// instant: each of those reads as its instant does.
func ical_live(item *ical_line, seconds int64, zone, timezone string) (int64, bool) {
	if item == nil {
		return 0, false
	}
	match := ical_local_value.FindStringSubmatch(ical_trim(item.value))
	if match == nil {
		return 0, false
	}
	own, ok := item.first("TZID")
	if !ok {
		own = timezone
	}
	if ical_current(own) != ical_current(zone) {
		return 0, false
	}
	clock := ical_clocked(match[1]+"-"+match[2]+"-"+match[3], int64(ical_digits(match[4])*60+ical_digits(match[5]))) + int64(ical_digits(match[6]))
	if ical_placing(clock, zone) == seconds {
		return clock, true
	}
	return 0, false
}

// ical_parse_reading (readingOf) is the day, minutes and seconds a reading
// the listing gives an occurrence, "YYYYMMDDTHHMMSS", names; nil for none.
func ical_parse_reading(value *string) *ical_dial {
	if value == nil {
		return nil
	}
	match := ical_local_value.FindStringSubmatch(ical_trim(*value))
	if match == nil {
		return nil
	}
	return &ical_dial{
		Day:     match[1] + "-" + match[2] + "-" + match[3],
		Minutes: int64(ical_digits(match[4])*60 + ical_digits(match[5])),
		Seconds: int64(ical_digits(match[6])),
	}
}

// ical_format_reading (readingValue) is a reading as the listing gives one,
// "YYYYMMDDTHHMMSS".
func ical_format_reading(at *ical_dial) string {
	written := ical_datetime(at.Day, at.Minutes)
	return written[:len(written)-2] + ical_pad(at.Seconds)
}

// ical_occurred (occurred) is the reading the occurrence of a master's
// series at start is written at on zone's clock: the series' start's time
// of day on the occurrence's day, where the start is written on that clock
// and the reading names start. An occurrence the clocks skip can be written
// on the day before the one its instant reads, so each is tried; where the
// clocks skip a whole day, the occurrence is on the day the series' rule or
// listed dates give. False otherwise, as for a date the series lists at
// another time of day. The listing gives the reading itself where the zone
// skips it, given, which is taken first.
func ical_occurred(master *ical_block, start int64, zone, timezone string, given *string) (int64, bool) {
	return ical_namer_of(master, zone, timezone).occurred(start, given)
}

// ical_namer is a master read for the questions put to it of one instant
// after another, as ical_cut puts them of each date it carries: whether its
// series has an occurrence there (names), and the reading it writes one at
// (occurred), on zone's clock. Each part is read the first time it is asked
// for and kept: the dates it lists, which would otherwise each be read again
// for every date asked about, and its rule.
type ical_namer struct {
	master   *ical_block
	zone     string
	timezone string
	// listed is each instant it lists; written, each reading a date it
	// lists is written at on zone's clock (ical_live).
	listed  map[int64]bool
	written map[int64]bool
	read    *ical_pattern
	days    *ical_calendar
}

// ical_namer_of is a master read on zone's clock, floating times in
// timezone.
func ical_namer_of(master *ical_block, zone, timezone string) *ical_namer {
	return &ical_namer{master: master, zone: zone, timezone: timezone}
}

// lists is whether the master lists the instant seconds.
func (n *ical_namer) lists(seconds int64) bool {
	if n.listed == nil {
		n.listed = map[int64]bool{}
		for _, item := range n.master.properties {
			if item.name != "RDATE" {
				continue
			}
			for _, entry := range ical_list(item, n.timezone) {
				if entry.known {
					n.listed[entry.seconds] = true
				}
			}
		}
	}
	return n.listed[seconds]
}

// writes is whether the master lists a date written at the reading clock on
// zone's clock, which names the instant clock places at there.
func (n *ical_namer) writes(clock int64) bool {
	if n.written == nil {
		n.written = map[int64]bool{}
		for _, item := range n.master.properties {
			if item.name != "RDATE" {
				continue
			}
			own, ok := item.first("TZID")
			if !ok {
				own = n.timezone
			}
			if ical_current(own) != ical_current(n.zone) {
				continue
			}
			for _, value := range strings.Split(item.value, ",") {
				if match := ical_local_value.FindStringSubmatch(ical_trim(value)); match != nil {
					n.written[ical_clocked(match[1]+"-"+match[2]+"-"+match[3], int64(ical_digits(match[4])*60+ical_digits(match[5])))+int64(ical_digits(match[6]))] = true
				}
			}
		}
	}
	return n.written[clock]
}

// rule is the master's rule as gives reads it.
func (n *ical_namer) rule() *ical_pattern {
	if n.read == nil {
		n.read = ical_pattern_read(ical_value(n.master, "RRULE"))
	}
	return n.read
}

// occurred is ical_occurred of the master read.
func (n *ical_namer) occurred(start int64, given *string) (int64, bool) {
	zone, timezone := n.zone, n.timezone
	// The reading the listing gives the occurrence where its zone skips it,
	// the server's own word on which it is, while it names the occurrence.
	if stated := ical_parse_reading(given); stated != nil {
		clock := ical_clocked(stated.Day, stated.Minutes) + stated.Seconds
		if ical_placing(clock, zone) == start {
			return clock, true
		}
	}
	dtstart := ical_property(n.master, "DTSTART")
	first, ok := ical_beginning(n.master, timezone)
	if !ok {
		return 0, false
	}
	own, ok := ical_live(dtstart, first, zone, timezone)
	if !ok {
		return 0, false
	}
	time := ical_modulo(own, 86400)
	day := ical_floor(ical_reading(start, zone), 86400)
	var found []int64
	for _, near := range []int64{day, day - 1} {
		if clock := near*86400 + time; ical_placing(clock, zone) == start {
			found = append(found, clock)
		}
	}
	if len(found) == 0 {
		return 0, false
	}
	if len(found) < 2 {
		return found[0], true
	}
	// Each names start: the one a date is listed at, which is a date listed
	// at start, or the one the rule gives.
	rule := ical_property(n.master, "RRULE")
	if rule != nil && n.days == nil {
		n.days = ical_calendar_of(rule.value)
	}
	opening, _ := ical_parted(own)
	for _, clock := range found {
		day, _ := ical_parted(clock)
		if n.writes(clock) || (rule != nil && n.days.generates(opening, day) == ical_yes) {
			return clock, true
		}
	}
	return found[0], true
}

// === Moving dates ===

// The states a map gives a date's reading (shifting's map): none, a reading
// to land at, or nowhere.
const (
	ical_landing_unknown = iota
	ical_landing_found
	ical_landing_nowhere
)

// ical_mapping gives the reading a date lands at where that is not as far
// on as the start's.
type ical_mapping func(clock int64) (int64, int)

// ical_clocks is the readings a shift moves from and to, where given, and
// whether the series is one of whole days, or a timed one made all day.
type ical_clocks struct {
	from   *int64
	to     *int64
	whole  bool
	allday bool
}

// ical_shift (Shift) is how a series' move carries a date along.
type ical_shift struct {
	from, to             int64
	zone                 ical_zones
	timezone             string
	opens, closes        int64
	distance, span       int64
	still, whole, allday bool
	mapping              ical_mapping
}

// ical_shifting (shifting) is how a date a series carries moves when the
// series' start moves from from to to, unix seconds, written at the readings
// clocks.from and clocks.to where given, and the zone it repeats in from
// zone.source to zone.target: the date's reading on the source zone's clock
// moves by as far as the start's reading moved, and is read back on the
// target's. A date across a change of clocks from the start then keeps its
// time of day, as the occurrence it names does. A date written on the
// source clock moves from its reading as written, so one written at a time
// the clocks skip goes on naming the occurrence it names. A whole day, which
// is the user's, moves as its day at the start's time of day does on the
// source zone's clock; a whole day of a series of whole days, clocks.whole,
// is the series' own, moving from its midnight as far as the start. A timed
// series made all day, clocks.allday, takes each date to the start of its
// day, as many days on as its start's day moves. mapping gives the reading a
// date lands at where that is not as far on as the start's, or nowhere,
// which lands answers and the shift itself takes as far on as the start.
func ical_shifting(from, to int64, zone ical_zones, timezone string, clocks ical_clocks, mapping ical_mapping) *ical_shift {
	s := &ical_shift{from: from, to: to, zone: zone, timezone: timezone, whole: clocks.whole, allday: clocks.allday, mapping: mapping}
	if clocks.from != nil {
		s.opens = *clocks.from
	} else {
		s.opens = ical_reading(from, zone.source)
	}
	if clocks.to != nil {
		s.closes = *clocks.to
	} else {
		s.closes = ical_reading(to, zone.target)
	}
	s.distance = s.closes - s.opens
	s.span = ical_midnight(s.closes) - ical_midnight(s.opens)
	s.still = s.distance == 0 && mapping == nil && ical_current(zone.source) == ical_current(zone.target)
	return s
}

// ical_day_item is whether a date is written as a whole day.
func ical_day_item(item *ical_line) bool {
	return item != nil && ical_whole(ical_trim(item.value))
}

// daily is whether a date is a whole day of a timed series, the day its
// occurrence lands on.
func (s *ical_shift) daily(item *ical_line) bool {
	return ical_day_item(item) && !s.whole
}

// base is the reading a date moves from.
func (s *ical_shift) base(seconds int64, item *ical_line) int64 {
	if ical_day_item(item) {
		return ical_clocked(ical_dating(seconds, s.timezone, nil), 0) + s.opens - ical_midnight(s.opens)
	}
	if clock, ok := ical_live(item, seconds, s.zone.source, s.timezone); ok {
		return clock
	}
	return ical_reading(seconds, s.zone.source)
}

// goes is the reading a date's reading moves to.
func (s *ical_shift) goes(clock int64) int64 {
	if s.mapping != nil {
		if value, state := s.mapping(clock); state == ical_landing_found {
			return value
		}
	}
	if s.allday {
		return ical_midnight(clock) + s.span
	}
	return clock + s.distance
}

// land is the reading a date lands at.
func (s *ical_shift) land(clock int64, item *ical_line) int64 {
	if s.daily(item) {
		return ical_midnight(s.goes(clock))
	}
	return s.goes(clock)
}

// move is where a date at seconds, written as item, lands.
func (s *ical_shift) move(seconds int64, item *ical_line) int64 {
	if s.still {
		return seconds
	}
	zone := s.zone.target
	if s.daily(item) {
		zone = s.timezone
	}
	return ical_placing(s.land(s.base(seconds, item), item), zone)
}

var ical_local_written = regexp.MustCompile(`^\d{8}T\d{6}$`)

// clock is the reading to write a date at where it is written on the clock
// the series now repeats on, nil to write it as its instant reads.
func (s *ical_shift) clock(seconds int64, item *ical_line) *ical_dial {
	if !ical_local_written.MatchString(ical_trim(item.value)) {
		return nil
	}
	own, ok := item.first("TZID")
	if !ok {
		own = s.timezone
	}
	if ical_current(own) != ical_current(s.zone.target) {
		return nil
	}
	return ical_parted_dial(s.land(s.base(seconds, item), item))
}

// by is how far on the clock a date moves.
func (s *ical_shift) by(seconds int64, item *ical_line) int64 {
	if s.still {
		return 0
	}
	base := s.base(seconds, item)
	return s.goes(base) - base
}

// days is how many days on the clock a date's day moves.
func (s *ical_shift) days(seconds int64, item *ical_line) int64 {
	if s.still {
		return 0
	}
	base := s.base(seconds, item)
	from, _ := ical_parted(base)
	to, _ := ical_parted(s.goes(base))
	return ical_between(from, to)
}

// along is the shift moving every date distance on the clock, as this one's
// zones do.
func (s *ical_shift) along(distance int64) *ical_shift {
	return ical_shifting(s.from, s.to, s.zone, s.timezone, ical_clocks{from: ical_number_of(0), to: ical_number_of(distance)}, nil)
}

// lands is where a date lands, false where its rule leaves it none.
func (s *ical_shift) lands(seconds int64, item *ical_line) (int64, bool) {
	if !s.still && s.mapping != nil {
		if _, state := s.mapping(s.base(seconds, item)); state == ical_landing_nowhere {
			return 0, false
		}
	}
	return s.move(seconds, item), true
}

// ical_repeats (repeats) is the zone a series repeats in, as its start
// names it: its own zone, the user's for a floating series or one of whole
// days, and UTC for one written in UTC.
func ical_repeats(dtstart *ical_line, timezone string) string {
	if dtstart == nil || ical_whole(ical_trim(dtstart.value)) {
		return timezone
	}
	if zone, _ := dtstart.first("TZID"); zone != "" {
		return zone
	}
	if ical_floating(dtstart) {
		return timezone
	}
	return "UTC"
}

// ical_zoning (zoning) is the zone a master's series repeats in and the one
// it repeats in once a draft rewrites it, which writes its start as
// ical_starting does, though one held at an instant still moves on its
// zone's clock.
func ical_zoning(master *ical_block, draft *ical_form, timezone string) ical_zones {
	return ical_zones{
		source: ical_repeats(ical_property(master, "DTSTART"), timezone),
		target: ical_repeats(ical_starting(ical_holding(draft, nil, nil)), timezone),
	}
}

// === Naming occurrences ===

// ical_identifier (recurrenceIdentifier) is a RECURRENCE-ID naming the
// occurrence that starts at start, in the form the master's own DTSTART uses:
// a floating series' as the clock reads in timezone. It is the reading on
// the series' clock the occurrence is written at: named where given, else
// the series' own (occurred), else the one its instant reads. Where that
// reading names another instant, it is the instant itself, in UTC. A series
// of whole days names the occurrence by its date.
func ical_identifier(master *ical_block, start int64, timezone string, named *ical_dial, given *string) *ical_line {
	return ical_naming(master, timezone).identifier(start, named, given)
}

// ical_naming is a master read on the clock its occurrences are named on
// (ical_identifier), for a caller naming one occurrence after another: its
// zone's, or for a floating series timezone's.
func ical_naming(master *ical_block, timezone string) *ical_namer {
	dtstart := ical_property(master, "DTSTART")
	own, _ := dtstart.first("TZID")
	if ical_floating(dtstart) {
		own = timezone
	}
	return ical_namer_of(master, own, timezone)
}

// identifier is ical_identifier of a master read by ical_naming.
func (n *ical_namer) identifier(start int64, named *ical_dial, given *string) *ical_line {
	timezone := n.timezone
	dtstart := ical_property(n.master, "DTSTART")
	zone, _ := dtstart.first("TZID")
	if dtstart != nil && ical_whole(dtstart.value) {
		within := zone
		if within == "" {
			within = timezone
		}
		return ical_dated_line("RECURRENCE-ID", ical_date(ical_dating(start, within, given)))
	}
	floating := ical_floating(dtstart)
	own := n.zone
	seconds := ical_modulo(start, 60)
	var clock int64
	known := false
	if own != "" {
		known = true
		switch {
		case named != nil:
			clock = ical_clocked(named.Day, named.Minutes) + seconds
		default:
			if written, ok := n.occurred(start, given); ok {
				clock = written
			} else {
				clock = ical_reading(start, own)
			}
		}
	}
	if !known || ical_placing(clock, own) != start {
		return ical_plain_line("RECURRENCE-ID", ical_utc(start))
	}
	day, minutes := ical_parted(clock)
	line := ical_plain_line("RECURRENCE-ID", ical_format_reading(&ical_dial{Day: day, Minutes: minutes, Seconds: seconds}))
	if !floating {
		line.parameters = map[string][]string{"TZID": {zone}}
	}
	return line
}

// ical_excepted (withException) is the master with an EXDATE of its own for
// start, which removes that one occurrence from the series. An EXDATE
// already there is left as it is.
func ical_excepted(master *ical_block, start int64, timezone string, given *string) *ical_block {
	identifier := ical_identifier(master, start, timezone, nil, given)
	properties := append(append([]*ical_line{}, master.properties...), &ical_line{name: "EXDATE", parameters: identifier.parameters, value: identifier.value})
	return &ical_block{name: master.name, properties: properties, components: master.components}
}

// ical_without is the components but one.
func ical_without(components []*ical_block, skipped *ical_block) []*ical_block {
	out := []*ical_block{}
	for _, item := range components {
		if item != skipped {
			out = append(out, item)
		}
	}
	return out
}

// ical_unevented is the components that are not events.
func ical_unevented(components []*ical_block) []*ical_block {
	out := []*ical_block{}
	for _, item := range components {
		if item.name != "VEVENT" {
			out = append(out, item)
		}
	}
	return out
}

// ical_series_names names the properties that belong to a series' master.
var ical_series_names = map[string]bool{"RECURRENCE-ID": true, "RRULE": true, "RDATE": true, "EXDATE": true}

// ical_edited (editedComponents) is the component list to send for an
// edit. "All events" rewrites the master and keeps any overrides while it
// repeats, taking its rule's weekdays, overrides and listed dates along by
// as far as the clock moved its start; "This event" leaves the master alone
// and writes an override for the one occurrence, replacing an earlier
// override of it. An occurrence an override for this and future occurrences
// governs keeps what the draft does not hold from that override.
func ical_edited(budget *ical_budget, components []*ical_block, draft *ical_form, scope string, start int64, timezone string, given *string, governing *ical_ruler) []*ical_block {
	master := ical_master(components)
	if master == nil {
		return []*ical_block{ical_compose(draft, nil)}
	}
	if scope == "all" {
		move := ical_motion(budget, master, draft, timezone, nil)
		written := draft
		if move != nil {
			written = move.draft
		}
		rewritten := ical_compose(written, master)
		// A series made not to repeat has no occurrences left for its
		// overrides to replace.
		if ical_recurs(master) && !ical_recurs(rewritten) {
			return append([]*ical_block{rewritten}, ical_unevented(components)...)
		}
		if move == nil {
			return append([]*ical_block{rewritten}, ical_without(components, master)...)
		}
		shift := move.shift
		// Nothing moves where the start keeps its reading, but for a series
		// made all day, or timed, whose dates and overrides take its new form.
		whole := func(component *ical_block) bool {
			return ical_whole(ical_trim(ical_value(component, "DTSTART")))
		}
		if shift.still && whole(master) == whole(rewritten) {
			return append([]*ical_block{rewritten}, ical_without(components, master)...)
		}
		// An exclusion or an override that named an occurrence and lands
		// where the series has none goes; one that named none stays. Each
		// series is read once for every date asked about.
		stripped := &ical_block{name: rewritten.name, components: rewritten.components}
		for _, item := range rewritten.properties {
			if item.name != "RDATE" && item.name != "EXDATE" {
				stripped.properties = append(stripped.properties, item)
			}
		}
		was := ical_namer_of(master, move.zone.source, timezone)
		bare := ical_namer_of(stripped, move.zone.target, timezone)
		kept := func(from, to int64) bool {
			return was.names(from) == ical_no || bare.names(to) != ical_no
		}
		_, dates := ical_cut(master.properties, ical_bottom, shift, timezone, kept, stripped)
		head := &ical_block{name: stripped.name, components: stripped.components, properties: append([]*ical_line{}, stripped.properties...)}
		for _, item := range dates {
			if item.name == "RDATE" || item.name == "EXDATE" {
				head.properties = append(head.properties, item)
			}
		}
		out := []*ical_block{head}
		for _, item := range components {
			if item != master && item.name != "VEVENT" {
				out = append(out, item)
			}
		}
		now := ical_namer_of(head, move.zone.target, timezone)
		return append(out, ical_carried(components, master, head, ical_bottom, shift, draft.Calendar, timezone, func(from, to int64) bool {
			return was.names(from) == ical_no || now.names(to) != ical_no
		}, ical_lag_none)...)
	}
	existing := ical_override(components, start, timezone)
	var ruling *ical_block
	if governing != nil {
		ruling = ical_override(components, governing.override, timezone)
	}
	previous := master
	if existing != nil {
		previous = existing
	} else if ruling != nil {
		previous = ruling
	}
	// An override carries no rule of its own: it describes one occurrence.
	single := ical_compose(ical_lone(draft), previous)
	identifier := ical_identifier(master, start, timezone, nil, given)
	override := &ical_block{name: single.name, components: single.components}
	for _, item := range single.properties {
		if !ical_series_names[item.name] {
			override.properties = append(override.properties, item)
		}
	}
	override.properties = append(override.properties, identifier)
	// An override for this and future occurrences found here goes on
	// governing the later ones from the next (reanchored).
	out := append(ical_without(components, existing), override)
	if existing != nil {
		if onward := ical_reanchored(budget, components, master, existing, start, timezone); onward != nil {
			out = append(out, onward)
		}
	}
	return out
}

// ical_deleted (deletedOccurrence) is the component list to send when one
// occurrence of a series is deleted: the master gains an exception for it
// and any override of it is dropped, but an override for this and future
// occurrences goes on governing the later ones from the next.
func ical_deleted(budget *ical_budget, components []*ical_block, start int64, timezone string, given *string) []*ical_block {
	master := ical_master(components)
	if master == nil {
		return nil
	}
	existing := ical_override(components, start, timezone)
	var onward *ical_block
	if existing != nil {
		onward = ical_reanchored(budget, components, master, existing, start, timezone)
	}
	out := []*ical_block{}
	for _, item := range components {
		if item == existing {
			continue
		}
		if item == master {
			item = ical_excepted(item, start, timezone, given)
		}
		out = append(out, item)
	}
	if onward != nil {
		out = append(out, onward)
	}
	return out
}

// ical_ranged (ranged) is whether an override's RECURRENCE-ID carries
// RANGE=THISANDFUTURE.
func ical_ranged(component *ical_block) bool {
	range_, _ := ical_property(component, "RECURRENCE-ID").first("RANGE")
	return strings.ToUpper(range_) == "THISANDFUTURE"
}

// ical_reanchored (reanchored) is found, the override of the occurrence at
// start, where it is one for this and future occurrences, moved on to the
// next occurrence it governs: the series' next after start that no override
// names, moved on the series' clock, its RANGE kept, so every later
// occurrence is listed as before while this one is written alone. Nil for
// an override of this occurrence alone, and where the override governs none
// after it. The series is walked once, each occurrence after the last
// (ical_sequel), however many overrides it passes.
func ical_reanchored(budget *ical_budget, components []*ical_block, master, found *ical_block, start int64, timezone string) *ical_block {
	if !ical_ranged(found) {
		return nil
	}
	dtstart := ical_property(master, "DTSTART")
	zone := ical_repeats(dtstart, timezone)
	// The occurrences an override names, as ical_override finds them.
	overridden := map[int64]bool{}
	for _, item := range components {
		if item.name != "VEVENT" {
			continue
		}
		if id := ical_property(item, "RECURRENCE-ID"); id != nil {
			if instant := ical_instant(id, timezone); instant != nil {
				overridden[instant.seconds] = true
			}
		}
	}
	sequel := ical_sequel_of(master, zone, timezone)
	next := start
	for tries := 0; tries <= len(components); tries++ {
		after := sequel.following(budget, next)
		if after <= next {
			return nil
		}
		next = after
		if !overridden[next] {
			break
		}
	}
	if next == start || overridden[next] {
		return nil
	}
	for _, item := range components {
		if item == found || item.name != "VEVENT" || !ical_ranged(item) {
			continue
		}
		id := ical_property(item, "RECURRENCE-ID")
		if id == nil {
			continue
		}
		if instant := ical_instant(id, timezone); instant != nil && instant.seconds > start && instant.seconds <= next {
			return nil
		}
	}
	whole := dtstart != nil && ical_whole(ical_trim(dtstart.value))
	step := ical_shifting(start, next, ical_zones{source: zone, target: zone}, timezone, ical_clocks{whole: whole}, nil)
	moved := ical_carried([]*ical_block{found}, master, master, ical_bottom, step, "", timezone, nil, ical_lag_none)
	if len(moved) == 0 {
		return nil
	}
	return moved[0]
}

// === Dates a series carries ===

// ical_entry is one value of a list-valued date property, with the instant
// it names and, for a period, the end or duration after its "/".
type ical_entry struct {
	value   string
	seconds int64
	known   bool
	period  *string
}

// ical_list (dateList) is each value of a list-valued date property. A
// period is read by its start, as the server reads it.
func ical_list(item *ical_line, timezone string) []ical_entry {
	var out []ical_entry
	for _, value := range strings.Split(item.value, ",") {
		trimmed := ical_trim(value)
		pieces := strings.Split(trimmed, "/")
		entry := ical_entry{value: trimmed}
		if instant := ical_instant(item.valued(pieces[0]), timezone); instant != nil {
			entry.seconds, entry.known = instant.seconds, true
		}
		if len(pieces) > 1 {
			entry.period = ical_text_of(pieces[1])
		}
		out = append(out, entry)
	}
	return out
}

// ical_like (valueLike) is a value in the form another value of the same
// property takes: a whole day, a UTC instant, or a local time in the
// property's zone.
func ical_like(sample *ical_line, seconds int64, timezone string) string {
	first := ical_trim(strings.Split(sample.value, ",")[0])
	zone := sample.zone()
	if zone == "" {
		zone = timezone
	}
	if ical_whole(first) {
		return ical_date(ical_day_in(seconds, zone))
	}
	if strings.HasSuffix(first, "Z") {
		return ical_utc(seconds)
	}
	return ical_datetime(ical_day_in(seconds, zone), ical_minutes_in(seconds, zone))
}

// ical_unzoned is a property's parameters without its TZID.
func ical_unzoned(parameters map[string][]string) map[string][]string {
	out := map[string][]string{}
	for key, values := range parameters {
		if key != "TZID" {
			out[key] = values
		}
	}
	return out
}

// ical_moving (moving) is one date-time value of a date property moved as
// shift moves it, in the form it had where that names the instant it lands
// on, one under UTC's TZID in the UTC form its start takes, else at the
// instant itself, in UTC. One that will not read stays as it is.
func ical_moving(item *ical_line, value string, shift *ical_shift, timezone string) *ical_line {
	single := item.valued(ical_trim(value))
	instant := ical_instant(single, timezone)
	if instant == nil {
		return single
	}
	seconds := instant.seconds
	if clock := shift.clock(seconds, single); clock != nil {
		// One of a series written in UTC takes the UTC form, as its start
		// does (stamped).
		if zone, ok := item.first("TZID"); ok && zone == "UTC" {
			return &ical_line{name: single.name, parameters: ical_unzoned(item.parameters), value: ical_format_reading(clock) + "Z"}
		}
		return single.valued(ical_format_reading(clock))
	}
	target := shift.move(seconds, single)
	written := single.valued(ical_like(single, target, timezone))
	if ical_whole(written.value) {
		return written
	}
	if landed := ical_instant(written, timezone); landed != nil && landed.seconds == target {
		return written
	}
	return &ical_line{name: single.name, parameters: ical_unzoned(item.parameters), value: ical_utc(target)}
}

var ical_duration_start = regexp.MustCompile(`(?i)^[+-]?P`)

// ical_lasting (lasting) is the end value of a period of the date property
// item that began at from and begins at to once moved, written as opens: to
// on by the time the period lasts, in the form the end had where that names
// the instant, else as that duration.
func ical_lasting(item, opens *ical_line, value string, from, to int64, timezone string) string {
	single := item.valued(ical_trim(value))
	was := ical_instant(single, timezone)
	if was == nil {
		return value
	}
	target := to + was.seconds - from
	written := ical_like(single, target, timezone)
	if strings.HasSuffix(opens.value, "Z") == strings.HasSuffix(written, "Z") {
		if landed := ical_instant(item.valued(written), timezone); landed != nil && landed.seconds == target {
			return written
		}
	}
	return ical_length(target - to)
}

// ical_parameters_key is a property's parameters as text two properties
// written alike share.
func ical_parameters_key(parameters map[string][]string) string {
	if parameters == nil {
		parameters = map[string][]string{}
	}
	text, _ := json.Marshal(parameters)
	return string(text)
}

// ical_cut (cutDates) is the master's list-valued dates, RDATE and EXDATE,
// kept to one side of a cut: before keeps those naming instants before
// start, after the rest, each moved as shift moves it: at its moved reading
// where it is written in the zone the series now repeats in, else as its
// moved instant reads. A period is cut by its start and moves whole. Each
// date is written as a property of its own under the parameters of the one
// it came from. An exclusion moved onto a date listed elsewhere goes; one of
// a date listed stays with it, as does any other keep takes. An exclusion
// that named an occurrence goes where the turned rule gives it no day, as
// does one written as a day; one at a time that named none, and a date
// listed, never does. One written as a day of a timed series that names an
// occurrence moves as that occurrence. Dates the move takes from other
// instants onto one value are written once. Where the save makes the series,
// series, all day, an exclusion that named no occurrence goes, a date listed
// and an exclusion of its instant go together, but for an exclusion that
// names one of the rule's own occurrences too, and a time is written as the
// day it lands on; where it makes a series of whole days timed, a day is
// written as the time it lands at, in the form the series' start takes.
func ical_cut(properties []*ical_line, start int64, shift *ical_shift, timezone string, keep func(from, to int64) bool, series *ical_block) ([]*ical_line, []*ical_line) {
	before := []*ical_line{}
	after := []*ical_line{}
	type moved struct {
		item     *ical_line
		from, to int64
	}
	var moves []moved
	whole := func(value string) bool { return ical_whole(ical_trim(value)) }
	var dtstart *ical_line
	for _, item := range properties {
		if item.name == "DTSTART" {
			dtstart = item
			break
		}
	}
	was := dtstart != nil && whole(dtstart.value)
	now := was
	if series != nil {
		now = whole(ical_value(series, "DTSTART"))
	}
	// The series as it was, whose occurrences an exclusion names.
	own := &ical_block{name: "VEVENT", properties: properties, components: []*ical_block{}}
	instants := func(name string) []ical_entry {
		var out []ical_entry
		for _, item := range properties {
			if item.name == name {
				out = append(out, ical_list(item, timezone)...)
			}
		}
		return out
	}
	// Instants a date listed and an exclusion name alike, which a series
	// made all day loses together.
	cancelled := map[int64]bool{}
	if series != nil && now && !was {
		excluded := map[int64]bool{}
		for _, entry := range instants("EXDATE") {
			if entry.known {
				excluded[entry.seconds] = true
			}
		}
		for _, entry := range instants("RDATE") {
			if entry.known && entry.seconds >= start && excluded[entry.seconds] {
				cancelled[entry.seconds] = true
			}
		}
	}
	ruled := &ical_block{name: "VEVENT", components: []*ical_block{}}
	for _, item := range properties {
		if item.name != "RDATE" {
			ruled.properties = append(ruled.properties, item)
		}
	}
	source := ical_repeats(dtstart, timezone)
	// The series as it was and without its listed dates, each read once for
	// every date asked about.
	rules := ical_namer_of(ruled, source, timezone)
	owns := ical_namer_of(own, source, timezone)
	// The series a date is named in once moved, as the save makes it or as
	// it was, read once likewise.
	within := own
	if series != nil {
		within = series
	}
	naming := ical_naming(within, timezone)
	for _, item := range properties {
		if item.name != "RDATE" && item.name != "EXDATE" {
			before = append(before, item)
			after = append(after, item)
			continue
		}
		for _, entry := range ical_list(item, timezone) {
			if entry.value == "" {
				continue
			}
			if !entry.known || entry.seconds < start {
				before = append(before, item.valued(entry.value))
				continue
			}
			head := strings.Split(entry.value, "/")[0]
			from := entry.seconds
			if cancelled[from] && (item.name == "RDATE" || rules.names(from) != ical_yes) {
				continue
			}
			// Whether an exclusion named an occurrence of the series, one
			// written as a day the occurrence at its midnight.
			named := ical_unread
			if item.name == "EXDATE" {
				named = owns.names(from)
			}
			// One written as a day of a timed series that names an occurrence
			// is that occurrence, and moves as it does.
			occurrence := named == ical_yes && whole(head) && !was
			var read *ical_line
			if !occurrence {
				read = item.valued(head)
			}
			if item.name == "EXDATE" && (named != ical_no || whole(head)) {
				if _, ok := shift.lands(from, read); !ok {
					continue
				}
			}
			to := shift.move(from, read)
			// An exclusion that named no occurrence, of a series made all day,
			// goes: as a day it would exclude the day's.
			if series != nil && now && !was && named == ical_no {
				continue
			}
			if occurrence {
				var form *ical_line
				if now || ical_placing(ical_clocked(ical_dating(to, timezone, nil), 0), timezone) == to {
					form = ical_dated_line(item.name, ical_date(ical_dating(to, timezone, nil)))
				} else {
					identifier := naming.identifier(to, nil, nil)
					form = &ical_line{name: item.name, parameters: identifier.parameters, value: identifier.value}
				}
				after = append(after, form)
				moves = append(moves, moved{form, from, to})
				continue
			}
			// Made all day, a time is the day it lands on; made timed, a day
			// is the time it lands at, in the form the series' start takes.
			if series != nil && was != now && whole(head) == was {
				var form *ical_line
				if now {
					form = ical_dated_line(item.name, ical_date(ical_dating(to, timezone, nil)))
				} else {
					identifier := naming.identifier(to, nil, nil)
					form = &ical_line{name: item.name, parameters: identifier.parameters, value: identifier.value}
				}
				after = append(after, form)
				moves = append(moves, moved{form, from, to})
				continue
			}
			opens := ical_moving(item, head, shift, timezone)
			landed := opens
			if entry.period != nil {
				// A period keeps its duration, and an end follows its start by
				// the time the period lasts (lasting).
				closes := *entry.period
				if !ical_duration_start.MatchString(ical_trim(*entry.period)) {
					closes = ical_lasting(item, opens, *entry.period, from, to, timezone)
				}
				landed = opens.valued(opens.value + "/" + closes)
			}
			after = append(after, landed)
			moves = append(moves, moved{landed, from, to})
		}
	}
	excluded := map[int64]bool{}
	for _, move := range moves {
		if move.item.name == "EXDATE" {
			excluded[move.from] = true
		}
	}
	listed := map[int64]bool{}
	landed := map[int64]bool{}
	for _, move := range moves {
		if move.item.name == "RDATE" {
			landed[move.to] = true
			if !excluded[move.from] {
				listed[move.to] = true
			}
		}
	}
	lost := map[*ical_line]bool{}
	for _, move := range moves {
		if move.item.name == "EXDATE" && (listed[move.to] || (keep != nil && !landed[move.to] && !keep(move.from, move.to))) {
			lost[move.item] = true
		}
	}
	// Dates the move takes from other instants onto one value are written
	// once. Those that named one instant before are left as they were.
	written := map[string]int64{}
	for _, move := range moves {
		if lost[move.item] {
			continue
		}
		key := move.item.name + " " + ical_parameters_key(move.item.parameters) + " " + move.item.value
		if first, ok := written[key]; !ok {
			written[key] = move.from
		} else if first != move.from {
			lost[move.item] = true
		}
	}
	kept := []*ical_line{}
	for _, item := range after {
		if !lost[item] {
			kept = append(kept, item)
		}
	}
	return before, kept
}

// ical_preceding (floatingBefore) is the last floating reading that names
// an instant before start in timezone, as a floating UNTIL that cuts a
// series there must: the second before, or where the clocks read that a
// second time, the last they read twice.
func ical_preceding(start int64, timezone string) string {
	named := func(clock int64) bool { return ical_placing(clock, timezone) < start }
	last := ical_reading(start-1, timezone)
	// By as long as the clocks went back, every reading names start or later.
	beyond := last + start - ical_placing(last, timezone)
	for beyond-last > 1 {
		middle := ical_floor(last+beyond, 2)
		if named(middle) {
			last = middle
		} else {
			beyond = middle
		}
	}
	return ical_format_reading(ical_parted_dial(last))
}

var ical_bound_part = regexp.MustCompile(`(?i)^(UNTIL|COUNT)=`)

// ical_truncated (truncatedSeries) is the series cut to end just before the
// occurrence at start: the master's rule gains an UNTIL there and loses any
// COUNT, and the overrides and listed dates from that occurrence on are
// dropped. A series of listed dates alone keeps those before the
// occurrence. Nil when the occurrence is the series' first, since nothing
// would be left, or when the event is no series. A series of whole days
// ends the day before the occurrence's date.
func ical_truncated(components []*ical_block, start int64, timezone string, given *string) []*ical_block {
	master := ical_master(components)
	if master == nil {
		return nil
	}
	rule := ical_value(master, "RRULE")
	first, ok := ical_beginning(master, timezone)
	if (rule == "" && ical_property(master, "RDATE") == nil) || !ok || start <= first {
		return nil
	}
	dtstart := ical_property(master, "DTSTART")
	zone, _ := dtstart.first("TZID")
	// UNTIL is inclusive, and takes the form of DTSTART: the day before for
	// a whole-day series, otherwise the second before, in UTC, or as the
	// clock reads for a floating series, whose UNTIL must float too: the
	// second before the reading the occurrence cut at is written at, where
	// that is known, else the last reading placed before it.
	floating := ical_floating(dtstart)
	var until string
	switch {
	case ical_whole(dtstart.value):
		within := zone
		if within == "" {
			within = timezone
		}
		until = ical_date(ical_add(ical_dating(start, within, given), -1))
	case floating:
		if written, ok := ical_occurred(master, start, timezone, timezone, given); ok {
			until = ical_format_reading(ical_parted_dial(written - 1))
		} else {
			until = ical_preceding(start, timezone)
		}
	default:
		until = ical_utc(start - 1)
	}
	var parts []string
	for _, part := range strings.Split(rule, ";") {
		if !ical_bound_part.MatchString(part) {
			parts = append(parts, part)
		}
	}
	parts = append(parts, "UNTIL="+until)
	before, _ := ical_cut(master.properties, start, ical_shifting(start, start, ical_zones{source: "UTC", target: "UTC"}, timezone, ical_clocks{}, nil), timezone, nil, nil)
	properties := make([]*ical_line, len(before))
	for i, item := range before {
		if item.name == "RRULE" {
			item = item.valued(strings.Join(parts, ";"))
		}
		properties[i] = item
	}
	out := []*ical_block{{name: master.name, properties: properties, components: master.components}}
	for _, item := range components {
		if item == master {
			continue
		}
		if item.name == "VEVENT" {
			if instant := ical_instant(ical_property(item, "RECURRENCE-ID"), timezone); instant != nil && instant.seconds >= start {
				continue
			}
		}
		out = append(out, item)
	}
	return out
}

// === Moving a series ===

// ical_movement is how saving a draft over a master's series moves it
// (motion): the draft with the rule it then has, how its dates move, its
// zones, where its start begins, and whether a date may not land as far on
// as the start.
type ical_movement struct {
	draft  *ical_form
	shift  *ical_shift
	zone   ical_zones
	begins int64
	mapped bool
}

// ical_cutting is the occurrence a series is cut at, as the listing gives
// it.
type ical_cutting struct {
	start int64
	given *string
}

// ical_motion (motion) is how saving a draft over a master's series moves
// it: from the reading on the clock it repeated on of its start, or with at
// of the occurrence it is cut at, to the draft's start's on the clock it
// repeats on. The draft comes with the rule it then has: its rule as read,
// the days it names moved by the days between (turned) and the times of day
// by as far as the start (clocking), or while its repeat settings say the
// rule, their weekdays moved where they are the master's. A rule as read
// whose days or times cannot move so refuses the move, and nothing is
// written. The shift moves what the series carries: each date by as far as
// the start, but one the rule gives where an ordinal weekday moved onto the
// day the rule then names in its month, or nowhere where it names none
// there, and, cut at a date the series lists at another time of day than its
// own, from the rule's own reading on that day, the date itself, to to.
// mapped says a date may not land as far on as the start. Nil for a master
// with no start.
func ical_motion(budget *ical_budget, master *ical_block, draft *ical_form, timezone string, at *ical_cutting) *ical_movement {
	first, ok := ical_beginning(master, timezone)
	if !ok {
		return nil
	}
	zone := ical_zoning(master, draft, timezone)
	begins, _ := ical_instants(draft)
	opens, opened := ical_opening(master, zone.source, timezone)
	// A whole day reads at its midnight, though the clocks skip it.
	var to int64
	if draft.Allday {
		to = ical_clocked(draft.Start, 0)
	} else if written, ok := ical_live(ical_starting(draft), begins, zone.target, timezone); ok {
		to = written
	} else {
		to = ical_reading(begins, zone.target)
	}
	whole := ical_whole(ical_trim(ical_value(master, "DTSTART")))
	rule := ical_value(master, "RRULE")
	from := opens
	if !opened {
		from = ical_reading(first, zone.source)
	}
	// The occurrence cut at, as its instant reads and as it is written, and
	// whether it is a date listed at another time than its rule's own that
	// day, which its rule does not give, and whose times the rule takes from
	// its start, naming none of its own.
	named := false
	for _, part := range strings.Split(rule, ";") {
		if ical_time_named(ical_named_part(part)) {
			named = true
		}
	}
	var cut, written int64
	listed := false
	if at != nil {
		if whole {
			cut = ical_clocked(ical_dating(at.start, zone.source, at.given), 0)
		} else {
			cut = ical_reading(at.start, zone.source)
		}
		written = cut
		if !whole {
			if clock, ok := ical_occurred(master, at.start, zone.source, timezone, at.given); ok {
				written = clock
			}
		}
		own := written
		if !whole && opened {
			own = ical_floor(written, 86400)*86400 + ical_modulo(opens, 86400)
		}
		// One more often than daily gives a date on its steps at its own
		// time, whatever day its parts give; one off its steps, cut at, would
		// start a series whose steps keep that date or its own, not both.
		subdaily := ical_steps(ical_frequency(rule)) != 0
		var steps []string
		for _, part := range strings.Split(rule, ";") {
			switch ical_named_part(part) {
			case "FREQ", "INTERVAL", "BYHOUR", "BYMINUTE", "BYSECOND":
				steps = append(steps, part)
			}
		}
		stepped := subdaily && opened && ical_gives(strings.Join(steps, ";"), opens, written) != ical_no
		listed = written != own && !named && !stepped && (!opened || ical_gives(rule, opens, written) != ical_yes)
		from = written
		if listed {
			from = own
		}
		same := true
		if draft.Repeat.Rule == "" {
			same = ical_meaning(ical_rrule(draft.Repeat, timezone, false, false)) == ical_meaning(rule)
		}
		if same && subdaily && opened && !stepped {
			ical_refuse()
		}
	}
	own := draft
	// Where the occurrences of its rule land, where they land elsewhere than
	// as far on as the start, as an ordinal weekday's do (turned).
	var lands func(day string) (string, bool)
	// A timed series made all day: its dates move by their days, and its
	// rule names no time of day (daylong).
	made := draft.Allday && !whole
	// The occurrence a move by months measures its time of day from: the
	// series' first, where its rule does not give its start (travelled).
	real := from
	if draft.Carried != nil && at == nil && rule != "" && opened && ical_gives(rule, opens, opens) != ical_yes {
		if next, ok := ical_upcoming(budget, rule, opens, opens-1, "UTC", "UTC", nil); ok {
			real = next
		}
	}
	// The start a series made all day is judged on (daylong): its own, or
	// that of the new series a cut begins.
	var begun *int64
	if at == nil || (opened && ical_minutely(rule, opens, from) == ical_yes) {
		begun = ical_number_of(from)
	}
	reach := from
	if opened {
		reach = opens
	}
	// The master's rule moved, its times of day first, then its days; nil
	// where it cannot be, as for one that does not read.
	rewrite := func(value string) *ical_turn {
		if ical_malformed(value) {
			return nil
		}
		bare, ok := value, true
		if made {
			bare, ok = ical_daylong(value, begun)
		}
		if !ok {
			return nil
		}
		timed, ok := ical_clocking(bare, real, to, reach)
		if !ok {
			return nil
		}
		opening, _ := ical_parted(from)
		closing, _ := ical_parted(to)
		kept := ical_turned(timed, opening, closing, draft.Carried)
		if kept.refused {
			return nil
		}
		return &kept
	}
	if draft.Repeat.Rule != "" {
		// Saved where it was, it writes its rule as it reads, but that cut at
		// a date listed at another minute it names the minute it goes on at
		// (clocking), and that made all day names no time.
		if to != from || made {
			kept := rewrite(draft.Repeat.Rule)
			if kept == nil {
				ical_refuse()
			}
			own = draft.copy()
			own.Repeat.Rule = kept.rule
			lands = kept.day
		} else if at != nil && !ical_malformed(draft.Repeat.Rule) {
			if timed, ok := ical_clocking(draft.Repeat.Rule, from, to, reach); ok {
				own = draft.copy()
				own.Repeat.Rule = timed
			}
		}
	} else if draft.Repeat.Frequency == "weekly" && rule != "" {
		was := ical_repetition(rule, timezone, nil).Weekdays
		same := len(draft.Repeat.Weekdays) == len(was)
		for _, day := range draft.Repeat.Weekdays {
			found := false
			for _, held := range was {
				if held == day {
					found = true
				}
			}
			if !found {
				same = false
			}
		}
		opening, _ := ical_parted(from)
		closing, _ := ical_parted(to)
		days := ical_between(opening, closing)
		by := ical_modulo(days, 7)
		if same && by != 0 {
			weekdays := make([]int64, len(draft.Repeat.Weekdays))
			for i, day := range draft.Repeat.Weekdays {
				weekdays[i] = (day + by) % 7
			}
			ical_sort_numbers(weekdays)
			// Its week moves with them where it groups them and one would
			// cross its start, forward or back, as a rule's does (turned).
			start := "MO"
			if draft.Repeat.Week != nil {
				start = *draft.Repeat.Week
			}
			week := ical_weekday_index(start)
			crosses := false
			for _, day := range draft.Repeat.Weekdays {
				if ical_outside((day-week+7)%7 + days%7) {
					crosses = true
				}
			}
			own = draft.copy()
			own.Repeat.Weekdays = weekdays
			if draft.Repeat.Interval > 1 && crosses {
				own.Repeat.Week = ical_text_of(ical_weekdays[(week+by)%7])
			}
		}
	}
	// Settings that write the master's rule moved, whatever its end, take
	// what it carries where that rule does.
	if draft.Repeat.Rule == "" && rule != "" && to != from {
		if kept := rewrite(rule); kept != nil && ical_meaning(kept.rule) == ical_meaning(ical_rrule(own.Repeat, timezone, false, false)) {
			lands = kept.day
		}
	}
	daytime := func(clock int64) int64 { return ical_modulo(clock, 86400) }
	// An occurrence of the rule's goes where the turned rule has it in its
	// month, nowhere where it has none there, at its own time of day moved
	// as far as the occurrence moved, or made all day at the day's start.
	turn := func(clock int64) (int64, bool) {
		if lands == nil {
			return 0, false
		}
		on, _ := ical_parted(clock)
		day, ok := lands(on)
		if !ok {
			return 0, false
		}
		if made {
			return ical_clocked(day, 0), true
		}
		return ical_clocked(day, 0) + daytime(clock) + daytime(to) - daytime(real), true
	}
	// Where the series' first occurrence lands, where its rule does not give
	// its start: a date the rule does not give moves as far.
	var image int64
	imaged := false
	if lands != nil && real != from {
		image, imaged = turn(real)
	}
	var ruled ical_mapping
	if lands != nil && opened {
		// Read once for each date it is asked about.
		read := ical_pattern_read(rule)
		ruled = func(clock int64) (int64, int) {
			if read.minutely(opens, clock) == ical_yes {
				if value, ok := turn(clock); ok {
					return value, ical_landing_found
				}
				return 0, ical_landing_nowhere
			}
			if !imaged {
				return 0, ical_landing_unknown
			}
			if made {
				return ical_midnight(clock) + ical_midnight(image) - ical_midnight(real), ical_landing_found
			}
			return clock + image - real, ical_landing_found
		}
	}
	var mapping ical_mapping
	if ruled != nil || listed {
		mapping = func(clock int64) (int64, int) {
			if listed && (clock == cut || clock == written) {
				return to, ical_landing_found
			}
			if ruled == nil {
				return 0, ical_landing_unknown
			}
			return ruled(clock)
		}
	}
	shift := ical_shifting(first, begins, zone, timezone, ical_clocks{from: ical_number_of(from), to: ical_number_of(to), whole: whole, allday: made}, mapping)
	// A rule kept as read moves its end with the series, so a moved series
	// keeps the occurrences it had, as one with a COUNT does. The form's last
	// day is read again from it.
	if own.Repeat.Rule != "" && !shift.still {
		rule := ical_until_moved(own.Repeat.Rule, shift, timezone, zone.target)
		if rule != own.Repeat.Rule {
			var start *int64
			if !own.Allday {
				start = ical_number_of(begins)
			}
			until := ical_repetition(rule, zone.target, start).Until
			own = own.copy()
			own.Repeat.Rule, own.Repeat.Until = rule, until
		}
	}
	return &ical_movement{draft: own, shift: shift, zone: zone, begins: begins, mapped: mapping != nil}
}

// ical_sort_numbers sorts numbers in place, least first.
func ical_sort_numbers(values []int64) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}

var ical_until_moving = regexp.MustCompile(`(?i)(^|;)(` + ical_spacing + `*UNTIL` + ical_spacing + `*=)([^;]*)`)
var ical_zulu = regexp.MustCompile(`(?i)Z$`)

// ical_until_moved (untilMoved) is a rule with its UNTIL moved as shift
// moves the series' dates, written back in the form it had: a date for a
// series of whole days, as the clock reads on the zone the series now
// repeats in, target, for a floating one, and in UTC otherwise. As it is
// where it names no UNTIL, or one that does not read.
func ical_until_moved(rule string, shift *ical_shift, timezone, target string) string {
	until := ical_until_moving.FindStringSubmatch(rule)
	if until == nil {
		return rule
	}
	value := ical_trim(until[3])
	item := ical_plain_line("UNTIL", value)
	instant := ical_instant(item, timezone)
	if instant == nil {
		return rule
	}
	landed := shift.move(instant.seconds, item)
	var moved string
	switch {
	case instant.allday:
		moved = ical_date(ical_dating(landed, timezone, nil))
	case ical_zulu.MatchString(value):
		moved = ical_utc(landed)
	default:
		if clock := shift.clock(instant.seconds, item); clock != nil {
			moved = ical_format_reading(clock)
		} else {
			moved = ical_format_reading(&ical_dial{Day: ical_day_in(landed, target), Minutes: ical_minutes_in(landed, target), Seconds: ical_modulo(landed, 60)})
		}
	}
	return strings.Replace(rule, until[0], until[1]+until[2]+moved, 1)
}

// names (names) is whether the master's series has an occurrence at
// seconds: its rule gives it at the reading the series writes it at on
// zone's clock (gives), or it lists it. Unread where its rule is not read.
func (n *ical_namer) names(seconds int64) ical_verdict {
	master, zone, timezone := n.master, n.zone, n.timezone
	if n.lists(seconds) {
		return ical_yes
	}
	rule := ical_value(master, "RRULE")
	first, opened := ical_opening(master, zone, timezone)
	if rule == "" || !opened {
		begins, ok := ical_beginning(master, timezone)
		return ical_verdict_of(ok && begins == seconds)
	}
	whole := ical_whole(ical_trim(ical_value(master, "DTSTART")))
	var clock int64
	if whole {
		clock = ical_clocked(ical_dating(seconds, zone, nil), 0)
	} else if written, ok := n.occurred(seconds, nil); ok {
		clock = written
	} else {
		clock = ical_reading(seconds, zone)
	}
	if ical_placing(clock, zone) != seconds {
		return ical_no
	}
	return n.rule().gives(first, clock)
}

// ical_beginning (masterStart) is the instant a series' master begins,
// false for a component without a readable DTSTART.
func ical_beginning(master *ical_block, timezone string) (int64, bool) {
	if instant := ical_instant(ical_property(master, "DTSTART"), timezone); instant != nil {
		return instant.seconds, true
	}
	return 0, false
}

// ical_opening (opening) is the reading a series' start is written at: a
// whole day's at its midnight, though the clocks skip it.
func ical_opening(master *ical_block, zone, timezone string) (int64, bool) {
	dtstart := ical_property(master, "DTSTART")
	first, ok := ical_beginning(master, timezone)
	if dtstart == nil || !ok {
		return 0, false
	}
	if ical_whole(ical_trim(dtstart.value)) {
		return ical_clocked(ical_dating(first, zone, nil), 0), true
	}
	if clock, ok := ical_live(dtstart, first, zone, timezone); ok {
		return clock, true
	}
	return ical_reading(first, zone), true
}

// === Drafts of occurrences ===

// ical_rewound (seriesDraft) is the draft of the occurrence at start, as the
// editor holds it, moved back onto its series' start, which is what saving
// it to the whole series writes: the series' start moves by as far as the
// clock moved the occurrence from its place in the series, from the clock
// where the series repeated to the one where the draft has it repeat, and
// both ends move with it. The series' start is read as it is written, so
// one written at a time the clocks skip keeps that reading where it lands.
// A monthly or yearly series' start goes where its rule carries it
// (travelled). A draft already on the series' start is as it is.
func ical_rewound(budget *ical_budget, draft *ical_form, master *ical_block, start int64, timezone string, given *string) *ical_form {
	first, ok := ical_beginning(master, timezone)
	if !ok {
		return draft
	}
	begins, _ := ical_instants(draft)
	zone := ical_zoning(master, draft, timezone)
	own := ical_draft(master, draft.Calendar, timezone)
	rule := ical_value(master, "RRULE")
	if draft.Allday || own.Allday {
		// A whole day reads at its midnight, though the clocks skip it; a
		// timed occurrence at its reading in the series.
		var from int64
		if own.Allday {
			from = ical_clocked(ical_dating(start, zone.source, given), 0)
		} else if clock, ok := ical_occurred(master, start, zone.source, timezone, given); ok {
			from = clock
		} else {
			from = ical_reading(start, zone.source)
		}
		to := ical_reading(begins, zone.target)
		if draft.Allday {
			to = ical_clocked(draft.Start, 0)
		}
		// The occurrence its rule carries its start by, where it does.
		var carried *ical_route
		shift := ical_shifting(start, begins, zone, timezone, ical_clocks{from: &from, to: &to, whole: own.Allday}, func(clock int64) (int64, int) {
			travel := ical_travelled(budget, rule, from, to, clock)
			if travel == nil {
				return 0, ical_landing_unknown
			}
			route := travel.carried
			carried = &route
			return travel.clock, ical_landing_found
		})
		lands := shift.move(first, ical_property(master, "DTSTART"))
		// Made all day, it starts on the day its start lands on, where the
		// shift places it, and moves by whole days.
		var moved *ical_form
		if draft.Allday {
			moved = ical_restarted(draft, ical_dating(lands, timezone, nil), draft.StartTime)
		} else {
			moved = ical_moved(draft, lands-begins)
		}
		if carried == nil {
			return moved
		}
		moved = moved.copy()
		moved.Carried = carried
		return moved
	}
	written, ok := ical_live(ical_property(master, "DTSTART"), first, zone.source, timezone)
	base := written
	if !ok {
		base = ical_reading(first, zone.source)
	}
	// From the occurrence's reading in the series, which the form opens it
	// at, to the draft's own as written.
	from, ok := ical_occurred(master, start, zone.source, timezone, given)
	if !ok {
		from = ical_reading(start, zone.source)
	}
	to, ok := ical_live(ical_starting(draft), begins, zone.target, timezone)
	if !ok {
		to = ical_reading(begins, zone.target)
	}
	travel := ical_travelled(budget, rule, from, to, base)
	onto := base + to - from
	if travel != nil {
		onto = travel.clock
	}
	opens, minutes := ical_parted(onto)
	lands := ical_placing(onto, zone.target)
	// The occurrence its rule carries it by, even where it lands on that
	// occurrence's own instant.
	carry := func(form *ical_form) *ical_form {
		if travel == nil {
			return form
		}
		out := form.copy()
		route := travel.carried
		out.Carried = &route
		return out
	}
	if lands == begins {
		return carry(draft)
	}
	moved := carry(ical_moved(draft, lands-begins))
	closes, ending := ical_parted(ical_clocked(own.Finish, own.FinishTime) + onto - base)
	_, finish := ical_instants(moved)
	kept := ical_at(closes, ending, moved.Zone.Finish) == finish
	// The start is the series' reading, which names its own instant; an end
	// left at the moved instant holds it where that is the second time its
	// reading comes round (standing).
	out := moved.copy()
	out.Start, out.StartTime = opens, minutes
	var held *int64
	if kept {
		out.Finish, out.FinishTime = closes, ending
	} else {
		held = ical_held(moved, false)
	}
	return ical_holding(out, nil, held)
}

// ical_occurrence (occurrenceDraft) is a draft of the series as it stands
// at the occurrence starting at start: the master's own draft with its dates
// moved onto that occurrence. Its start reads as the series writes the
// occurrence (occurred), so one the clocks skip opens at the reading the
// series' first occurrence does; its end reads likewise where that reading
// places at the occurrence's end. given is the reading the listing gives it
// where its zone skips it, or for a series of whole days the date.
func ical_occurrence(master *ical_block, start int64, calendar, timezone string, given *string) *ical_form {
	draft := ical_draft(master, calendar, timezone)
	if draft.Allday {
		return ical_drawn(master, start, calendar, timezone, given)
	}
	zone := ical_repeats(ical_property(master, "DTSTART"), timezone)
	clock, ok := ical_occurred(master, start, zone, timezone, given)
	moved := ical_drawn(master, start, calendar, timezone, nil)
	if !ok || ical_current(zone) != ical_current(draft.Zone.Start) {
		return moved
	}
	distance := clock - ical_clocked(draft.Start, draft.StartTime)
	opens, minutes := ical_parted(clock)
	closes, ending := ical_parted(ical_clocked(draft.Finish, draft.FinishTime) + distance)
	_, finish := ical_instants(moved)
	kept := ical_at(closes, ending, moved.Zone.Finish) == finish
	// The start is the series' reading, which names its own instant; an end
	// left at the moved instant holds it where that is the second time its
	// reading comes round (standing).
	out := moved.copy()
	out.Start, out.StartTime = opens, minutes
	var held *int64
	if kept {
		out.Finish, out.FinishTime = closes, ending
	} else {
		held = ical_held(moved, false)
	}
	return ical_holding(out, nil, held)
}

// ical_dropped (droppedDraft) is a draft moved by as far as the clock moved
// the occurrence dragged, as the editor opens it (opened), to the reading
// the drop at start names on the draft's clock: by the days and time of day
// between. The drop's reading is dropped, the row it was dropped on, where
// the grid's clock it was read on is the draft's. Its end follows length
// seconds after its start. A monthly or yearly series moves by months where
// its rule gives the occurrence dragged (travelled): for an override, the
// one it replaces, at the reading slot on the draft's clock, moved as far
// as the override was.
func ical_dropped(budget *ical_budget, draft, opened *ical_form, start, length int64, dropped *ical_row, slot *ical_slot) *ical_form {
	zone := draft.Zone.Start
	// A reading to the minute, as a draft holds one.
	minute := func(seconds int64) int64 { return ical_floor(ical_reading(seconds, zone), 60) * 60 }
	var from int64
	if ical_current(opened.Zone.Start) == ical_current(zone) {
		from = ical_clocked(opened.Start, opened.StartTime)
	} else {
		begins, _ := ical_instants(opened)
		from = minute(begins)
	}
	to := minute(start)
	if dropped != nil && ical_current(dropped.zone) == ical_current(zone) {
		if row := ical_clocked(dropped.day, dropped.minutes); ical_placing(row, zone) == start {
			to = row
		}
	}
	// A monthly or yearly series' start goes where its rule carries it, as
	// many months on as the occurrence dragged, or that an override dragged
	// replaces.
	own := ical_clocked(draft.Start, draft.StartTime)
	occurrence := from
	if slot != nil {
		occurrence = ical_clocked(slot.Day, slot.Minutes)
	}
	travel := ical_travelled(budget, draft.Repeat.Rule, occurrence, occurrence+to-from, own)
	clock := own + to - from
	if travel != nil {
		clock = travel.clock
	}
	opens, minutes := ical_parted(clock)
	// Its end follows its start, seconds and all, by length, held where it
	// is the second time its reading comes round (standing).
	begins := ical_placing(clock, zone) + ical_seconds_of(draft, true)
	closes := ical_standing(begins+length, draft.Zone.Finish)
	out := draft.copy()
	out.Allday = false
	out.Start, out.StartTime = opens, minutes
	out.Finish, out.FinishTime = closes.day, closes.minutes
	if travel != nil {
		route := travel.carried
		out.Carried = &route
	}
	return ical_holding(out, nil, closes.instant)
}

// ical_resized (resizedDraft) is a draft with its start kept as it is
// written and where it is shown (noted), and its end length seconds after
// the instant it is shown at, as a resize of an occurrence leaves its
// series.
func ical_resized(draft *ical_form, length int64) *ical_form {
	start, _ := ical_shown(draft)
	closes := ical_standing(start+length, draft.Zone.Finish)
	out := draft.copy()
	out.Allday = false
	out.Finish, out.FinishTime = closes.day, closes.minutes
	return ical_holding(out, ical_noted(draft, true), closes.instant)
}

// ical_drawn (drawnDraft) is the draft of the occurrence starting at start
// as its instants read: the master's own draft moved onto it by the seconds
// between, or for a series of whole days by the days to the occurrence's
// date, the one the listing gives it where given. A drag of one occurrence
// alone lands where it is drawn, so it starts from this.
func ical_drawn(master *ical_block, start int64, calendar, timezone string, given *string) *ical_form {
	draft := ical_draft(master, calendar, timezone)
	first, ok := ical_beginning(master, timezone)
	if !ok {
		return draft
	}
	if draft.Allday {
		days := ical_between(draft.Start, ical_dating(start, draft.Zone.Start, given))
		out := draft.copy()
		out.Start = ical_add(draft.Start, days)
		out.Finish = ical_add(draft.Finish, days)
		return out
	}
	return ical_moved(draft, start-first)
}

// ical_opened (openedDraft) is the draft the editor opens an occurrence of a
// series on: the occurrence's own override where it has one, with the
// series' repeat, else the master moved onto the occurrence. An event that
// does not repeat reads as it is. governing is, for an occurrence an
// override for this and future occurrences governs, that override's
// RECURRENCE-ID and where the listing places the occurrence: with no
// override of its own, it opens from that override moved there. Nil without
// a master.
func ical_opened(components []*ical_block, start int64, calendar, timezone string, recurring bool, given *string, governing *ical_ruler) *ical_form {
	master := ical_master(components)
	if master == nil {
		return nil
	}
	if !recurring {
		return ical_draft(master, calendar, timezone)
	}
	repeat := ical_draft(master, calendar, timezone).Repeat
	if own := ical_override(components, start, timezone); own != nil {
		out := ical_draft(own, calendar, timezone)
		out.Repeat = repeat
		return out
	}
	if governed := ical_governed(components, start, calendar, timezone, governing); governed != nil {
		return governed
	}
	return ical_occurrence(master, start, calendar, timezone, given)
}

// ical_governed (governedDraft) is the draft of the occurrence at start an
// override for this and future occurrences governs: that override moved
// onto where the listing places the occurrence, with the series' repeat.
// Nil where the occurrence has an override of its own, or the override
// governing it is not found.
func ical_governed(components []*ical_block, start int64, calendar, timezone string, governing *ical_ruler) *ical_form {
	master := ical_master(components)
	if master == nil || governing == nil {
		return nil
	}
	if ical_override(components, start, timezone) != nil {
		return nil
	}
	ruling := ical_override(components, governing.override, timezone)
	if ruling == nil {
		return nil
	}
	out := ical_drawn(ruling, governing.start, calendar, timezone, nil).copy()
	out.Repeat = ical_draft(master, calendar, timezone).Repeat
	return out
}

// ical_json is a value as the web's JSON.stringify writes it, to tell a
// field changed from one that is not.
func ical_json(value any) string {
	text, _ := json.Marshal(value)
	return string(text)
}

// ical_rebased (rebased) is a draft of an occurrence an override for this
// and future occurrences governs, opened from that override as opened, as
// "All events" writes it onto the series: the master's own draft of the
// occurrence, placed, with each field the form changed from opened taken
// from the form, and its ends moved as far as the form moved them. A form
// made all day or timed, or moved to another zone, keeps its times as
// given, moved as far as the override placed the occurrence from the
// series' own place.
func ical_rebased(draft, opened, placed *ical_form) *ical_form {
	same := func(a, b any) bool { return ical_json(a) == ical_json(b) }
	own := placed.copy()
	if !same(draft.Title, opened.Title) {
		own.Title = draft.Title
	}
	if !same(draft.Calendar, opened.Calendar) {
		own.Calendar = draft.Calendar
	}
	if !same(draft.Location, opened.Location) {
		own.Location = draft.Location
	}
	if draft.Colour != nil && !same(draft.Colour, opened.Colour) {
		own.Colour = draft.Colour
	}
	if draft.URL != nil && !same(draft.URL, opened.URL) {
		own.URL = draft.URL
	}
	if draft.Tentative != nil && !same(draft.Tentative, opened.Tentative) {
		own.Tentative = draft.Tentative
	}
	if !same(draft.Repeat, opened.Repeat) {
		own.Repeat = draft.Repeat
	}
	if !same(draft.Reminders, opened.Reminders) {
		own.Reminders = draft.Reminders
	}
	// The rich copy of the description goes with it.
	if !same(draft.Description, opened.Description) || !same(draft.Original, opened.Original) {
		own.Description, own.Original = draft.Description, draft.Original
	}
	timing := [][2]any{
		{draft.Allday, opened.Allday}, {draft.Start, opened.Start}, {draft.StartTime, opened.StartTime},
		{draft.Finish, opened.Finish}, {draft.FinishTime, opened.FinishTime}, {draft.Zone, opened.Zone},
		{draft.Instants, opened.Instants}, {draft.Seconds, opened.Seconds}, {draft.Floating, opened.Floating},
		{draft.Carried, opened.Carried},
	}
	unchanged := true
	for _, pair := range timing {
		if !same(pair[0], pair[1]) {
			unchanged = false
		}
	}
	if unchanged {
		return own
	}
	from, left := ical_instants(opened)
	to, ends := ical_instants(draft)
	if same(draft.Allday, opened.Allday) && same(draft.Zone, opened.Zone) && same(draft.Floating, opened.Floating) {
		return ical_shifted(own, func(seconds int64) int64 { return seconds + to - from }, func(seconds int64) int64 { return seconds + ends - left })
	}
	begins, _ := ical_instants(placed)
	times := ical_moved(draft, begins-from)
	out := own.copy()
	out.Allday, out.Start, out.StartTime = times.Allday, times.Start, times.StartTime
	out.Finish, out.FinishTime, out.Zone = times.Finish, times.FinishTime, times.Zone
	out.Instants, out.Seconds, out.Floating, out.Carried = times.Instants, times.Seconds, times.Floating, times.Carried
	return out
}

// ical_formed (seriesForm) is the editor's draft of the occurrence at start
// as "All events" reads it: as it is, but for one an override for this and
// future occurrences governs, which the form opened from that override and
// whose changes go onto the master's own draft of the occurrence (rebased).
func ical_formed(components []*ical_block, draft *ical_form, start int64, timezone string, given *string, governing *ical_ruler) *ical_form {
	master := ical_master(components)
	opened := ical_governed(components, start, draft.Calendar, timezone, governing)
	if master == nil || opened == nil {
		return draft
	}
	return ical_rebased(draft, opened, ical_occurrence(master, start, draft.Calendar, timezone, given))
}

// ical_situated (situated) is the day and time of day of the occurrence of
// a series at start on the clock the series repeats on: as an override of
// it names it by its RECURRENCE-ID as written, though the clocks skip that
// reading, else as the series writes it (occurred); a series of whole days'
// at its date's midnight. Nil without a master.
func ical_situated(components []*ical_block, start int64, timezone string, given *string) *ical_slot {
	master := ical_master(components)
	if master == nil {
		return nil
	}
	dtstart := ical_property(master, "DTSTART")
	if dtstart == nil {
		return nil
	}
	zone := ical_repeats(dtstart, timezone)
	if ical_whole(ical_trim(dtstart.value)) {
		return &ical_slot{Day: ical_dating(start, zone, given), Minutes: 0}
	}
	var id *ical_line
	if own := ical_override(components, start, timezone); own != nil {
		id = ical_property(own, "RECURRENCE-ID")
	}
	if clock, ok := ical_live(id, start, zone, timezone); ok {
		return ical_parted_slot(clock)
	}
	if clock, ok := ical_occurred(master, start, zone, timezone, given); ok {
		return ical_parted_slot(clock)
	}
	return ical_parted_slot(ical_reading(start, zone))
}

// ical_saved (savedComponents) is what saving the editor's draft for the
// occurrence at start writes. The draft holds that occurrence's dates, so
// "All events" first moves it back onto the series' start (seriesDraft), and
// replaces the occurrence's own override rather than leaving it over the
// series. An occurrence an override for this and future occurrences governs
// writes onto the series what the form changed (seriesForm).
func ical_saved(budget *ical_budget, components []*ical_block, draft *ical_form, scope string, start int64, timezone string, given *string, governing *ical_ruler) []*ical_block {
	master := ical_master(components)
	if scope != "all" || master == nil {
		return ical_edited(budget, components, draft, scope, start, timezone, given, governing)
	}
	written := ical_rewound(budget, ical_formed(components, draft, start, timezone, given, governing), master, start, timezone, given)
	return ical_edited(budget, ical_replaced(components, start, timezone), written, "all", start, timezone, nil, nil)
}

// ical_halved (savedSplit) is the two events saving the editor's draft for
// "This and following" writes, as ical_split builds them, less the override
// of the occurrence the draft was opened on. Nil on the series' first
// occurrence.
func ical_halved(budget *ical_budget, components []*ical_block, draft *ical_form, start int64, timezone string, given *string, governing *ical_ruler) *ical_halves {
	return ical_split(budget, ical_replaced(components, start, timezone), draft, start, timezone, given, governing)
}

// ical_continued (savedDraft) is the editor's draft of the occurrence at
// start as saving it for "All events" leaves that occurrence: where the
// written series has it, which may not be where the form put it; or the one
// event a series made not to repeat becomes, at its start. The form goes on
// from there. One an override for this and future occurrences governs goes
// on as far from where the series has it as the override places it.
func ical_continued(budget *ical_budget, components []*ical_block, draft *ical_form, start int64, timezone string, given *string, governing *ical_ruler) *ical_form {
	master := ical_master(components)
	if master == nil {
		return draft
	}
	form := ical_formed(components, draft, start, timezone, given, governing)
	opened, _ := ical_instants(draft)
	formed, _ := ical_instants(form)
	offset := opened - formed
	written := ical_rewound(budget, form, master, start, timezone, given)
	if !ical_recurs(ical_compose(written, master)) {
		return written
	}
	move := ical_motion(budget, master, written, timezone, nil)
	// The occurrence read as the series writes it: at the reading the
	// listing gives one the clocks skip, a whole day at its midnight.
	read := ical_property(master, "DTSTART")
	if read != nil && ical_parse_reading(given) != nil {
		read = read.valued(*given)
	}
	if move == nil || !move.mapped {
		return draft
	}
	// One its rule now gives no day goes on at the written series' next
	// occurrence after it, or at its start where none follows.
	lands, ok := move.shift.lands(start, read)
	if !ok {
		lands = ical_following(budget, ical_edited(budget, ical_replaced(components, start, timezone), written, "all", start, timezone, nil, nil)[0], start, move.zone.target, timezone)
	}
	lands += offset
	if lands == opened {
		return draft
	}
	minutes := draft.StartTime
	if !draft.Allday {
		minutes = ical_minutes_in(lands, move.zone.target)
	}
	return ical_restarted(draft, ical_dating(lands, move.zone.target, nil), minutes)
}

// ical_successor (savedGovernor) is where an "All events" save leaves the
// occurrence at start an override for this and future occurrences governs,
// once the series is written as written: the occurrence of the written
// series it is, short of placed, where the save drew it, by as far as the
// override puts it from the series' place, and the override governing it
// there: the last one for this and future occurrences written before it.
func ical_successor(components, written []*ical_block, draft *ical_form, start, placed int64, timezone string, given *string, governing *ical_ruler) (int64, int64, bool) {
	if governing == nil {
		return 0, 0, false
	}
	form := ical_formed(components, draft, start, timezone, given, governing)
	opened, _ := ical_instants(draft)
	formed, _ := ical_instants(form)
	occurrence := placed - (opened - formed)
	found := false
	var override int64
	for _, item := range written {
		if item.name != "VEVENT" || !ical_ranged(item) {
			continue
		}
		instant := ical_instant(ical_property(item, "RECURRENCE-ID"), timezone)
		if instant == nil || instant.seconds >= occurrence {
			continue
		}
		if !found || instant.seconds > override {
			override = instant.seconds
		}
		found = true
	}
	return occurrence, override, found
}

// ical_replaced (replaced) is the event without the override of the
// occurrence at start. Only the editor drops it: a drag starts from the
// master and moves the override along with its occurrence.
func ical_replaced(components []*ical_block, start int64, timezone string) []*ical_block {
	if own := ical_override(components, start, timezone); own != nil {
		return ical_without(components, own)
	}
	return components
}

// === Cutting a series ===

// ical_halves is a series cut in two: the old event, and the new one.
type ical_halves struct {
	before []*ical_block
	after  []*ical_block
}

// ical_lag is how much of a shift the overrides' own times do not move
// by, on the series' clock and in days.
type ical_lag struct {
	clock int64
	days  int64
}

// ical_lag_none moves the overrides as far as the shift.
var ical_lag_none = ical_lag{}

// ical_split (splitSeries) is an edit of the occurrence at start and every
// one after it: the series is cut in two. before is the old event, ending
// just before the occurrence; after is a new event whose master is draft,
// the series as it now goes on from there. The old overrides and listed
// dates from the cut onwards move to the new event, shifted as the draft
// shifted the occurrence, and its rule keeps the old one's end; a COUNT is
// left for the server to shorten by the occurrences the old event keeps. A
// draft that does not repeat leaves the new event none of them. Nil when the
// occurrence is the series' first. A draft opened from the override for
// this and future occurrences that governs the occurrence begins the new
// series where that override placed it: the overrides carried name their
// occurrences moved as far as the series' are, but their own times move by
// as far as the draft was moved from there alone.
func ical_split(budget *ical_budget, components []*ical_block, draft *ical_form, start int64, timezone string, given *string, governing *ical_ruler) *ical_halves {
	before := ical_truncated(components, start, timezone, given)
	master := ical_master(components)
	var move *ical_movement
	if master != nil {
		move = ical_motion(budget, master, draft, timezone, &ical_cutting{start: start, given: given})
	}
	if before == nil || master == nil || move == nil {
		return nil
	}
	// How far the governing override placed the occurrence from its place in
	// the series, on the series' clock, which the overrides carried do not
	// move by.
	governed := ical_governed(components, start, draft.Calendar, timezone, governing)
	offset := ical_lag_none
	if governed != nil {
		if slot := ical_situated(components, start, timezone, given); slot != nil {
			begins, _ := ical_instants(governed)
			placed := ical_reading(begins, move.zone.source)
			day, _ := ical_parted(placed)
			offset = ical_lag{clock: placed - ical_clocked(slot.Day, slot.Minutes), days: ical_between(slot.Day, day)}
		}
	}
	zone, begins, shift := move.zone, move.begins, move.shift
	head := ical_compose(move.draft, master)
	if !ical_recurs(head) {
		return &ical_halves{before: before, after: []*ical_block{head}}
	}
	_, dates := ical_cut(master.properties, start, shift, timezone, nil, head)
	var listed []*ical_line
	for _, item := range dates {
		if item.name == "RDATE" || item.name == "EXDATE" {
			listed = append(listed, item)
		}
	}
	// An occurrence at the second time its reading comes round begins a
	// series written at that reading (bare), the first, so that it repeats
	// on its zone's clock. The first, which the old series keeps, is left
	// out, and the second listed beside it, as an occurrence of its own.
	var second *int64
	if ical_bare(draft) {
		second = ical_noted(draft, true)
	}
	// The new series has as many occurrences as the old had at or after the
	// cut. The server takes from its COUNT those the old rule gave before
	// it, so one begun at a date the old rule did not give counts that start
	// too where its own rule gives it, and lets one more in. A rule with none
	// left, and not giving the start either, goes.
	rule := ical_value(head, "RRULE")
	opens := ical_clocked(draft.Start, draft.StartTime)
	extra := ical_added(master, start, zone.source, timezone, given)
	counted := extra && ical_gives(rule, opens, opens) != ical_no
	count, limited := ical_limit(rule)
	none := extra && !counted && limited && ical_spent(budget, master, count, start, zone.source, timezone)
	named := ical_identifier(head, begins, timezone, nil, nil)
	moved := listed
	if second != nil {
		moved = nil
		for _, item := range listed {
			keep := item.name != "RDATE"
			if !keep {
				keep = true
				for _, day := range ical_list(item, timezone) {
					if day.known && day.seconds == *second {
						keep = false
					}
				}
			}
			if keep {
				moved = append(moved, item)
			}
		}
		moved = append(moved, ical_plain_line("RDATE", ical_utc(*second)), &ical_line{name: "EXDATE", parameters: named.parameters, value: named.value})
	}
	var properties []*ical_line
	for _, item := range head.properties {
		if item.name == "RDATE" || item.name == "EXDATE" || (none && item.name == "RRULE") {
			continue
		}
		if counted && item.name == "RRULE" {
			item = item.valued(ical_raised(item.value))
		}
		properties = append(properties, item)
	}
	properties = append(properties, moved...)
	carried := ical_carried(components, master, head, start, shift, draft.Calendar, timezone, nil, offset)
	// An exclusion or an override that, moved, names no occurrence of the
	// new series goes.
	series := &ical_block{name: head.name, properties: properties, components: head.components}
	onward := ical_namer_of(series, zone.target, timezone)
	occurs := func(item *ical_line) bool {
		if item == nil {
			return true
		}
		instant := ical_instant(item, timezone)
		return instant == nil || onward.names(instant.seconds) != ical_no
	}
	first := &ical_block{name: series.name, components: series.components, properties: []*ical_line{}}
	for _, item := range properties {
		if item.name != "EXDATE" || occurs(item) {
			first.properties = append(first.properties, item)
		}
	}
	after := []*ical_block{first}
	for _, item := range carried {
		if occurs(ical_property(item, "RECURRENCE-ID")) {
			after = append(after, item)
		}
	}
	return &ical_halves{before: before, after: after}
}

// ical_kept (kept) is written, a RECURRENCE-ID naming a moved occurrence,
// with the parameters of named, the one it replaces, other than its own
// form's (TZID, VALUE): RANGE=THISANDFUTURE among them.
func ical_kept(written, named *ical_line) *ical_line {
	params := map[string][]string{}
	for key, values := range named.parameters {
		if upper := strings.ToUpper(key); upper != "TZID" && upper != "VALUE" {
			params[key] = values
		}
	}
	if len(params) == 0 {
		return written
	}
	merged := map[string][]string{}
	for key, values := range written.parameters {
		merged[key] = values
	}
	for key, values := range params {
		merged[key] = values
	}
	return &ical_line{name: written.name, parameters: merged, value: written.value}
}

// ical_carried (carriedOverrides) is the overrides of occurrences at or
// after from, following a master that moved as shift moves a date: each
// keeps its own title and zones, moves by the same shift, its start and its
// end each, one all day by the whole days its occurrence's day moves, and
// names its occurrence, moved likewise, as the new master does. A move
// taking overrides of two occurrences onto one is refused: either would
// lose the other's changes. Copies of one override move together. offset is
// how much of the shift the overrides' own times do not move by.
func ical_carried(components []*ical_block, master, head *ical_block, from int64, shift *ical_shift, calendar, timezone string, keep func(from, to int64) bool, offset ical_lag) []*ical_block {
	out := []*ical_block{}
	// The occurrences the overrides kept replace: two on one would each lose
	// the other's changes, so the move is refused. A copy of one override,
	// as another client may store, is not another.
	replaced := map[int64]int64{}
	claim := func(seconds, source int64) {
		if first, ok := replaced[seconds]; ok && first != source {
			ical_refuse()
		}
		replaced[seconds] = source
	}
	// The new master, read once for every occurrence named in it.
	naming := ical_naming(head, timezone)
	for _, item := range components {
		if item == master || item.name != "VEVENT" {
			continue
		}
		id := ical_property(item, "RECURRENCE-ID")
		if id == nil {
			continue
		}
		instant := ical_instant(id, timezone)
		if instant == nil || instant.seconds < from {
			continue
		}
		occurrence := shift.move(instant.seconds, id)
		named := shift.clock(instant.seconds, id)
		// An override stays as it is while its occurrence does, by instant
		// and by reading. One that names it as a day where the series is now
		// timed, or at a time where it is now all day, names it in the
		// series' form.
		whole := func(value string) bool { return ical_whole(ical_trim(value)) }
		if occurrence == instant.seconds && (named == nil || ical_format_reading(named) == ical_trim(id.value)) && whole(id.value) == whole(ical_value(head, "DTSTART")) {
			claim(instant.seconds, instant.seconds)
			out = append(out, item)
			continue
		}
		// One keep refuses, from its occurrence to where it lands, goes.
		if keep != nil && !keep(instant.seconds, occurrence) {
			continue
		}
		claim(occurrence, instant.seconds)
		read := ical_draft(item, calendar, timezone)
		opens := ical_property(item, "DTSTART")
		closes := ical_property(item, "DTEND")
		// Its ends move as far on the clock as the occurrence it replaces,
		// so one moved off it stays as far from it. One all day moves by the
		// whole days its occurrence's day moves.
		along := shift.along(shift.by(instant.seconds, id) - offset.clock)
		var moved *ical_form
		if read.Allday {
			moved = ical_restarted(read, ical_add(read.Start, shift.days(instant.seconds, id)-offset.days), read.StartTime)
		} else {
			moved = ical_shifted(read, func(seconds int64) int64 { return along.move(seconds, opens) }, func(seconds int64) int64 { return along.move(seconds, closes) })
		}
		// Each end written on the series' clock keeps its moved reading,
		// which may be one the clocks skip.
		start, finish := ical_instants(read)
		placed := moved.copy()
		if !read.Allday && opens != nil {
			if first := along.clock(start, opens); first != nil {
				placed.Start, placed.StartTime = first.Day, first.Minutes
			}
		}
		if !read.Allday && closes != nil {
			if last := along.clock(finish, closes); last != nil {
				placed.Finish, placed.FinishTime = last.Day, last.Minutes
			}
		}
		// The end follows the moved start by the time the override lasted:
		// at its moved reading where that names the instant, else at the
		// instant, held where it is the second time its reading comes round.
		begins, ends := ical_instants(placed)
		target := begins + finish - start
		own := placed
		if !read.Allday && ends != target {
			stand := ical_standing(target, placed.Zone.Finish)
			ended := placed.copy()
			ended.Finish, ended.FinishTime = stand.day, stand.minutes
			own = ical_holding(ended, ical_held(placed, true), stand.instant)
		}
		rewritten := ical_compose(ical_lone(own), item)
		override := &ical_block{name: rewritten.name, components: rewritten.components}
		for _, entry := range rewritten.properties {
			if !ical_series_names[entry.name] {
				override.properties = append(override.properties, entry)
			}
		}
		override.properties = append(override.properties, ical_kept(naming.identifier(occurrence, named, nil), id))
		out = append(out, override)
	}
	return out
}

// === Copying ===

// ical_copied (copyDraft) is the draft a copy of an occurrence opens the
// editor on: for "This event", the occurrence alone as the editor shows it,
// its own override where it has one, else the override for this and future
// occurrences governing it moved onto it (ical_governed), else the master
// moved onto it, with no repeat; for "All events", the whole series as its
// master describes it. Nil without a master.
func ical_copied(components []*ical_block, start int64, calendar, timezone, scope string, given *string, governing *ical_ruler) *ical_form {
	master := ical_master(components)
	if master == nil {
		return nil
	}
	if scope == "all" {
		return ical_draft(master, calendar, timezone)
	}
	if override := ical_override(components, start, timezone); override != nil {
		return ical_lone(ical_draft(override, calendar, timezone))
	}
	if governed := ical_governed(components, start, calendar, timezone, governing); governed != nil {
		return ical_lone(governed)
	}
	return ical_lone(ical_occurrence(master, start, calendar, timezone, given))
}

// ical_duplicate (formCopy) is the draft a copy opens on when the editor
// holds changes not yet saved: the form as it stands. The form of a series
// holds the opened occurrence's dates, so "This event" copies it where it
// is, with no repeat, and "All events" moves it back to the series' start
// as saving does, its rule's weekdays moving with that start.
func ical_duplicate(budget *ical_budget, draft *ical_form, components []*ical_block, start int64, timezone, scope string, recurring bool, given *string) *ical_form {
	master := ical_master(components)
	if !recurring || master == nil {
		return draft
	}
	if scope == "one" {
		return ical_lone(draft)
	}
	// Its rule's weekdays move with its start, as saving moves them, and the
	// repeat settings name those its rule then does.
	written := ical_rewound(budget, draft, master, start, timezone, given)
	moved := written
	if move := ical_motion(budget, master, written, timezone, nil); move != nil {
		moved = move.draft
	}
	if moved.Repeat.Rule == "" || moved.Repeat.Rule == written.Repeat.Rule {
		return moved
	}
	out := moved.copy()
	out.Repeat.Weekdays = ical_repetition(moved.Repeat.Rule, timezone, nil).Weekdays
	return out
}

// ical_carry (carriedDraft) is a series' draft with its start moved by the
// days its occurrence on the day from is moved to the day to, its end
// following: where its rule carries it, as many months on for a monthly or
// yearly one (travelled), else as many days on. minutes is the time of day
// the occurrence is at on the series' clock, at which its rule must give
// it, the start's where not given.
func ical_carry(budget *ical_budget, draft *ical_form, from, to string, minutes *int64) *ical_form {
	// A series of whole days is read at its midnights.
	var own, at int64
	if !draft.Allday {
		own = draft.StartTime
		at = own
		if minutes != nil {
			at = *minutes
		}
	}
	travel := ical_travelled(budget, draft.Repeat.Rule, ical_clocked(from, at), ical_clocked(to, at), ical_clocked(draft.Start, own))
	if travel == nil {
		return ical_restarted(draft, ical_add(draft.Start, ical_between(from, to)), draft.StartTime)
	}
	// A start its rule does not give takes its first occurrence's time too.
	day, minute := ical_parted(travel.clock)
	if draft.Allday {
		minute = draft.StartTime
	}
	out := ical_restarted(draft, day, minute).copy()
	route := travel.carried
	out.Carried = &route
	return out
}
