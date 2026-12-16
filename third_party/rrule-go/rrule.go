// 2017-2022, Teambition. All rights reserved.

package rrule

import (
	"errors"
	"fmt"
	"math"
	"sort"
	"sync/atomic"
	"time"
)

// Every mask is 7 days longer to handle cross-year weekly periods.
var (
	M366MASK     []int
	M365MASK     []int
	MDAY366MASK  []int
	MDAY365MASK  []int
	NMDAY366MASK []int
	NMDAY365MASK []int
	WDAYMASK     []int
	M366RANGE    = []int{0, 31, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335, 366}
	M365RANGE    = []int{0, 31, 59, 90, 120, 151, 181, 212, 243, 273, 304, 334, 365}
)

func init() {
	M366MASK = concat(repeat(1, 31), repeat(2, 29), repeat(3, 31),
		repeat(4, 30), repeat(5, 31), repeat(6, 30), repeat(7, 31),
		repeat(8, 31), repeat(9, 30), repeat(10, 31), repeat(11, 30),
		repeat(12, 31), repeat(1, 7))
	M365MASK = concat(M366MASK[:59], M366MASK[60:])
	M29, M30, M31 := rang(1, 30), rang(1, 31), rang(1, 32)
	MDAY366MASK = concat(M31, M29, M31, M30, M31, M30, M31, M31, M30, M31, M30, M31, M31[:7])
	MDAY365MASK = concat(MDAY366MASK[:59], MDAY366MASK[60:])
	M29, M30, M31 = rang(-29, 0), rang(-30, 0), rang(-31, 0)
	NMDAY366MASK = concat(M31, M29, M31, M30, M31, M30, M31, M31, M30, M31, M30, M31, M31[:7])
	NMDAY365MASK = concat(NMDAY366MASK[:31], NMDAY366MASK[32:])
	for i := 0; i < 55; i++ {
		WDAYMASK = append(WDAYMASK, []int{0, 1, 2, 3, 4, 5, 6}...)
	}
}

// Frequency denotes the period on which the rule is evaluated.
type Frequency int

// Constants
const (
	YEARLY Frequency = iota
	MONTHLY
	WEEKLY
	DAILY
	HOURLY
	MINUTELY
	SECONDLY
)

// Weekday specifying the nth weekday.
// Field N could be positive or negative (like MO(+2) or MO(-3).
// Not specifying N (0) is the same as specifying +1.
type Weekday struct {
	weekday int
	n       int
}

// Nth return the nth weekday
// __call__ - Cannot call the object directly,
// do it through e.g. TH.nth(-1) instead,
func (wday *Weekday) Nth(n int) Weekday {
	return Weekday{wday.weekday, n}
}

// N returns index of the week, e.g. for 3MO, N() will return 3
func (wday *Weekday) N() int {
	return wday.n
}

// Day returns index of the day in a week (0 for MO, 6 for SU)
func (wday *Weekday) Day() int {
	return wday.weekday
}

// Weekdays
var (
	MO = Weekday{weekday: 0}
	TU = Weekday{weekday: 1}
	WE = Weekday{weekday: 2}
	TH = Weekday{weekday: 3}
	FR = Weekday{weekday: 4}
	SA = Weekday{weekday: 5}
	SU = Weekday{weekday: 6}
)

// ROption offers options to construct a RRule instance.
// For performance, it is strongly recommended providing explicit ROption.Dtstart, which defaults to `time.Now().UTC().Truncate(time.Second)`.
type ROption struct {
	Freq       Frequency
	Dtstart    time.Time
	Interval   int
	Wkst       Weekday
	Count      int
	Until      time.Time
	Bysetpos   []int
	Bymonth    []int
	Bymonthday []int
	Byyearday  []int
	Byweekno   []int
	Byweekday  []Weekday
	Byhour     []int
	Byminute   []int
	Bysecond   []int
	Byeaster   []int
	// Changed for Mochi: the clock reading the rule's start is written at,
	// as a time in UTC that reads it, where Dtstart's zone skips it, so
	// that Dtstart, the time it resolved to, reads otherwise; zero for a
	// start that reads as written. The rule's first day, and the month, day,
	// weekday and time of day its occurrences take when it names none, are
	// read from it: a weekly 02:30 begun on a day the clocks skip 02:00-03:00
	// was built at 01:30 every week after.
	Reading time.Time
	// Changed for Mochi: the last clock reading the rule may build an
	// occurrence at, as a time in UTC that reads it; zero for none. An UNTIL
	// written without Z names a reading in the rule's zone (RFC 5545
	// 3.3.10), and a date names the readings of its day. Bounding the
	// readings holds where the zone skips that reading or the day's end,
	// which, placed after the gap, falls on the next day: a daily 00:30
	// series until 30 March was listed on the 31st where Nuuk skips 23:00 to
	// midnight.
	Through time.Time
}

// RRule offers a small, complete, and very fast, implementation of the recurrence rules
// documented in the iCalendar RFC, including support for caching of results.
type RRule struct {
	OrigOptions             ROption
	Options                 ROption
	freq                    Frequency
	dtstart                 time.Time
	interval                int
	wkst                    int
	count                   int
	until                   time.Time
	bysetpos                []int
	bymonth                 []int
	bymonthday, bynmonthday []int
	byyearday               []int
	byweekno                []int
	byweekday               []int
	bynweekday              []Weekday
	byhour                  []int
	byminute                []int
	bysecond                []int
	byeaster                []int
	timeset                 []time.Time
	len                     int
	// Changed for Mochi: byyearday as a lookup, each day from -366 at 0,
	// and the BYEASTER offsets that can mark a day. See buildRRule.
	yeardays []bool
	easter   []int
	// Changed for Mochi: the clock reading of each occurrence a walk built at
	// a time its zone skips, by the Unix time it resolved to. See Reading.
	readings map[int64]time.Time
	// Changed for Mochi: the reading the rule starts from: ROption.Reading,
	// or Dtstart's own. See start.
	reading time.Time
	// Changed for Mochi: ROption.Through; see past.
	through time.Time
}

// Changed for Mochi: start is the reading the rule starts from, as a time in
// UTC that reads it.
func (r *RRule) start() time.Time {
	return r.reading
}

// Changed for Mochi: Reading answers the clock reading the rule built an
// occurrence at, as a time in UTC that reads it, when the occurrence's zone
// skips that reading (the clocks go forward over it), so that the occurrence
// reads otherwise there; ok is false for any other occurrence. Only the
// occurrences a walk has built are known.
func (r *RRule) Reading(occurrence time.Time) (reading time.Time, ok bool) {
	reading, ok = r.readings[occurrence.Unix()]
	return reading, ok
}

// Changed for Mochi: built records the reading an occurrence was built at
// when the time it resolved to reads otherwise, and reports how far that time
// is past the reading, zero for one that reads as built. A reading that
// exists, or that the clocks repeat, reads as it was built and is not kept. A skipped reading is placed after the gap (Wall), at the time
// of the reading a gap later, such as the 03:30 after a skipped 02:30: where
// the rule builds that one too, the two are one occurrence, which reads as
// written, and emit forgets the skipped one's reading.
func (r *RRule) built(occurrence time.Time, year int, month time.Month, day, hour, minute, second, nanosecond int) time.Duration {
	y, m, d := occurrence.Date()
	h, mi, s := occurrence.Clock()
	if y == year && m == month && d == day && h == hour && mi == minute && s == second {
		return 0
	}
	if r.readings == nil {
		r.readings = map[int64]time.Time{}
	}
	reading := time.Date(year, month, day, hour, minute, second, nanosecond, time.UTC)
	r.readings[occurrence.Unix()] = reading
	return time.Date(y, m, d, h, mi, s, occurrence.Nanosecond(), time.UTC).Sub(reading)
}

// Changed for Mochi: intervalPast is longer than the seconds from the year 0
// to the year 9999, the most periods of any frequency between them, so a rule
// stepping by it, of whatever frequency, steps past the year 9999 from its
// first period. On a 32-bit build an int holds no such interval.
const intervalPast = min(1<<40, math.MaxInt)

// Changed for Mochi: intervalMaximum(freq) -> int: the longest interval the
// iterator can add to a period of freq without an int wrapping negative:
// seven times it to a day for WEEKLY, it to the seconds of a day for
// SECONDLY, and to the minutes, hours, days, months or years of a period,
// none past a day's worth, for the others. Only a 32-bit build holds an
// interval past it. There, one of HOURLY or longer steps past the year 9999
// from its first period, so holding it to this keeps the rule's occurrences;
// one of MINUTELY or SECONDLY does not, and the rule is refused
// (validateBounds) rather than stepping by a shorter one.
func intervalMaximum(freq Frequency) int {
	switch freq {
	case WEEKLY:
		return math.MaxInt / 8
	case SECONDLY:
		return math.MaxInt - 86400
	}
	return math.MaxInt - 1440
}

// Changed for Mochi: yearday reports whether day, counted from the start of
// the year or, negative, back from its end, is one of BYYEARDAY's. The lookup
// reads one value, counted; see Count.
func (r *RRule) yearday(day int) bool {
	tally(&counts.values, 1)
	day += 366
	return day >= 0 && day < len(r.yeardays) && r.yeardays[day]
}

// NewRRule construct a new RRule instance
func NewRRule(arg ROption) (*RRule, error) {
	if err := validateBounds(arg); err != nil {
		return nil, err
	}
	r := buildRRule(arg)
	return &r, nil
}

func buildRRule(arg ROption) RRule {
	r := RRule{}
	r.OrigOptions = arg
	// Changed for Mochi: every BYxxx list is searched for each candidate day
	// or time, so a value repeated a million times makes one period cost a
	// million times as much; each value is kept once.
	arg.Bysetpos = unique(arg.Bysetpos)
	arg.Bymonth = unique(arg.Bymonth)
	arg.Bymonthday = unique(arg.Bymonthday)
	arg.Byyearday = unique(arg.Byyearday)
	arg.Byweekno = unique(arg.Byweekno)
	arg.Byweekday = uniqueWeekdays(arg.Byweekday)
	arg.Byhour = unique(arg.Byhour)
	arg.Byminute = unique(arg.Byminute)
	arg.Bysecond = unique(arg.Bysecond)
	arg.Byeaster = unique(arg.Byeaster)
	// FREQ default to YEARLY
	r.freq = arg.Freq

	// INTERVAL default to 1
	if arg.Interval < 1 {
		arg.Interval = 1
	}
	// Changed for Mochi: an interval is held to intervalPast and to
	// intervalMaximum. Any longer one steps past the year 9999 from its first
	// period, as that one does, so the rule's occurrences are the same (one
	// of MINUTELY or SECONDLY past intervalMaximum is refused first); and
	// adding it to a month, or seven times it to a day, can no longer wrap
	// negative, which indexed the month masks out of range or walked the
	// past.
	if arg.Interval > intervalPast {
		arg.Interval = intervalPast
	}
	if limit := intervalMaximum(arg.Freq); arg.Interval > limit {
		arg.Interval = limit
	}
	r.interval = arg.Interval

	if arg.Count < 0 {
		arg.Count = 0
	}
	r.count = arg.Count

	// DTSTART default to now
	if arg.Dtstart.IsZero() {
		arg.Dtstart = time.Now().UTC()
	}
	arg.Dtstart = arg.Dtstart.Truncate(time.Second)
	r.dtstart = arg.Dtstart
	// Changed for Mochi: the start's reading, as written where its zone
	// skips it; see ROption.Reading.
	if arg.Reading.IsZero() {
		year, month, day := r.dtstart.Date()
		hour, minute, second := r.dtstart.Clock()
		r.reading = time.Date(year, month, day, hour, minute, second, 0, time.UTC)
	} else {
		arg.Reading = arg.Reading.Truncate(time.Second)
		r.reading = arg.Reading
	}
	start := r.start()

	// Changed for Mochi: the last reading the rule may build at.
	r.through = arg.Through

	// UNTIL
	if arg.Until.IsZero() && !arg.Through.IsZero() {
		// Changed for Mochi: bounded by its readings alone, the rule runs
		// to them however far off, not to the default end below.
		r.until = time.Date(MAXYEAR, 12, 31, 23, 59, 59, 0, time.UTC)
	} else if arg.Until.IsZero() {
		// add largest representable duration (approximately 290 years).
		r.until = r.dtstart.Add(time.Duration(1<<63 - 1))
	} else {
		arg.Until = arg.Until.Truncate(time.Second)
		r.until = arg.Until
	}

	r.wkst = arg.Wkst.weekday
	r.bysetpos = arg.Bysetpos

	if len(arg.Byweekno) == 0 &&
		len(arg.Byyearday) == 0 &&
		len(arg.Bymonthday) == 0 &&
		len(arg.Byweekday) == 0 &&
		len(arg.Byeaster) == 0 {
		// Changed for Mochi: read from the start's reading; see
		// ROption.Reading.
		if r.freq == YEARLY {
			if len(arg.Bymonth) == 0 {
				arg.Bymonth = []int{int(start.Month())}
			}
			arg.Bymonthday = []int{start.Day()}
		} else if r.freq == MONTHLY {
			arg.Bymonthday = []int{start.Day()}
		} else if r.freq == WEEKLY {
			arg.Byweekday = []Weekday{{weekday: toPyWeekday(start.Weekday())}}
		}
	}
	r.bymonth = arg.Bymonth
	r.byyearday = arg.Byyearday
	// Changed for Mochi: each day of a period is tested against BYYEARDAY
	// twice, so the values are looked up rather than searched for.
	if len(r.byyearday) != 0 {
		r.yeardays = make([]bool, 2*366+1)
		for _, day := range r.byyearday {
			if day >= -366 && day <= 366 {
				r.yeardays[day+366] = true
			}
		}
	}
	r.byeaster = arg.Byeaster
	// Changed for Mochi: the offsets that can mark a day, every one further
	// from Easter than a year cannot. byeaster keeps them all, since a rule
	// whose offsets are all too far still marks no day at all.
	for _, offset := range r.byeaster {
		if offset >= -366 && offset <= 366 {
			r.easter = append(r.easter, offset)
		}
	}
	for _, mday := range arg.Bymonthday {
		if mday > 0 {
			r.bymonthday = append(r.bymonthday, mday)
		} else if mday < 0 {
			r.bynmonthday = append(r.bynmonthday, mday)
		}
	}
	r.byweekno = arg.Byweekno
	for _, wday := range arg.Byweekday {
		if wday.n == 0 || r.freq > MONTHLY {
			r.byweekday = append(r.byweekday, wday.weekday)
		} else {
			r.bynweekday = append(r.bynweekday, wday)
		}
	}
	// Changed for Mochi: the times of day are read from the start's reading
	// too.
	if len(arg.Byhour) == 0 {
		if r.freq < HOURLY {
			r.byhour = []int{start.Hour()}
		}
	} else {
		r.byhour = arg.Byhour
	}
	if len(arg.Byminute) == 0 {
		if r.freq < MINUTELY {
			r.byminute = []int{start.Minute()}
		}
	} else {
		r.byminute = arg.Byminute
	}
	if len(arg.Bysecond) == 0 {
		if r.freq < SECONDLY {
			r.bysecond = []int{start.Second()}
		}
	} else {
		r.bysecond = arg.Bysecond
	}

	// Reset the timeset value
	// Changed for Mochi: the times are built at the rule's first walk; see
	// times.
	r.timeset = nil

	r.Options = arg
	return r
}

// Changed for Mochi: times is how many times of day a period of a rule of a
// frequency below hourly holds, the time set the rule's first walk builds:
// 86,400 for a rule of every second. They were built and sorted whenever the
// rule was made, before any walk could charge them, and again when a set gave
// the rule its start.
func (r *RRule) times() int {
	return len(r.byhour) * len(r.byminute) * len(r.bysecond)
}

// Changed for Mochi: build makes the rule's time set, as buildRRule did, each
// time counted as work; see Count. A rule is walked by one goroutine at a
// time.
func (r *RRule) build() {
	r.timeset = make([]time.Time, 0, r.times())
	for _, hour := range r.byhour {
		for _, minute := range r.byminute {
			for _, second := range r.bysecond {
				r.timeset = append(r.timeset, time.Date(1, 1, 1, hour, minute, second, 0, r.dtstart.Location()))
			}
		}
	}
	sort.Sort(timeSlice(r.timeset))
	tally(&counts.work, len(r.timeset))
}

// validateBounds checks the RRule's options are within the boundaries defined
// in RRFC 5545. This is useful to ensure that the RRule can even have any times,
// as going outside these bounds trivially will never have any dates. This can catch
// obvious user error.
func validateBounds(arg ROption) error {
	bounds := []struct {
		field     []int
		param     string
		bound     []int
		plusMinus bool // If the bound also applies for -x to -y.
	}{
		{arg.Bysecond, "bysecond", []int{0, 59}, false},
		{arg.Byminute, "byminute", []int{0, 59}, false},
		{arg.Byhour, "byhour", []int{0, 23}, false},
		{arg.Bymonthday, "bymonthday", []int{1, 31}, true},
		{arg.Byyearday, "byyearday", []int{1, 366}, true},
		{arg.Byweekno, "byweekno", []int{1, 53}, true},
		{arg.Bymonth, "bymonth", []int{1, 12}, false},
		{arg.Bysetpos, "bysetpos", []int{1, 366}, true},
	}

	checkBounds := func(param string, value int, bounds []int, plusMinus bool) error {
		if !(value >= bounds[0] && value <= bounds[1]) && (!plusMinus || !(value <= -bounds[0] && value >= -bounds[1])) {
			plusMinusBounds := ""
			if plusMinus {
				plusMinusBounds = fmt.Sprintf(" or %d and %d", -bounds[0], -bounds[1])
			}
			return fmt.Errorf("%s must be between %d and %d%s", param, bounds[0], bounds[1], plusMinusBounds)
		}
		return nil
	}

	for _, b := range bounds {
		for _, value := range b.field {
			if err := checkBounds(b.param, value, b.bound, b.plusMinus); err != nil {
				return err
			}
		}
	}

	// Days can optionally specify weeks, like BYDAY=+2MO for the 2nd Monday
	// of the month/year.
	for _, w := range arg.Byweekday {
		if w.n > 53 || w.n < -53 {
			return errors.New("byday must be between 1 and 53 or -1 and -53")
		}
	}

	if arg.Interval < 0 {
		return errors.New("interval must be greater than 0")
	}
	// Changed for Mochi: a MINUTELY or SECONDLY interval past
	// intervalMaximum and short of the years (intervalPast), which only a
	// 32-bit build holds, still recurs before the year 9999, so no shorter
	// one stands in for it.
	if (arg.Freq == MINUTELY || arg.Freq == SECONDLY) && arg.Interval > intervalMaximum(arg.Freq) && float64(arg.Interval) < 1<<40 {
		return errors.New("interval is too long")
	}

	return nil
}

type iterInfo struct {
	rrule       *RRule
	lastyear    int
	lastmonth   time.Month
	yearlen     int
	nextyearlen int
	firstyday   time.Time
	yearweekday int
	mmask       []int
	mrange      []int
	mdaymask    []int
	nmdaymask   []int
	wdaymask    []int
	wnomask     []int
	nwdaymask   []int
	eastermask  []int
	// Changed for Mochi: whether the masks have been built. See rebuild.
	built bool
}

func (info *iterInfo) rebuild(year int, month time.Month) {
	// Every mask is 7 days longer to handle cross-year weekly periods.
	// Changed for Mochi: the first rebuild builds the masks whatever the
	// year. lastyear starts at 0, so a rule from the year 0 had none, and
	// its first period indexed an empty one.
	if !info.built || year != info.lastyear {
		info.yearlen = 365 + isLeap(year)
		info.nextyearlen = 365 + isLeap(year+1)
		// Changed for Mochi: the year's first day is a date, counted in UTC.
		// Each day of the period is read from it by adding days, and in a
		// zone whose clocks skip midnight that midnight resolved to the day
		// before: Havana's 10 March 2024 read as 9 March, so a daily rule
		// built the 9th twice and never the 10th.
		info.firstyday = time.Date(year, time.January, 1, 0, 0, 0, 0, time.UTC)
		info.yearweekday = toPyWeekday(info.firstyday.Weekday())
		info.wdaymask = WDAYMASK[info.yearweekday:]
		if info.yearlen == 365 {
			info.mmask = M365MASK
			info.mdaymask = MDAY365MASK
			info.nmdaymask = NMDAY365MASK
			info.mrange = M365RANGE
		} else {
			info.mmask = M366MASK
			info.mdaymask = MDAY366MASK
			info.nmdaymask = NMDAY366MASK
			info.mrange = M366RANGE
		}
		if len(info.rrule.byweekno) == 0 {
			info.wnomask = nil
		} else {
			info.wnomask = make([]int, info.yearlen+7)
			firstwkst := pymod(7-info.yearweekday+info.rrule.wkst, 7)
			no1wkst := firstwkst
			var wyearlen int
			if no1wkst >= 4 {
				no1wkst = 0
				// Number of days in the year, plus the days we got from last year.
				wyearlen = info.yearlen + pymod(info.yearweekday-info.rrule.wkst, 7)
			} else {
				// Number of days in the year, minus the days we left in last year.
				wyearlen = info.yearlen - no1wkst
			}
			div, mod := divmod(wyearlen, 7)
			numweeks := div + mod/4
			for _, n := range info.rrule.byweekno {
				if n < 0 {
					n += numweeks + 1
				}
				if !(0 < n && n <= numweeks) {
					continue
				}
				var i int
				if n > 1 {
					i = no1wkst + (n-1)*7
					if no1wkst != firstwkst {
						i -= 7 - firstwkst
					}
				} else {
					i = no1wkst
				}
				for j := 0; j < 7; j++ {
					info.wnomask[i] = 1
					i++
					if info.wdaymask[i] == info.rrule.wkst {
						break
					}
				}
			}
			if contains(info.rrule.byweekno, 1) {
				// Check week number 1 of next year as well
				// TODO: Check -numweeks for next year.
				i := no1wkst + numweeks*7
				if no1wkst != firstwkst {
					i -= 7 - firstwkst
				}
				if i < info.yearlen {
					// If week starts in next year, we
					// don't care about it.
					for j := 0; j < 7; j++ {
						info.wnomask[i] = 1
						i++
						if info.wdaymask[i] == info.rrule.wkst {
							break
						}
					}
				}
			}
			if no1wkst != 0 {
				// Check last week number of last year as
				// well. If no1wkst is 0, either the year
				// started on week start, or week number 1
				// got days from last year, so there are no
				// days from last year's last week number in
				// this year.
				var lnumweeks int
				if !contains(info.rrule.byweekno, -1) {
					// Changed for Mochi: a date's weekday, read in UTC, as
					// the year's first day is.
					lyearweekday := toPyWeekday(time.Date(year-1, 1, 1, 0, 0, 0, 0, time.UTC).Weekday())
					lno1wkst := pymod(7-lyearweekday+info.rrule.wkst, 7)
					lyearlen := 365 + isLeap(year-1)
					if lno1wkst >= 4 {
						lno1wkst = 0
						lnumweeks = 52 + pymod(lyearlen+pymod(lyearweekday-info.rrule.wkst, 7), 7)/4
					} else {
						lnumweeks = 52 + pymod(info.yearlen-no1wkst, 7)/4
					}
				} else {
					lnumweeks = -1
				}
				if contains(info.rrule.byweekno, lnumweeks) {
					for i := 0; i < no1wkst; i++ {
						info.wnomask[i] = 1
					}
				}
			}
		}
	}
	if len(info.rrule.bynweekday) != 0 && (month != info.lastmonth || year != info.lastyear) {
		var ranges [][]int
		if info.rrule.freq == YEARLY {
			if len(info.rrule.bymonth) != 0 {
				for _, month := range info.rrule.bymonth {
					ranges = append(ranges, info.mrange[month-1:month+1])
				}
			} else {
				ranges = [][]int{{0, info.yearlen}}
			}
		} else if info.rrule.freq == MONTHLY {
			ranges = [][]int{info.mrange[month-1 : month+1]}
		}
		if len(ranges) != 0 {
			// Weekly frequency won't get here, so we may not
			// care about cross-year weekly periods.
			info.nwdaymask = make([]int, info.yearlen)
			for _, x := range ranges {
				first, last := x[0], x[1]
				last--
				for _, y := range info.rrule.bynweekday {
					wday, n := y.weekday, y.n
					var i int
					// Changed for Mochi: an ordinal past the weeks of
					// the range marks no day. The adjustment for the
					// weekday only moves i further out, so the test
					// below would refuse it, but it read the mask at i
					// first, outside the year for a month's -53MO or
					// 53MO, and panicked.
					if n < 0 {
						i = last + (n+1)*7
						if i < first {
							continue
						}
						i -= pymod(info.wdaymask[i]-wday, 7)
					} else {
						i = first + (n-1)*7
						if i > last {
							continue
						}
						i += pymod(7-info.wdaymask[i]+wday, 7)
					}
					if first <= i && i <= last {
						info.nwdaymask[i] = 1
					}
				}
			}
		}
	}
	if len(info.rrule.byeaster) != 0 {
		info.eastermask = make([]int, info.yearlen+7)
		eyday := easter(year).YearDay() - 1
		// Changed for Mochi: only the offsets that can mark a day are
		// read, so a long list of others costs each period nothing. Each
		// is counted; see Count.
		tally(&counts.values, len(info.rrule.easter))
		for _, offset := range info.rrule.easter {
			// Changed for Mochi: an offset that leaves the year marks no
			// day, where it indexed past the mask and panicked.
			if day := eyday + offset; day >= 0 && day < len(info.eastermask) {
				info.eastermask[day] = 1
			}
		}
	}
	info.lastyear = year
	info.lastmonth = month
	info.built = true
}

func (info *iterInfo) calcDaySet(freq Frequency, year int, month time.Month, day int) (start, end int) {
	switch freq {
	case YEARLY:
		return 0, info.yearlen

	case MONTHLY:
		start, end = info.mrange[month-1], info.mrange[month]
		return start, end

	case WEEKLY:
		// We need to handle cross-year weeks here.
		i := time.Date(year, month, day, 0, 0, 0, 0, time.UTC).YearDay() - 1
		start, end = i, i+1
		for j := 0; j < 7; j++ {
			i++
			// if (not (0 <= i < self.yearlen) or
			//     self.wdaymask[i] == self.rrule._wkst):
			//  This will cross the year boundary, if necessary.
			if info.wdaymask[i] == info.rrule.wkst {
				break
			}

			end = i + 1
		}

		return start, end

	default:
		// DAILY, HOURLY, MINUTELY, SECONDLY:
		i := time.Date(year, month, day, 0, 0, 0, 0, time.UTC).YearDay() - 1
		return i, i + 1
	}
}

// Changed for Mochi: an hourly or minutely period's times are counted as
// work; see Count. A secondly period's one time is its candidate's.
func (info *iterInfo) fillTimeSet(set *[]time.Time, freq Frequency, hour, minute, second int) {
	switch freq {
	case HOURLY:
		prepareTimeSet(set, len(info.rrule.byminute)*len(info.rrule.bysecond))
		for _, minute := range info.rrule.byminute {
			for _, second := range info.rrule.bysecond {
				*set = append(*set, time.Date(1, 1, 1, hour, minute, second, 0, info.rrule.dtstart.Location()))
			}
		}
		sort.Sort(timeSlice(*set))
		tally(&counts.work, len(*set))
	case MINUTELY:
		prepareTimeSet(set, len(info.rrule.bysecond))
		for _, second := range info.rrule.bysecond {
			*set = append(*set, time.Date(1, 1, 1, hour, minute, second, 0, info.rrule.dtstart.Location()))
		}
		sort.Sort(timeSlice(*set))
		tally(&counts.work, len(*set))
	case SECONDLY:
		prepareTimeSet(set, 1)
		*set = append(*set, time.Date(1, 1, 1, hour, minute, second, 0, info.rrule.dtstart.Location()))
	default:
		prepareTimeSet(set, 0)
	}
}

func prepareTimeSet(set *[]time.Time, length int) {
	if len(*set) < length {
		*set = make([]time.Time, 0, length)
		return
	}

	*set = (*set)[:0]
}

// rIterator is a iterator of RRule
type rIterator struct {
	year     int
	month    time.Month
	day      int
	hour     int
	minute   int
	second   int
	weekday  int
	ii       iterInfo
	timeset  []time.Time
	total    int
	count    int
	remain   reusingRemainSlice
	finished bool
	dayset   []optInt
	// Changed for Mochi: the steps the iterator may still take, nil for no
	// bound. See Bounded.
	steps *int
	// Changed for Mochi: done closes when the walk's caller has gone, and
	// taken counts the steps since it was last looked at. See BoundedUntil.
	done  <-chan struct{}
	taken int
	// Changed for Mochi: the occurrences built at a reading the zone skips,
	// in time order, waiting for the walk to reach their time. See emit.
	held []time.Time
}

// Changed for Mochi: candidate is an occurrence a BYSETPOS period built, and
// how far its time is past the reading the zone skips that every reading built
// at that time is, or zero when one of them reads as written. See emit.
type candidate struct {
	at  time.Time
	gap time.Duration
}

// Changed for Mochi: emit hands on an occurrence the walk built, in time
// order and once, and reports whether the walk is finished. A reading the
// zone skips is placed after the gap (Wall), at the time of the reading a gap
// later, which the walk builds after the readings between: so one is held
// until an occurrence built at a reading that exists reaches its time, the
// held ones before that occurrence go first, and one at its time is that
// occurrence, which stands, reading as written (see Reading). A held one past
// UNTIL is dropped while the walk goes on; one that reads as written past
// UNTIL ends it, as the readings after it are later still.
//
// gap is how far a skipped reading's time is past it, zero for a reading that
// exists. No reading that exists and is built later lands before its time
// less its gap (the gap's start at the least), nor does a skipped one, so the
// held ones before that are handed on by it, and one past UNTIL there ends the
// walk: a rule whose every reading its zone skips, a yearly one at the moment
// the clocks change, is bounded by its COUNT and UNTIL, and the held are the
// readings of one gap.
func (iterator *rIterator) emit(res time.Time, gap time.Duration) bool {
	r := iterator.ii.rrule
	if gap != 0 {
		bound := res.Add(-gap)
		for len(iterator.held) != 0 && iterator.held[0].Before(bound) {
			early := iterator.held[0]
			iterator.held = iterator.held[1:]
			if iterator.add(early) {
				return true
			}
		}
		if bound.After(r.until) {
			r.len = iterator.total
			iterator.finished = true
			return true
		}
		if res.After(r.until) {
			// Never handed on, so its reading is no occurrence's.
			delete(r.readings, res.Unix())
		} else {
			i := sort.Search(len(iterator.held), func(i int) bool { return !iterator.held[i].Before(res) })
			if i == len(iterator.held) || !iterator.held[i].Equal(res) {
				iterator.held = append(iterator.held, time.Time{})
				copy(iterator.held[i+1:], iterator.held[i:])
				iterator.held[i] = res
			}
		}
		return false
	}
	delete(r.readings, res.Unix())
	for len(iterator.held) != 0 && !iterator.held[0].After(res) {
		early := iterator.held[0]
		iterator.held = iterator.held[1:]
		if early.Before(res) && iterator.add(early) {
			return true
		}
	}
	if res.After(r.until) {
		r.len = iterator.total
		iterator.finished = true
		return true
	}
	return iterator.add(res)
}

// Changed for Mochi: add hands on an occurrence after those before it, one
// before the rule's start being none, and reports whether COUNT finished the
// walk: the occurrences still held are later than it, so are not the rule's.
// None comes twice: a held one at the time of one that reads as written is
// dropped (emit), a held one is held once, and readings that exist resolve to
// times of their own.
func (iterator *rIterator) add(res time.Time) bool {
	r := iterator.ii.rrule
	if res.Before(r.dtstart) {
		delete(r.readings, res.Unix())
		return false
	}
	iterator.total++
	iterator.remain.Append(res)
	if iterator.count != 0 {
		iterator.count--
		if iterator.count == 0 {
			// The ones still held are past the rule's last, and their
			// readings no occurrence's.
			for _, late := range iterator.held {
				delete(r.readings, late.Unix())
			}
			iterator.held = nil
			r.len = iterator.total
			iterator.finished = true
			return true
		}
	}
	return false
}

// Changed for Mochi: flush hands on the occurrences a finished walk still
// holds, each within UNTIL; the walk built nothing at their times that reads
// as written.
func (iterator *rIterator) flush() {
	held := iterator.held
	iterator.held = nil
	for _, res := range held {
		if iterator.add(res) {
			return
		}
	}
}

// Changed for Mochi: past reports whether a reading is past the last one the
// rule may build at (ROption.Through).
func (r *RRule) past(year int, month time.Month, day, hour, minute, second, nanosecond int) bool {
	return !r.through.IsZero() && time.Date(year, month, day, hour, minute, second, nanosecond, time.UTC).After(r.through)
}

// Changed for Mochi: spend takes one step from the iterator's allowance and
// reports whether it could, finishing the iterator once none is left. A rule
// that never matches would otherwise walk period by period to the year 9999
// inside a single call, and nothing outside the call can stop it.
func (iterator *rIterator) spend() bool {
	if iterator.steps == nil {
		return true
	}
	if *iterator.steps <= 0 || iterator.gone(1) {
		iterator.finished = true
		return false
	}
	*iterator.steps--
	tally(&counts.paid, 1)
	return true
}

// Changed for Mochi: charge takes count steps from the iterator's allowance
// before work of that size, and reports whether there were so many left,
// finishing the iterator with none left when there were not.
func (iterator *rIterator) charge(count int) bool {
	if iterator.steps == nil {
		return true
	}
	if *iterator.steps < count || iterator.gone(count) {
		*iterator.steps = 0
		iterator.finished = true
		return false
	}
	*iterator.steps -= count
	tally(&counts.paid, count)
	return true
}

// Changed for Mochi: checkSteps is how many steps a walk takes between looks
// at whether its caller has gone, so a look costs little beside the steps.
const checkSteps = 1024

// Changed for Mochi: gone counts count steps towards the next look at done,
// and reports whether the walk's caller has gone, after which every step it
// had left is spent (*steps is 0), as when they run out.
func (iterator *rIterator) gone(count int) bool {
	if iterator.done == nil {
		return false
	}
	if iterator.taken += count; iterator.taken < checkSteps {
		return false
	}
	iterator.taken = 0
	select {
	case <-iterator.done:
		*iterator.steps = 0
		return true
	default:
		return false
	}
}

// Changed for Mochi: counting is set while a caller counts the work walks do;
// see Count. While it is not, a unit of work costs a load.
var counting atomic.Bool

// Changed for Mochi: counts holds what is counted while counting.
var counts struct {
	work, paid, walks, read, compared, values atomic.Int64
}

// Changed for Mochi: Counts is the work walks did while counting, for a
// caller checking that the steps it gives a walk pay for all the walk does.
// Work is each unit a step pays for, counted where it is done: a period, a day
// examined, a position, a candidate, a time tried, a time of day built for a
// rule or for an hourly or minutely period, and an extra or exception date
// sorted. Paid is the steps bounded walks spent; a walk with no bound pays
// nothing, so Work beyond Paid is work no step paid for. Walks is the walks of
// a set begun, Read the times a set's walks read, and Compared the exception
// dates compared with those times. Values is the BYYEARDAY and BYEASTER values
// read: one for each day looked up in BYYEARDAY, and one for each BYEASTER
// offset a year's mask is built from, so a list read whole where a lookup or
// the offsets that can mark a day would do shows.
type Counts struct {
	Work, Paid, Walks, Read, Compared, Values int64
}

// Changed for Mochi: Count starts counting the work walks do, or stops it.
func Count(on bool) {
	counting.Store(on)
}

// Changed for Mochi: Counted reports the work counted since the process
// started.
func Counted() Counts {
	return Counts{
		Work:     counts.work.Load(),
		Paid:     counts.paid.Load(),
		Walks:    counts.walks.Load(),
		Read:     counts.read.Load(),
		Compared: counts.compared.Load(),
		Values:   counts.values.Load(),
	}
}

// Changed for Mochi: tally adds count to a counter while counting.
func tally(counter *atomic.Int64, count int) {
	if counting.Load() {
		counter.Add(int64(count))
	}
}

// Changed for Mochi: fill builds the time set of the period the iterator has
// moved to, a step for each time an hourly or minutely one holds, charged
// before they are built: the set is built before any day of the period is
// tested, so a rule whose days were all filtered out built and sorted 3,600
// times a day for the three steps of its period, day and hour. It reports
// whether the steps sufficed.
func (iterator *rIterator) fill() bool {
	r := iterator.ii.rrule
	count := 0
	switch r.freq {
	case HOURLY:
		count = len(r.byminute) * len(r.bysecond)
	case MINUTELY:
		count = len(r.bysecond)
	}
	if !iterator.charge(count) {
		return false
	}
	iterator.ii.fillTimeSet(&iterator.timeset, r.freq, iterator.hour, iterator.minute, iterator.second)
	return true
}

func (iterator *rIterator) generate() {
	if iterator.finished {
		return
	}

	r := iterator.ii.rrule
	for iterator.remain.Len() == 0 {
		// Changed for Mochi: each period is a step, and counted as work; see
		// Count.
		if !iterator.spend() {
			return
		}
		tally(&counts.work, 1)
		// Get dayset with the right frequency
		setStart, setEnd := iterator.ii.calcDaySet(r.freq, iterator.year, iterator.month, iterator.day)
		iterator.fillDaySetMonotonic(setStart, setEnd)

		dayset := iterator.dayset
		filtered := false

		// Do the "hard" work ;-)
		for dayIndex, day := range dayset {
			// Changed for Mochi: each day examined is a step. A yearly
			// period examines every day of its year, so a rule that
			// matches none spent one step for hundreds of days' tests.
			if !iterator.spend() {
				return
			}
			tally(&counts.work, 1)
			i := day.Int
			if len(r.bymonth) != 0 && !contains(r.bymonth, iterator.ii.mmask[i]) ||
				len(r.byweekno) != 0 && iterator.ii.wnomask[i] == 0 ||
				len(r.byweekday) != 0 && !contains(r.byweekday, iterator.ii.wdaymask[i]) ||
				len(iterator.ii.nwdaymask) != 0 && iterator.ii.nwdaymask[i] == 0 ||
				len(r.byeaster) != 0 && iterator.ii.eastermask[i] == 0 ||
				(len(r.bymonthday) != 0 || len(r.bynmonthday) != 0) &&
					!contains(r.bymonthday, iterator.ii.mdaymask[i]) &&
					!contains(r.bynmonthday, iterator.ii.nmdaymask[i]) ||
				// Changed for Mochi: BYYEARDAY is looked up; see yearday.
				len(r.byyearday) != 0 &&
					(i < iterator.ii.yearlen &&
						!r.yearday(i+1) &&
						!r.yearday(-iterator.ii.yearlen+i) ||
						i >= iterator.ii.yearlen &&
							!r.yearday(i+1-iterator.ii.yearlen) &&
							!r.yearday(-iterator.ii.nextyearlen+i-iterator.ii.yearlen)) {
				dayset[dayIndex].Defined = false
				filtered = true
			}
		}

		// Output results
		if len(r.bysetpos) != 0 && len(iterator.timeset) != 0 {
			var poslist []candidate
			// Changed for Mochi: the defined days are gathered once a
			// period, not once for every position.
			var temp []int
			for _, day := range dayset {
				if day.Defined {
					temp = append(temp, day.Int)
				}
			}
			// Changed for Mochi: a period's readings past the last the rule
			// may build at (Through) are left out, and the walk ends with
			// the period, as every later reading is later still.
			past := false
			for _, pos := range r.bysetpos {
				// Changed for Mochi: each position is a step.
				if !iterator.spend() {
					return
				}
				tally(&counts.work, 1)
				var daypos, timepos int
				if pos < 0 {
					daypos, timepos = divmod(pos, len(iterator.timeset))
				} else {
					daypos, timepos = divmod(pos-1, len(iterator.timeset))
				}
				i, err := pySubscript(temp, daypos)
				if err != nil {
					continue
				}
				timeTemp := iterator.timeset[timepos]
				dateYear, dateMonth, dateDay := iterator.ii.firstyday.AddDate(0, 0, i).Date()
				tempHour, tempMinute, tempSecond := timeTemp.Clock()
				if r.past(dateYear, dateMonth, dateDay, tempHour, tempMinute, tempSecond, timeTemp.Nanosecond()) {
					past = true
					continue
				}
				// Changed for Mochi: a reading the zone skips is placed after
				// the gap (Wall) and kept; see Reading. Readings built at one
				// time are one occurrence, skipped only if all of them are;
				// see emit.
				res := Wall(dateYear, dateMonth, dateDay,
					tempHour, tempMinute, tempSecond,
					timeTemp.Nanosecond(), timeTemp.Location())
				gap := r.built(res, dateYear, dateMonth, dateDay, tempHour, tempMinute, tempSecond, timeTemp.Nanosecond())
				found := false
				for k := range poslist {
					if poslist[k].at.Equal(res) {
						if gap == 0 || poslist[k].gap == 0 {
							poslist[k].gap = 0
						} else {
							poslist[k].gap = max(poslist[k].gap, gap)
						}
						found = true
						break
					}
				}
				if !found {
					poslist = append(poslist, candidate{res, gap})
				}
			}
			sort.Slice(poslist, func(a, b int) bool { return poslist[a].at.Before(poslist[b].at) })
			for _, c := range poslist {
				if iterator.emit(c.at, c.gap) {
					return
				}
			}
			if past {
				r.len = iterator.total
				iterator.finished = true
				return
			}
		} else {
			for _, day := range dayset {
				if !day.Defined {
					continue
				}
				i := day.Int
				dateYear, dateMonth, dateDay := iterator.ii.firstyday.AddDate(0, 0, i).Date()
				for _, timeTemp := range iterator.timeset {
					// Changed for Mochi: each candidate is a step, so a
					// period of millions of them is cut off too.
					if !iterator.spend() {
						return
					}
					tally(&counts.work, 1)
					tempHour, tempMinute, tempSecond := timeTemp.Clock()
					// Changed for Mochi: the readings are built in order, so
					// the first past the last the rule may build at
					// (Through) ends the walk.
					if r.past(dateYear, dateMonth, dateDay, tempHour, tempMinute, tempSecond, timeTemp.Nanosecond()) {
						r.len = iterator.total
						iterator.finished = true
						return
					}
					// Changed for Mochi: a reading the zone skips is placed
					// after the gap (Wall) and kept; see Reading. Each is
					// handed on in time order and once; see emit.
					res := Wall(dateYear, dateMonth, dateDay,
						tempHour, tempMinute, tempSecond,
						timeTemp.Nanosecond(), timeTemp.Location())
					gap := r.built(res, dateYear, dateMonth, dateDay, tempHour, tempMinute, tempSecond, timeTemp.Nanosecond())
					if iterator.emit(res, gap) {
						return
					}
				}
			}
		}
		// Handle frequency and interval
		fixday := false
		if r.freq == YEARLY {
			iterator.year += r.interval
			if iterator.year > MAXYEAR {
				r.len = iterator.total
				iterator.finished = true
				return
			}
			iterator.ii.rebuild(iterator.year, iterator.month)
		} else if r.freq == MONTHLY {
			iterator.month += time.Month(r.interval)
			if iterator.month > 12 {
				div, mod := divmod(int(iterator.month), 12)
				iterator.month = time.Month(mod)
				iterator.year += div
				if iterator.month == 0 {
					iterator.month = 12
					iterator.year--
				}
				if iterator.year > MAXYEAR {
					r.len = iterator.total
					iterator.finished = true
					return
				}
			}
			iterator.ii.rebuild(iterator.year, iterator.month)
		} else if r.freq == WEEKLY {
			if r.wkst > iterator.weekday {
				iterator.day += -(iterator.weekday + 1 + (6 - r.wkst)) + r.interval*7
			} else {
				iterator.day += -(iterator.weekday - r.wkst) + r.interval*7
			}
			iterator.weekday = r.wkst
			fixday = true
		} else if r.freq == DAILY {
			iterator.day += r.interval
			fixday = true
		} else if r.freq == HOURLY {
			if filtered {
				// Jump to one iteration before next day
				iterator.hour += ((23 - iterator.hour) / r.interval) * r.interval
			}
			for {
				// Changed for Mochi: each hour tried is a step, since an
				// interval that never reaches a BYHOUR value loops here
				// for ever.
				if !iterator.spend() {
					return
				}
				tally(&counts.work, 1)
				iterator.hour += r.interval
				div, mod := divmod(iterator.hour, 24)
				if div != 0 {
					iterator.hour = mod
					iterator.day += div
					fixday = true
				}
				if len(r.byhour) == 0 || contains(r.byhour, iterator.hour) {
					break
				}
			}
			// Changed for Mochi: the period's times are charged; see fill.
			if !iterator.fill() {
				return
			}
		} else if r.freq == MINUTELY {
			if filtered {
				// Jump to one iteration before next day
				iterator.minute += ((1439 - (iterator.hour*60 + iterator.minute)) / r.interval) * r.interval
			}
			for {
				// Changed for Mochi: each minute tried is a step.
				if !iterator.spend() {
					return
				}
				tally(&counts.work, 1)
				iterator.minute += r.interval
				div, mod := divmod(iterator.minute, 60)
				if div != 0 {
					iterator.minute = mod
					iterator.hour += div
					div, mod = divmod(iterator.hour, 24)
					if div != 0 {
						iterator.hour = mod
						iterator.day += div
						fixday = true
					}
				}
				if (len(r.byhour) == 0 || contains(r.byhour, iterator.hour)) &&
					(len(r.byminute) == 0 || contains(r.byminute, iterator.minute)) {
					break
				}
			}
			// Changed for Mochi: the period's times are charged; see fill.
			if !iterator.fill() {
				return
			}
		} else if r.freq == SECONDLY {
			if filtered {
				// Jump to one iteration before next day
				iterator.second += (((86399 - (iterator.hour*3600 + iterator.minute*60 + iterator.second)) / r.interval) * r.interval)
			}
			for {
				// Changed for Mochi: each second tried is a step.
				if !iterator.spend() {
					return
				}
				tally(&counts.work, 1)
				iterator.second += r.interval
				div, mod := divmod(iterator.second, 60)
				if div != 0 {
					iterator.second = mod
					iterator.minute += div
					div, mod = divmod(iterator.minute, 60)
					if div != 0 {
						iterator.minute = mod
						iterator.hour += div
						div, mod = divmod(iterator.hour, 24)
						if div != 0 {
							iterator.hour = mod
							iterator.day += div
							fixday = true
						}
					}
				}
				if (len(r.byhour) == 0 || contains(r.byhour, iterator.hour)) &&
					(len(r.byminute) == 0 || contains(r.byminute, iterator.minute)) &&
					(len(r.bysecond) == 0 || contains(r.bysecond, iterator.second)) {
					break
				}
			}
			iterator.ii.fillTimeSet(&iterator.timeset, r.freq, iterator.hour, iterator.minute, iterator.second)
		}
		if fixday && iterator.day > 28 {
			daysinmonth := daysIn(iterator.month, iterator.year)
			if iterator.day > daysinmonth {
				for iterator.day > daysinmonth {
					iterator.day -= daysinmonth
					iterator.month++
					if iterator.month == 13 {
						iterator.month = 1
						iterator.year++
						if iterator.year > MAXYEAR {
							r.len = iterator.total
							iterator.finished = true
							return
						}
					}
					daysinmonth = daysIn(iterator.month, iterator.year)
				}
				iterator.ii.rebuild(iterator.year, iterator.month)
			}
		}
	}
}

func (iterator *rIterator) fillDaySetMonotonic(start, end int) {
	desiredLen := end - start

	if cap(iterator.dayset) < desiredLen {
		iterator.dayset = make([]optInt, 0, desiredLen)
	} else {
		iterator.dayset = iterator.dayset[:0]
	}

	for i := start; i < end; i++ {
		iterator.dayset = append(iterator.dayset, optInt{
			Int:     i,
			Defined: true,
		})
	}
}

// next returns next occurrence and true if it exists, else zero value and false
func (iterator *rIterator) next() (time.Time, bool) {
	iterator.generate()
	// Changed for Mochi: a walk however finished hands on what it holds;
	// see emit.
	if iterator.finished {
		iterator.flush()
	}
	return iterator.remain.Pop()
}

type reusingRemainSlice struct {
	storage []time.Time
	backup  []time.Time
}

func (s reusingRemainSlice) Len() int {
	return len(s.storage)
}

func (s *reusingRemainSlice) Append(t time.Time) {
	s.storage = append(s.storage, t)
	s.backup = s.storage
}

func (s *reusingRemainSlice) Pop() (ret time.Time, ok bool) {
	if len(s.storage) == 0 {
		return time.Time{}, false
	}

	ret, s.storage = s.storage[0], s.storage[1:]

	if len(s.storage) == 0 {
		// flush storage
		s.storage = s.backup[:0]
	}

	return ret, true
}

// Iterator return an iterator for RRule
func (r *RRule) Iterator() Next {
	return r.iterator(nil, nil)
}

// Changed for Mochi: Bounded returns an iterator for the rule that takes at
// most *steps steps, spending them from *steps: a step is a period of the
// rule's frequency, a day examined within one, a position of BYSETPOS, a
// candidate occurrence, a time tried while moving to the next, or a time of
// day built for the rule or for a period. Once they are spent the iterator
// ends, as if the rule had, and *steps is 0. The cost of reaching an
// occurrence is then bounded however rarely, or never, the rule matches.
func (r *RRule) Bounded(steps *int) Next {
	return r.iterator(steps, nil)
}

// Changed for Mochi: BoundedUntil is Bounded for a caller that may go before
// the steps are spent: once done closes, the iterator ends within checkSteps
// steps, its steps spent, as if they had run out, though one call is walking
// a rule that never matches.
func (r *RRule) BoundedUntil(steps *int, done <-chan struct{}) Next {
	return r.iterator(steps, done)
}

func (r *RRule) iterator(steps *int, done <-chan struct{}) Next {
	iterator := rIterator{steps: steps, done: done}
	// Changed for Mochi: the walk begins at the start's reading; see
	// ROption.Reading.
	start := r.start()
	iterator.year, iterator.month, iterator.day = start.Date()
	iterator.hour, iterator.minute, iterator.second = start.Clock()
	iterator.weekday = toPyWeekday(start.Weekday())

	iterator.ii = iterInfo{rrule: r}
	iterator.ii.rebuild(iterator.year, iterator.month)
	iterator.count = r.count

	if r.freq < HOURLY {
		// Changed for Mochi: the rule's times are built at its first walk,
		// charged a step each before they are built, and kept for its later
		// walks. A walk without the steps for them answers nothing.
		if r.timeset == nil {
			if !iterator.charge(r.times()) {
				return iterator.next
			}
			r.build()
		}
		iterator.timeset = r.timeset
	} else {
		if r.freq >= HOURLY && len(r.byhour) != 0 && !contains(r.byhour, iterator.hour) ||
			r.freq >= MINUTELY && len(r.byminute) != 0 && !contains(r.byminute, iterator.minute) ||
			r.freq >= SECONDLY && len(r.bysecond) != 0 && !contains(r.bysecond, iterator.second) {
			iterator.timeset = nil
		} else if !iterator.fill() {
			// Changed for Mochi: the first period's times are charged; see
			// fill.
			return iterator.next
		}
	}
	return iterator.next
}

// All returns all occurrences of the RRule.
// It is only supported second precision.
func (r *RRule) All() []time.Time {
	return all(r.Iterator())
}

// Between returns all the occurrences of the RRule between after and before.
// The inc keyword defines what happens if after and/or before are themselves occurrences.
// With inc == True, they will be included in the list, if they are found in the recurrence set.
// It is only supported second precision.
func (r *RRule) Between(after, before time.Time, inc bool) []time.Time {
	return between(r.Iterator(), after, before, inc)
}

// Before returns the last recurrence before the given datetime instance,
// or time.Time's zero value if no recurrence match.
// The inc keyword defines what happens if dt is an occurrence.
// With inc == True, if dt itself is an occurrence, it will be returned.
// It is only supported second precision.
func (r *RRule) Before(dt time.Time, inc bool) time.Time {
	return before(r.Iterator(), dt, inc)
}

// After returns the first recurrence after the given datetime instance,
// or time.Time's zero value if no recurrence match.
// The inc keyword defines what happens if dt is an occurrence.
// With inc == True, if dt itself is an occurrence, it will be returned.
// It is only supported second precision.
func (r *RRule) After(dt time.Time, inc bool) time.Time {
	return after(r.Iterator(), dt, inc)
}

// DTStart set a new DTSTART for the rule and recalculates the timeset if needed.
// It will be truncated to second precision.
// Default to `time.Now().UTC().Truncate(time.Second)`.
func (r *RRule) DTStart(dt time.Time) {
	r.OrigOptions.Dtstart = dt.Truncate(time.Second)
	// Changed for Mochi: a new start is not written at the old one's reading.
	r.OrigOptions.Reading = time.Time{}
	*r = buildRRule(r.OrigOptions)
}

// GetDTStart gets DTSTART time for rrule
func (r *RRule) GetDTStart() time.Time {
	return r.dtstart
}

// Until set a new UNTIL for the rule and recalculates the timeset if needed.
// It will be truncated to second precision.
// Default to `Dtstart.Add(time.Duration(1<<63 - 1))`, approximately 290 years.
func (r *RRule) Until(ut time.Time) {
	r.OrigOptions.Until = ut.Truncate(time.Second)
	*r = buildRRule(r.OrigOptions)
}

// GetUntil gets UNTIL time for rrule
func (r *RRule) GetUntil() time.Time {
	return r.until
}
