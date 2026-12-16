// 2017-2022, Teambition. All rights reserved.

package rrule

import (
	"fmt"
	"sort"
	"time"
)

// Set allows more complex recurrence setups, mixing multiple rules, dates, exclusion rules, and exclusion dates
type Set struct {
	dtstart time.Time
	rrule   *RRule
	rdate   []time.Time
	exdate  []time.Time
	// Changed for Mochi: the dates as a walk reads them, made once for
	// every walk after the lists last changed. See prepare.
	prepared   bool
	dates      []time.Time
	exceptions []time.Time
}

// Recurrence returns a slice of all the recurrence rules for a set
func (set *Set) Recurrence() []string {
	var res []string

	if !set.dtstart.IsZero() {
		// No colon, DTSTART may have TZID, which would require a semicolon after DTSTART
		res = append(res, fmt.Sprintf("DTSTART%s", timeToRFCDatetimeStr(set.dtstart)))
	}

	if set.rrule != nil {
		res = append(res, fmt.Sprintf("RRULE:%s", set.rrule.OrigOptions.RRuleString()))
	}

	for _, item := range set.rdate {
		res = append(res, fmt.Sprintf("RDATE%s", timeToRFCDatetimeStr(item)))
	}

	for _, item := range set.exdate {
		res = append(res, fmt.Sprintf("EXDATE%s", timeToRFCDatetimeStr(item)))
	}
	return res
}

// DTStart sets dtstart property for set.
// It will be truncated to second precision.
func (set *Set) DTStart(dtstart time.Time) {
	set.dtstart = dtstart.Truncate(time.Second)

	if set.rrule != nil {
		set.rrule.DTStart(set.dtstart)
	}
}

// GetDTStart gets DTSTART for set
func (set *Set) GetDTStart() time.Time {
	return set.dtstart
}

// RRule set the RRULE for set.
// There is the only one RRULE in the set as https://tools.ietf.org/html/rfc5545#appendix-A.1
func (set *Set) RRule(rrule *RRule) {
	if !rrule.OrigOptions.Dtstart.IsZero() {
		set.dtstart = rrule.dtstart
	} else if !set.dtstart.IsZero() {
		rrule.DTStart(set.dtstart)
	}
	set.rrule = rrule
}

// GetRRule returns the rrules in the set
func (set *Set) GetRRule() *RRule {
	return set.rrule
}

// RDate include the given datetime instance in the recurrence set generation.
// It will be truncated to second precision.
func (set *Set) RDate(rdate time.Time) {
	set.rdate = append(set.rdate, rdate.Truncate(time.Second))
	// Changed for Mochi: the next walk prepares the dates again.
	set.prepared = false
}

// SetRDates sets explicitly added dates (rdates) in the set.
// It will be truncated to second precision.
func (set *Set) SetRDates(rdates []time.Time) {
	set.rdate = make([]time.Time, 0, len(rdates))
	for _, rdate := range rdates {
		set.rdate = append(set.rdate, rdate.Truncate(time.Second))
	}
	// Changed for Mochi: the next walk prepares the dates again.
	set.prepared = false
}

// GetRDate returns explicitly added dates (rdates) in the set
func (set *Set) GetRDate() []time.Time {
	return set.rdate
}

// ExDate include the given datetime instance in the recurrence set exclusion list.
// Dates included that way will not be generated,
// even if some inclusive rrule or rdate matches them.
// It will be truncated to second precision.
func (set *Set) ExDate(exdate time.Time) {
	set.exdate = append(set.exdate, exdate.Truncate(time.Second))
	// Changed for Mochi: the next walk prepares the dates again.
	set.prepared = false
}

// SetExDates sets explicitly excluded dates (exdates) in the set.
// It will be truncated to second precision.
func (set *Set) SetExDates(exdates []time.Time) {
	set.exdate = make([]time.Time, 0, len(exdates))
	for _, exdate := range exdates {
		set.exdate = append(set.exdate, exdate.Truncate(time.Second))
	}
	// Changed for Mochi: the next walk prepares the dates again.
	set.prepared = false
}

// GetExDate returns explicitly excluded dates (exdates) in the set
func (set *Set) GetExDate() []time.Time {
	return set.exdate
}

type genItem struct {
	dt  time.Time
	gen Next
}

type genItemSlice []genItem

func (s genItemSlice) Len() int           { return len(s) }
func (s genItemSlice) Swap(i, j int)      { s[i], s[j] = s[j], s[i] }
func (s genItemSlice) Less(i, j int) bool { return s[i].dt.Before(s[j].dt) }

func addGenList(genList *[]genItem, next Next) {
	dt, ok := next()
	if ok {
		*genList = append(*genList, genItem{dt, next})
	}
}

// Iterator returns an iterator for rrule.Set
func (set *Set) Iterator() (next func() (time.Time, bool)) {
	return set.iterator(nil, nil)
}

// Changed for Mochi: Bounded returns an iterator for the set whose rule takes
// at most *steps steps, as RRule.Bounded describes; the first is taken here,
// since the set reads the rule's first occurrence before it answers. Its
// first walk after its dates change spends a step for each of them too.
func (set *Set) Bounded(steps *int) Next {
	return set.iterator(steps, nil)
}

// Changed for Mochi: BoundedUntil is Bounded for a caller that may go before
// the steps are spent, as RRule.BoundedUntil describes.
func (set *Set) BoundedUntil(steps *int, done <-chan struct{}) Next {
	return set.iterator(steps, done)
}

// Changed for Mochi: sorted returns the times in order, each instant once, the
// first written of those at the same instant kept, each counted as work; see
// Count.
func sorted(times []time.Time) []time.Time {
	tally(&counts.work, len(times))
	out := append([]time.Time{}, times...)
	sort.Stable(timeSlice(out))
	kept := out[:0]
	for _, t := range out {
		if len(kept) == 0 || !kept[len(kept)-1].Equal(t) {
			kept = append(kept, t)
		}
	}
	return kept
}

// Changed for Mochi: prepare makes the dates a walk reads, once for every walk
// after the lists last changed, charging a step for each date before it does:
// the exception dates in order, and the extra dates in order, each once and
// none an exception date, which the walk would pass over. A query walks a
// series once for each component and alarm it tests, and each walk sorted
// both lists and stepped past every exception date before the first
// occurrence. It reports whether the steps sufficed, spending them all when
// they did not.
func (set *Set) prepare(steps *int) bool {
	if set.prepared {
		return true
	}
	if steps != nil {
		count := len(set.rdate) + len(set.exdate)
		if *steps < count {
			*steps = 0
			return false
		}
		*steps -= count
		tally(&counts.paid, count)
	}
	exceptions := sorted(set.exdate)
	var dates []time.Time
	for _, date := range sorted(set.rdate) {
		if !excepted(exceptions, date) {
			dates = append(dates, date)
		}
	}
	set.dates, set.exceptions, set.prepared = dates, exceptions, true
	return true
}

// Changed for Mochi: excepted reports whether the exception dates in order
// hold the instant dt, found by a search.
func excepted(exceptions []time.Time, dt time.Time) bool {
	i := sort.Search(len(exceptions), func(i int) bool { return !exceptions[i].Before(dt) })
	return i < len(exceptions) && exceptions[i].Equal(dt)
}

func (set *Set) iterator(steps *int, done <-chan struct{}) Next {
	// Changed for Mochi: the walk is counted; see Count.
	tally(&counts.walks, 1)
	// Changed for Mochi: the dates are prepared once; see prepare. A walk
	// without the steps for them answers nothing.
	if !set.prepare(steps) {
		return func() (time.Time, bool) { return time.Time{}, false }
	}
	rlist := []genItem{}

	addGenList(&rlist, timeSliceIterator(set.dates))
	if set.rrule != nil {
		addGenList(&rlist, set.rrule.iterator(steps, done))
	}
	sort.Sort(genItemSlice(rlist))

	// Changed for Mochi: the exception dates at or after the last time read,
	// where the next is searched for.
	exceptions := set.exceptions

	lastdt := time.Time{}
	return func() (time.Time, bool) {
		for len(rlist) != 0 {
			dt := rlist[0].dt
			var ok bool
			rlist[0].dt, ok = rlist[0].gen()
			if !ok {
				rlist = rlist[1:]
			}
			sort.Sort(genItemSlice(rlist))
			if lastdt.IsZero() || !lastdt.Equal(dt) {
				// Changed for Mochi: the times read only move on, so the
				// exception dates before this one are passed by a search,
				// not one by one. The time and each comparison are counted;
				// see Count.
				tally(&counts.read, 1)
				i := sort.Search(len(exceptions), func(i int) bool {
					tally(&counts.compared, 1)
					return !exceptions[i].Before(dt)
				})
				exceptions = exceptions[i:]
				lastdt = dt
				if len(exceptions) == 0 || !dt.Equal(exceptions[0]) {
					return dt, true
				}
			}
		}
		return time.Time{}, false
	}
}

// All returns all occurrences of the rrule.Set.
// It is only supported second precision.
func (set *Set) All() []time.Time {
	return all(set.Iterator())
}

// Between returns all the occurrences of the rrule between after and before.
// The inc keyword defines what happens if after and/or before are themselves occurrences.
// With inc == True, they will be included in the list, if they are found in the recurrence set.
// It is only supported second precision.
func (set *Set) Between(after, before time.Time, inc bool) []time.Time {
	return between(set.Iterator(), after, before, inc)
}

// Before Returns the last recurrence before the given datetime instance,
// or time.Time's zero value if no recurrence match.
// The inc keyword defines what happens if dt is an occurrence.
// With inc == True, if dt itself is an occurrence, it will be returned.
// It is only supported second precision.
func (set *Set) Before(dt time.Time, inc bool) time.Time {
	return before(set.Iterator(), dt, inc)
}

// After returns the first recurrence after the given datetime instance,
// or time.Time's zero value if no recurrence match.
// The inc keyword defines what happens if dt is an occurrence.
// With inc == True, if dt itself is an occurrence, it will be returned.
// It is only supported second precision.
func (set *Set) After(dt time.Time, inc bool) time.Time {
	return after(set.Iterator(), dt, inc)
}
