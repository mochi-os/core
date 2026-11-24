package caldav

import (
	"strings"
	"time"

	"github.com/emersion/go-ical"
)

// Filter returns the filtered list of calendar objects matching the provided query.
// A nil query will return the full list of calendar objects.
func Filter(query *CalendarQuery, cos []CalendarObject) ([]CalendarObject, error) {
	return FilterRange(query, cos, nil)
}

// Changed for Mochi: TimeRange answers a time-range test in place of the
// library's own: whether comp, or its property prop when prop is not nil,
// falls in the range from start to end, either of which is zero when the
// range is open at that end (RFC 4791 9.9). The library's own test reads each
// EXDATE and RDATE as a single date, misses a recurrence when the range has no
// end, and walks every rule unbounded.
type TimeRange func(start, end time.Time, comp *ical.Component, prop *ical.Prop) bool

// Changed for Mochi: FilterRange is Filter with the time-range tests answered
// by ranged, or by the library's own when ranged is nil.
func FilterRange(query *CalendarQuery, cos []CalendarObject, ranged TimeRange) ([]CalendarObject, error) {
	if query == nil {
		// FIXME: should we always return a copy of the provided slice?
		return cos, nil
	}

	var out []CalendarObject
	for _, co := range cos {
		ok, err := matchRange(query.CompFilter, &co, ranged)
		if err != nil {
			return nil, err
		}
		if !ok {
			continue
		}

		// TODO properties are not currently filtered even if requested
		out = append(out, co)
	}
	return out, nil
}

// Match reports whether the provided CalendarObject matches the query.
func Match(query CompFilter, co *CalendarObject) (matched bool, err error) {
	return matchRange(query, co, nil)
}

func matchRange(query CompFilter, co *CalendarObject, ranged TimeRange) (matched bool, err error) {
	// Changed for Mochi: an object without content matches nothing, where
	// it panicked.
	if co.Data == nil || co.Data.Component == nil {
		return false, nil
	}
	return match(query, co.Data.Component, ranged)
}

func match(filter CompFilter, comp *ical.Component, ranged TimeRange) (bool, error) {
	if comp.Name != filter.Name {
		return filter.IsNotDefined, nil
	}

	// Changed for Mochi: a range with only an end is a range too.
	if !filter.Start.IsZero() || !filter.End.IsZero() {
		var match bool
		var err error
		if ranged != nil {
			match = ranged(filter.Start, filter.End, comp, nil)
		} else {
			match, err = matchCompTimeRange(filter.Start, filter.End, comp)
		}
		if err != nil {
			return false, err
		}
		if !match {
			return false, nil
		}
	}
	for _, compFilter := range filter.Comps {
		match, err := matchCompFilter(compFilter, comp, ranged)
		if err != nil {
			return false, err
		}
		if !match {
			return false, nil
		}
	}
	for _, propFilter := range filter.Props {
		match, err := matchPropFilter(propFilter, comp, ranged)
		if err != nil {
			return false, err
		}
		if !match {
			return false, nil
		}
	}
	return true, nil
}

func matchCompFilter(filter CompFilter, comp *ical.Component, ranged TimeRange) (bool, error) {
	// Changed for Mochi: is-not-defined matches when no child has the name.
	// A child without it answered is-not-defined, so the filter matched
	// whenever the component had any child at all.
	if filter.IsNotDefined {
		for _, child := range comp.Children {
			if child.Name == filter.Name {
				return false, nil
			}
		}
		return true, nil
	}

	// Changed for Mochi: the first child that matches answers the filter.
	// Testing the rest could not change the answer, and each test of a
	// recurring child can walk its series.
	for _, child := range comp.Children {
		match, err := match(filter, child, ranged)
		if err != nil {
			return false, err
		} else if match {
			return true, nil
		}
	}
	return filter.IsNotDefined, nil
}

func matchPropFilter(filter PropFilter, comp *ical.Component, ranged TimeRange) (bool, error) {
	// Changed for Mochi: every property of the name is tested, and the filter
	// matches when one of them does; the library tested the first alone. And
	// is-not-defined matches only when there is none.
	fields := comp.Props.Values(filter.Name)
	if len(fields) == 0 || filter.IsNotDefined {
		return len(fields) == 0 && filter.IsNotDefined, nil
	}
	for i := range fields {
		match, err := matchProp(filter, comp, &fields[i], ranged)
		if err != nil {
			return false, err
		}
		if match {
			return true, nil
		}
	}
	return false, nil
}

// Changed for Mochi: matchProp tests one property against the filter, as
// matchPropFilter tested the first. A time range and a text match given
// together must both hold; the library read only the range.
func matchProp(filter PropFilter, comp *ical.Component, field *ical.Prop, ranged TimeRange) (bool, error) {
	for _, paramFilter := range filter.ParamFilter {
		if !matchParamFilter(paramFilter, field) {
			return false, nil
		}
	}

	// Changed for Mochi: a range with only an end is a range too.
	if !filter.Start.IsZero() || !filter.End.IsZero() {
		var match bool
		var err error
		if ranged != nil {
			match = ranged(filter.Start, filter.End, comp, field)
		} else {
			match, err = matchPropTimeRange(filter.Start, filter.End, field)
		}
		if err != nil {
			return false, err
		}
		if !match {
			return false, nil
		}
	}
	if filter.TextMatch != nil && !matchTextMatch(*filter.TextMatch, field.Value) {
		return false, nil
	}
	// empty prop-filter, property exists
	return true, nil
}

func matchCompTimeRange(start, end time.Time, comp *ical.Component) (bool, error) {
	// See https://datatracker.ietf.org/doc/html/rfc4791#section-9.9

	// evaluate recurring components
	rset, err := comp.RecurrenceSet(start.Location())
	if err != nil {
		return false, err
	}
	if rset != nil {
		// TODO we can only set inclusive to true or false, but really the
		// start time is inclusive while the end time is not :/
		return len(rset.Between(start, end, true)) > 0, nil
	}

	// TODO handle more than just events
	if comp.Name != ical.CompEvent {
		return false, nil
	}
	event := ical.Event{comp}

	eventStart, err := event.DateTimeStart(start.Location())
	if err != nil {
		return false, err
	}
	eventEnd, err := event.DateTimeEnd(end.Location())
	if err != nil {
		return false, err
	}

	// Event starts in time range
	if eventStart.After(start) && (end.IsZero() || eventStart.Before(end)) {
		return true, nil
	}
	// Event ends in time range
	if eventEnd.After(start) && (end.IsZero() || eventEnd.Before(end)) {
		return true, nil
	}
	// Event covers entire time range plus some
	if eventStart.Before(start) && (!end.IsZero() && eventEnd.After(end)) {
		return true, nil
	}
	return false, nil
}

func matchPropTimeRange(start, end time.Time, field *ical.Prop) (bool, error) {
	// See https://datatracker.ietf.org/doc/html/rfc4791#section-9.9

	ptime, err := field.DateTime(start.Location())
	if err != nil {
		return false, err
	}
	if ptime.After(start) && (end.IsZero() || ptime.Before(end)) {
		return true, nil
	}
	return false, nil
}

// Changed for Mochi: every value of the parameter is tested, and the filter
// matches when one of them does; the library tested the first alone, so a
// member of the second group a MEMBER parameter names was not found.
func matchParamFilter(filter ParamFilter, field *ical.Prop) bool {
	values := field.Params.Values(filter.Name)
	if len(values) == 0 || (len(values) == 1 && values[0] == "") {
		return filter.IsNotDefined
	} else if filter.IsNotDefined {
		return false
	}
	if filter.TextMatch == nil {
		return true
	}
	for _, value := range values {
		if matchTextMatch(*filter.TextMatch, value) {
			return true
		}
	}
	return false
}

func matchTextMatch(txt TextMatch, value string) bool {
	// TODO: handle text-match collation attribute
	match := strings.Contains(value, txt.Text)
	if txt.NegateCondition {
		match = !match
	}
	return match
}
