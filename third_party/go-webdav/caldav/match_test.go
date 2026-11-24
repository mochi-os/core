package caldav

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/emersion/go-ical"
)

var dateFormat = "20060102T150405Z"

func toDate(t *testing.T, date string) time.Time {
	res, err := time.ParseInLocation(dateFormat, date, time.UTC)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// Test data taken from https://datatracker.ietf.org/doc/html/rfc4791#appendix-B
// TODO add missing data
func TestFilter(t *testing.T) {
	newCO := func(str string) CalendarObject {
		cal, err := ical.NewDecoder(strings.NewReader(str)).Decode()
		if err != nil {
			t.Fatal(err)
		}
		return CalendarObject{
			Data: cal,
		}
	}

	event1 := newCO(`BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//Example Corp.//CalDAV Client//EN
BEGIN:VTIMEZONE
LAST-MODIFIED:20040110T032845Z
TZID:US/Eastern
BEGIN:DAYLIGHT
DTSTART:20000404T020000
RRULE:FREQ=YEARLY;BYDAY=1SU;BYMONTH=4
TZNAME:EDT
TZOFFSETFROM:-0500
TZOFFSETTO:-0400
END:DAYLIGHT
BEGIN:STANDARD
DTSTART:20001026T020000
RRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=10
TZNAME:EST
TZOFFSETFROM:-0400
TZOFFSETTO:-0500
END:STANDARD
END:VTIMEZONE
BEGIN:VEVENT
DTSTAMP:20060206T001102Z
DTSTART;TZID=US/Eastern:20060102T100000
DURATION:PT1H
SUMMARY:Event #1
Description:Go Steelers!
UID:74855313FA803DA593CD579A@example.com
END:VEVENT
END:VCALENDAR`)

	event2 := newCO(`BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//Example Corp.//CalDAV Client//EN
BEGIN:VTIMEZONE
LAST-MODIFIED:20040110T032845Z
TZID:US/Eastern
BEGIN:DAYLIGHT
DTSTART:20000404T020000
RRULE:FREQ=YEARLY;BYDAY=1SU;BYMONTH=4
TZNAME:EDT
TZOFFSETFROM:-0500
TZOFFSETTO:-0400
END:DAYLIGHT
BEGIN:STANDARD
DTSTART:20001026T020000
RRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=10
TZNAME:EST
TZOFFSETFROM:-0400
TZOFFSETTO:-0500
END:STANDARD
END:VTIMEZONE
BEGIN:VEVENT
DTSTAMP:20060206T001121Z
DTSTART;TZID=US/Eastern:20060102T120000
DURATION:PT1H
RRULE:FREQ=DAILY;COUNT=5
SUMMARY:Event #2
UID:00959BC664CA650E933C892C@example.com
END:VEVENT
BEGIN:VEVENT
DTSTAMP:20060206T001121Z
DTSTART;TZID=US/Eastern:20060104T140000
DURATION:PT1H
RECURRENCE-ID;TZID=US/Eastern:20060104T120000
SUMMARY:Event #2 bis
UID:00959BC664CA650E933C892C@example.com
END:VEVENT
BEGIN:VEVENT
DTSTAMP:20060206T001121Z
DTSTART;TZID=US/Eastern:20060106T140000
DURATION:PT1H
RECURRENCE-ID;TZID=US/Eastern:20060106T120000
SUMMARY:Event #2 bis bis
UID:00959BC664CA650E933C892C@example.com
END:VEVENT
END:VCALENDAR`)

	event3 := newCO(`BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//Example Corp.//CalDAV Client//EN
BEGIN:VTIMEZONE
LAST-MODIFIED:20040110T032845Z
TZID:US/Eastern
BEGIN:DAYLIGHT
DTSTART:20000404T020000
RRULE:FREQ=YEARLY;BYDAY=1SU;BYMONTH=4
TZNAME:EDT
TZOFFSETFROM:-0500
TZOFFSETTO:-0400
END:DAYLIGHT
BEGIN:STANDARD
DTSTART:20001026T020000
RRULE:FREQ=YEARLY;BYDAY=-1SU;BYMONTH=10
TZNAME:EST
TZOFFSETFROM:-0400
TZOFFSETTO:-0500
END:STANDARD
END:VTIMEZONE
BEGIN:VEVENT
ATTENDEE;PARTSTAT=ACCEPTED;ROLE=CHAIR:mailto:cyrus@example.com
ATTENDEE;PARTSTAT=NEEDS-ACTION:mailto:lisa@example.com
DTSTAMP:20060206T001220Z
DTSTART;TZID=US/Eastern:20060104T100000
DURATION:PT1H
LAST-MODIFIED:20060206T001330Z
ORGANIZER:mailto:cyrus@example.com
SEQUENCE:1
STATUS:TENTATIVE
SUMMARY:Event #3
UID:DC6C50A017428C5216A2F1CD@example.com
END:VEVENT
END:VCALENDAR`)

	todo1 := newCO(`BEGIN:VCALENDAR
VERSION:2.0
PRODID:-//Example Corp.//CalDAV Client//EN
BEGIN:VTODO
DTSTAMP:20060205T235335Z
DUE;VALUE=DATE:20060104
STATUS:NEEDS-ACTION
SUMMARY:Task #1
UID:DDDEEB7915FA61233B861457@example.com
BEGIN:VALARM
ACTION:AUDIO
TRIGGER;RELATED=START:-PT10M
END:VALARM
END:VTODO
END:VCALENDAR`)

	for _, tc := range []struct {
		name  string
		query *CalendarQuery
		addrs []CalendarObject
		want  []CalendarObject
		err   error
	}{
		{
			name:  "nil-query",
			query: nil,
			addrs: []CalendarObject{event1, event2, event3, todo1},
			want:  []CalendarObject{event1, event2, event3, todo1},
		},
		{
			// https://datatracker.ietf.org/doc/html/rfc4791#section-7.8.8
			name: "events only",
			query: &CalendarQuery{
				CompFilter: CompFilter{
					Name: "VCALENDAR",
					Comps: []CompFilter{
						CompFilter{
							Name: "VEVENT",
						},
					},
				},
			},
			addrs: []CalendarObject{event1, event2, event3, todo1},
			want:  []CalendarObject{event1, event2, event3},
		},
		{
			// https://datatracker.ietf.org/doc/html/rfc4791#section-7.8.1
			name: "events in time range",
			query: &CalendarQuery{
				CompFilter: CompFilter{
					Name: "VCALENDAR",
					Comps: []CompFilter{
						CompFilter{
							Name:  "VEVENT",
							Start: toDate(t, "20060104T000000Z"),
							End:   toDate(t, "20060105T000000Z"),
						},
					},
				},
			},
			addrs: []CalendarObject{event1, event2, event3, todo1},
			want:  []CalendarObject{event2, event3},
		},
		{
			// https://datatracker.ietf.org/doc/html/rfc4791#section-7.8.1
			name: "events in open time range (no end date)",
			query: &CalendarQuery{
				CompFilter: CompFilter{
					Name: "VCALENDAR",
					Comps: []CompFilter{
						CompFilter{
							Name:  "VEVENT",
							Start: toDate(t, "20060104T000000Z"),
						},
					},
				},
			},
			addrs: []CalendarObject{event1, event2, event3, todo1},
			want:  []CalendarObject{event2, event3},
		},
		{
			// https://datatracker.ietf.org/doc/html/rfc4791#section-7.8.6
			name: "events by UID",
			query: &CalendarQuery{
				CompFilter: CompFilter{
					Name: "VCALENDAR",
					Comps: []CompFilter{
						CompFilter{
							Name: "VEVENT",
							Props: []PropFilter{{
								Name: "UID",
								TextMatch: &TextMatch{
									Text: "DC6C50A017428C5216A2F1CD@example.com",
								},
							}},
						},
					},
				},
			},
			addrs: []CalendarObject{event1, event2, event3, todo1},
			want:  []CalendarObject{event3},
		},
		{
			// https://datatracker.ietf.org/doc/html/rfc4791#section-7.8.6
			name: "events by description substring",
			query: &CalendarQuery{
				CompFilter: CompFilter{
					Name: "VCALENDAR",
					Comps: []CompFilter{
						CompFilter{
							Name: "VEVENT",
							Props: []PropFilter{{
								Name: "Description",
								TextMatch: &TextMatch{
									Text: "Steelers",
								},
							}},
						},
					},
				},
			},
			addrs: []CalendarObject{event1, event2, event3, todo1},
			want:  []CalendarObject{event1},
		},
		{
			// Query a time range that only returns a result if recurrence is properly evaluated.
			name: "recurring events in time range",
			query: &CalendarQuery{
				CompFilter: CompFilter{
					Name: "VCALENDAR",
					Comps: []CompFilter{
						CompFilter{
							Name:  "VEVENT",
							Start: toDate(t, "20060103T000000Z"),
							End:   toDate(t, "20060104T000000Z"),
						},
					},
				},
			},
			addrs: []CalendarObject{event1, event2, event3, todo1},
			want:  []CalendarObject{event2},
		},
		// TODO add more examples
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Filter(tc.query, tc.addrs)
			switch {
			case err != nil && tc.err == nil:
				t.Fatalf("unexpected error: %+v", err)
			case err != nil && tc.err != nil:
				if got, want := err.Error(), tc.err.Error(); got != want {
					t.Fatalf("invalid error:\ngot= %q\nwant=%q", got, want)
				}
			case err == nil && tc.err != nil:
				t.Fatalf("expected an error:\ngot= %+v\nwant=%+v", err, tc.err)
			case err == nil && tc.err == nil:
				if got, want := got, tc.want; !reflect.DeepEqual(got, want) {
					t.Fatalf("invalid filter values:\ngot= %+v\nwant=%+v", got, want)
				}
			}
		})
	}
}

// Changed for Mochi: a prop-filter tests every property of its name, a time
// range and a text match given together must both hold, and is-not-defined
// matches only when nothing has the name, for a property or a component.
func TestFilterTestsEveryProperty(t *testing.T) {
	decode := func(alarm string) CalendarObject {
		cal, err := ical.NewDecoder(strings.NewReader("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:a\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\n" +
			"ATTENDEE:mailto:alice@example.com\r\nATTENDEE:mailto:bob@example.com\r\n" + alarm + "END:VEVENT\r\nEND:VCALENDAR\r\n")).Decode()
		if err != nil {
			t.Fatal(err)
		}
		return CalendarObject{Path: "a", Data: cal}
	}
	plain := decode("")
	alarmed := decode("BEGIN:VALARM\r\nACTION:DISPLAY\r\nDESCRIPTION:Soon\r\nTRIGGER:-PT15M\r\nEND:VALARM\r\n")
	event := func(props []PropFilter, comps []CompFilter) *CalendarQuery {
		return &CalendarQuery{CompFilter: CompFilter{Name: ical.CompCalendar, Comps: []CompFilter{{Name: ical.CompEvent, Props: props, Comps: comps}}}}
	}
	for _, c := range []struct {
		name   string
		query  *CalendarQuery
		object CalendarObject
		want   bool
	}{
		{"the second of two attendees", event([]PropFilter{{Name: "ATTENDEE", TextMatch: &TextMatch{Text: "bob"}}}, nil), plain, true},
		{"neither of two attendees", event([]PropFilter{{Name: "ATTENDEE", TextMatch: &TextMatch{Text: "carol"}}}, nil), plain, false},
		{"a property that is defined, asked as not", event([]PropFilter{{Name: "ATTENDEE", IsNotDefined: true}}, nil), plain, false},
		{"a property that is not defined", event([]PropFilter{{Name: "LOCATION", IsNotDefined: true}}, nil), plain, true},
		{"a range and a text match, the text missing", event([]PropFilter{{Name: "DTSTART", Start: toDate(t, "20260901T000000Z"), End: toDate(t, "20261001T000000Z"), TextMatch: &TextMatch{Text: "2027"}}}, nil), plain, false},
		{"a range and a text match, both holding", event([]PropFilter{{Name: "DTSTART", Start: toDate(t, "20260901T000000Z"), End: toDate(t, "20261001T000000Z"), TextMatch: &TextMatch{Text: "2026"}}}, nil), plain, true},
		{"an event without an alarm, asked for none", event(nil, []CompFilter{{Name: ical.CompAlarm, IsNotDefined: true}}), plain, true},
		{"an event with an alarm, asked for none", event(nil, []CompFilter{{Name: ical.CompAlarm, IsNotDefined: true}}), alarmed, false},
	} {
		got, err := Filter(c.query, []CalendarObject{c.object})
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if (len(got) == 1) != c.want {
			t.Errorf("%s: matched %v, want %v", c.name, len(got) == 1, c.want)
		}
	}
}

// Changed for Mochi: FilterRange hands each time-range test, of a component
// or a property, with either end open, to the server's own; and an object
// without content matches nothing rather than panicking.
func TestFilterRange(t *testing.T) {
	cal, err := ical.NewDecoder(strings.NewReader("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:a\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")).Decode()
	if err != nil {
		t.Fatal(err)
	}
	until := toDate(t, "20260908T000000Z")
	var asked []string
	ranged := func(start, end time.Time, comp *ical.Component, prop *ical.Prop) bool {
		name := comp.Name
		if prop != nil {
			name += "/" + prop.Name
		}
		asked = append(asked, name+" "+start.Format(dateFormat)+" "+end.Format(dateFormat))
		return true
	}
	query := &CalendarQuery{CompFilter: CompFilter{Name: ical.CompCalendar, Comps: []CompFilter{{
		Name:  ical.CompEvent,
		End:   until,
		Props: []PropFilter{{Name: ical.PropDateTimeStamp, End: until}},
	}}}}
	got, err := FilterRange(query, []CalendarObject{{Path: "full", Data: cal}, {Path: "empty"}}, ranged)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Path != "full" {
		t.Errorf("matched %+v, want the object with content alone", got)
	}
	want := []string{"VEVENT 00010101T000000Z 20260908T000000Z", "VEVENT/DTSTAMP 00010101T000000Z 20260908T000000Z"}
	if strings.Join(asked, ", ") != strings.Join(want, ", ") {
		t.Errorf("asked %v, want %v", asked, want)
	}
	if matched, err := Match(query.CompFilter, &CalendarObject{}); matched || err != nil {
		t.Errorf("an empty object = %v, %v", matched, err)
	}
}

// Changed for Mochi: a component filter is answered by the first child that
// matches, without testing the rest, each test of which can walk a series.
func TestFilterStopsAtTheFirstMatch(t *testing.T) {
	event := "BEGIN:VEVENT\r\nUID:a\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\nEND:VEVENT\r\n"
	cal, err := ical.NewDecoder(strings.NewReader("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\n" + event + event + event + "END:VCALENDAR\r\n")).Decode()
	if err != nil {
		t.Fatal(err)
	}
	tests := 0
	ranged := func(start, end time.Time, comp *ical.Component, prop *ical.Prop) bool {
		tests++
		return true
	}
	query := &CalendarQuery{CompFilter: CompFilter{Name: ical.CompCalendar, Comps: []CompFilter{{Name: ical.CompEvent, End: toDate(t, "20260908T000000Z")}}}}
	got, err := FilterRange(query, []CalendarObject{{Path: "a", Data: cal}}, ranged)
	if err != nil || len(got) != 1 {
		t.Fatalf("matched %d, %v", len(got), err)
	}
	if tests != 1 {
		t.Errorf("THE POINT: %d tests for three events, want the first alone", tests)
	}
}

// Changed for Mochi: a param-filter tests every value of its parameter, and
// matches when one of them does.
func TestParamFilterTestsEveryValue(t *testing.T) {
	cal, err := ical.NewDecoder(strings.NewReader("BEGIN:VCALENDAR\r\nVERSION:2.0\r\nPRODID:-//Test//EN\r\nBEGIN:VEVENT\r\nUID:a\r\nDTSTAMP:20260901T000000Z\r\nDTSTART:20260907T090000Z\r\n" +
		"ATTENDEE;MEMBER=\"mailto:a@example.com\",\"mailto:b@example.com\":mailto:c@example.com\r\nEND:VEVENT\r\nEND:VCALENDAR\r\n")).Decode()
	if err != nil {
		t.Fatal(err)
	}
	member := func(text string) *CalendarQuery {
		return &CalendarQuery{CompFilter: CompFilter{Name: ical.CompCalendar, Comps: []CompFilter{{Name: ical.CompEvent, Props: []PropFilter{{
			Name: "ATTENDEE", ParamFilter: []ParamFilter{{Name: "MEMBER", TextMatch: &TextMatch{Text: text}}},
		}}}}}}
	}
	for text, want := range map[string]bool{"a@example.com": true, "b@example.com": true, "z@example.com": false} {
		got, err := Filter(member(text), []CalendarObject{{Path: "a", Data: cal}})
		if err != nil {
			t.Fatal(err)
		}
		if (len(got) == 1) != want {
			t.Errorf("THE POINT: a member %s matched %v, want %v", text, len(got) == 1, want)
		}
	}
}
