package ical

import (
	"fmt"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestDecoder(t *testing.T) {
	dec := NewDecoder(strings.NewReader(exampleCalendarStr))

	cal, err := dec.Decode()
	if err != nil {
		t.Fatalf("DecodeCalendar() = %v", err)
	}
	if !reflect.DeepEqual(cal, exampleCalendar) {
		t.Errorf("DecodeCalendar() = \n%#v\nbut want:\n%#v", cal, exampleCalendar)
	}

	if _, err := dec.Decode(); err != io.EOF {
		t.Errorf("DecodeCalendar() = %v, want io.EOF", err)
	}
}

func TestDecoderLongLine(t *testing.T) {
	template := `BEGIN:VCALENDAR
PRODID:-//xyz Corp//NONSGML PDA Calendar Version 1.0//EN
VERSION:2.0
BEGIN:VEVENT
DESCRIPTION:%v
DTSTAMP:19960704T120000Z
DTSTART:19960918T143000Z
UID:uid1@example.com
END:VEVENT
END:VCALENDAR
`
	description := strings.Repeat("Networld+Interop Conference", 500)
	calendarStr := toCRLF(fmt.Sprintf(template, description))
	calendar := &Calendar{&Component{
		Name: "VCALENDAR",
		Props: Props{
			"PRODID": []Prop{{
				Name:   "PRODID",
				Params: Params{},
				Value:  "-//xyz Corp//NONSGML PDA Calendar Version 1.0//EN",
			}},
			"VERSION": []Prop{{
				Name:   "VERSION",
				Params: Params{},
				Value:  "2.0",
			}},
		},
		Children: []*Component{
			{
				Name: "VEVENT",
				Props: Props{
					"DTSTAMP": []Prop{{
						Name:   "DTSTAMP",
						Params: Params{},
						Value:  "19960704T120000Z",
					}},
					"UID": []Prop{{
						Name:   "UID",
						Params: Params{},
						Value:  "uid1@example.com",
					}},
					"DTSTART": []Prop{{
						Name:   "DTSTART",
						Params: Params{},
						Value:  "19960918T143000Z",
					}},
					"DESCRIPTION": []Prop{{
						Name:   "DESCRIPTION",
						Params: Params{},
						Value:  description,
					}},
				},
			},
		},
	}}

	dec := NewDecoder(strings.NewReader(calendarStr))

	cal, err := dec.Decode()
	if err != nil {
		t.Fatalf("DecodeCalendar() = %v", err)
	}
	if !reflect.DeepEqual(cal, calendar) {
		t.Errorf("DecodeCalendar() = \n%#v\nbut want:\n%#v", cal, calendar)
	}
}

// Changed for Mochi: a parameter value is read in time linear in its length,
// quoted or not, and keeps every value of a list; each byte used to copy the
// value read so far.
func TestDecoderLongParameter(t *testing.T) {
	long := strings.Repeat("a", 200000)
	text := toCRLF("BEGIN:VCALENDAR\nX-QUOTED;A=\"" + long + "\",\"b,c\":v\nX-PLAIN;A=" + long + ",d;E=f:v\nEND:VCALENDAR\n")
	began := time.Now()
	cal, err := NewDecoder(strings.NewReader(text)).Decode()
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(began); elapsed > time.Second {
		t.Errorf("THE POINT: decoding two parameters of %d bytes took %v", len(long), elapsed)
	}
	quoted := cal.Props.Get("X-QUOTED").Params.Values("A")
	plain := cal.Props.Get("X-PLAIN").Params
	if len(quoted) != 2 || quoted[0] != long || quoted[1] != "b,c" {
		t.Errorf("quoted values = %d, %q", len(quoted), quoted[len(quoted)-1])
	}
	if values := plain.Values("A"); len(values) != 2 || values[0] != long || values[1] != "d" || plain.Get("E") != "f" {
		t.Errorf("plain values = %d, E = %q", len(values), plain.Get("E"))
	}
}
