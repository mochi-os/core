package ical

import (
	"archive/zip"
	"context"
	"io"
	"io/fs"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/teambition/rrule-go"
)

func toCRLF(s string) string {
	return strings.ReplaceAll(s, "\n", "\r\n")
}

var exampleCalendarStr = toCRLF(`BEGIN:VCALENDAR
PRODID:-//xyz Corp//NONSGML PDA Calendar Version 1.0//EN
VERSION:2.0
BEGIN:VEVENT
CATEGORIES:CONFERENCE
DESCRIPTION;ALTREP="cid:part1.0001@example.org":Networld+Interop Conference and Exhibit\nAtlanta World Congress Center\n Atlanta\, Georgia
DTEND:19960920T220000Z
DTSTAMP:19960704T120000Z
DTSTART:19960918T143000Z
ORGANIZER:mailto:jsmith@example.com
RRULE:FREQ=YEARLY;BYDAY=3SU;BYMONTH=3
STATUS:CONFIRMED
SUMMARY;FOO=bar,"b:az":Networld+Interop Conference
UID:uid1@example.com
END:VEVENT
END:VCALENDAR
`)

var exampleCalendar = &Calendar{&Component{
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
				"RRULE": []Prop{{
					Name:   "RRULE",
					Params: Params{},
					Value:  "FREQ=YEARLY;BYDAY=3SU;BYMONTH=3",
				}},
				"ORGANIZER": []Prop{{
					Name:   "ORGANIZER",
					Params: Params{},
					Value:  "mailto:jsmith@example.com",
				}},
				"DTSTART": []Prop{{
					Name:   "DTSTART",
					Params: Params{},
					Value:  "19960918T143000Z",
				}},
				"DTEND": []Prop{{
					Name:   "DTEND",
					Params: Params{},
					Value:  "19960920T220000Z",
				}},
				"STATUS": []Prop{{
					Name:   "STATUS",
					Params: Params{},
					Value:  "CONFIRMED",
				}},
				"CATEGORIES": []Prop{{
					Name:   "CATEGORIES",
					Params: Params{},
					Value:  "CONFERENCE",
				}},
				"SUMMARY": []Prop{{
					Name: "SUMMARY",
					Params: Params{
						"FOO": []string{"bar", "b:az"},
					},
					Value: "Networld+Interop Conference",
				}},
				"DESCRIPTION": []Prop{{
					Name: "DESCRIPTION",
					Params: Params{
						"ALTREP": []string{"cid:part1.0001@example.org"},
					},
					Value: `Networld+Interop Conference and Exhibit\nAtlanta World Congress Center\n Atlanta\, Georgia`,
				}},
			},
		},
	},
}}

func TestCalendar(t *testing.T) {
	events := exampleCalendar.Events()
	if len(events) != 1 {
		t.Fatalf("len(Calendar.Events()) = %v, want 1", len(events))
	}
	event := events[0]

	wantSummary := "Networld+Interop Conference"
	if summary, err := event.Props.Text(PropSummary); err != nil {
		t.Errorf("Event.Props.Text(PropSummary) = %v", err)
	} else if summary != wantSummary {
		t.Errorf("Event.Props.Text(PropSummary) = %v, want %v", summary, wantSummary)
	}

	wantDesc := "Networld+Interop Conference and Exhibit\nAtlanta World Congress Center\n Atlanta, Georgia"
	if desc, err := event.Props.Text(PropDescription); err != nil {
		t.Errorf("Event.Props.Text(PropDescription) = %v", err)
	} else if desc != wantDesc {
		t.Errorf("Event.Props.Text(PropDescription) = %v, want %v", desc, wantDesc)
	}

	wantDTStamp := time.Date(1996, 07, 04, 12, 0, 0, 0, time.UTC)
	if dtStamp, err := event.Props.DateTime(PropDateTimeStamp, nil); err != nil {
		t.Errorf("Event.Props.DateTime(PropDateTimeStamp) = %v", err)
	} else if dtStamp != wantDTStamp {
		t.Errorf("Event.Props.DateTime(PropDateTimeStamp) = %v, want %v", dtStamp, wantDTStamp)
	}

	wantDTStart := time.Date(1996, 9, 18, 14, 30, 0, 0, time.UTC)
	if dtStart, err := event.DateTimeStart(nil); err != nil {
		t.Errorf("Event.DateTimeStart() = %v", err)
	} else if dtStart != wantDTStart {
		t.Errorf("Event.DateTimeStart() = %v, want %v", dtStart, wantDTStart)
	}

	wantDTEnd := time.Date(1996, 9, 20, 22, 0, 0, 0, time.UTC)
	if dtEnd, err := event.DateTimeEnd(nil); err != nil {
		t.Errorf("Event.DateTimeEnd() = %v", err)
	} else if dtEnd != wantDTEnd {
		t.Errorf("Event.DateTimeEnd() = %v, want %v", dtEnd, wantDTEnd)
	}
}

func TestGetDate(t *testing.T) {
	localTimezone, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}

	testCases := []struct {
		Alias        string
		Value        string
		ValueType    ValueType
		TZID         string
		Location     *time.Location
		ExpectedDate time.Time
	}{
		{
			Alias:        "datetime-local-nil",
			Value:        "20200923T195100",
			ValueType:    ValueDateTime,
			TZID:         "Europe/Paris",
			Location:     nil,
			ExpectedDate: time.Date(2020, time.September, 23, 19, 51, 0, 0, localTimezone),
		},
		{
			Alias:        "datetime-nil-local",
			Value:        "20200923T195100",
			ValueType:    ValueDateTime,
			TZID:         "",
			Location:     localTimezone,
			ExpectedDate: time.Date(2020, time.September, 23, 19, 51, 0, 0, localTimezone),
		},
		{
			Alias:        "datetime-nil-nil",
			Value:        "20200923T195100",
			ValueType:    ValueDateTime,
			TZID:         "",
			Location:     nil,
			ExpectedDate: time.Date(2020, time.September, 23, 19, 51, 0, 0, time.UTC),
		},
		{
			Alias:        "datetime-Z-no-location",
			Value:        "20200923T195100Z",
			ValueType:    ValueDateTime,
			TZID:         "Europe/Paris",
			Location:     nil,
			ExpectedDate: time.Date(2020, time.September, 23, 19, 51, 0, 0, time.UTC),
		},
		{
			Alias:        "datetime-Z-no-tzid",
			Value:        "20200923T195100Z",
			ValueType:    ValueDateTime,
			TZID:         "",
			Location:     localTimezone,
			ExpectedDate: time.Date(2020, time.September, 23, 19, 51, 0, 0, time.UTC),
		},
		{
			Alias:        "date-local-nil",
			Value:        "20200923",
			ValueType:    ValueDate,
			TZID:         "Europe/Paris",
			Location:     nil,
			ExpectedDate: time.Date(2020, time.September, 23, 0, 0, 0, 0, time.UTC),
		},
		{
			Alias:        "date-nil-local",
			Value:        "20200923",
			ValueType:    ValueDate,
			TZID:         "",
			Location:     localTimezone,
			ExpectedDate: time.Date(2020, time.September, 23, 0, 0, 0, 0, localTimezone),
		},
		{
			Alias:        "date-nil-nil",
			Value:        "20200923",
			ValueType:    ValueDate,
			TZID:         "",
			Location:     nil,
			ExpectedDate: time.Date(2020, time.September, 23, 0, 0, 0, 0, time.UTC),
		},
	}

	for _, tCase := range testCases {
		t.Run(tCase.Alias, func(t *testing.T) {
			p := NewProp("FakeProp")
			p.Value = tCase.Value
			p.SetValueType(tCase.ValueType)
			if tCase.TZID != "" {
				p.Params.Set(PropTimezoneID, tCase.TZID)
			}
			value, err := p.DateTime(tCase.Location)
			if err != nil {
				t.Fatal(err)
			}
			if got, want := value, tCase.ExpectedDate; value.String() != tCase.ExpectedDate.String() {
				t.Errorf("bad date: %s, expected: %s", got, want)
			}
		})
	}
}

// Changed for Mochi: a zone is loaded once rather than at every value naming
// it, and a name that does not load keeps failing.
func TestDateTimeLoadsEachZoneOnce(t *testing.T) {
	paris, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}
	known := NewProp(PropDateTimeStart)
	known.Value = "20200923T195100"
	known.Params.Set(PropTimezoneID, "Europe/Paris")
	unknown := NewProp(PropDateTimeStart)
	unknown.Value = "20200923T195100"
	unknown.Params.Set(PropTimezoneID, "Nowhere/Special")
	want := time.Date(2020, time.September, 23, 19, 51, 0, 0, paris)
	emptyZones(t)
	loads, _ := Lookups()
	for i := 0; i < 50000; i++ {
		if got, err := known.DateTime(nil); err != nil || !got.Equal(want) || got.Location().String() != "Europe/Paris" {
			t.Fatalf("DateTime() = %v, %v, want %v", got, err, want)
		}
		if _, err := unknown.DateTime(nil); err == nil {
			t.Fatal("a zone the database does not hold loaded")
		}
	}
	if got, _ := Lookups(); got-loads != 1 {
		t.Errorf("THE POINT: 100,000 values naming two zones loaded %d zones, want Europe/Paris once", got-loads)
	}
}

func TestSetDate(t *testing.T) {
	localTimezone, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}

	testCases := []struct {
		Alias        string
		Date         time.Time
		ExpectedDate string
	}{
		{
			Alias:        "UTC",
			Date:         time.Date(2020, time.September, 20, 0, 0, 0, 0, time.UTC),
			ExpectedDate: "20200920",
		},
		{
			Alias:        "local",
			Date:         time.Date(2020, time.September, 20, 0, 0, 0, 0, localTimezone),
			ExpectedDate: "20200920",
		},
		{
			Alias:        "non_zero_time",
			Date:         time.Date(2020, time.September, 20, 17, 7, 0, 0, localTimezone),
			ExpectedDate: "20200920",
		},
	}

	for _, tCase := range testCases {
		t.Run(tCase.Alias, func(t *testing.T) {
			p := NewProp("FakeProp")
			p.SetDate(tCase.Date)
			if got, want := p.Value, tCase.ExpectedDate; got != want {
				t.Errorf("bad date: %s, expected: %s", got, want)
			}
			if got, want := p.Params.Get(PropTimezoneID), ""; got != want {
				t.Errorf("bad tzid: %s, expected: %s", got, want)
			}
		})
	}
}

func TestSetDateTime(t *testing.T) {
	localTimezone, err := time.LoadLocation("Europe/Paris")
	if err != nil {
		t.Fatal(err)
	}

	testCases := []struct {
		Alias        string
		Date         time.Time
		ExpectedTZID string
		ExpectedDate string
	}{
		{
			Alias:        "UTC",
			Date:         time.Date(2020, time.September, 20, 15, 7, 0, 0, time.UTC),
			ExpectedTZID: "",
			ExpectedDate: "20200920T150700Z",
		},
		{
			Alias:        "local",
			Date:         time.Date(2020, time.September, 20, 17, 7, 0, 0, localTimezone),
			ExpectedTZID: "Europe/Paris",
			ExpectedDate: "20200920T170700",
		},
	}

	for _, tCase := range testCases {
		t.Run(tCase.Alias, func(t *testing.T) {
			p := NewProp("FakeProp")
			p.SetDateTime(tCase.Date)
			if got, want := p.Params.Get(PropTimezoneID), tCase.ExpectedTZID; got != want {
				t.Errorf("bad tzid: %s, expected: %s", got, want)
			}
			if got, want := p.Value, tCase.ExpectedDate; got != want {
				t.Errorf("bad date: %s, expected: %s", got, want)
			}
		})
	}
}

func TestRoundtripURI(t *testing.T) {
	testCases := []struct {
		Alias    string
		Expected string
	}{
		{
			Alias:    "empty_url",
			Expected: "",
		},
		{
			Alias:    "scheme_and_port",
			Expected: "https://google.com:8080",
		},
	}

	for _, tCase := range testCases {
		t.Run(tCase.Alias, func(t *testing.T) {
			ue, err := url.Parse(tCase.Expected)
			if err != nil {
				t.Fatalf("%#v", err)
			}
			probs := make(Props)
			probs.SetURI("asdf", ue)
			ug, err := probs.URI("asdf")
			if err != nil {
				t.Errorf("%#v", err)
			}
			if got, want := ug.String(), ue.String(); got != want {
				t.Errorf("bad url: %s, expected: %s", got, want)
			}
		})
	}
}

func TestRecurrenceRule(t *testing.T) {
	events := exampleCalendar.Events()
	if len(events) != 1 {
		t.Fatalf("len(Calendar.Events()) = %v, want 1", len(events))
	}
	props := events[0].Props

	wantRecurrenceRule := &rrule.ROption{
		Freq:      rrule.YEARLY,
		Bymonth:   []int{3},
		Byweekday: []rrule.Weekday{rrule.SU.Nth(3)},
	}
	if roption, err := props.RecurrenceRule(); err != nil {
		t.Errorf("Props.RecurrenceRule() = %v", err)
	} else if !reflect.DeepEqual(roption, wantRecurrenceRule) {
		t.Errorf("Props.RecurrenceRule() = %v, want %v", roption, wantRecurrenceRule)
	}
}

func TestRecurrenceRuleIsAbsent(t *testing.T) {
	props := Props{}

	roption, err := props.RecurrenceRule()
	if roption != nil || err != nil {
		t.Errorf("Props.RecurrenceRule() = %v, %v, want nil, nil", roption, err)
	}
}

func TestRecurrenceRuleSetToNil(t *testing.T) {
	props := Props{
		"RRULE": []Prop{{
			Name:   "RRULE",
			Params: Params{},
			Value:  "FREQ=YEARLY;BYDAY=3SU;BYMONTH=3",
		}},
	}

	props.SetRecurrenceRule(nil)

	roption, err := props.RecurrenceRule()
	if roption != nil || err != nil {
		t.Errorf("Props.RecurrenceRule() = %v, %v, want nil, nil", roption, err)
	}
}

func TestRecurrenceRuleRoundTrip(t *testing.T) {
	recurrenceRule := &rrule.ROption{
		Freq:      rrule.YEARLY,
		Bymonth:   []int{3},
		Byweekday: []rrule.Weekday{rrule.SU.Nth(3)},
	}

	props := Props{}
	props.SetRecurrenceRule(recurrenceRule)

	if roption, err := props.RecurrenceRule(); err != nil {
		t.Errorf("Props.RecurrenceRule() = %v", err)
	} else if !reflect.DeepEqual(roption, recurrenceRule) {
		t.Errorf("Props.RecurrenceRule() = %v, want %v", roption, recurrenceRule)
	}
}

// emptyZones empties the zone cache, now and when the test ends.
func emptyZones(t *testing.T) {
	empty := func() {
		zones.Lock()
		for name := range zones.loaded {
			delete(zones.loaded, name)
		}
		zones.Unlock()
	}
	empty()
	t.Cleanup(empty)
}

// Changed for Mochi: a full zone cache still admits a name, dropping another,
// so a host whose zone sources hold more names than it keeps does not load a
// zone first met once it is full again at each value naming it.
func TestZonesAdmitANameOnceFull(t *testing.T) {
	emptyZones(t)
	zones.Lock()
	for i := 0; i < zonesMaximum; i++ {
		zones.loaded["Filler/Zone"+strconv.Itoa(i)] = zone{location: time.UTC}
	}
	zones.Unlock()
	location, err := loadLocation("America/Lima")
	if err != nil || location.String() != "America/Lima" {
		t.Fatalf("loadLocation(America/Lima) = %v, %v", location, err)
	}
	zones.RLock()
	_, cached := zones.loaded["America/Lima"]
	size := len(zones.loaded)
	zones.RUnlock()
	if !cached {
		t.Error("THE POINT: a zone met once the cache was full was not kept")
	}
	if size > zonesMaximum {
		t.Errorf("the cache holds %d names, more than %d", size, zonesMaximum)
	}
	// A caller reading zone names itself is answered from the same cache.
	if again, err := LoadLocation("America/Lima"); err != nil || again != location {
		t.Errorf("LoadLocation(America/Lima) = %p, %v, want the location kept, %p", again, err, location)
	}
}

// Changed for Mochi: a date-time naming a zone no zone source holds is refused
// without looking for it: each name went to the zone files, tens of
// microseconds, and into the cache, so text naming thousands of zones that do
// not exist cost seconds a read and pushed the real zones out.
func TestDateTimeLooksNoUnheldZoneUp(t *testing.T) {
	emptyZones(t)
	for i := 0; i < 1000; i++ {
		name := "Nowhere/Junk" + strconv.Itoa(i)
		prop := NewProp(PropDateTimeStart)
		prop.Params.Set(PropTimezoneID, name)
		prop.Value = "20260907T090000"
		if _, err := prop.DateTime(nil); err == nil || err.Error() != "unknown time zone "+name {
			t.Fatalf("DateTime in %s = %v, want unknown time zone", name, err)
		}
	}
	zones.RLock()
	size := len(zones.loaded)
	zones.RUnlock()
	if size != 0 {
		t.Errorf("THE POINT: %d names that no zone source holds were looked up", size)
	}
	prop := NewProp(PropDateTimeStart)
	prop.Params.Set(PropTimezoneID, "Europe/Berlin")
	prop.Value = "20260907T090000"
	if got, err := prop.DateTime(nil); err != nil || !got.Equal(time.Date(2026, 9, 7, 7, 0, 0, 0, time.UTC)) {
		t.Errorf("DateTime in Europe/Berlin = %v, %v", got, err)
	}
}

// Changed for Mochi: the zone sources hold every name time.LoadLocation
// loads, and loadLocation answers each as it does, so a real zone reads as
// before whichever source holds it.
func TestHeldNamesLoadAsTimeLoads(t *testing.T) {
	emptyZones(t)
	held("Europe/Berlin")
	sources.RLock()
	names := sources.names
	sources.RUnlock()
	if len(names) < 400 {
		t.Fatalf("the zone sources hold %d names", len(names))
	}
	// A name in another case loads as time loads the name a source spells.
	for name, spelt := range names {
		want, wanted := time.LoadLocation(spelt)
		got, err := loadLocation(name)
		if (err == nil) != (wanted == nil) || (err == nil && got.String() != want.String()) {
			t.Errorf("THE POINT: loadLocation(%q) = %v, %v; time.LoadLocation(%q) gives %v, %v", name, got, err, spelt, want, wanted)
		}
	}
	// Each file in the platform's zone directories that time loads is held.
	for _, root := range platformSources {
		if strings.HasSuffix(root, ".zip") {
			continue
		}
		prefix := strings.TrimSuffix(root, "/") + "/"
		filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil || entry.IsDir() {
				return nil
			}
			name := strings.TrimPrefix(filepath.ToSlash(path), prefix)
			if _, err := time.LoadLocation(name); err == nil {
				if spelt, ok := held(name); !ok || spelt != name {
					t.Errorf("THE POINT: %s, which time loads from %s, is held as %q, %v", name, root, spelt, ok)
				}
			}
			return nil
		})
	}
	for name, spelt := range map[string]string{
		"UTC": "UTC", "Local": "Local", "US/Eastern": "US/Eastern", "Etc/GMT+5": "Etc/GMT+5",
		"America/Argentina/Buenos_Aires": "America/Argentina/Buenos_Aires", "Europe/Kyiv": "Europe/Kyiv",
		"europe/berlin": "Europe/Berlin", "EUROPE/BERLIN": "Europe/Berlin", "utc": "UTC", "etc/gmt+5": "Etc/GMT+5",
		"america/argentina/buenos_aires": "America/Argentina/Buenos_Aires",
	} {
		if location, err := loadLocation(name); err != nil || location.String() != spelt {
			t.Errorf("THE POINT: loadLocation(%q) = %v, %v, want %s", name, location, err, spelt)
		}
	}
	// Only a name a source spells, in whatever case, is held: not a path
	// the file system would find the zone's file by.
	for _, name := range []string{"Nowhere/Junk", "Europe/Nowhere", "Europe/./Berlin", "europe/./berlin", "Europe//Berlin",
		"europe//berlin", "Europe", "../zoneinfo/Europe/Berlin", "posix/../Europe/Berlin", "/Europe/Berlin", "Europe/Berlin/",
		`Europe\Berlin`, "local", "LOCAL"} {
		if _, err := loadLocation(name); err == nil {
			t.Errorf("THE POINT: loadLocation(%q) loaded", name)
		}
	}
}

// Changed for Mochi: a name in another case loads as a zone source spells
// it, as a case-insensitive file system finds it: elsewhere europe/berlin was
// refused, so a calendar naming it read on macOS and not on Linux. Every
// spelling is one entry in the cache, under the source's spelling, so a text
// spelling a zone in thousands of cases loads it once and fills no cache, and
// the location names the zone as the source does wherever a caller reads it.
func TestNamesInAnotherCaseLoadAsSpelt(t *testing.T) {
	emptyZones(t)
	const spelt = "Europe/Berlin"
	// Met first in another case, the zone is loaded as the source spells it.
	berlin, err := loadLocation("eUROPE/bERLIN")
	if err != nil || berlin.String() != spelt {
		t.Fatalf("THE POINT: loadLocation(eUROPE/bERLIN) = %v, %v, want %s", berlin, err, spelt)
	}
	loads, _ := Lookups()
	wrong := 0
	for i := 0; i < 1<<12; i++ {
		variant := []byte(spelt)
		letter := 0
		for j, c := range variant {
			if c == '/' {
				continue
			}
			if i&(1<<letter) != 0 {
				variant[j] = c ^ 0x20
			}
			letter++
		}
		if location, err := loadLocation(string(variant)); err != nil || location != berlin {
			if wrong == 0 {
				t.Errorf("THE POINT: loadLocation(%q) = %v, %v, want the location loaded for %s", variant, location, err, spelt)
			}
			wrong++
		}
	}
	if wrong > 0 {
		t.Errorf("THE POINT: %d of 4,096 spellings of %s did not give the location loaded for it", wrong, spelt)
	}
	zones.RLock()
	size := len(zones.loaded)
	zones.RUnlock()
	if got, _ := Lookups(); got != loads || size != 1 {
		t.Errorf("THE POINT: 4,096 spellings of %s loaded %d zones, and the cache holds %d names", spelt, got-loads, size)
	}
	prop := NewProp(PropDateTimeStart)
	prop.Params.Set(PropTimezoneID, "europe/berlin")
	prop.Value = "20260907T090000"
	if got, err := prop.DateTime(nil); err != nil || !got.Equal(time.Date(2026, 9, 7, 7, 0, 0, 0, time.UTC)) || got.Location().String() != spelt {
		t.Errorf("THE POINT: DateTime in europe/berlin = %v, %v, want 07:00 UTC in %s", got, err, spelt)
	}
	// Two names a source holds that fold alike are each held as spelt, and a
	// third spelling as the first of them in byte order, whichever is read
	// first.
	directory := t.TempDir()
	for _, name := range []string{"Mochi/Zone", "MOCHI/ZONE"} {
		if err := os.MkdirAll(filepath.Join(directory, filepath.Dir(name)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, name), []byte("TZif"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("ZONEINFO", directory)
	names := readSources()
	if runtime.GOOS != "windows" && runtime.GOOS != "darwin" {
		for name, want := range map[string]string{"Mochi/Zone": "Mochi/Zone", "MOCHI/ZONE": "MOCHI/ZONE", "mochi/zone": "MOCHI/ZONE", "Mochi/ZONE": "MOCHI/ZONE"} {
			if got, ok := spelling(names, name); !ok || got != want {
				t.Errorf("%s is held as %q, %v, want %s", name, got, ok, want)
			}
		}
	}
}

// Changed for Mochi: a zone the sources gain while the process runs, as a
// tzdata upgrade adds one, is held once a name none holds is met an interval
// after they were last read: they were read once a process, so the zone was
// refused until a restart. Within the interval no name, however many, reads
// them again, so names a text gives walk the zone directories at most once an
// interval. The process run has $ZONEINFO from its start, as time.LoadLocation
// reads it once, at its first call.
func TestSourcesAreReadAgainAfterAnInterval(t *testing.T) {
	directory := os.Getenv("MOCHI_ZONE_ADDED")
	if directory == "" {
		directory = t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestSourcesAreReadAgainAfterAnInterval$", "-test.count=1", "-test.timeout=50s")
		command.Env = append(os.Environ(), "MOCHI_ZONE_ADDED="+directory, "ZONEINFO="+directory)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, output)
		}
		return
	}
	const name = "Mochi/Added"
	if _, err := loadLocation(name); err == nil {
		t.Fatalf("%s loaded before it was written", name)
	}
	_, reads := Lookups()
	archive, err := zip.OpenReader(filepath.Join(runtime.GOROOT(), "lib", "time", "zoneinfo.zip"))
	if err != nil {
		t.Fatal(err)
	}
	defer archive.Close()
	var data []byte
	for _, file := range archive.File {
		if file.Name == "Europe/Berlin" {
			reader, err := file.Open()
			if err != nil {
				t.Fatal(err)
			}
			data, err = io.ReadAll(reader)
			reader.Close()
			if err != nil {
				t.Fatal(err)
			}
		}
	}
	if len(data) == 0 {
		t.Fatal("no Europe/Berlin in the Go release's zones")
	}
	if err := os.MkdirAll(filepath.Join(directory, "Mochi"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "Mochi", "Added"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		loadLocation("Nowhere/Junk" + strconv.Itoa(i))
	}
	if _, err := loadLocation(name); err == nil {
		t.Errorf("%s loaded within the interval", name)
	}
	if _, got := Lookups(); got != reads {
		t.Errorf("THE POINT: 1,001 names none holds read the sources %d times within the interval", got-reads)
	}
	sources.Lock()
	sources.read = sources.read.Add(-sourcesInterval)
	sources.Unlock()
	if location, err := loadLocation("mochi/added"); err != nil || location.String() != name {
		t.Errorf("THE POINT: loadLocation(mochi/added) = %v, %v an interval on", location, err)
	}
	if _, got := Lookups(); got != reads+1 {
		t.Errorf("THE POINT: the sources were read %d times an interval on, want once", got-reads)
	}
}

// Changed for Mochi: a zone whose rules the sources change while the process
// runs, as a tzdata upgrade changes a country's, is read again once it has
// been kept an interval: a zone once loaded was kept for the life of the
// process, so its events kept the old offsets until a restart while the
// user's own clock, read by time.LoadLocation, moved. Within the interval it
// is not read again. The process run has $ZONEINFO from its start.
func TestZoneRulesAreReadAgainAfterAnInterval(t *testing.T) {
	directory := os.Getenv("MOCHI_ZONE_CHANGED")
	if directory == "" {
		directory = t.TempDir()
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestZoneRulesAreReadAgainAfterAnInterval$", "-test.count=1", "-test.timeout=50s")
		command.Env = append(os.Environ(), "MOCHI_ZONE_CHANGED="+directory, "ZONEINFO="+directory)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, output)
		}
		return
	}
	release := func(name string) []byte {
		archive, err := zip.OpenReader(filepath.Join(runtime.GOROOT(), "lib", "time", "zoneinfo.zip"))
		if err != nil {
			t.Fatal(err)
		}
		defer archive.Close()
		for _, file := range archive.File {
			if file.Name == name {
				reader, err := file.Open()
				if err != nil {
					t.Fatal(err)
				}
				defer reader.Close()
				data, err := io.ReadAll(reader)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
		}
		t.Fatalf("no %s in the Go release's zones", name)
		return nil
	}
	const name = "Mochi/Changed"
	path := filepath.Join(directory, "Mochi", "Changed")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, release("Europe/Berlin"), 0o644); err != nil {
		t.Fatal(err)
	}
	summer := time.Date(2026, 7, 1, 12, 0, 0, 0, time.UTC)
	offset := func() int {
		location, err := loadLocation(name)
		if err != nil {
			t.Fatalf("loadLocation(%s): %v", name, err)
		}
		_, seconds := summer.In(location).Zone()
		return seconds
	}
	if got := offset(); got != 2*3600 {
		t.Fatalf("%s in summer is %d seconds from UTC, want Berlin's 7200", name, got)
	}
	if err := os.WriteFile(path, release("Asia/Tokyo"), 0o644); err != nil {
		t.Fatal(err)
	}
	loads, _ := Lookups()
	if got := offset(); got != 2*3600 {
		t.Errorf("%s within the interval is %d seconds from UTC, want the rules it loaded with", name, got)
	}
	if got, _ := Lookups(); got != loads {
		t.Errorf("%s was loaded again %d times within the interval", name, got-loads)
	}
	zones.Lock()
	for spelt, z := range zones.loaded {
		z.at = z.at.Add(-sourcesInterval)
		zones.loaded[spelt] = z
	}
	zones.Unlock()
	if got := offset(); got != 9*3600 {
		t.Errorf("THE POINT: %s an interval on is %d seconds from UTC, want the changed rules' 32400", name, got)
	}
	if got, _ := Lookups(); got != loads+1 {
		t.Errorf("%s was loaded %d times an interval on, want once", name, got-loads)
	}
}

// Changed for Mochi: callers meeting names none holds at once, an interval
// after the sources were read, read them once between them: the rest wait for
// that read and answer from it.
func TestSourcesAreReadOnceAtATime(t *testing.T) {
	held("Europe/Berlin")
	sources.Lock()
	sources.read = sources.read.Add(-sourcesInterval)
	sources.Unlock()
	_, reads := Lookups()
	start := make(chan struct{})
	var wait sync.WaitGroup
	for i := 0; i < 64; i++ {
		wait.Add(1)
		go func(i int) {
			defer wait.Done()
			<-start
			if _, ok := held("Nowhere/Junk" + strconv.Itoa(i)); ok {
				t.Errorf("Nowhere/Junk%d is held", i)
			}
		}(i)
	}
	close(start)
	wait.Wait()
	if _, got := Lookups(); got != reads+1 {
		t.Errorf("THE POINT: 64 callers at once read the sources %d times, want once", got-reads)
	}
	if spelt, ok := held("europe/berlin"); !ok || spelt != "Europe/Berlin" {
		t.Errorf("europe/berlin is held as %q, %v after the sources were read again", spelt, ok)
	}
}

// Changed for Mochi: builtNames lists the names in the Go release's zone
// file, the zones time/tzdata builds in. MOCHI_ZONE_NAMES=write writes the
// list again from it, after a Go release that changes the zones.
func TestBuiltNamesAreTheReleases(t *testing.T) {
	path := filepath.Join(runtime.GOROOT(), "lib", "time", "zoneinfo.zip")
	release := map[string]bool{}
	readArchive(path, release)
	if len(release) == 0 {
		t.Fatalf("no zones read from %s", path)
	}
	var names []string
	for name := range release {
		names = append(names, name)
	}
	sort.Strings(names)
	if os.Getenv("MOCHI_ZONE_NAMES") == "write" {
		text := "// Code generated by TestBuiltNamesAreTheReleases with MOCHI_ZONE_NAMES=write; DO NOT EDIT.\n\n" +
			"package ical\n\n" +
			"// Changed for Mochi: builtNames lists the zones in the Go release's\n" +
			"// lib/time/zoneinfo.zip, the zone database package time/tzdata builds into a\n" +
			"// binary.\n" +
			"const builtNames = `\n" + strings.Join(names, "\n") + "\n`\n"
		if err := os.WriteFile("zones.go", []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	built := strings.Fields(builtNames)
	sort.Strings(built)
	if !reflect.DeepEqual(built, names) {
		t.Errorf("THE POINT: builtNames holds %d names and %s %d; write it again with MOCHI_ZONE_NAMES=write", len(built), path, len(names))
	}
	// A server runs with no GOROOT to read: the names built in are held all
	// the same, whichever the platform's directories hold.
	t.Setenv("GOROOT", "")
	found := readSources()
	for _, name := range names {
		if _, ok := found[name]; !ok {
			t.Errorf("THE POINT: %s, built in, is not held without GOROOT", name)
		}
	}
}

// Changed for Mochi: a zone directory's links are followed, into a directory
// already on the path once, so a link back to the root names each zone once
// over and a link loop ends.
func TestReadDirectoryFollowsLinksOnce(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "Europe"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "Europe", "Berlin"), []byte("TZif"), 0o644); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"Link": "Europe", "posix": ".", "broken": "Nowhere"} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Fatal(err)
		}
	}
	names := map[string]bool{}
	readDirectory(root+"/", "", map[string]int{}, false, names)
	want := map[string]bool{"Europe/Berlin": true, "Link/Berlin": true, "posix/Europe/Berlin": true, "posix/Link/Berlin": true}
	if !reflect.DeepEqual(names, want) {
		t.Errorf("THE POINT: read %v, want %v", names, want)
	}
}

// Changed for Mochi: a local date-time is placed as RFC 5545 3.3.5 says: a
// reading its zone skips after the gap, and one it repeats at its first
// occurrence, however long the change that repeats it.
func TestDateTimeIsPlacedAsRFC5545Says(t *testing.T) {
	for _, c := range []struct {
		zone, value string
		want        time.Time
	}{
		{"America/New_York", "20240310T023000", time.Date(2024, 3, 10, 7, 30, 0, 0, time.UTC)},
		{"Europe/London", "20241027T013000", time.Date(2024, 10, 27, 0, 30, 0, 0, time.UTC)},
		{"Pacific/Kwajalein", "19690930T130000", time.Date(1969, 9, 30, 2, 0, 0, 0, time.UTC)},
		{"Europe/London", "20241027T010000", time.Date(2024, 10, 27, 0, 0, 0, 0, time.UTC)},
		{"Europe/London", "20241027T023000", time.Date(2024, 10, 27, 2, 30, 0, 0, time.UTC)},
	} {
		prop := NewProp(PropDateTimeStart)
		prop.Params.Set(ParamTimezoneID, c.zone)
		prop.Value = c.value
		got, err := prop.DateTime(nil)
		if err != nil {
			t.Fatal(err)
		}
		if !got.Equal(c.want) {
			t.Errorf("THE POINT: %s %s at %s, want %s", c.zone, c.value, got.UTC().Format(time.RFC3339), c.want.Format(time.RFC3339))
		}
	}
}
