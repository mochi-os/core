// Package ical implements the iCalendar file format.
//
// iCalendar is defined in RFC 5545.
package ical

import (
	"archive/zip"
	"encoding/base64"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/teambition/rrule-go"
)

// MIME type and file extension for iCal, defined in RFC 5545 section 8.1.
const (
	MIMEType  = "text/calendar"
	Extension = "ics"
)

const (
	dateFormat        = "20060102"
	datetimeFormat    = "20060102T150405"
	datetimeUTCFormat = "20060102T150405Z"
)

// Params is a set of property parameters.
type Params map[string][]string

func (params Params) Values(name string) []string {
	return params[strings.ToUpper(name)]
}

func (params Params) Get(name string) string {
	if values := params[strings.ToUpper(name)]; len(values) > 0 {
		return values[0]
	}
	return ""
}

func (params Params) Set(name, value string) {
	params[strings.ToUpper(name)] = []string{value}
}

func (params Params) Add(name, value string) {
	name = strings.ToUpper(name)
	params[name] = append(params[name], value)
}

func (params Params) Del(name string) {
	delete(params, strings.ToUpper(name))
}

// Prop is a component property.
type Prop struct {
	Name   string
	Params Params
	Value  string
}

// NewProp creates a new property with the specified name.
func NewProp(name string) *Prop {
	return &Prop{
		Name:   strings.ToUpper(name),
		Params: make(Params),
	}
}

func (prop *Prop) ValueType() ValueType {
	t := ValueType(prop.Params.Get(ParamValue))
	if t == ValueDefault {
		t = defaultValueTypes[prop.Name]
	}
	return t
}

func (prop *Prop) SetValueType(t ValueType) {
	dt, ok := defaultValueTypes[prop.Name]
	if t == ValueDefault || (ok && t == dt) {
		prop.Params.Del(ParamValue)
	} else {
		prop.Params.Set(ParamValue, string(t))
	}
}

func (prop *Prop) expectValueType(want ValueType) error {
	t := prop.ValueType()
	if t != ValueDefault && t != want {
		return fmt.Errorf("ical: property %q: expected type %q, got %q", prop.Name, want, t)
	}
	return nil
}

func (prop *Prop) Binary() ([]byte, error) {
	if err := prop.expectValueType(ValueBinary); err != nil {
		return nil, err
	}
	return base64.StdEncoding.DecodeString(prop.Value)
}

func (prop *Prop) SetBinary(b []byte) {
	prop.SetValueType(ValueBinary)
	prop.Params.Set("ENCODING", "BASE64")
	prop.Value = base64.StdEncoding.EncodeToString(b)
}

func (prop *Prop) Bool() (bool, error) {
	if err := prop.expectValueType(ValueBool); err != nil {
		return false, err
	}
	switch strings.ToUpper(prop.Value) {
	case "TRUE":
		return true, nil
	case "FALSE":
		return false, nil
	default:
		return false, fmt.Errorf("ical: invalid boolean: %q", prop.Value)
	}
}

// DateTime parses the property value as a date-time or a date.
func (prop *Prop) DateTime(loc *time.Location) (time.Time, error) {
	// Default to UTC, if there is no given location.
	if loc == nil {
		loc = time.UTC
	}

	valueType := prop.ValueType()
	valueLength := len(prop.Value)
	if valueType == ValueDefault {
		switch valueLength {
		case len(dateFormat):
			valueType = ValueDate
		case len(datetimeFormat), len(datetimeUTCFormat):
			valueType = ValueDateTime
		}
	}

	switch valueType {
	case ValueDate:
		// Changed for Mochi: a local date or date-time is a reading on the
		// zone's clock, placed after a gap the zone skips it in; see wall.
		return wall(dateFormat, prop.Value, loc)
	case ValueDateTime:
		if valueLength == len(datetimeUTCFormat) {
			return time.ParseInLocation(datetimeUTCFormat, prop.Value, time.UTC)
		}
		// Use the TZID location, if available.
		if tzid := prop.Params.Get(PropTimezoneID); tzid != "" {
			// Changed for Mochi: loaded once a name; see loadLocation.
			tzLoc, err := loadLocation(tzid)
			if err != nil {
				return time.Time{}, err
			}
			loc = tzLoc
		}
		return wall(datetimeFormat, prop.Value, loc)
	}

	return time.Time{}, fmt.Errorf("ical: cannot process: (%q) %s", valueType, prop.Value)
}

// Changed for Mochi: wall parses value, a date or date-time in layout, as a
// reading on loc's clock, as time.ParseInLocation does except where loc skips
// the reading: there it is read with the offset in force before the gap, as
// RFC 5545 3.3.5 says, so New York's 02:30 on 10 March 2024 is 07:30Z (03:30
// EDT), where other calendars place it. time.ParseInLocation reads it with the
// offset after the gap, an hour early. A reading the clocks repeat is the
// first of the two, also as RFC 5545 says, which time.ParseInLocation gives
// only west of UTC. rrule-go places the readings it builds the same way.
func wall(layout, value string, loc *time.Location) (time.Time, error) {
	reading, err := time.ParseInLocation(layout, value, time.UTC)
	if err != nil {
		return reading, err
	}
	year, month, day := reading.Date()
	hour, minute, second := reading.Clock()
	t := time.Date(year, month, day, hour, minute, second, reading.Nanosecond(), loc)
	reads := func(t time.Time) bool {
		y, m, d := t.Date()
		h, mi, s := t.Clock()
		return time.Date(y, m, d, h, mi, s, t.Nanosecond(), time.UTC).Equal(reading)
	}
	if reads(t) {
		// Repeated, perhaps: the reading at the offset in force before the
		// change that began t's offset, when that is earlier and reads as it
		// too. Kwajalein went back 23 hours in 1969.
		start, _ := t.ZoneBounds()
		if start.IsZero() {
			return t, nil
		}
		_, before := start.Add(-time.Second).Zone()
		if earlier := reading.Add(-time.Duration(before) * time.Second).In(loc); earlier.Before(t) && reads(earlier) {
			return earlier, nil
		}
		return t, nil
	}
	// Skipped: of the reading at t's own offset and at the one
	// time.ParseInLocation read it at, the later is the one at the offset
	// before the gap.
	_, offset := t.Zone()
	if other := reading.Add(-time.Duration(offset) * time.Second).In(loc); other.After(t) {
		return other, nil
	}
	return t, nil
}

// Changed for Mochi: zones holds what loading each zone a date-time names
// gave, a location or an error, under the name a zone source spells it with.
// time.LoadLocation reads and parses the zone's file at every call, tens of
// microseconds, and a calendar names the same few zones in every value it
// holds. Only a name a zone source holds is loaded, and a name in another
// case is kept as the source spells it, so the cache holds no more names than
// the sources do however a text spells them; at most zonesMaximum are kept all
// the same, and once it is full a name loaded takes the place of one kept. A
// zone is loaded again once it has been kept sourcesInterval, so the rules a
// tzdata upgrade changes are read within the hour without a restart, as the
// zones it adds are (see sources), and as time.LoadLocation, which reads the
// file at every call, reads them for the user's own clock.
var zones = struct {
	sync.RWMutex
	loaded map[string]zone
}{loaded: map[string]zone{}}

const zonesMaximum = 4096

type zone struct {
	location *time.Location
	err      error
	// at is when the zone was loaded.
	at time.Time
}

// Changed for Mochi: sources holds the name of every zone a zone source
// holds: the sources time.LoadLocation reads, $ZONEINFO, the platform's zone
// directories, the zone database built into the binary and GOROOT's copy of
// it. A name none holds is refused without looking for it, as
// time.LoadLocation would refuse it after looking: each look went to the zone
// files, tens of microseconds, so text naming thousands of zones that do not
// exist cost seconds a read. The sources are read when a name is first met,
// and again when a name none holds is met at least sourcesInterval after they
// were last read, so a zone a tzdata upgrade adds is held within the hour
// without a restart, while names a text gives, which anyone can write, walk
// the zone directories at most once an interval.
var sources struct {
	sync.RWMutex
	// names maps each name a source holds to itself, and the name with
	// its capitals in lower case to it.
	names map[string]string
	// read is when the sources were last read, the zero time before.
	read time.Time
	// reading is held while the sources are read, so they are read by one
	// caller at a time.
	reading sync.Mutex
}

const sourcesInterval = time.Hour

// Changed for Mochi: lookups counts the zones loaded from the zone database
// and the reads of the zone sources, for Lookups.
var lookups struct {
	loads, reads atomic.Int64
}

// Changed for Mochi: Lookups reports how many times since the process started
// the package has loaded a zone from the zone database, each a read of the
// zone's file, and read the zone sources, each a walk of the platform's zone
// directories, for a caller checking that what it reads costs no lookup.
func Lookups() (loads, reads int64) {
	return lookups.loads.Load(), lookups.reads.Load()
}

// Changed for Mochi: BuiltZones lists the zones held whatever the platform's
// zone directories hold, those of the Go release's zone database package
// time/tzdata builds into a binary, for a caller checking the list against the
// release it is built with.
func BuiltZones() []string {
	return strings.Fields(builtNames)
}

// Changed for Mochi: the zone directories time.LoadLocation reads on Unix,
// and the zone file it reads under js; on other systems they are absent.
var platformSources = []string{
	"/usr/share/zoneinfo/",
	"/usr/share/lib/zoneinfo/",
	"/usr/lib/locale/TZ/",
	"/etc/zoneinfo",
	"/zoneinfo.zip",
}

// Changed for Mochi: held reports the name a zone source holds a name as, or
// the name itself where time.LoadLocation answers it without one: the empty
// name, UTC and Local. A name is held as a source spells it or with its ASCII
// letters in another case, as a case-insensitive file system (macOS, Windows
// with $ZONEINFO) finds it, so every platform reads europe/berlin as
// Europe/Berlin; Europe/./Berlin and Europe//Berlin, which the file system
// would find, are not held.
func held(name string) (string, bool) {
	switch name {
	case "", "UTC", "Local":
		return name, true
	}
	if spelt, ok, current := lookSources(name); ok || current {
		return spelt, ok
	}
	// A name no source held when they were last read, over an interval ago
	// or never: one caller reads them again, and any other waits for it and
	// answers from what it read.
	sources.reading.Lock()
	defer sources.reading.Unlock()
	if spelt, ok, current := lookSources(name); ok || current {
		return spelt, ok
	}
	names := readSources()
	sources.Lock()
	sources.names, sources.read = names, time.Now()
	sources.Unlock()
	return spelling(names, name)
}

// Changed for Mochi: lookSources looks a name up in the sources as last read,
// reporting too whether they were read within the interval.
func lookSources(name string) (spelt string, ok, current bool) {
	sources.RLock()
	defer sources.RUnlock()
	spelt, ok = spelling(sources.names, name)
	current = !sources.read.IsZero() && time.Since(sources.read) < sourcesInterval
	return spelt, ok, current
}

// Changed for Mochi: spelling is the name a source spells a name with, as
// given or with its capitals in lower case.
func spelling(names map[string]string, name string) (string, bool) {
	if spelt, ok := names[name]; ok {
		return spelt, true
	}
	spelt, ok := names[fold(name)]
	return spelt, ok
}

// Changed for Mochi: fold is a name with its ASCII capitals in lower case,
// each other byte as it is.
func fold(name string) string {
	folded := []byte(name)
	for i, c := range folded {
		if 'A' <= c && c <= 'Z' {
			folded[i] = c + 'a' - 'A'
		}
	}
	return string(folded)
}

// Changed for Mochi: readSources reads the names each zone source holds, each
// mapped to itself and its folded form to it: where two names fold alike and
// neither is the folded form, to the first in byte order. The built-in names
// are those of the Go release's zone file, which package time/tzdata builds
// into the binary and GOROOT holds; a binary without that package holds none
// of them, and a name then held by no other source loads to an error, as
// before.
func readSources() map[string]string {
	lookups.reads.Add(1)
	found := map[string]bool{}
	for _, name := range strings.Fields(builtNames) {
		found[name] = true
	}
	read := func(source string) {
		if strings.HasSuffix(source, ".zip") {
			readArchive(source, found)
		} else if source != "" {
			readDirectory(source, "", map[string]int{}, false, found)
		}
	}
	read(os.Getenv("ZONEINFO"))
	for _, source := range platformSources {
		read(source)
	}
	if root := os.Getenv("GOROOT"); root != "" {
		read(root + "/lib/time/zoneinfo.zip")
	}
	names := make(map[string]string, 2*len(found))
	for name := range found {
		names[name] = name
	}
	for name := range found {
		folded := fold(name)
		if spelt, ok := names[folded]; !ok || (spelt != folded && name < spelt) {
			names[folded] = name
		}
	}
	return names
}

// Changed for Mochi: readArchive adds the names of the files in a zone
// archive.
func readArchive(path string, names map[string]bool) {
	archive, err := zip.OpenReader(path)
	if err != nil {
		return
	}
	defer archive.Close()
	for _, file := range archive.File {
		if !strings.HasSuffix(file.Name, "/") {
			names[file.Name] = true
		}
	}
}

// Changed for Mochi: readDirectory adds the files under a zone directory,
// named by their paths below it. A link is followed as the file system follows
// it, but into a directory already on the path only once, so a link back to
// the root (posix -> .) adds its names once over rather than without end.
func readDirectory(directory, prefix string, path map[string]int, repeated bool, names map[string]bool) {
	resolved, err := filepath.EvalSymlinks(directory)
	if err != nil {
		return
	}
	if path[resolved] > 0 {
		if repeated {
			return
		}
		repeated = true
	}
	entries, err := os.ReadDir(directory)
	if err != nil {
		return
	}
	path[resolved]++
	defer func() {
		path[resolved]--
	}()
	for _, entry := range entries {
		full := filepath.Join(directory, entry.Name())
		folder := entry.IsDir()
		if entry.Type()&os.ModeSymlink != 0 {
			info, err := os.Stat(full)
			if err != nil {
				continue
			}
			folder = info.IsDir()
		}
		if folder {
			readDirectory(full, prefix+entry.Name()+"/", path, repeated, names)
		} else {
			names[prefix+entry.Name()] = true
		}
	}
}

// Changed for Mochi: loadLocation is time.LoadLocation, answered from zones
// for a name loaded before, refusing a name no zone source holds without
// looking for it, and loading a name in another case as the source spells it,
// which the location then gives as its name.
func loadLocation(name string) (*time.Location, error) {
	spelt, ok := held(name)
	if !ok {
		return nil, errors.New("unknown time zone " + name)
	}
	zones.RLock()
	z, ok := zones.loaded[spelt]
	zones.RUnlock()
	if ok && time.Since(z.at) < sourcesInterval {
		return z.location, z.err
	}
	lookups.loads.Add(1)
	location, err := time.LoadLocation(spelt)
	zones.Lock()
	if _, ok := zones.loaded[spelt]; !ok && len(zones.loaded) >= zonesMaximum {
		// One kept name goes: the first a map's range meets, which Go
		// chooses at random.
		for kept := range zones.loaded {
			delete(zones.loaded, kept)
			break
		}
	}
	zones.loaded[spelt] = zone{location: location, err: err, at: time.Now()}
	zones.Unlock()
	return location, err
}

// Changed for Mochi: LoadLocation is time.LoadLocation answered from the zones
// the date-times read have loaded, for a caller reading zone names itself. A
// name in another case loads as a zone source spells it, on every platform.
func LoadLocation(name string) (*time.Location, error) {
	return loadLocation(name)
}

func (prop *Prop) SetDate(t time.Time) {
	prop.SetValueType(ValueDate)
	prop.Value = t.Format(dateFormat)
}

func (prop *Prop) SetDateTime(t time.Time) {
	prop.SetValueType(ValueDateTime)
	switch t.Location() {
	case nil, time.UTC:
		prop.Value = t.Format(datetimeUTCFormat)
	default:
		prop.Params.Set(PropTimezoneID, t.Location().String())
		prop.Value = t.Format(datetimeFormat)
	}
}

type durationParser struct {
	s string
}

func (p *durationParser) consume(c byte) bool {
	if len(p.s) == 0 || p.s[0] != c {
		return false
	}
	p.s = p.s[1:]
	return true
}

func (p *durationParser) parseCount() (time.Duration, error) {
	// Find the first non-digit
	i := strings.IndexFunc(p.s, func(r rune) bool {
		return r < '0' || r > '9'
	})
	if i == 0 {
		return 0, fmt.Errorf("ical: invalid duration: expected a digit")
	}
	if i < 0 {
		i = len(p.s)
	}

	n, err := strconv.ParseUint(p.s[:i], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("ical: invalid duration: %v", err)
	}
	p.s = p.s[i:]
	return time.Duration(n), nil
}

func (p *durationParser) parseDuration() (time.Duration, error) {
	neg := p.consume('-')
	if !neg {
		_ = p.consume('+')
	}

	if !p.consume('P') {
		return 0, fmt.Errorf("ical: invalid duration: expected 'P'")
	}

	var dur time.Duration
	isTime := false
	for len(p.s) > 0 {
		if p.consume('T') {
			isTime = true
		}

		n, err := p.parseCount()
		if err != nil {
			return 0, err
		}

		if !isTime {
			if p.consume('D') {
				dur += n * 24 * time.Hour
			} else if p.consume('W') {
				dur += n * 7 * 24 * time.Hour
			} else {
				return 0, fmt.Errorf("ical: invalid duration: expected 'D' or 'W'")
			}
		} else {
			if p.consume('H') {
				dur += n * time.Hour
			} else if p.consume('M') {
				dur += n * time.Minute
			} else if p.consume('S') {
				dur += n * time.Second
			} else {
				return 0, fmt.Errorf("ical: invalid duration: expected 'H', 'M' or 'S'")
			}
		}
	}

	if neg {
		dur = -dur
	}
	return dur, nil
}

func (prop *Prop) Duration() (time.Duration, error) {
	if err := prop.expectValueType(ValueDuration); err != nil {
		return 0, err
	}
	p := durationParser{strings.ToUpper(prop.Value)}
	return p.parseDuration()
}

func (prop *Prop) SetDuration(dur time.Duration) {
	prop.SetValueType(ValueDuration)

	sec := dur.Milliseconds() / 1000
	neg := sec < 0
	if sec < 0 {
		sec = -sec
	}

	var s string
	if neg {
		s += "-"
	}
	s += "PT"
	s += strconv.FormatInt(sec, 10)
	s += "S"

	prop.Value = s
}

func (prop *Prop) Float() (float64, error) {
	if err := prop.expectValueType(ValueFloat); err != nil {
		return 0, err
	}
	return strconv.ParseFloat(prop.Value, 64)
}

func (prop *Prop) Int() (int, error) {
	if err := prop.expectValueType(ValueInt); err != nil {
		return 0, err
	}
	return strconv.Atoi(prop.Value)
}

func (prop *Prop) TextList() ([]string, error) {
	if err := prop.expectValueType(ValueText); err != nil {
		return nil, err
	}

	var l []string
	var sb strings.Builder
	for i := 0; i < len(prop.Value); i++ {
		switch c := prop.Value[i]; c {
		case '\\':
			i++
			if i >= len(prop.Value) {
				return nil, fmt.Errorf("ical: malformed text: antislash at end of text")
			}
			switch c := prop.Value[i]; c {
			case '\\', ';', ',':
				sb.WriteByte(c)
			case 'n', 'N':
				sb.WriteByte('\n')
			default:
				return nil, fmt.Errorf("ical: malformed text: invalid escape sequence '\\%v'", c)
			}
		case ',':
			l = append(l, sb.String())
			sb.Reset()
		default:
			sb.WriteByte(c)
		}
	}
	l = append(l, sb.String())

	return l, nil
}

func (prop *Prop) SetTextList(l []string) {
	prop.SetValueType(ValueText)

	var sb strings.Builder
	for i, text := range l {
		if i > 0 {
			sb.WriteByte(',')
		}

		sb.Grow(len(text))
		for _, r := range text {
			switch r {
			case '\\', ';', ',':
				sb.WriteByte('\\')
				sb.WriteRune(r)
			case '\n':
				sb.WriteString("\\n")
			default:
				sb.WriteRune(r)
			}
		}
	}
	prop.Value = sb.String()
}

func (prop *Prop) Text() (string, error) {
	l, err := prop.TextList()
	if err != nil {
		return "", err
	}
	if len(l) == 0 {
		return "", nil
	}
	return l[0], nil
}

func (prop *Prop) SetText(text string) {
	prop.SetTextList([]string{text})
}

// URI parses the property value as a URI or binary. If the value is binary, a
// data URI is returned.
func (prop *Prop) URI() (*url.URL, error) {
	switch t := prop.ValueType(); t {
	case ValueDefault, ValueURI:
		return url.Parse(prop.Value)
	case ValueBinary:
		mediaType := prop.Params.Get(ParamFormatType)
		return &url.URL{
			Scheme: "data",
			Opaque: mediaType + ";base64," + prop.Value,
		}, nil
	default:
		return nil, fmt.Errorf("ical: expected URI or BINARY, got %q", t)
	}
}

func (prop *Prop) SetURI(u *url.URL) {
	prop.SetValueType(ValueURI)
	prop.Value = u.String()
}

// TODO: Period, Time, UTCOffset

// Props is a set of component properties.
type Props map[string][]Prop

func (props Props) Values(name string) []Prop {
	return props[strings.ToUpper(name)]
}

func (props Props) Get(name string) *Prop {
	if l := props[strings.ToUpper(name)]; len(l) > 0 {
		return &l[0]
	}
	return nil
}

func (props Props) Set(prop *Prop) {
	props[prop.Name] = []Prop{*prop}
}

func (props Props) Add(prop *Prop) {
	props[prop.Name] = append(props[prop.Name], *prop)
}

func (props Props) Del(name string) {
	delete(props, name)
}

func (props Props) Text(name string) (string, error) {
	if prop := props.Get(name); prop != nil {
		return prop.Text()
	}
	return "", nil
}

func (props Props) SetText(name, text string) {
	prop := NewProp(name)
	prop.SetText(text)
	props.Set(prop)
}

func (props Props) DateTime(name string, loc *time.Location) (time.Time, error) {
	if prop := props.Get(name); prop != nil {
		return prop.DateTime(loc)
	}
	return time.Time{}, nil
}

func (props Props) SetDate(name string, t time.Time) {
	prop := NewProp(name)
	prop.SetDate(t)
	props.Set(prop)
}

func (props Props) SetDateTime(name string, t time.Time) {
	prop := NewProp(name)
	prop.SetDateTime(t)
	props.Set(prop)
}

func (props Props) SetURI(name string, u *url.URL) {
	prop := NewProp(name)
	prop.SetURI(u)
	props.Set(prop)
}

func (props Props) URI(name string) (*url.URL, error) {
	if prop := props.Get(name); prop != nil {
		return prop.URI()
	}
	return nil, nil
}

// Returns an ROption based on the events RRULE.
//
// This object can then be used to construct `RRule` instances for different
// fields, for example, an rrule based on `DTSTART`:
//
//	roption, err := props.RecurrenceRule()
//	if err != nil {
//		log.Fatalf("error parsing rrule:", err)
//	}
//	if roption == nil {
//		log.Fatalf("props have no RRULE")
//	}
//
//	dtstart, err := props.DateTime("DTSTART", nil)
//	if err != nil {
//		log.Fatalf("error parsing dtstart:", err)
//	}
//	roption.Dtstart = dtstart
//
//	return rrule.NewRRule(*roption)
//
// This object can then be used to calculate the `DTSTART` of all recurrances.
func (props Props) RecurrenceRule() (*rrule.ROption, error) {
	prop := props.Get(PropRecurrenceRule)
	if prop == nil {
		return nil, nil
	}
	if err := prop.expectValueType(ValueRecurrence); err != nil {
		return nil, err
	}

	roption, err := rrule.StrToROption(prop.Value)
	if err != nil {
		return nil, fmt.Errorf("ical: error parsing rrule: %v", err)
	}

	return roption, nil
}

func (props Props) SetRecurrenceRule(rule *rrule.ROption) {
	if rule != nil {
		prop := NewProp(PropRecurrenceRule)
		prop.SetValueType(ValueRecurrence)
		prop.Value = rule.RRuleString()
		props.Set(prop)
	} else {
		props.Del(PropRecurrenceRule)
	}
}

// Component is an iCalendar component: collections of properties that express
// a particular calendar semantic. A components can be an events, a to-do, a
// journal entry, timezone information, free/busy time information, or an
// alarm.
type Component struct {
	Name     string
	Props    Props
	Children []*Component
}

// NewComponent creates a new component with the specified name.
func NewComponent(name string) *Component {
	return &Component{
		Name:  strings.ToUpper(name),
		Props: make(Props),
	}
}
