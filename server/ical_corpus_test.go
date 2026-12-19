// Mochi server: the calendar editor's iCalendar work replayed against the web client's
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/zip"
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"
)

// testdata/ical holds every call the web client's whole test suite, and
// 2,000 seeded scenarios, made to lib/ical.ts, every drag its move hook
// wrote and every save its editor made, recorded from that reference. Each
// replays here through the port and must answer as the reference did, the
// order of properties and components included. {"$undefined": true} marks
// a value given as undefined.

// ical_corpus_absent marks a value recorded as undefined.
type ical_corpus_absent struct{}

// ical_corpus_clean is a recorded value with its markers read: an undefined
// field is left out of its object, and an undefined item is nil.
func ical_corpus_clean(value any) any {
	switch v := value.(type) {
	case map[string]any:
		if len(v) == 1 && v["$undefined"] == true {
			return ical_corpus_absent{}
		}
		out := map[string]any{}
		for key, item := range v {
			cleaned := ical_corpus_clean(item)
			if _, absent := cleaned.(ical_corpus_absent); !absent {
				out[key] = cleaned
			}
		}
		return out
	case []any:
		out := make([]any, len(v))
		for i, item := range v {
			cleaned := ical_corpus_clean(item)
			if _, absent := cleaned.(ical_corpus_absent); absent {
				cleaned = nil
			}
			out[i] = cleaned
		}
		return out
	}
	return value
}

// ical_corpus_value is a value cleaned at the top too.
func ical_corpus_value(value any) any {
	cleaned := ical_corpus_clean(value)
	if _, absent := cleaned.(ical_corpus_absent); absent {
		return nil
	}
	return cleaned
}

// ical_corpus_records reads a corpus file.
func ical_corpus_records(t *testing.T, name string) []map[string]any {
	file, err := os.Open("testdata/ical/" + name)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	reader, err := gzip.NewReader(file)
	if err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64<<20), 64<<20)
	var out []map[string]any
	for scanner.Scan() {
		var record map[string]any
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		out = append(out, record)
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// ical_corpus_normal is a value as JSON carries it, so a Go answer compares
// with a recorded one.
func ical_corpus_normal(value any) any {
	text, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	var out any
	if err := json.Unmarshal(text, &out); err != nil {
		panic(err)
	}
	return out
}

// ical_corpus_zone reads zones as the corpus was recorded: from the Go
// release's zone database, of 2025, as near as there is to the 2025 one the
// recording's browser read, where the machine's may since have moved a
// zone's clocks (the 2026 database keeps Havana on summer time through the
// winter of 2026); and an empty or unknown zone name in the browser's own
// zone.
func ical_corpus_zone(t *testing.T) {
	previous, loader := ical_fallback, ical_loader
	t.Cleanup(func() {
		ical_fallback, ical_loader = previous, loader
		ical_forget()
	})
	archive, err := zip.OpenReader(filepath.Join(runtime.GOROOT(), "lib", "time", "zoneinfo.zip"))
	if err != nil {
		t.Logf("zones read from the machine's database: %v", err)
	} else {
		t.Cleanup(func() { archive.Close() })
		files := map[string]*zip.File{}
		for _, file := range archive.File {
			files[file.Name] = file
		}
		ical_loader = func(name string) (*time.Location, error) {
			file, ok := files[name]
			if !ok {
				return nil, fmt.Errorf("no zone %q", name)
			}
			reader, err := file.Open()
			if err != nil {
				return nil, err
			}
			defer reader.Close()
			data, err := io.ReadAll(reader)
			if err != nil {
				return nil, err
			}
			return time.LoadLocationFromTZData(name, data)
		}
		ical_forget()
	}
	recorded, err := ical_loader("America/Mexico_City")
	if err != nil {
		t.Fatal(err)
	}
	ical_fallback = recorded
}

// The arguments a call was recorded with.
type ical_corpus_arguments []any

func (a ical_corpus_arguments) at(index int) any {
	if index < len(a) {
		return a[index]
	}
	return nil
}

func (a ical_corpus_arguments) blocks(index int) []*ical_block {
	blocks, ok := ical_blocks_read(a.at(index))
	if !ok {
		panic(fmt.Sprintf("argument %d is not components", index))
	}
	return blocks
}

func (a ical_corpus_arguments) block(index int) *ical_block {
	if a.at(index) == nil {
		return nil
	}
	block, ok := ical_block_read(a.at(index))
	if !ok {
		panic(fmt.Sprintf("argument %d is not a component", index))
	}
	return block
}

func (a ical_corpus_arguments) line(index int) *ical_line {
	if a.at(index) == nil {
		return nil
	}
	block, ok := ical_block_read(map[string]any{"name": "X", "properties": []any{a.at(index)}})
	if !ok {
		panic(fmt.Sprintf("argument %d is not a property", index))
	}
	return block.properties[0]
}

func (a ical_corpus_arguments) form(index int) *ical_form {
	form, ok := ical_form_read(a.at(index))
	if !ok {
		panic(fmt.Sprintf("argument %d is not a draft", index))
	}
	return form
}

func (a ical_corpus_arguments) text(index int) string {
	text, _ := a.at(index).(string)
	return text
}

func (a ical_corpus_arguments) optional(index int) *string {
	if text, ok := a.at(index).(string); ok {
		return &text
	}
	return nil
}

func (a ical_corpus_arguments) integer(index int) int64 {
	number, ok := ical_integer_of(a.at(index))
	if !ok {
		panic(fmt.Sprintf("argument %d is not a whole number", index))
	}
	return number
}

func (a ical_corpus_arguments) boolean(index int) bool {
	value, _ := a.at(index).(bool)
	return value
}

func (a ical_corpus_arguments) governing(index int) *ical_ruler {
	governing, ok := ical_ruler_read(a.at(index))
	if !ok {
		panic(fmt.Sprintf("argument %d is not a governing override", index))
	}
	return governing
}

// ical_corpus_line_tree is a property as the dict the web holds.
func ical_corpus_line_tree(line *ical_line) any {
	if line == nil {
		return nil
	}
	return (&ical_block{properties: []*ical_line{line}}).tree()["properties"].([]any)[0]
}

func ical_corpus_trees(blocks []*ical_block) any {
	if blocks == nil {
		return nil
	}
	return ical_trees(blocks)
}

func ical_corpus_tree(block *ical_block) any {
	if block == nil {
		return nil
	}
	return block.tree()
}

func ical_corpus_form(form *ical_form) any {
	if form == nil {
		return nil
	}
	tree, ok := form.tree()
	if !ok {
		panic("a draft that cannot be written")
	}
	return tree
}

// ical_corpus_budget is the budget of one recorded call, as a builtin's.
func ical_corpus_budget() *ical_budget {
	return ical_budget_of(context.Background())
}

func ical_corpus_halves(halves *ical_halves) any {
	if halves == nil {
		return nil
	}
	return map[string]any{"before": ical_trees(halves.before), "after": ical_trees(halves.after)}
}

// ical_corpus_calls is each lib/ical.ts export the corpus replays, by name.
var ical_corpus_calls = map[string]func(a ical_corpus_arguments) any{
	"following": func(a ical_corpus_arguments) any {
		return ical_following(ical_corpus_budget(), a.block(0), a.integer(1), a.text(2), a.text(3))
	},
	"openedDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_opened(a.blocks(0), a.integer(1), a.text(2), a.text(3), a.boolean(4), a.optional(5), a.governing(6)))
	},
	"editedComponents": func(a ical_corpus_arguments) any {
		return ical_corpus_trees(ical_edited(ical_corpus_budget(), a.blocks(0), a.form(1), a.text(2), a.integer(3), a.text(4), a.optional(5), a.governing(6)))
	},
	"masterComponent": func(a ical_corpus_arguments) any {
		return ical_corpus_tree(ical_master(a.blocks(0)))
	},
	"savedComponents": func(a ical_corpus_arguments) any {
		return ical_corpus_trees(ical_saved(ical_corpus_budget(), a.blocks(0), a.form(1), a.text(2), a.integer(3), a.text(4), a.optional(5), a.governing(6)))
	},
	"savedSplit": func(a ical_corpus_arguments) any {
		return ical_corpus_halves(ical_halved(ical_corpus_budget(), a.blocks(0), a.form(1), a.integer(2), a.text(3), a.optional(4), a.governing(5)))
	},
	"savedDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_continued(ical_corpus_budget(), a.blocks(0), a.form(1), a.integer(2), a.text(3), a.optional(4), a.governing(5)))
	},
	"deletedOccurrence": func(a ical_corpus_arguments) any {
		return ical_corpus_trees(ical_deleted(ical_corpus_budget(), a.blocks(0), a.integer(1), a.text(2), a.optional(3)))
	},
	"splitSeries": func(a ical_corpus_arguments) any {
		return ical_corpus_halves(ical_split(ical_corpus_budget(), a.blocks(0), a.form(1), a.integer(2), a.text(3), a.optional(4), a.governing(5)))
	},
	"formCopy": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_duplicate(ical_corpus_budget(), a.form(0), a.blocks(1), a.integer(2), a.text(3), a.text(4), a.boolean(5), a.optional(6)))
	},
	"truncatedSeries": func(a ical_corpus_arguments) any {
		return ical_corpus_trees(ical_truncated(a.blocks(0), a.integer(1), a.text(2), a.optional(3)))
	},
	"copyDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_copied(a.blocks(0), a.integer(1), a.text(2), a.text(3), a.text(4), a.optional(5), nil))
	},
	"savedGovernor": func(a ical_corpus_arguments) any {
		occurrence, override, ok := ical_successor(a.blocks(0), a.blocks(1), a.form(2), a.integer(3), a.integer(4), a.text(5), a.optional(6), a.governing(7))
		if !ok {
			return nil
		}
		return map[string]any{"occurrence": occurrence, "override": override}
	},
	"propertyValue": func(a ical_corpus_arguments) any {
		return ical_value(a.block(0), a.text(1))
	},
	"propertyInstant": func(a ical_corpus_arguments) any {
		instant := ical_instant(a.line(0), a.text(1))
		if instant == nil {
			return nil
		}
		return map[string]any{"seconds": instant.seconds, "allday": instant.allday, "zone": instant.zone}
	},
	"draftInstants": func(a ical_corpus_arguments) any {
		start, finish := ical_instants(a.form(0))
		return map[string]any{"start": start, "finish": finish}
	},
	"componentDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_draft(a.block(0), a.text(1), a.text(2)))
	},
	"shiftedStart": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_restarted(a.form(0), a.text(1), a.integer(2)))
	},
	"property": func(a ical_corpus_arguments) any {
		return ical_corpus_line_tree(ical_property(a.block(0), a.text(1)))
	},
	"draftComponent": func(a ical_corpus_arguments) any {
		return ical_corpus_tree(ical_compose(a.form(0), a.block(1)))
	},
	"overrideComponent": func(a ical_corpus_arguments) any {
		return ical_corpus_tree(ical_override(a.blocks(0), a.integer(1), a.text(2)))
	},
	"situated": func(a ical_corpus_arguments) any {
		slot := ical_situated(a.blocks(0), a.integer(1), a.text(2), a.optional(3))
		if slot == nil {
			return nil
		}
		return slot
	},
	"governedDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_governed(a.blocks(0), a.integer(1), a.text(2), a.text(3), a.governing(4)))
	},
	"savedStart": func(a ical_corpus_arguments) any {
		return ical_landed(a.form(0), a.text(1))
	},
	"carriedDraft": func(a ical_corpus_arguments) any {
		var minutes *int64
		if a.at(3) != nil {
			minutes = ical_number_of(a.integer(3))
		}
		return ical_corpus_form(ical_carry(ical_corpus_budget(), a.form(0), a.text(1), a.text(2), minutes))
	},
	"repeatRule": func(a ical_corpus_arguments) any {
		var repeat ical_repeat
		text, _ := json.Marshal(a.at(0))
		if err := json.Unmarshal(text, &repeat); err != nil {
			panic(err)
		}
		return ical_rrule(repeat, a.text(1), a.boolean(2), a.boolean(3))
	},
	"droppedDraft": func(a ical_corpus_arguments) any {
		row, ok := ical_row_read(a.at(4))
		if !ok {
			panic("argument 4 is not a reading")
		}
		var slot *ical_slot
		if m, ok := a.at(5).(map[string]any); ok {
			minutes, _ := ical_integer_of(m["minutes"])
			slot = &ical_slot{Day: m["day"].(string), Minutes: minutes}
		}
		return ical_corpus_form(ical_dropped(ical_corpus_budget(), a.form(0), a.form(1), a.integer(2), a.integer(3), row, slot))
	},
	"ruleRepeat": func(a ical_corpus_arguments) any {
		var start *int64
		if a.at(2) != nil {
			start = ical_number_of(a.integer(2))
		}
		return ical_repetition(a.text(0), a.text(1), start)
	},
	"spannedDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_spanned(a.form(0), a.integer(1), a.integer(2)))
	},
	"occurrenceDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_occurrence(a.block(0), a.integer(1), a.text(2), a.text(3), a.optional(4)))
	},
	"lone": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_lone(a.form(0)))
	},
	"clockedDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_advanced(a.form(0), a.integer(1), a.text(2)))
	},
	"regional": func(a ical_corpus_arguments) any {
		if zone := ical_regional(a.text(0)); zone != "" {
			return zone
		}
		return nil
	},
	"drawnDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_drawn(a.block(0), a.integer(1), a.text(2), a.text(3), a.optional(4)))
	},
	"movedDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_moved(a.form(0), a.integer(1)))
	},
	"triggerMinutes": func(a ical_corpus_arguments) any {
		if minutes, ok := ical_minutes(a.text(0)); ok {
			return minutes
		}
		return nil
	},
	"resizedDraft": func(a ical_corpus_arguments) any {
		return ical_corpus_form(ical_resized(a.form(0), a.integer(1)))
	},
	"alarmMinutes": func(a ical_corpus_arguments) any {
		if minutes, ok := ical_lead(a.block(0)); ok {
			return minutes
		}
		return nil
	},
	"reminderTrigger": func(a ical_corpus_arguments) any {
		minutes, _ := a.at(0).(float64)
		return ical_reminder(minutes)
	},
	"readingOf": func(a ical_corpus_arguments) any {
		if at := ical_parse_reading(a.optional(0)); at != nil {
			return at
		}
		return nil
	},
	"utcValue": func(a ical_corpus_arguments) any {
		return ical_utc(a.integer(0))
	},
	"emptyRepeat": func(a ical_corpus_arguments) any {
		return ical_unrepeated()
	},
	"readingValue": func(a ical_corpus_arguments) any {
		m := a.at(0).(map[string]any)
		minutes, _ := ical_integer_of(m["minutes"])
		seconds, _ := ical_integer_of(m["seconds"])
		return ical_format_reading(&ical_dial{Day: m["day"].(string), Minutes: minutes, Seconds: seconds})
	},
}

// ical_corpus_unported is each export the corpus holds that the port leaves
// out: the client's form helpers and display helpers nothing on the server
// uses.
var ical_corpus_unported = map[string]bool{
	"alldayDraft": true, "beneath": true, "creationDay": true, "defaultCalendar": true, "defaultStart": true,
	"endAfterStart": true, "expressible": true, "instanceDraft": true, "newDraft": true, "nextReminder": true,
	"remembered": true, "shownZone": true, "startZone": true, "underneath": true, "zonedDraft": true,
}

// ical_corpus_call replays one recorded call, answering its result or that
// it was refused.
func ical_corpus_call(replay func(ical_corpus_arguments) any, args ical_corpus_arguments) (result any, refused bool, failure error) {
	defer func() {
		if caught := recover(); caught != nil {
			failure = fmt.Errorf("panic: %v", caught)
		}
	}()
	answer, err := ical_guard(func() any { return replay(args) })
	if errors.Is(err, ical_unmovable) {
		return nil, true, nil
	}
	return answer, false, nil
}

// ical_corpus_difference describes where two values part, for a failure's
// message.
func ical_corpus_difference(want, got any) string {
	wanted, _ := json.Marshal(want)
	gotten, _ := json.Marshal(got)
	a, b := string(wanted), string(gotten)
	at := 0
	for at < len(a) && at < len(b) && a[at] == b[at] {
		at++
	}
	from := max(0, at-160)
	return fmt.Sprintf("\n  want …%s\n  got  …%s", ical_corpus_clip(a[from:], 400), ical_corpus_clip(b[from:], 400))
}

func ical_corpus_clip(text string, size int) string {
	if len(text) > size {
		return text[:size] + "…"
	}
	return text
}

func TestIcalCorpusCalls(t *testing.T) {
	ical_corpus_zone(t)
	passed, failed := 0, 0
	skipped := map[string]int{}
	failures := map[string]int{}
	for _, record := range ical_corpus_records(t, "calls.jsonl.gz") {
		fn, _ := record["fn"].(string)
		test, _ := record["test"].(string)
		replay, ok := ical_corpus_calls[fn]
		if !ok {
			if !ical_corpus_unported[fn] {
				t.Errorf("%s (%s): no replay for this export", fn, test)
			}
			skipped[fn]++
			continue
		}
		args, _ := ical_corpus_value(record["args"]).([]any)
		got, refused, err := ical_corpus_call(replay, args)
		var problem string
		switch {
		case err != nil:
			problem = err.Error()
		case record["throws"] != nil:
			if !refused {
				problem = fmt.Sprintf("want refused (%v), got %s", record["throws"], ical_corpus_clip(fmt.Sprint(ical_corpus_normal(got)), 400))
			}
		case refused:
			problem = "refused as unmovable"
		default:
			want := ical_corpus_normal(ical_corpus_value(record["result"]))
			if have := ical_corpus_normal(got); !reflect.DeepEqual(want, have) {
				problem = ical_corpus_difference(want, have)
			}
		}
		if problem == "" {
			passed++
			continue
		}
		failed++
		failures[fn]++
		if failures[fn] <= 3 {
			t.Errorf("%s (%s): %s", fn, test, problem)
		}
	}
	names := make([]string, 0, len(failures))
	for fn := range failures {
		names = append(names, fn)
	}
	sort.Strings(names)
	var summary []string
	for _, fn := range names {
		summary = append(summary, fmt.Sprintf("%s %d", fn, failures[fn]))
	}
	t.Logf("calls: %d passed, %d failed (%s), skipped %v", passed, failed, strings.Join(summary, ", "), skipped)
}

// ical_corpus_event is the stored event a move or a save was recorded on.
type ical_corpus_event struct {
	id, etag, calendar string
	recurring          bool
	components         []*ical_block
}

func ical_corpus_event_read(value any) (*ical_corpus_event, bool) {
	m, ok := value.(map[string]any)
	if !ok {
		return nil, false
	}
	components, ok := ical_blocks_read(m["components"])
	if !ok {
		return nil, false
	}
	event := &ical_corpus_event{components: components}
	event.id, _ = m["id"].(string)
	event.etag, _ = m["etag"].(string)
	event.calendar, _ = m["calendar"].(string)
	event.recurring, _ = m["recurring"].(bool)
	return event, true
}

// ical_corpus_writes is the writes the web client sends for a write, as the
// corpus records them: {op, payload}.
func ical_corpus_writes(event *ical_corpus_event, write *ical_write, copy any) []any {
	switch write.kind {
	case "update":
		return []any{map[string]any{"op": "update", "payload": map[string]any{"event": event.id, "etag": event.etag, "calendar": write.calendar, "components": ical_trees(write.components)}}}
	case "split":
		payload := map[string]any{"event": event.id, "etag": event.etag, "start": write.start, "components": ical_trees(write.before), "following": ical_trees(write.after), "calendar": write.calendar}
		if copy != nil {
			payload["copy"] = copy
		}
		return []any{map[string]any{"op": "split", "payload": payload}}
	case "create":
		return []any{map[string]any{"op": "create", "payload": map[string]any{"calendar": write.calendar, "components": ical_trees(write.components)}}}
	case "occurrence":
		return []any{
			map[string]any{"op": "create", "payload": map[string]any{"calendar": write.calendar, "components": []any{write.single.tree()}}},
			map[string]any{"op": "update", "payload": map[string]any{"event": event.id, "etag": event.etag, "components": ical_trees(write.components)}},
		}
	}
	return nil
}

// ical_corpus_compare_writes compares the writes recorded with those built,
// up to and including a write that failed; a write after the failure, the
// web taking back what it wrote, is not the port's.
func ical_corpus_compare_writes(recorded []any, built []any, failed bool) string {
	if !failed && len(recorded) != len(built) {
		return fmt.Sprintf("want %d writes, got %d", len(recorded), len(built))
	}
	for i, item := range recorded {
		want := item.(map[string]any)
		if i >= len(built) {
			if failed && want["op"] == "delete" {
				continue
			}
			return fmt.Sprintf("write %d: want %v, got none", i, want["op"])
		}
		have := built[i].(map[string]any)
		if want["op"] != have["op"] {
			return fmt.Sprintf("write %d: want %v, got %v", i, want["op"], have["op"])
		}
		if a, b := ical_corpus_normal(want["payload"]), ical_corpus_normal(have["payload"]); !reflect.DeepEqual(a, b) {
			return fmt.Sprintf("write %d (%v): %s", i, want["op"], ical_corpus_difference(a, b))
		}
	}
	return ""
}

func TestIcalCorpusMoves(t *testing.T) {
	ical_corpus_zone(t)
	passed, failed, skipped := 0, 0, 0
	for _, raw := range ical_corpus_records(t, "moves.jsonl.gz") {
		record := ical_corpus_value(raw).(map[string]any)
		test, _ := record["test"].(string)
		kind, _ := record["drop"].(map[string]any)["kind"].(string)
		name := "move " + kind
		event, ok := ical_corpus_event_read(record["event"])
		if !ok {
			// The read of the stored event failed before any write.
			t.Logf("%s (%s): skipped, no event read (%v)", name, test, record["error"])
			skipped++
			continue
		}
		args := record["drop"].(map[string]any)["args"].([]any)
		instance, ok := ical_listed_read(args[0])
		if !ok {
			t.Fatalf("%s (%s): unreadable instance", name, test)
		}
		instance.calendar = event.calendar
		drop := &ical_drop{kind: kind}
		switch kind {
		case "time":
			drop.start, _ = ical_integer_of(args[1])
			drop.finish, _ = ical_integer_of(args[2])
			if len(args) > 4 {
				drop.reading, _ = ical_row_read(args[4])
			}
		case "day", "allday":
			drop.day = args[1].(string)
		}
		options, _ := record["options"].(map[string]any)
		calendar, _ := options["calendar"].(string)
		copy, _ := options["copy"].(bool)
		scope, _ := record["scope"].(string)
		timezone, _ := record["timezone"].(string)
		zones, _ := record["zones"].(bool)
		recorded, _ := record["writes"].([]any)
		failure, _ := record["error"].(string)
		write, err := ical_move(ical_corpus_budget(), event.components, event.recurring, drop, instance, scope, calendar, copy, zones, timezone)
		var problem string
		switch {
		case failure == "Unmovable":
			if !errors.Is(err, ical_unmovable) {
				problem = "want refused as unmovable"
			}
		case err != nil:
			problem = err.Error()
		case write == nil:
			problem = "nothing written"
		default:
			problem = ical_corpus_compare_writes(recorded, ical_corpus_writes(event, write, options["copy"]), failure != "")
		}
		if problem == "" {
			passed++
			continue
		}
		failed++
		t.Errorf("%s (%s): %s", name, test, problem)
	}
	t.Logf("moves: %d passed, %d failed, %d skipped", passed, failed, skipped)
}

func TestIcalCorpusEditor(t *testing.T) {
	ical_corpus_zone(t)
	passed, failed := 0, 0
	for _, raw := range ical_corpus_records(t, "editor.jsonl.gz") {
		record := ical_corpus_value(raw).(map[string]any)
		test, _ := record["test"].(string)
		scope, _ := record["scope"].(string)
		name := "save " + scope
		event, ok := ical_corpus_event_read(record["event"])
		if !ok {
			t.Fatalf("%s (%s): unreadable event", name, test)
		}
		draft, ok := ical_form_read(record["draft"])
		if !ok {
			t.Fatalf("%s (%s): unreadable draft", name, test)
		}
		occurrence, _ := ical_integer_of(record["occurrence"])
		var given *string
		if text, ok := record["given"].(string); ok {
			given = &text
		}
		governing, ok := ical_ruler_read(record["governing"])
		if !ok {
			t.Fatalf("%s (%s): unreadable governing", name, test)
		}
		timezone, _ := record["timezone"].(string)
		editing, _ := record["editing"].(map[string]any)
		placed, _ := ical_integer_of(editing["start"])
		recorded, _ := record["writes"].([]any)
		saving, err := ical_save(ical_corpus_budget(), event.components, event.recurring, event.calendar, draft, scope, occurrence, given, governing, timezone)
		var problem string
		switch {
		case record["outcome"] == "refused":
			if !errors.Is(err, ical_unmovable) {
				problem = "want refused as unmovable"
			}
		case err != nil:
			problem = err.Error()
		case saving == nil:
			problem = "nothing written"
		default:
			failed := record["outcome"] != true
			problem = ical_corpus_compare_writes(recorded, ical_corpus_writes(event, saving.write, nil), failed)
			if problem == "" && !failed {
				problem = ical_corpus_follows(record, event, saving, placed, recorded)
			}
			if want, ok := record["next"]; problem == "" && ok {
				if a, b := ical_corpus_normal(want), ical_corpus_normal(ical_corpus_form(saving.next)); !reflect.DeepEqual(a, b) {
					problem = "next:" + ical_corpus_difference(a, b)
				}
			}
		}
		if problem == "" {
			passed++
			continue
		}
		failed++
		t.Errorf("%s (%s): %s", name, test, problem)
	}
	t.Logf("editor: %d passed, %d failed", passed, failed)
}

// ical_corpus_follows compares where the editor went on after a save with
// where the save says it goes on: a new event at the occurrence's new start,
// or the same one where the occurrence moved.
func ical_corpus_follows(record map[string]any, event *ical_corpus_event, saving *ical_saving, placed int64, recorded []any) string {
	built := []any{}
	follow := func(id string, opened int64, override *int64) {
		entry := map[string]any{"id": id, "start": saving.start, "opened": opened}
		if override != nil {
			entry["override"] = *override
		}
		built = append(built, entry)
	}
	switch saving.write.kind {
	case "split":
		answer, _ := recorded[0].(map[string]any)["answer"].(map[string]any)
		following, _ := answer["following"].(map[string]any)
		id, _ := following["id"].(string)
		follow(id, saving.opened, nil)
	case "occurrence":
		follow("", saving.opened, nil)
	default:
		if saving.start != placed {
			follow(event.id, saving.opened, saving.override)
		}
	}
	want, _ := record["follows"].([]any)
	if a, b := ical_corpus_normal(want), ical_corpus_normal(built); !reflect.DeepEqual(a, b) {
		return "follows:" + ical_corpus_difference(a, b)
	}
	return ""
}
