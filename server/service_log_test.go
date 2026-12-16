// Mochi server: Windows service log tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// The service file only compiles on Windows, so its log redirect is pinned by
// reading the source.

package main

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"unicode/utf16"
	"unicode/utf8"
)

// TestWindowsServiceLogKeepsTheTimestampWriter. A log.SetOutput(f) in the
// redirect replaced log_writer, whose Write stamps each line with the time, so
// every line of the service log was undated. Assigning os.Stdout is the whole
// redirect: log_writer writes through fmt.Print, which reads it at call time.
func TestWindowsServiceLogKeepsTheTimestampWriter(t *testing.T) {
	data, err := os.ReadFile("service_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	var code []string
	for _, line := range strings.Split(string(data), "\n") {
		if !strings.HasPrefix(strings.TrimSpace(line), "//") {
			code = append(code, line)
		}
	}
	source := strings.Join(code, "\n")
	if strings.Contains(source, "log.SetOutput(") {
		t.Errorf("the service redirect replaces the timestamping log writer")
	}
	if !strings.Contains(source, "os.Stdout = f") {
		t.Errorf("the service redirect no longer reassigns os.Stdout")
	}
}

// TestWindowsServiceEventReachesTheEventLog. Before the redirect a service's
// log goes nowhere, so a failure that stops it there is written to the
// Application event log under the service's name, and only by the service.
func TestWindowsServiceEventReachesTheEventLog(t *testing.T) {
	data, err := os.ReadFile("service_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(data), "func windows_service_event(")
	service := strings.Index(body, "svc.IsWindowsService()")
	open := strings.Index(body, "eventlog.Open(windows_service_name)")
	split := strings.Index(body, "parts := main_event_parts(message, main_event_limit)")
	write := strings.Index(body, "if err := events.Error(1, part); err != nil {\n\t\t\tevents.Error(2, ")
	if service < 0 || open < service || split < open || write < split || strings.Contains(body, "events.Error(1, message)") {
		t.Errorf("THE POINT: windows_service_event does not write the service's failure to the event log in parts it carries, saying when one could not be written: service@%d open@%d split@%d write@%d", service, open, split, write)
	}
}

// ReportEvent refuses a string past 31,839 characters, and a refusal naming
// every entry moved out of a directory can run past that: the event is
// written as numbered parts, each within the limit in UTF-16 units, broken
// after a "; " where one falls late enough, together the whole message.
func TestWindowsServiceEventSplitsALongFailure(t *testing.T) {
	if got := main_event_parts("short", main_event_limit); len(got) != 1 || got[0] != "short" {
		t.Errorf("a short failure is written as %q", got)
	}
	if main_event_limit >= 31839 {
		t.Errorf("main_event_limit is %d, past what an event carries", main_event_limit)
	}
	entry := `moved C:\ProgramData\Mochi\data\entry into C:\ProgramData\Mochi\data~removed-0123456789abcdef\aaaaaaaaaaaaaaaa, made by HOST\mallory (S-1-5-21-1-2-3-1001); `
	for _, c := range []struct {
		name    string
		message string
		limit   int
	}{
		{"entries", "the server moved out what is not its own: " + strings.Repeat(entry, 1000), main_event_limit},
		{"no separator", strings.Repeat("x", 100000), main_event_limit},
		{"characters past the basic plane", strings.Repeat("\U0001F600", 40000), main_event_limit},
		{"a small limit", strings.Repeat(entry, 3), 100},
	} {
		parts := main_event_parts(c.message, c.limit)
		if len(parts) < 2 {
			t.Errorf("%s: written as %d part", c.name, len(parts))
			continue
		}
		whole := ""
		for i, part := range parts {
			if units := len(utf16.Encode([]rune(part))); units > c.limit {
				t.Errorf("THE POINT: %s: part %d is %d UTF-16 units, past %d", c.name, i+1, units, c.limit)
			}
			prefix := fmt.Sprintf("(part %d of %d) ", i+1, len(parts))
			if !strings.HasPrefix(part, prefix) {
				t.Errorf("%s: part %d is not numbered: %.40q", c.name, i+1, part)
			}
			if !utf8.ValidString(part) {
				t.Errorf("%s: part %d splits a character", c.name, i+1)
			}
			whole += strings.TrimPrefix(part, prefix)
		}
		if whole != c.message {
			t.Errorf("%s: the parts together are not the failure", c.name)
		}
		if c.name == "entries" {
			for i, part := range parts[:len(parts)-1] {
				if !strings.HasSuffix(part, "; ") {
					t.Errorf("entries: part %d does not end after a \"; \": %q", i+1, part[max(0, len(part)-40):])
				}
			}
		}
	}
}

// A refusal naming what the server moved out is written whole to a file
// beside what was moved, and once the event would be long, the event names
// that file in its place; a short one, or one with no such file, is kept.
func TestWindowsServiceEventNamesTheReportFile(t *testing.T) {
	text := "the server moved out what is not its own: " + strings.Repeat("moved C:\\x into C:\\y; ", 2000) + "then start Mochi"
	file := `C:\ProgramData\Mochi\data~removed-0123456789abcdef\report-0123456789abcdef.txt`
	report := &directories_report{text: text, file: file, count: 2000}
	message := fmt.Sprintf("Unable to secure the data directory: %v", directories_denial(report, report))
	got := main_event(message, []any{directories_denial(report, report)})
	if strings.Contains(got, "moved C:\\x") || !strings.Contains(got, "the server moved out 2000 entries that are not its own, and wrote what it moved, where, and what to do with each to "+file+"; read it from an elevated command prompt, then start Mochi") || !strings.HasPrefix(got, "Unable to secure the data directory: ") {
		t.Errorf("THE POINT: a long report is not named by its file in the event: %.300q", got)
	}
	unwritten := &directories_report{text: text, count: 2000}
	if got := main_event(text, []any{unwritten}); got != text {
		t.Errorf("a report with no file lost its text")
	}
	short := &directories_report{text: "the server moved out what is not its own: moved C:\\x into C:\\y; then start Mochi", file: file, count: 1}
	if got := main_event(short.text, []any{short}); got != short.text {
		t.Errorf("a short report was replaced: %q", got)
	}

	// The report is written in the directory what was moved went into,
	// under a name of its own, created, never opened over what is there.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	announced := static_function_source(t, string(source), "func directories_announced(")
	if !strings.Contains(announced, "report.file = directories_account(trust.haven, trust.refuge, reported.Error())\n\t\treport.count = len(trust.moved)") {
		t.Errorf("THE POINT: directories_announced does not write the report beside what was moved:\n%s", announced)
	}
	account := static_function_source(t, string(source), "func directories_account(")
	if !strings.Contains(account, "directories_relative(haven, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)") || !strings.Contains(account, "windows.FlushFileBuffers(file)") {
		t.Errorf("directories_account does not create the report in the directory it was given:\n%s", account)
	}
	failure := static_function_source(t, string(main_source(t)), "func main_failure(")
	if !strings.Contains(failure, "windows_service_event(main_event(fmt.Sprintf(format, values...), values))") {
		t.Errorf("main_failure does not shorten a long report for the event log:\n%s", failure)
	}
}

func main_source(t *testing.T) []byte {
	t.Helper()
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	return source
}
