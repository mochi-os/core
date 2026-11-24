// Mochi server: mochi.app.asset.contains searches a packaged, sorted line file
// in place.
//
// Copyright © 2026 Mochisoft OU
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// asset_contains_call runs mochi.app.asset.contains for an app whose
// directory is base.
func asset_contains_call(t *testing.T, base, path, line string) (sl.Value, error) {
	t.Helper()
	app := &App{id: "test", internal: &AppVersion{Version: "1.0", base: base}}
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("app", app)
	thread.SetLocal("user", (*User)(nil))
	builtin := sl.NewBuiltin("mochi.app.asset.contains", api_app_asset_contains)
	return api_app_asset_contains(thread, builtin, sl.Tuple{sl.String(path), sl.String(line)}, nil)
}

func TestAssetContainsFindsWholeLines(t *testing.T) {
	plain := map[string]bool{
		"apple":         true,  // first
		"banana":        true,  // middle
		"cherry":        true,  // last
		"aaa":           false, // before the first
		"zebra":         false, // after the last
		"blue":          false, // between two
		"app":           false, // a prefix of a line
		"apples":        false, // a line is a prefix of it
		"cherr":         false,
		"":              false,
		"Apple":         false, // bytewise, so case counts
		"apple\nbanana": false,
		"apple\r":       false,
	}
	// A "\r" is part of its line, so a file with "\r\n" endings holds the
	// lines with their "\r", as it is sorted.
	crlf := map[string]bool{
		"apple\r":  true,
		"banana\r": true,
		"cherry\r": true,
		"apple":    false,
		"banana":   false,
		"cherry":   false,
	}
	// The order LC_ALL=C sort gives a "\r\n" file: "a\tb\r" before "a\r",
	// since a tab sorts below a carriage return. Trimming the "\r" before
	// comparing went the wrong way here and missed "a\tb\r".
	sorted := map[string]bool{
		"a\tb\r": true,
		"a\r":    true,
		"b\r":    true,
		"a\tb":   false,
		"a":      false,
	}
	files := map[string]struct {
		content string
		cases   map[string]bool
	}{
		"trailing.txt": {"apple\nbanana\ncherry\n", plain},
		"bare.txt":     {"apple\nbanana\ncherry", plain},
		"crlf.txt":     {"apple\r\nbanana\r\ncherry\r\n", crlf},
		"sorted.txt":   {"a\tb\r\na\r\nb\r\n", sorted},
	}
	base := t.TempDir()
	for name, file := range files {
		if err := os.WriteFile(filepath.Join(base, name), []byte(file.content), 0o644); err != nil {
			t.Fatalf("writing %s: %v", name, err)
		}
	}

	for name, file := range files {
		for line, want := range file.cases {
			value, err := asset_contains_call(t, base, name, line)
			if err != nil {
				t.Fatalf("contains(%q, %q): %v", name, line, err)
			}
			if value != sl.Bool(want) {
				t.Errorf("contains(%q, %q) = %v, want %v", name, line, value, want)
			}
		}
	}
}

func TestAssetContainsEmptyFile(t *testing.T) {
	base := t.TempDir()
	if err := os.WriteFile(filepath.Join(base, "empty.txt"), nil, 0o644); err != nil {
		t.Fatalf("writing the empty file: %v", err)
	}
	for _, line := range []string{"", "a"} {
		value, err := asset_contains_call(t, base, "empty.txt", line)
		if err != nil {
			t.Fatalf("contains(empty.txt, %q): %v", line, err)
		}
		if value != sl.False {
			t.Errorf("contains(empty.txt, %q) = %v, want False", line, value)
		}
	}
}

// An empty line is a line, and sorts first.
func TestAssetContainsEmptyLine(t *testing.T) {
	base := t.TempDir()
	if err := os.WriteFile(filepath.Join(base, "list.txt"), []byte("\na\nb\n"), 0o644); err != nil {
		t.Fatalf("writing the file: %v", err)
	}
	for line, want := range map[string]bool{"": true, "a": true, "b": true, "c": false} {
		value, err := asset_contains_call(t, base, "list.txt", line)
		if err != nil {
			t.Fatalf("contains(list.txt, %q): %v", line, err)
		}
		if value != sl.Bool(want) {
			t.Errorf("contains(list.txt, %q) = %v, want %v", line, value, want)
		}
	}
}

// Every line of a larger list is found and every near miss is not, with lines
// long enough to span several reads.
func TestAssetContainsEveryLineOfALargerList(t *testing.T) {
	lines := []string{}
	for i := 0; i < 3000; i++ {
		word := fmt.Sprintf("w%05d", i*7)
		if i%97 == 0 {
			word += strings.Repeat("x", 300+i%400)
		}
		lines = append(lines, word)
	}
	sort.Strings(lines)
	content := []byte(strings.Join(lines, "\n"))
	present := map[string]bool{}
	for _, line := range lines {
		present[line] = true
	}

	for _, ending := range []string{"", "\n"} {
		data := append(append([]byte{}, content...), ending...)
		reader := bytes.NewReader(data)
		for _, line := range lines {
			found, err := asset_sorted_contains(reader, int64(len(data)), line)
			if err != nil || !found {
				t.Fatalf("ending %q: %q not found (%v)", ending, line, err)
			}
			for _, miss := range []string{line + "a", line[:len(line)-1], line + "\x00"} {
				if present[miss] {
					continue
				}
				found, err := asset_sorted_contains(reader, int64(len(data)), miss)
				if err != nil || found {
					t.Fatalf("ending %q: %q found (%v), and it is not a line", ending, miss, err)
				}
			}
		}
	}
}

// tally counts the bytes read through it.
type tally struct {
	reader *bytes.Reader
	read   int
}

func (c *tally) ReadAt(buffer []byte, offset int64) (int, error) {
	n, err := c.reader.ReadAt(buffer, offset)
	c.read += n
	return n, err
}

// A lookup reads a few lines' worth of a large list, not the list.
func TestAssetContainsReadsLittleOfTheFile(t *testing.T) {
	lines := []string{}
	for i := 0; i < 200000; i++ {
		lines = append(lines, fmt.Sprintf("word%07d", i))
	}
	data := []byte(strings.Join(lines, "\n"))
	for _, line := range []string{"word0000000", "word0123456", "word0199999", "word9999999", "absent"} {
		counter := &tally{reader: bytes.NewReader(data)}
		if _, err := asset_sorted_contains(counter, int64(len(data)), line); err != nil {
			t.Fatalf("%q: %v", line, err)
		}
		if counter.read > 32*1024 {
			t.Errorf("looking up %q read %d of the file's %d bytes", line, counter.read, len(data))
		}
	}
}

// A very long line costs about one pass over it, not one per probe: each
// probe scans for a line start only inside the range still in play, and reads
// no more of a candidate line than the target needs.
func TestAssetContainsReadsALongLineOnce(t *testing.T) {
	long := strings.Repeat("x", 1<<20)
	for name, data := range map[string][]byte{
		"one line":      []byte(long),
		"between short": []byte("a\nb\n" + long + "\ny\nz\n"),
	} {
		for _, line := range []string{"y", "a", "z", "w", long} {
			counter := &tally{reader: bytes.NewReader(data)}
			found, err := asset_sorted_contains(counter, int64(len(data)), line)
			if err != nil {
				t.Fatalf("%s, %.8q: %v", name, line, err)
			}
			want := bytes.Contains(append(append([]byte("\n"), data...), '\n'), []byte("\n"+line+"\n"))
			if found != want {
				t.Errorf("%s: contains(%.8q) = %v, want %v", name, line, found, want)
			}
			if counter.read > 3*len(data) {
				t.Errorf("%s: looking up %.8q read %d bytes of a %d-byte file", name, line, counter.read, len(data))
			}
		}
	}
}

// The path is checked as mochi.app.asset.read checks it: nothing outside the
// app's directory, whether named or reached through a link.
func TestAssetContainsRefusesPathsOutsideTheApp(t *testing.T) {
	base, outside := asset_symlink_fixture(t)
	if err := os.WriteFile(filepath.Join(outside, "list.txt"), []byte("private\n"), 0o644); err != nil {
		t.Fatalf("writing the outside list: %v", err)
	}

	// The genuine file first, so a blanket refusal cannot pass this test.
	if value, err := asset_contains_call(t, base, "real.txt", "mine"); err != nil || value != sl.True {
		t.Fatalf("contains(real.txt, mine) = %v, %v; want True", value, err)
	}

	relative, err := filepath.Rel(base, filepath.Join(outside, "list.txt"))
	if err != nil {
		t.Fatalf("relative path to the outside list: %v", err)
	}
	for _, escape := range []string{
		relative,
		"../list.txt",
		filepath.Join(outside, "list.txt"),
		"parent/list.txt",
		"parent/secret",
		"leaf",
		"sub",
		"absent.txt",
	} {
		if value, err := asset_contains_call(t, base, escape, "private"); err == nil {
			t.Errorf("contains(%q) = %v; want an error, the file is not one of the app's", escape, value)
		}
	}
}
