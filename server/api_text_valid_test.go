// Mochi server: mochi.text.valid's pattern is the app's, not core's.
//
// The raw-regex fallthrough stays - system_settings and four app call sites use
// one - but an app's pattern compiles into the session cache, not the unbounded
// process-global map, and an uncompilable one is an error rather than a panic.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"regexp"
	"strings"
	"testing"
	"unicode/utf8"

	sl "go.starlark.net/starlark"
)

func text_valid_call(t *testing.T, thread *sl.Thread, s, match string) (sl.Value, error) {
	t.Helper()
	fn := sl.NewBuiltin("mochi.text.valid", api_text_valid)
	return api_text_valid(thread, fn, sl.Tuple{sl.String(s), sl.String(match)}, nil)
}

// TestTextValidNeedsBothArguments: one argument passed the length test and
// then indexed args[1], a panic instead of the syntax error.
func TestTextValidNeedsBothArguments(t *testing.T) {
	fn := sl.NewBuiltin("mochi.text.valid", api_text_valid)
	for _, args := range []sl.Tuple{{sl.String("x")}, {sl.None}, {}, {sl.String("x"), sl.String("text"), sl.String("y")}} {
		func() {
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("mochi.text.valid with %d argument(s) panicked: %v", len(args), r)
				}
			}()
			if _, err := api_text_valid(&sl.Thread{}, fn, args, nil); err == nil || !strings.Contains(err.Error(), "syntax") {
				t.Errorf("mochi.text.valid with %d argument(s) answered %v, want the syntax error", len(args), err)
			}
		}()
	}
}

func TestTextValidBadPatternIsAnError(t *testing.T) {
	thread := &sl.Thread{}
	_, err := text_valid_call(t, thread, "x", "(")
	if err == nil {
		t.Fatal("an uncompilable pattern was accepted")
	}
	if !strings.Contains(err.Error(), "invalid match pattern") {
		t.Errorf("error was %q, want one naming the bad pattern", err)
	}
}

// TestTextValidAppPatternsStayOffTheGlobalCache is the finding. An app's
// patterns must not accumulate in the process-global map, which nothing bounds
// and nothing frees.
func TestTextValidAppPatternsStayOffTheGlobalCache(t *testing.T) {
	regex_cache_mu.Lock()
	before := len(regex_cache)
	regex_cache_mu.Unlock()

	thread := &sl.Thread{}
	for i := 0; i < 500; i++ {
		if _, err := text_valid_call(t, thread, "x", fmt.Sprintf("^invented%d$", i)); err != nil {
			t.Fatalf("pattern %d rejected: %v", i, err)
		}
	}

	regex_cache_mu.Lock()
	after := len(regex_cache)
	regex_cache_mu.Unlock()
	if after != before {
		t.Errorf("the global cache grew by %d entries; app patterns must not be retained there", after-before)
	}
}

func TestTextValidSessionCacheIsBounded(t *testing.T) {
	thread := &sl.Thread{}
	for i := 0; i < regex_session_maximum+200; i++ {
		if _, err := text_valid_call(t, thread, "x", fmt.Sprintf("^invented%d$", i)); err != nil {
			t.Fatalf("pattern %d rejected: %v", i, err)
		}
	}
	cache, _ := thread.Local("regexes").(map[string]*regexp.Regexp)
	if cache == nil {
		t.Fatal("no session cache was created")
	}
	if len(cache) > regex_session_maximum {
		t.Errorf("session cache holds %d entries, above the ceiling of %d", len(cache), regex_session_maximum)
	}
}

// TestTextValidPastTheCeilingStillWorks. Refusing to CACHE must not become
// refusing to validate - the ceiling trades heap for CPU, it does not change
// the answer.
func TestTextValidPastTheCeilingStillWorks(t *testing.T) {
	thread := &sl.Thread{}
	for i := 0; i < regex_session_maximum+10; i++ {
		if _, err := text_valid_call(t, thread, "x", fmt.Sprintf("^filler%d$", i)); err != nil {
			t.Fatalf("filler %d rejected: %v", i, err)
		}
	}
	// A fresh pattern with the cache full still has to give the right answer.
	yes, err := text_valid_call(t, thread, "hello", "^hello$")
	if err != nil {
		t.Fatalf("pattern past the ceiling errored: %v", err)
	}
	if yes != sl.True {
		t.Error("a matching pattern past the ceiling returned false")
	}
	no, err := text_valid_call(t, thread, "hello", "^goodbye$")
	if err != nil {
		t.Fatalf("pattern past the ceiling errored: %v", err)
	}
	if no != sl.False {
		t.Error("a non-matching pattern past the ceiling returned true")
	}
}

// TestTextValidSessionCacheIsPerSession. The whole point of hanging it on the
// thread: AppVersion.starlark() builds a fresh one per invocation, so the cache
// dies with the handler rather than outliving it.
func TestTextValidSessionCacheIsPerSession(t *testing.T) {
	first := &sl.Thread{}
	if _, err := text_valid_call(t, first, "x", "^only-in-first$"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	second := &sl.Thread{}
	if _, err := text_valid_call(t, second, "x", "^only-in-second$"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	one, _ := first.Local("regexes").(map[string]*regexp.Regexp)
	two, _ := second.Local("regexes").(map[string]*regexp.Regexp)
	if len(one) != 1 || len(two) != 1 {
		t.Fatalf("caches hold %d and %d entries, want one each", len(one), len(two))
	}
	if _, leaked := two["^only-in-first$"]; leaked {
		t.Error("one session's pattern reached another's cache")
	}
}

// TestTextValidNamedTypesUnchanged. The named vocabulary is what 461 of the
// app tree's calls use; routing app patterns elsewhere must not disturb it.
func TestTextValidNamedTypesUnchanged(t *testing.T) {
	thread := &sl.Thread{}
	for _, c := range []struct {
		value, match string
		want         sl.Value
	}{
		{"abc123", "id", sl.False}, // id is 32 chars
		{strings.Repeat("a", 32), "id", sl.True},
		{"9charsxyz", "fingerprint", sl.True},
		{"toolongforafingerprint", "fingerprint", sl.False},
		{"42", "natural", sl.True},
		{"-1", "natural", sl.False},
		{"public", "privacy", sl.True},
		{"secret", "privacy", sl.False},
	} {
		got, err := text_valid_call(t, thread, c.value, c.match)
		if err != nil {
			t.Errorf("valid(%q, %q) errored: %v", c.value, c.match, err)
			continue
		}
		if got != c.want {
			t.Errorf("valid(%q, %q) = %v, want %v", c.value, c.match, got, c.want)
		}
	}
}

// TestValidTextAdmitsTab. Text holds tabs where it was pasted or imported, and
// a feed's subscribers refused every post holding one; the other control
// characters stay refused, and tab stays refused by every other type.
func TestValidTextAdmitsTab(t *testing.T) {
	for _, c := range []struct {
		value, match string
		want         bool
	}{
		{"one\ttwo", "text", true},
		{"one\r\ntwo\n", "text", true},
		{"plain", "text", true},
		{"", "text", true},
		{"one\x0btwo", "text", false},
		{"one\x00two", "text", false},
		{"one\x1btwo", "text", false},
		{"one\u0085two", "text", false},
		{strings.Repeat("a", 1000000), "text", true},
		{strings.Repeat("a", 1000001), "text", false},
		{"one\ttwo", "name", false},
		{"one\ttwo", "line", false},
		{"one\ttwo", "^.*$", false},
	} {
		if got := valid(c.value, c.match); got != c.want {
			t.Errorf("valid(%.20q, %q) = %v, want %v", c.value, c.match, got, c.want)
		}
	}
}

// TestValidStillUsesTheGlobalCache. Core's own callers pass compile-time
// constants and are called on every request, so they must keep the permanent
// cache - the reason the two paths are separate rather than both bounded.
func TestValidStillUsesTheGlobalCache(t *testing.T) {
	pattern := "^core-constant-probe$"
	regex_cache_mu.Lock()
	delete(regex_cache, pattern)
	regex_cache_mu.Unlock()

	if !valid("core-constant-probe", pattern) {
		t.Fatal("valid() rejected a matching constant pattern")
	}

	regex_cache_mu.Lock()
	_, cached := regex_cache[pattern]
	regex_cache_mu.Unlock()
	if !cached {
		t.Error("valid() no longer populates the global cache; core's validators would recompile per call")
	}
}

// The timezone validator admits IANA zone names the runtime can load and
// nothing else: the two names LoadLocation answers for without a zone file
// ("" and "Local"), the preference's own "auto" sentinel, and invented or
// path-shaped names are all refused.
func TestValidTimezone(t *testing.T) {
	for _, s := range []string{"UTC", "Europe/London", "America/Argentina/Buenos_Aires"} {
		if !valid(s, "timezone") {
			t.Errorf("valid(%q, timezone) = false, want true", s)
		}
	}
	for _, s := range []string{"", "auto", "Local", "Mars/Olympus", "../zoneinfo/UTC", "Europe/London\n"} {
		if valid(s, "timezone") {
			t.Errorf("valid(%q, timezone) = true, want false", s)
		}
	}
}

// TestTextCutKeepsWholeCharacters: mochi.text.cut counts characters (code
// points), never bytes, so a cut never ends inside a multi-byte character, and
// appends nothing.
func TestTextCutKeepsWholeCharacters(t *testing.T) {
	fn := sl.NewBuiltin("mochi.text.cut", api_text_cut)
	cut := func(text string, length int) string {
		t.Helper()
		value, err := api_text_cut(&sl.Thread{}, fn, sl.Tuple{sl.String(text), sl.MakeInt(length)}, nil)
		if err != nil {
			t.Fatalf("mochi.text.cut(%q, %d): %v", text, length, err)
		}
		return string(value.(sl.String))
	}
	for _, c := range []struct {
		text   string
		length int
		want   string
	}{
		{"hello", 3, "hel"},
		{"hello", 5, "hello"},
		{"hello", 10, "hello"},
		{"hello", 0, ""},
		{"", 4, ""},
		{"Café Olé", 4, "Café"},
		{"東京サーバー", 2, "東京"},
		{"a😀b", 2, "a😀"},
		{"👨‍👩", 1, "👨"},
		{"\xffabc", 2, "\xffa"},
	} {
		got := cut(c.text, c.length)
		if got != c.want {
			t.Errorf("mochi.text.cut(%q, %d) = %q, want %q", c.text, c.length, got, c.want)
		}
		if utf8.ValidString(c.text) && !utf8.ValidString(got) {
			t.Errorf("mochi.text.cut(%q, %d) = %q, which is not valid UTF-8", c.text, c.length, got)
		}
	}

	if _, err := api_text_cut(&sl.Thread{}, fn, sl.Tuple{sl.String("x"), sl.MakeInt(-1)}, nil); err == nil {
		t.Error("a negative length was accepted")
	}
	if _, err := api_text_cut(&sl.Thread{}, fn, sl.Tuple{sl.String("x")}, nil); err == nil {
		t.Error("a call without a length was accepted")
	}
	if _, err := api_text_cut(&sl.Thread{}, fn, sl.Tuple{sl.MakeInt(3), sl.MakeInt(1)}, nil); err == nil {
		t.Error("a text that is not a string was accepted")
	}
	if v, err := api_text.Attr("cut"); err != nil || v == nil {
		t.Error("mochi.text.cut is not registered in mochi.text")
	}
}
