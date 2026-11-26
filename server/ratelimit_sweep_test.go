// Mochi server: Rate limiter sweep coverage
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// TestCleanupRemovesExpiredEntries — an unswept limiter keyed on a caller's
// address or peer id grows for as long as the process runs. cleanup drops
// entries past their window; these are the two shapes that create them.
func TestCleanupRemovesExpiredEntries(t *testing.T) {
	for _, test := range []struct {
		name string
		fill func(r *rate_limiter, key string)
	}{
		{"allow", func(r *rate_limiter, key string) { r.allow(key) }},
		{"spend", func(r *rate_limiter, key string) { r.spend(key, 1) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			r := &rate_limiter{entries: map[string]*rate_limit_entry{}, limit: 10, window: 60}
			test.fill(r, "198.51.100.7")
			test.fill(r, "198.51.100.8")
			if len(r.entries) != 2 {
				t.Fatalf("setup: %d entries, want 2", len(r.entries))
			}

			// Nothing has expired yet, so a sweep must not discard live state.
			r.cleanup()
			if len(r.entries) != 2 {
				t.Errorf("cleanup dropped %d live entr(ies)", 2-len(r.entries))
			}

			// Age one past its window; the other stays current.
			r.entries["198.51.100.7"].reset = now() - 1
			r.cleanup()
			if _, still := r.entries["198.51.100.7"]; still {
				t.Error("an expired entry survived the sweep")
			}
			if _, gone := r.entries["198.51.100.8"]; !gone {
				t.Error("a live entry was swept")
			}
		})
	}
}

// TestEveryRateLimiterIsSwept: an unswept limiter decides exactly as a swept
// one does and only its map grows, silently, so nothing else detects one.
// Reads the source, since package variables cannot be enumerated at runtime:
// a limiter declared in any file is swept by ratelimit_sweep, or by another
// manager of its own.
func TestEveryRateLimiterIsSwept(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := regexp.MustCompile(`(?m)^\s*(?:var\s+)?([a-z_0-9]+)\s*=\s*&rate_limiter\{`)
	names := map[string]string{}
	sources := map[string]string{}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatalf("read %s: %v", file, err)
		}
		sources[file] = string(source)
		for _, m := range declared.FindAllStringSubmatch(string(source), -1) {
			names[m[1]] = file
		}
	}
	if len(names) < 30 {
		t.Fatalf("found only %d limiter declarations; the pattern has stopped matching", len(names))
	}

	text := sources["ratelimit.go"]
	start := strings.Index(text, "func ratelimit_sweep()")
	if start < 0 {
		t.Fatal("ratelimit_sweep not found")
	}
	end := strings.Index(text[start:], "\n}")
	if end < 0 {
		t.Fatal("could not find the end of ratelimit_sweep")
	}
	sweep := text[start : start+end]

	elsewhere := ""
	for file, source := range sources {
		if file != "ratelimit.go" {
			elsewhere += source
		}
	}
	missing := []string{}
	for name, file := range names {
		if !strings.Contains(sweep, name+".cleanup()") && !strings.Contains(elsewhere, name+".cleanup()") {
			missing = append(missing, name+" ("+file+")")
		}
	}
	sort.Strings(missing)
	if len(missing) > 0 {
		t.Errorf("declared but never swept, so these maps grow until the process restarts: %s",
			strings.Join(missing, ", "))
	}
}

// TestNetworkUnverifiedSwept: a sender's share of a host, which a request
// naming a key on a host made up for it adds, is dropped once its window has
// passed, by the sweep the limiters' manager makes each minute.
func TestNetworkUnverifiedSwept(t *testing.T) {
	saved := network_unverified
	network_unverified = &rate_limiter{entries: map[string]*rate_limit_entry{}, limit: 5, window: 60}
	t.Cleanup(func() { network_unverified = saved })
	network_unverified.allow("made-up.example|198.51.100.7")
	network_unverified.allow("other.example|198.51.100.7")
	network_unverified.entries["made-up.example|198.51.100.7"].reset = now() - 1
	ratelimit_sweep()
	if _, kept := network_unverified.entries["made-up.example|198.51.100.7"]; kept {
		t.Error("THE POINT: a sender's share past its window survived the sweep")
	}
	if _, kept := network_unverified.entries["other.example|198.51.100.7"]; !kept {
		t.Error("a share within its window was swept")
	}
}
