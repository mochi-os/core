// Mochi server: which domains handles are reserved on
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// TestNoServerDomain: [web] domain is no longer read: no file of the server
// reads the key, through ini_string or any other reader, nor keeps a server
// domain beside the domains table, so a mochi.conf that still sets it is
// ignored.
func TestNoServerDomain(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	read := regexp.MustCompile(`"web",\s*"domain"|server_domain|domains_seed_config|MOCHI_WEB_DOMAIN`)
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		data, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		checked++
		for number, line := range strings.Split(string(data), "\n") {
			if read.MatchString(line) {
				t.Errorf("THE POINT: %s:%d reads a server domain: %s", name, number+1, strings.TrimSpace(line))
			}
		}
	}
	if checked < 100 {
		t.Fatalf("CONTROL: only %d source files were read", checked)
	}
}

// TestHandleDomainsFollowRoutes: no domain is the server's own. A registered
// domain nobody runs (no route over its whole) is open to every user where
// it is served (verified) and automatic HTTPS did not set it up, which offers
// no handles until an administrator routes or opens it; one a user runs is
// open to that user alone; an administrator may reserve on any; a wildcard is
// never listed; and a reservation naming no domain is refused as domain,
// there being no default to fall back on.
func TestHandleDomainsFollowRoutes(t *testing.T) {
	alice, root := create_handles_test_env(t)
	bob := &User{UID: "u-bob", Username: "bob@example.com", Role: "user"}
	db_open("db/users.db").exec("insert into users (uid, username, role) values ('u-bob', 'bob@example.com', 'user')")
	domains := db_open("db/domains.db")
	domains.exec("insert into domains (domain, verified, created, updated) values ('alice.example', 1, 1, 1), ('open.example', 1, 1, 1), ('*.wild.example', 1, 1, 1), ('admin.example', 1, 1, 1), ('unverified.example', 0, 1, 1)")
	domains.exec("insert into domains (domain, verified, created, updated, automatic) values ('automatic.example', 1, 1, 1, 1)")
	if _, err := route_create("alice.example", "/", "app", "feeds", "", "u-alice", 0); err != nil {
		t.Fatal(err)
	}
	// A route over the whole of a domain naming nobody runs it for nobody,
	// and leaves it to administrators.
	domains.exec("insert into routes (domain, path, method, target, owner, created, updated) values ('admin.example', '/', 'app', 'home', '', 1, 1)")
	// A route over part of a domain leaves it nobody's.
	if _, err := route_create("open.example", "/blog", "app", "feeds", "", "u-alice", 0); err != nil {
		t.Fatal(err)
	}

	for _, test := range []struct {
		user *User
		want []string
	}{
		{alice, []string{"alice.example", "example.com", "open.example"}},
		{bob, []string{"example.com", "open.example"}},
		{root, []string{"admin.example", "alice.example", "automatic.example", "example.com", "open.example", "unverified.example"}},
	} {
		if got := handle_domains(test.user); !slices.Equal(got, test.want) {
			t.Errorf("THE POINT: %s may reserve on %v, want %v", test.user.UID, got, test.want)
		}
	}
	if got := handle_domains(nil); len(got) != 0 {
		t.Errorf("no user may reserve on %v", got)
	}

	for _, test := range []struct {
		user   *User
		domain string
		reason string
	}{
		{bob, "example.com", ""},
		{bob, "open.example", ""},
		{bob, "alice.example", "domain"},
		{bob, "admin.example", "domain"},
		{bob, "unverified.example", "domain"},
		{bob, "automatic.example", "domain"},
		{root, "automatic.example", ""},
		{alice, "alice.example", ""},
		{root, "alice.example", ""},
		{root, "admin.example", ""},
		{bob, "x.wild.example", "domain"},
		{root, "*.wild.example", "domain"},
		{bob, "unregistered.example", "domain"},
		{bob, "", "domain"},
		{root, "", "domain"},
	} {
		if _, _, reason := handle_available(test.user, test.domain, "zelda", "handle"); reason != test.reason {
			t.Errorf("THE POINT: %s reserving on %q: reason %q, want %q", test.user.UID, test.domain, reason, test.reason)
		}
	}
	if h, err := handle_reserve(bob, "", "zelda", "handle"); err == nil || err.Error() != "domain" {
		t.Errorf("THE POINT: a reservation naming no domain = %+v, %v; want refused as domain", h, err)
	}
	if h, err := handle_reserve(bob, "open.example", "zelda", "handle"); err != nil || h.Domain != "open.example" {
		t.Errorf("a reservation on a domain nobody runs = %+v, %v", h, err)
	}

	// With verification switched off, a registered domain is served
	// verified or not, as domain_match serves it, and so open to everyone;
	// one automatic HTTPS set up is still not.
	db_open("db/settings.db").exec("insert or replace into settings (name, value) values ('domains_verification', 'false')")
	if got := handle_domains(bob); !slices.Equal(got, []string{"example.com", "open.example", "unverified.example"}) {
		t.Errorf("THE POINT: with verification off, bob may reserve on %v", got)
	}
}
