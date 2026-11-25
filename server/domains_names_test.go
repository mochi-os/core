// Mochi server: domain names as stored and looked up, routes read back, and
// the whole-domain route
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"testing"

	sl "go.starlark.net/starlark"
)

// domains_names_thread is a Starlark thread for an administrator in an app
// that holds every permission.
func domains_names_thread(t *testing.T) *sl.Thread {
	t.Helper()
	return create_test_thread(create_test_admin(t, "u-admin"), create_internal_app("domainstest"))
}

// mochi.domain.route.create and update answer the row they wrote whatever
// spelling of its path the caller used, where they answered None for any but
// the canonical one: a success the caller could not tell from a failure.
func TestRouteApiAnswersTheStoredRow(t *testing.T) {
	create_domains_test_env(t)
	route_normalise_domain(t, "example.com")
	thread := domains_names_thread(t)

	create := sl.NewBuiltin("mochi.domain.route.create", api_domain_route_create)
	update := sl.NewBuiltin("mochi.domain.route.update", api_domain_route_update)
	for _, tt := range []struct{ given, stored string }{{"blog", "/blog"}, {"/shop/", "/shop"}, {"", "/"}} {
		value, err := api_domain_route_create(thread, create, sl.Tuple{sl.String("example.com"), sl.String(tt.given), sl.String("app"), sl.String("feeds")}, nil)
		if err != nil {
			t.Fatalf("route.create(%q): %v", tt.given, err)
		}
		row, _ := sl_decode(value).(map[string]any)
		if row == nil || row["path"] != tt.stored {
			t.Errorf("THE POINT: route.create(%q) answered %v, want the row stored at %q", tt.given, value, tt.stored)
		}

		value, err = api_domain_route_update(thread, update, sl.Tuple{sl.String("example.com"), sl.String(tt.given)}, []sl.Tuple{{sl.String("target"), sl.String("forums")}})
		if err != nil {
			t.Fatalf("route.update(%q): %v", tt.given, err)
		}
		row, _ = sl_decode(value).(map[string]any)
		if row == nil || row["path"] != tt.stored || row["target"] != "forums" {
			t.Errorf("THE POINT: route.update(%q) answered %v, want the updated row at %q", tt.given, value, tt.stored)
		}
	}
}

// A user runs a domain when the route over its whole names them, as
// route_create stores it ("/") and as a row older than that may hold it ("");
// domain_owned and domain_owner ask the same question the same way.
func TestRouteRootAcceptsBothSpellings(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	route_normalise_domain(t, "alice.example")
	route_normalise_domain(t, "legacy.example")
	if _, err := route_create("alice.example", "", "app", "feeds", "", "u-alice", 0); err != nil {
		t.Fatal(err)
	}
	db_open("db/domains.db").exec("insert into routes (domain, path, method, target, owner, created, updated) values ('legacy.example', '', 'app', 'feeds', 'u-alice', 1, 1)")

	for _, name := range []string{"alice.example", "legacy.example", "ALICE.example"} {
		if !domain_owned(alice, name) {
			t.Errorf("THE POINT: domain_owned(alice, %q) is false; the route over the domain names her", name)
		}
		if owner := domain_owner(name); owner == nil || owner.UID != "u-alice" {
			t.Errorf("domain_owner(%q) = %v, want alice", name, owner)
		}
	}
	// A route under the domain is not the whole of it.
	route_normalise_domain(t, "part.example")
	route_create("part.example", "/blog", "app", "feeds", "", "u-alice", 0)
	if domain_owned(alice, "part.example") || domain_owner("part.example") != nil {
		t.Error("a route over one path of a domain made alice its owner")
	}
}

// A host name compares as it is written for storage: lowercase, without a
// trailing dot, an internationalised name in ASCII.
func TestDomainNormalise(t *testing.T) {
	for _, tt := range []struct{ given, want string }{
		{"Example.ORG", "example.org"},
		{"example.org.", "example.org"},
		{" example.org ", "example.org"},
		{"*.Example.org", "*.example.org"},
		{"Bücher.example", "xn--bcher-kva.example"},
		// THE POINT: lowercasing first turned İ into an ASCII i, storing
		// fastmail.com for a name that dials another domain.
		{"caldav.fastmaİl.com", "caldav.xn--fastmail-u0e.com"},
		{"*.fastmaİl.com", "*.xn--fastmail-u0e.com"},
	} {
		if got := domain_normalise(tt.given); got != tt.want {
			t.Errorf("domain_normalise(%q) = %q, want %q", tt.given, got, tt.want)
		}
	}
	// A name IDNA refuses is refused, not lowercased into a valid one: Go
	// lowercases İ to i and the Kelvin sign to k.
	for _, given := range []string{"ab--İ.example", "ab--K.example", "*.ab--İ.example"} {
		if got := domain_normalise(given); domain_name_valid(got) {
			t.Errorf("THE POINT: domain_normalise(%q) = %q, which domain_name_valid accepts", given, got)
		}
	}
	if got := domain_normalise("AB--İ.Example"); got != "ab--İ.example" {
		t.Errorf("domain_normalise lowercases a refused name's ASCII letters to %q, want %q", got, "ab--İ.example")
	}
	for name, want := range map[string]bool{
		"example.org": true, "*.example.org": true, "a-b.example": true, "localhost": true,
		"": false, "*.": false, "exa mple.org": false, "example.org:8080": false, "https://example.org": false,
		"-example.org": false, "example-.org": false, "a..b": false, "*.*.example.org": false, "under_score.org": false,
	} {
		if got := domain_name_valid(name); got != want {
			t.Errorf("domain_name_valid(%q) = %v, want %v", name, got, want)
		}
	}
}

// A request reaches its domain whatever case it names it in, and with the
// trailing dot of a fully qualified name; a row stored before names were
// normalised is found the same way.
func TestDomainLookupNormalisesTheHost(t *testing.T) {
	create_domains_test_env(t)
	if _, err := domain_register("alice.org"); err != nil {
		t.Fatal(err)
	}
	for _, host := range []string{"ALICE.ORG", "alice.org.", "Alice.Org.:8443"} {
		if d := domain_lookup(host); d == nil || d.Domain != "alice.org" {
			t.Errorf("THE POINT: domain_lookup(%q) = %v, want alice.org", host, d)
		}
	}
	db_open("db/domains.db").exec("insert into domains (domain, verified, token, tls, created, updated) values ('Legacy.Example', 1, 'x', 1, 1, 1)")
	if d := domain_lookup("legacy.example"); d == nil || d.Domain != "Legacy.Example" {
		t.Errorf("a row stored in another case was not found: %v", d)
	}
	if _, err := domain_register("legacy.EXAMPLE"); err == nil {
		t.Error("a domain stored in another case was registered a second time")
	}
}

// A name is stored as it will be compared, and anything that is not a host
// name is refused: it would be stored and never match a request.
func TestDomainRegisterNormalisesAndValidates(t *testing.T) {
	create_domains_test_env(t)
	d, err := domain_register("Example.ORG.")
	if err != nil || d == nil || d.Domain != "example.org" {
		t.Fatalf("THE POINT: registering Example.ORG. gave %v, %v; want example.org", d, err)
	}
	for _, name := range []string{"exa mple.org", "example.org:8080", "https://example.org", ""} {
		if _, err := domain_register(name); err == nil {
			t.Errorf("THE POINT: %q was registered", name)
		}
	}

	// mochi.domain.register answers the row it stored.
	register := sl.NewBuiltin("mochi.domain.register", api_domain_register)
	value, err := api_domain_register(domains_names_thread(t), register, sl.Tuple{sl.String("Shop.Example")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if row, _ := sl_decode(value).(map[string]any); row == nil || row["domain"] != "shop.example" {
		t.Errorf("mochi.domain.register(Shop.Example) answered %v, want the row stored as shop.example", value)
	}
}
