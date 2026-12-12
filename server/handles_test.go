// Mochi server: Handle registry tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// create_handles_test_env builds users.db with users and handles, the domains
// and settings databases with example.com registered, verified and run by
// nobody, so open to every user, and two users: an administrator and an
// ordinary user. Restores the globals it changes.
func create_handles_test_env(t *testing.T) (*User, *User) {
	t.Helper()
	create_domains_test_env(t)
	users := db_open("db/users.db")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")
	// create_domains_test_env has made the handles table already.
	// user_by_uid reads the user's entities as well.
	users.exec("create table entities (id text not null primary key, private text not null default '', fingerprint text not null default '', user text not null, parent text not null default '', class text not null default '', name text not null default '', privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	users.exec("insert into users (uid, username, role) values ('u-alice', 'alice@example.com', 'user')")
	users.exec("insert into users (uid, username, role) values ('u-root', 'root@example.com', 'administrator')")
	users.exec("insert into entities (id, fingerprint, user, class, name) values ('e-alice', 'fp-alice1', 'u-alice', 'person', 'Alice')")
	users.exec("insert into entities (id, fingerprint, user, class, name) values ('e-root', 'fp-root12', 'u-root', 'person', 'Root')")

	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.com', 1, 1, 1)")
	saved_development := networks_development
	networks_development = true
	t.Cleanup(func() {
		networks_development = saved_development
	})
	alice, root := user_by_uid("u-alice"), user_by_uid("u-root")
	if alice == nil || root == nil {
		t.Fatal("test users did not load")
	}
	return alice, root
}

// TestHandleNames: the shape rules and normalisation.
func TestHandleNames(t *testing.T) {
	for name, want := range map[string]bool{
		"alice": true, "al1ce": true, "abc": true, "alice_news": true, "a2345678901234567890": true,
		"ab": false, "1alice": false, "Alice": false, "alice-news": false, "alice__x": false,
		"alice_news_more": false, "a23456789012345678901": false, "al ice": false, "": false,
	} {
		if got := handle_name_valid(name); got != want {
			t.Errorf("handle_name_valid(%q) = %v, want %v", name, got, want)
		}
	}
	if handle_normalise(" Alice-News ") != "alice_news" {
		t.Errorf("handle_normalise should lowercase and write a hyphen as an underscore")
	}
	if handle_bluesky("alice_news") != "alice-news" {
		t.Errorf("handle_bluesky should write the separator as a hyphen")
	}
	if handle_parent("alice_news") != "alice" || handle_parent("alice") != "" {
		t.Errorf("handle_parent wrong")
	}
	if network_address("fediverse", "alice_news", "example.com") != "@alice_news@example.com" ||
		network_address("matrix", "alice", "example.com") != "@alice:example.com" ||
		network_address("bluesky", "alice_news", "example.com") != "alice-news.example.com" ||
		network_address("xmpp", "alice", "example.com") != "alice@example.com" {
		t.Errorf("network_address wrong")
	}
}

// TestHandleReserve: a user reserves a bare name, a name under it, is refused
// another bare name at the default limit of one, and is refused blocked,
// protected and taken names; an administrator is bound by none of those but
// the blocked names.
func TestHandleReserve(t *testing.T) {
	alice, root := create_handles_test_env(t)

	h, err := handle_reserve(alice, "example.com", "Alice", "handle")
	if err != nil || h.Domain != "example.com" || h.Name != "alice" || h.Parent != "" {
		t.Fatalf("reserve alice: %+v, %v", h, err)
	}
	if _, _, reason := handle_available(alice, "example.com", "alice", "handle"); reason != "taken" {
		t.Errorf("a reserved name should be taken, got %q", reason)
	}
	if _, _, reason := handle_available(root, "example.com", "alice", "handle"); reason != "taken" {
		t.Errorf("a reserved name is taken for an administrator too, got %q", reason)
	}
	if _, err := handle_reserve(alice, "example.com", "alice-news", "handle"); err != nil {
		t.Errorf("a name under the user's own handle should be free: %v", err)
	}
	if _, _, reason := handle_available(root, "example.com", "alice_other", "handle"); reason != "" {
		t.Errorf("an administrator may add a name under any handle, got %q", reason)
	}
	if _, _, reason := handle_available(alice, "example.com", "bob_news", "handle"); reason != "parent" {
		t.Errorf("a name under a handle nobody holds should be refused as parent, got %q", reason)
	}
	if _, _, reason := handle_available(alice, "example.com", "second", "handle"); reason != "limit" {
		t.Errorf("a second bare name at a limit of one should be refused as limit, got %q", reason)
	}
	if n := handle_counted(alice); n != 1 {
		t.Errorf("counted = %d, want 1 (names under a handle are free)", n)
	}
	if _, _, reason := handle_available(root, "example.com", "second", "handle"); reason != "" {
		t.Errorf("an administrator has no limit, got %q", reason)
	}
	if _, _, reason := handle_available(alice, "example.com", "www", "handle"); reason != "blocked" {
		t.Errorf("www should be blocked, got %q", reason)
	}
	if _, _, reason := handle_available(root, "example.com", "xrpc", "handle"); reason != "blocked" {
		t.Errorf("an engine segment is blocked for everyone, got %q", reason)
	}
	if _, _, reason := handle_available(alice, "example.com", "admin", "handle"); reason != "protected" {
		t.Errorf("admin should be protected from a user, got %q", reason)
	}
	if _, _, reason := handle_available(root, "example.com", "admin", "handle"); reason != "" {
		t.Errorf("an administrator may take a protected name, got %q", reason)
	}
	if _, _, reason := handle_available(alice, "example.com", "Bad Name", "handle"); reason != "invalid" {
		t.Errorf("a malformed name should be invalid, got %q", reason)
	}
	if _, _, reason := handle_available(alice, "other.example", "fresh", "handle"); reason != "domain" {
		t.Errorf("a domain the user may not reserve on should be refused as domain, got %q", reason)
	}
	if _, _, reason := handle_available(alice, "example.com", "fresh", "feed"); reason != "invalid" {
		t.Errorf("an unknown kind should be invalid, got %q", reason)
	}
}

// TestHandleRegistry: an administrator lists every reservation with its
// holder, in registry order; a user is refused.
func TestHandleRegistry(t *testing.T) {
	alice, root := create_handles_test_env(t)
	for _, r := range []struct {
		user *User
		name string
	}{{alice, "alice"}, {alice, "alice_news"}, {root, "admin"}} {
		if _, err := handle_reserve(r.user, "example.com", r.name, "handle"); err != nil {
			t.Fatalf("reserve %s: %v", r.name, err)
		}
	}
	app := create_external_app("app1")
	fn := sl.NewBuiltin("mochi.handle.registry", api_handle_registry)
	permission_grant(alice, app.id, "server/read")
	if _, err := api_handle_registry(create_test_thread(alice, app), fn, nil, nil); err == nil {
		t.Error("a user listed the registry")
	}
	thread := create_test_thread(root, app)
	if _, err := api_handle_registry(thread, fn, nil, nil); err == nil {
		t.Error("the registry was listed without server/read")
	}
	permission_grant(root, app.id, "server/read")
	value, err := api_handle_registry(thread, fn, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	rows := sl_decode(value).([]any)
	if len(rows) != 3 {
		t.Fatalf("registry has %d rows, want 3", len(rows))
	}
	want := []struct{ name, username, holder, parent string }{
		{"admin", "root@example.com", "Root", ""},
		{"alice", "alice@example.com", "Alice", ""},
		{"alice_news", "alice@example.com", "Alice", "alice"},
	}
	for i, w := range want {
		row := rows[i].(map[string]any)
		if row["name"] != w.name || row["username"] != w.username || row["holder"] != w.holder || row["parent"] != w.parent || row["domain"] != "example.com" {
			t.Errorf("row %d = %v, want %+v", i, row, w)
		}
		if row["addresses"].(map[string]any)["fediverse"] != "@"+w.name+"@example.com" {
			t.Errorf("row %d lacks its addresses: %v", i, row["addresses"])
		}
	}
}

// TestHandleRegistrySearch: the registry is the owner's table in its order -
// by domain, a name under a handle after its handle, then by name - searched
// by a part of the name or of the holder's username or name, and paged, with
// the count of what the search matches.
func TestHandleRegistrySearch(t *testing.T) {
	_, root := create_handles_test_env(t)
	users := db_open("db/users.db")
	for _, h := range []handle{
		{"example.com", "zed", "u-root", "", "handle", 1},
		{"example.com", "alice_news", "u-alice", "alice", "handle", 2},
		{"example.com", "bob", "u-root", "", "community", 3},
		{"example.com", "alice", "u-alice", "", "handle", 4},
		{"aaa.example", "carol", "u-root", "", "handle", 5},
		// By name alone alice2 would sit between alice and the name under it.
		{"example.com", "alice2", "u-alice", "", "handle", 6},
	} {
		users.exec("insert into handles (domain, name, user, parent, kind, created) values (?, ?, ?, ?, ?, ?)", h.Domain, h.Name, h.User, h.Parent, h.Kind, h.Created)
	}
	// A holder's name that is in none of their handles nor their username,
	// and a username in mixed case.
	users.exec("update entities set name='Root Owner' where id='e-root'")
	users.exec("update users set username='Root@Example.com' where uid='u-root'")
	app := create_external_app("app1")
	permission_grant(root, app.id, "server/read")
	thread := create_test_thread(root, app)
	registry := sl.NewBuiltin("mochi.handle.registry", api_handle_registry)
	count := sl.NewBuiltin("mochi.handle.count", api_handle_count)
	names := func(kwargs ...sl.Tuple) []string {
		t.Helper()
		value, err := api_handle_registry(thread, registry, nil, kwargs)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, row := range sl_decode(value).([]any) {
			out = append(out, row.(map[string]any)["name"].(string))
		}
		return out
	}
	counted := func(search string) int64 {
		t.Helper()
		value, err := api_handle_count(thread, count, nil, []sl.Tuple{{sl.String("search"), sl.String(search)}})
		if err != nil {
			t.Fatal(err)
		}
		n, _ := value.(sl.Int).Int64()
		return n
	}
	search := func(text string) sl.Tuple { return sl.Tuple{sl.String("search"), sl.String(text)} }
	number := func(key string, n int) sl.Tuple { return sl.Tuple{sl.String(key), sl.MakeInt(n)} }

	if got, want := strings.Join(names(), " "), "carol alice alice_news alice2 bob zed"; got != want {
		t.Errorf("registry order = %q, want %q", got, want)
	}
	for text, want := range map[string]string{
		"news":     "alice_news",
		"@zed":     "zed",
		"root@":    "carol bob zed",
		"ALI":      "alice alice_news alice2",
		"owner":    "carol bob zed",
		"nobody":   "",
		"  bob  ":  "bob",
		"Example.": "carol alice alice_news alice2 bob zed",
	} {
		if got := strings.Join(names(search(text)), " "); got != want {
			t.Errorf("search %q = %q, want %q", text, got, want)
		}
		if got := counted(text); got != int64(len(strings.Fields(want))) {
			t.Errorf("count %q = %d, want %d", text, got, len(strings.Fields(want)))
		}
	}
	if got := strings.Join(names(number("limit", 2), number("offset", 1)), " "); got != "alice alice_news" {
		t.Errorf("page of two from the second = %q", got)
	}
	if got := strings.Join(names(number("limit", 2), number("offset", 5)), " "); got != "zed" {
		t.Errorf("the last page = %q", got)
	}
	if got := names(number("offset", 9)); len(got) != 0 {
		t.Errorf("a page past the end = %v", got)
	}
	if got := strings.Join(names(search("ali"), number("limit", 1), number("offset", 1)), " "); got != "alice_news" {
		t.Errorf("a page of a search = %q", got)
	}
	if _, err := api_handle_registry(thread, registry, nil, []sl.Tuple{number("limit", -1)}); err == nil {
		t.Error("a negative limit was taken")
	}
	alice := user_by_uid("u-alice")
	permission_grant(alice, app.id, "server/read")
	if _, err := api_handle_count(create_test_thread(alice, app), count, nil, nil); err == nil {
		t.Error("a user counted the registry")
	}
}

// TestHandleLimitSetting: the owner's setting is the limit, zero leaves names
// to administrators, and a community name counts like a handle.
func TestHandleLimitSetting(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	setting_set("handles", "2")
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(alice, "example.com", "gardening", "community"); err != nil {
		t.Fatalf("a community name is the second of two: %v", err)
	}
	if _, _, reason := handle_available(alice, "example.com", "third", "handle"); reason != "limit" {
		t.Errorf("a community name counts like a handle, got %q", reason)
	}
	setting_set("handles", "0")
	if _, _, reason := handle_available(alice, "example.com", "third", "handle"); reason != "limit" {
		t.Errorf("zero leaves bare names to administrators, got %q", reason)
	}
}

// TestHandleOwnDomain: a user's own domain is their namespace: protected names
// are theirs, and handles there do not count against the limit.
func TestHandleOwnDomain(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	route_normalise_domain(t, "alice.example")
	// The whole-domain route as the product writes it: route_create stores "/".
	if _, err := route_create("alice.example", "", "app", "feeds", "", "u-alice", 0); err != nil {
		t.Fatal(err)
	}

	if list := handle_domains(alice); len(list) != 2 || list[0] != "alice.example" || list[1] != "example.com" {
		t.Fatalf("handle_domains = %v, want the user's own and the one nobody runs", list)
	}
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(alice, "alice.example", "admin", "handle"); err != nil {
		t.Errorf("a protected name on the user's own domain is theirs: %v", err)
	}
	if _, err := handle_reserve(alice, "alice.example", "shop", "handle"); err != nil {
		t.Errorf("a handle on the user's own domain is free of the limit: %v", err)
	}
	if n := handle_counted(alice); n != 1 {
		t.Errorf("counted = %d, want 1: own-domain names do not count", n)
	}
	if h := handle_lookup("ALICE.example", "Admin"); h == nil || h.User != "u-alice" {
		t.Errorf("handle_lookup should normalise case: %+v", h)
	}
}

// TestHandleRelease: releasing a handle deletes the names under it and frees
// the name; only the holder or an administrator may; deletion and demotion
// free what they should.
func TestHandleRelease(t *testing.T) {
	alice, root := create_handles_test_env(t)
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(alice, "example.com", "alice_news", "handle"); err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(root, "example.com", "admin", "handle"); err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(root, "example.com", "rootname", "handle"); err != nil {
		t.Fatal(err)
	}
	bob := &User{UID: "u-bob", Username: "bob@example.com", Role: "user"}
	if err := handle_release(bob, "example.com", "alice"); err == nil {
		t.Error("another user must not release a handle")
	}
	if err := handle_release(alice, "", "alice"); err == nil || err.Error() != "domain" || handle_get("example.com", "alice") == nil {
		t.Errorf("THE POINT: a release naming no domain = %v, want it refused as domain, there being no default one", err)
	}
	if err := handle_release(alice, "example.com", "alice"); err != nil {
		t.Fatalf("the holder releases: %v", err)
	}
	if handle_get("example.com", "alice") != nil || handle_get("example.com", "alice_news") != nil {
		t.Error("release should delete the handle and the names under it")
	}
	if _, _, reason := handle_available(root, "example.com", "alice", "handle"); reason != "" {
		t.Errorf("a released name is free for anyone, got %q", reason)
	}
	if err := handle_release(root, "example.com", "rootname"); err != nil {
		t.Fatalf("an administrator releases their own: %v", err)
	}
	if _, err := handle_reserve(root, "example.com", "rootname", "handle"); err != nil {
		t.Fatal(err)
	}
	handles_demoted("u-root")
	if handle_get("example.com", "admin") != nil {
		t.Error("demotion should free a protected role handle")
	}
	if handle_get("example.com", "rootname") == nil {
		t.Error("demotion should keep an ordinary handle")
	}
	handles_purge("u-root")
	if len(handles_user("u-root")) != 0 {
		t.Error("deleting the user should free every handle")
	}
}

// TestHandlePurgeFreesTheNamesUnderIt: deleting a user freed only the names
// they held, so one an administrator had added under a handle of theirs for
// someone else stayed, under no handle, with its holder's account on it, kept
// under whoever took the handle next. The names under the deleted user's
// handles go with them now, as a release takes them, and the accounts others
// had on those; the deleted user's own accounts are left to the deletion,
// which ends them first or, for a restore that did not finish, has none here
// to end.
func TestHandlePurgeFreesTheNamesUnderIt(t *testing.T) {
	alice, _ := create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if _, err := handle_reserve(alice, "example.com", "alice_news", "handle"); err != nil {
		t.Fatal(err)
	}
	h, err := handle_reserve(root, "example.com", "alice_root", "handle")
	if err != nil {
		t.Fatal(err)
	}
	id, err := account_hosted_add(root, "fediverse", h)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}

	if err := handles_purge(alice.UID); err != nil {
		t.Fatalf("the purge failed: %v", err)
	}
	for _, name := range []string{"alice", "alice_news", "alice_root"} {
		if held := handle_get("example.com", name); held != nil {
			t.Errorf("THE POINT: %s is still held once the user it is or sits under was deleted: %+v", name, *held)
		}
	}
	if handle_get("example.com", "rooty") == nil {
		t.Error("another user's handle went with the deleted user's")
	}
	if account := account_hosted(root, "fediverse", "example.com", "alice_root"); account != nil {
		t.Errorf("THE POINT: an account on a name under the deleted user's handle was kept: %v", account)
	}
	if a := actor_get(id); a == nil || a.Deleted == 0 {
		t.Errorf("THE POINT: the account's actor on a name under the deleted user's handle is still live: %v", a)
	}
	if account_hosted_get(alice, "f1") == nil {
		t.Error("the purge ended the deleted user's own account, the deletion's to end")
	}
}

// TestHandlePurgeLeavesAHandleTakenSince: a handle of a deleted user's that
// was released and reserved by someone else after the purge listed it is
// the new holder's, and the purge leaves it and the names under it.
func TestHandlePurgeLeavesAHandleTakenSince(t *testing.T) {
	test_data_directory(t)
	db_create()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, methods) values ('u-gone', 'gone@example.com', 'email')")
	users.exec("insert into users (uid, username, methods) values ('u-new', 'new@example.com', 'email')")
	listed := handle{Domain: "example.com", Name: "alice", User: "u-gone", Kind: "handle", Created: 1}
	users.exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'alice', 'u-new', '', 'handle', 2)")
	users.exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'alice_x', 'u-new', 'alice', 'handle', 2)")
	if err := handle_purge(listed); err != nil {
		t.Fatalf("the purge failed: %v", err)
	}
	for _, name := range []string{"alice", "alice_x"} {
		if held := handle_get("example.com", name); held == nil || held.User != "u-new" {
			t.Errorf("THE POINT: purging u-gone's alice as listed took u-new's %s: %v", name, held)
		}
	}
}

// TestHandleHostAnswers: a certificate under a wildcard domain is answered for
// a handle's host only once its holder has a Bluesky account on it.
func TestHandleHostAnswers(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	if handle_host_answers("alice.example.com") {
		t.Error("a handle with no Bluesky account answers for no host")
	}
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('a1', 'bluesky', '', 'alice.example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	if !handle_host_answers("alice.example.com") {
		t.Error("a handle whose holder has a Bluesky account answers for its host")
	}
	if handle_host_answers("bob.example.com") || handle_host_answers("example.com") {
		t.Error("other hosts are not answered")
	}
	if got := account_hosted(alice, "bluesky", "example.com", "alice"); got == nil || got["id"] != "a1" {
		t.Errorf("account_hosted = %v", got)
	}
	accounts_hosted_remove(alice, "example.com", "alice")
	if account_hosted(alice, "bluesky", "example.com", "alice") != nil {
		t.Error("accounts_hosted_remove should delete the hosted account")
	}
}

// TestHandleHostCertified: a hosted Bluesky handle's host under one of the
// server's domains, with no wildcard row, gets its certificate under that
// domain once its holder has a Bluesky account on it, a name under the
// handle too, and no other host under the domain does.
func TestHandleHostCertified(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	db_open("db/domains.db").exec("insert or replace into domains (domain, verified, tls, created, updated) values ('example.com', 1, 1, 1, 1)")
	for _, name := range []string{"alice", "alice_test"} {
		if _, err := handle_reserve(alice, "example.com", name, "handle"); err != nil {
			t.Fatal(err)
		}
	}
	if d := domain_certified("alice.example.com"); d != nil {
		t.Errorf("a handle with no Bluesky account certified under %s", d.Domain)
	}
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('a1', 'bluesky', '', 'alice.example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('a2', 'bluesky', '', 'alice-test.example.com', '{\"hosted\":true,\"handle\":\"alice_test\",\"domain\":\"example.com\"}', 1, 1)")
	for _, host := range []string{"alice.example.com", "alice-test.example.com"} {
		if d := domain_certified(host); d == nil || d.Domain != "example.com" {
			t.Errorf("THE POINT: %s certified under %v", host, d)
		}
		if err := domains_host_policy(context.Background(), host); err != nil {
			t.Errorf("THE POINT: %s's certificate refused: %v", host, err)
		}
	}
	for _, host := range []string{"bob.example.com", "alice.elsewhere.test"} {
		if d := domain_certified(host); d != nil {
			t.Errorf("%s certified under %s", host, d.Domain)
		}
	}
	networks_development = false
	if d := domain_certified("alice.example.com"); d != nil {
		t.Errorf("with Bluesky off, the handle's host certified under %s", d.Domain)
	}
}
