// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// TestDomainClassesAreTheDeclaredOnes is #2248: mochi.domain.classes answers
// the classes whose entities have a page on a domain route - those the app
// handling each declares in its manifest's domains - so settings offers no
// calendar or chat, whose pages need class-level actions a domain route
// cannot reach.
func TestDomainClassesAreTheDeclaredOnes(t *testing.T) {
	test_data_directory(t)
	db_create()
	install := func(id string, classes []string, domains []string) {
		version := &AppVersion{Version: "1.0", Classes: classes, Domains: domains}
		a := &App{id: id, internal: version}
		version.app = a
		apps_lock.Lock()
		apps[id] = a
		apps_lock.Unlock()
		t.Cleanup(func() {
			apps_lock.Lock()
			delete(apps, id)
			apps_lock.Unlock()
			resolution_invalidate()
		})
	}
	install("feeds-domain", []string{"feed"}, []string{"feed"})
	install("calendars-domain", []string{"calendar"}, nil)
	// Declares calendars too, and serves them on a domain, but is not the app
	// that handles them here.
	install("claims-domain", []string{"note", "calendar"}, []string{"note", "calendar"})
	apps_class_set("calendar", "calendars-domain")
	user := &User{UID: "u-domain"}
	got := domain_classes(user)
	if len(got) != 2 || got[0] != "feed" || got[1] != "note" {
		t.Errorf("THE POINT: domain classes = %v, want feed and note: the app handling calendars declares none, and another app's claim on them does not count", got)
	}
}

// TestEveryDomainAPIIsGated. Without require_permission any app an
// administrator opened could repoint a hostname or read the DNS verification
// token. The read/write split matches what the API does; domain_can_manage
// answers who may.
func TestEveryDomainAPIIsGated(t *testing.T) {
	source, err := os.ReadFile("domains.go")
	if err != nil {
		t.Fatalf("read domains.go: %v", err)
	}
	text := string(source)

	functions := regexp.MustCompile(`(?sm)^func (api_domain[a-z_0-9]*)\(t \*sl\.Thread.*?\n\}$`)
	found := 0
	for _, m := range functions.FindAllStringSubmatch(text, -1) {
		name, body := m[1], m[0]
		found++
		if !strings.Contains(body, "require_permission(t, fn,") {
			t.Errorf("%s has no require_permission; an app needs no grant to call it", name)
		}
	}
	if found < 15 {
		t.Errorf("only %d domain builtins found; the scan is not matching them", found)
	}
}

// TestDomainPermissionsAreRestrictedButNotAdministratorOnly. Restricted, so no
// consent dialog hands an app the server's hostnames; not administrator-only,
// because domain_can_manage_route lets a delegate manage one path.
func TestDomainPermissionsAreRestrictedButNotAdministratorOnly(t *testing.T) {
	for _, permission := range []string{"domains/read", "domains/write"} {
		if !permission_restricted(permission) {
			t.Errorf("%s is not restricted", permission)
		}
		if permission_administrator(permission) {
			t.Errorf("%s is administrator-only, which locks out route delegates", permission)
		}
	}

	for _, permission := range []string{"domains/read", "domains/write"} {
		found := false
		for _, app := range apps_default {
			if app.Name != "Settings" {
				continue
			}
			for _, g := range app.Permissions {
				if g.Permission == permission {
					found = true
				}
			}
		}
		if !found {
			t.Errorf("Settings has no %s default grant; it is the only app that manages domains and cannot re-grant a restricted permission itself", permission)
		}
	}
}

// TestDomainVerifyChecksTheUser. Every other mutator in the file read a user;
// verify read none, while it makes an unrate-limited outbound DNS lookup and,
// on a match, writes verified=1 into the server-global domains.db - the flag
// domain_match consults before serving a host.
func TestDomainVerifyChecksTheUser(t *testing.T) {
	create_test_routing_env(t)

	app := create_external_app("prober")
	apps[app.id] = app
	user := &User{UID: "u1", Username: "user1@example.com"}
	thread := create_test_thread(user, app)
	fn := sl.NewBuiltin("mochi.domain.verify", nil)

	_, err := api_domain_verify(thread, fn, sl.Tuple{sl.String("example.com")}, nil)
	if err == nil {
		t.Fatal("an ungranted app was allowed to trigger domain verification")
	}
	var denied *PermissionError
	if !errors.As(err, &denied) || denied.Permission != "domains/write" {
		t.Fatalf("refused with %v, want a domains/write PermissionError", err)
	}

	// The domain must exist, or domain_verify fails for an unrelated reason and
	// asserting that some error came back proves nothing.
	db := db_user(user, "user")
	db.permissions_setup()
	db.permissions_upsert(app.id, "domains/write", "", 1)

	domains := db_open("db/domains.db")
	domains.exec("create table if not exists domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null)")
	domains.exec("create table if not exists delegations (domain text not null, path text not null, user text not null, created integer not null default 0)")
	domains.exec("insert into domains (domain, verified, token, tls, created, updated) values (?, 0, 'secret', 1, 0, 0)", "someone-else.invalid")

	_, err = api_domain_verify(thread, fn, sl.Tuple{sl.String("someone-else.invalid")}, nil)
	if err == nil {
		t.Fatal("a granted app verified a domain it does not manage")
	}
	if !strings.Contains(err.Error(), "access denied") {
		t.Errorf("refused with %q, want the access-denied user check - anything else means verification ran for a user who does not manage the domain", err)
	}
}

// TestDomainReadsAreScopedToTheCaller: mochi.domain.get, lookup, route.get,
// route.list and delegation.list checked only the app's domains/read, so
// anyone signed in to settings read every domain's row, its verification
// token too, and every route and delegation. An administrator reads them
// all; anyone else a domain they run whole, or as a delegate their own
// delegations and the routes their paths cover, which is what settings'
// delegate pages show; anything else is refused as register and list refuse.
func TestDomainReadsAreScopedToTheCaller(t *testing.T) {
	create_domains_test_env(t)
	for _, name := range []string{"shop.example", "run.example", "other.example"} {
		if _, err := domain_register(name); err != nil {
			t.Fatal(err)
		}
	}
	for _, r := range []struct{ domain, path, owner string }{
		{"shop.example", "/blog", "u-delegate"}, {"shop.example", "/blog/post", "u-other"},
		{"shop.example", "/shop", "u-other"}, {"shop.example", "/", "u-other"},
		{"run.example", "/", "u-runner"}, {"run.example", "/news", "u-other"},
	} {
		if _, err := route_create(r.domain, r.path, "app", "feeds", "", r.owner, 0); err != nil {
			t.Fatal(err)
		}
	}
	for _, d := range []struct{ domain, path, owner string }{
		{"shop.example", "/blog", "u-delegate"}, {"shop.example", "/shop", "u-other"},
		{"run.example", "/news", "u-other"}, {"other.example", "", "u-other"},
	} {
		if _, err := delegation_create(d.domain, d.path, d.owner); err != nil {
			t.Fatal(err)
		}
	}

	app := create_internal_app("domainstest")
	thread := func(uid string, role string) *sl.Thread {
		return create_test_thread(&User{UID: uid, Username: uid + "@example.com", Role: role}, app)
	}
	administrator, delegate, runner, stranger := thread("u-admin", "administrator"), thread("u-delegate", "user"), thread("u-runner", "user"), thread("u-stranger", "user")
	builtins := map[string]func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error){
		"get": api_domain_get, "lookup": api_domain_lookup, "route.get": api_domain_route_get,
		"route.list": api_domain_route_list, "delegation.list": api_domain_delegation_list,
	}
	call := func(thread *sl.Thread, name string, args ...string) (any, error) {
		tuple := sl.Tuple{}
		for _, arg := range args {
			tuple = append(tuple, sl.String(arg))
		}
		value, err := builtins[name](thread, sl.NewBuiltin("mochi.domain."+name, builtins[name]), tuple, nil)
		if err != nil {
			return nil, err
		}
		return sl_decode(value), nil
	}
	refused := func(who string, thread *sl.Thread, name string, args ...string) {
		t.Helper()
		if value, err := call(thread, name, args...); err == nil || !strings.Contains(err.Error(), "not administrator") {
			t.Errorf("THE POINT: %s's %s%q was answered %v, %v; want it refused as not administrator", who, name, args, value, err)
		}
	}
	// The paths, or domains, of the rows a call answers, sorted.
	answered := func(who string, thread *sl.Thread, name string, args ...string) string {
		t.Helper()
		value, err := call(thread, name, args...)
		if err != nil {
			t.Errorf("%s's %s%q was refused: %v", who, name, args, err)
			return ""
		}
		rows, _ := value.([]any)
		if row, ok := value.(map[string]any); ok {
			rows = []any{row}
		}
		var keys []string
		for _, row := range rows {
			r, _ := row.(map[string]any)
			key := fmt.Sprint(r["domain"])
			if path, ok := r["path"]; ok {
				key += fmt.Sprint(path)
			}
			if owner, ok := r["owner"]; ok && name == "delegation.list" {
				key += " " + fmt.Sprint(owner)
			}
			keys = append(keys, key)
		}
		slices.Sort(keys)
		return strings.Join(keys, ", ")
	}
	expect := func(who string, thread *sl.Thread, want string, name string, args ...string) {
		t.Helper()
		if got := answered(who, thread, name, args...); got != want {
			t.Errorf("THE POINT: %s's %s%q answered [%s], want [%s]", who, name, args, got, want)
		}
	}

	// Someone who neither runs nor holds a delegation on any domain.
	refused("a stranger", stranger, "get", "shop.example")
	refused("a stranger", stranger, "get", "missing.example")
	refused("a stranger", stranger, "lookup", "shop.example")
	refused("a stranger", stranger, "lookup", "www.missing.example")
	refused("a stranger", stranger, "route.get", "shop.example", "/blog")
	refused("a stranger", stranger, "route.get", "shop.example", "/nowhere")
	refused("a stranger", stranger, "route.list", "shop.example")
	refused("a stranger", stranger, "delegation.list", "shop.example", "")
	refused("a stranger", stranger, "delegation.list", "shop.example", "u-delegate")
	// Their own on a domain, which settings asks for before answering that
	// the domain is not theirs.
	expect("a stranger", stranger, "", "delegation.list", "shop.example", "u-stranger")
	expect("a stranger", stranger, "", "delegation.list", "", "")
	expect("a stranger", stranger, "", "delegation.list", "", "u-other")

	// A delegate of /blog, each call as settings' delegate pages make it.
	expect("the delegate", delegate, "shop.example/blog u-delegate", "delegation.list", "", "u-delegate")
	expect("the delegate", delegate, "shop.example/blog u-delegate", "delegation.list", "shop.example", "u-delegate")
	expect("the delegate", delegate, "shop.example", "get", "shop.example")
	expect("the delegate", delegate, "shop.example/blog, shop.example/blog/post", "route.list", "shop.example")
	expect("the delegate", delegate, "shop.example/blog/post", "route.get", "shop.example", "/blog/post")
	if value, err := call(delegate, "route.get", "shop.example", "/blog/new"); err != nil || value != nil {
		t.Errorf("THE POINT: the delegate's route.get of a free path under /blog answered %v, %v; want None", value, err)
	}
	expect("the delegate", delegate, "shop.example", "lookup", "SHOP.example.")
	// The rest of the domain, and other domains, are not the delegate's.
	expect("the delegate", delegate, "shop.example/blog u-delegate", "delegation.list", "shop.example", "")
	expect("the delegate", delegate, "", "delegation.list", "shop.example", "u-other")
	refused("the delegate", delegate, "route.get", "shop.example", "/shop")
	refused("the delegate", delegate, "route.get", "shop.example", "/")
	refused("the delegate", delegate, "get", "other.example")
	refused("the delegate", delegate, "lookup", "other.example")
	refused("the delegate", delegate, "route.list", "run.example")
	refused("the delegate", delegate, "delegation.list", "other.example", "")

	// Whoever the route over a domain's whole names runs it.
	expect("the runner", runner, "run.example", "get", "run.example")
	expect("the runner", runner, "run.example", "lookup", "run.example")
	expect("the runner", runner, "run.example/, run.example/news", "route.list", "run.example")
	expect("the runner", runner, "run.example/news", "route.get", "run.example", "/news")
	expect("the runner", runner, "run.example/news u-other", "delegation.list", "run.example", "")
	expect("the runner", runner, "run.example/news u-other", "delegation.list", "", "")
	refused("the runner", runner, "get", "shop.example")
	refused("the runner", runner, "route.list", "shop.example")

	// An administrator reads every domain, and is told of one there is not.
	expect("an administrator", administrator, "shop.example", "get", "shop.example")
	if value, err := call(administrator, "get", "shop.example"); err != nil {
		t.Errorf("an administrator's get was refused: %v", err)
	} else if row, _ := value.(map[string]any); row == nil || row["token"] == "" || row["token"] == nil {
		t.Errorf("an administrator's get answered no verification token: %v", value)
	}
	expect("an administrator", administrator, "shop.example/, shop.example/blog, shop.example/blog/post, shop.example/shop", "route.list", "shop.example")
	expect("an administrator", administrator, "other.example u-other, run.example/news u-other, shop.example/blog u-delegate, shop.example/shop u-other", "delegation.list", "", "")
	expect("an administrator", administrator, "shop.example/shop", "route.get", "shop.example", "/shop")
	for _, c := range [][]string{{"get", "missing.example"}, {"lookup", "www.missing.example"}, {"route.get", "shop.example", "/nowhere"}} {
		if value, err := call(administrator, c[0], c[1:]...); err != nil || value != nil {
			t.Errorf("an administrator's %s%q answered %v, %v; want None", c[0], c[1:], value, err)
		}
	}
}
