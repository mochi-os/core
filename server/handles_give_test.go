// Mochi server: handles an administrator gives
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
)

// create_give_test_env is create_handles_test_env with the server's domain
// and another registered, and users in each state a gift is refused for -
// carol suspended, dave closing his account, erin mid-restore - and frank, a
// second ordinary user. Answers alice, root and an app holding what the API
// asks of both.
func create_give_test_env(t *testing.T) (*User, *User, *App) {
	t.Helper()
	alice, root := create_handles_test_env(t)
	domains := db_open("db/domains.db")
	for _, name := range []string{"example.com", "other.example"} {
		domains.exec("insert or replace into domains (domain, verified, tls, created, updated) values (?, 1, 1, 1, 1)", name)
	}
	users := db_open("db/users.db")
	for _, u := range []struct {
		name      string
		status    string
		suspended int
	}{{"carol", "active", 1}, {"dave", "closing", 0}, {"erin", "pending-restore", 0}, {"frank", "active", 0}} {
		users.exec("insert into users (uid, username, role, status, suspended) values (?, ?, 'user', ?, ?)", "u-"+u.name, u.name+"@example.com", u.status, u.suspended)
		users.exec("insert into entities (id, fingerprint, user, class, name) values (?, ?, ?, 'person', ?)", "e-"+u.name, "fp-"+u.name, "u-"+u.name, u.name)
	}
	app := create_external_app("app1")
	for _, user := range []*User{alice, root} {
		for _, permission := range []string{"accounts/write", "server/read"} {
			permission_grant(user, app.id, permission)
		}
	}
	return alice, root, app
}

// handle_give_call calls mochi.handle.give as a user through an app, and
// answers what it returns.
func handle_give_call(t *testing.T, user *User, app *App, name string, domain string, recipient string) (map[string]any, error) {
	t.Helper()
	fn := sl.NewBuiltin("mochi.handle.give", api_handle_give)
	value, err := api_handle_give(create_test_thread(user, app), fn, sl.Tuple{sl.String(name), sl.String(domain), sl.String(recipient)}, nil)
	if err != nil {
		return nil, err
	}
	return sl_decode(value).(map[string]any), nil
}

// An administrator gives a handle to another user, who then holds it as if
// they had reserved it: it is in their list, on a domain they may not reserve
// on themselves and past a limit that leaves them none, and they release it.
func TestHandleGive(t *testing.T) {
	alice, root, app := create_give_test_env(t)
	setting_set("handles", "0")
	// other.example is frank's, a domain he runs, which alice may not reserve on.
	if _, err := route_create("other.example", "/", "app", "feeds", "", "u-frank", 0); err != nil {
		t.Fatalf("route: %v", err)
	}

	given, err := handle_give_call(t, root, app, " Gift ", "Other.Example", "Alice@Example.com")
	if err != nil {
		t.Fatalf("give: %v", err)
	}
	if given["given"] != true || given["reason"] != "" || given["name"] != "gift" || given["domain"] != "other.example" || given["user"] != "u-alice" || given["username"] != "alice@example.com" {
		t.Errorf("give answered %v", given)
	}
	held := handles_user("u-alice")
	if len(held) != 1 || held[0].Name != "gift" || held[0].Domain != "other.example" || held[0].Kind != "handle" || held[0].Parent != "" {
		t.Fatalf("THE POINT: the user holds %+v, want the handle given", held)
	}
	if len(handles_user("u-root")) != 0 {
		t.Error("the administrator holds the handle they gave")
	}
	// The domain would not have let her reserve it herself, and the limit,
	// which leaves her none, does not hold a second gift back.
	if _, _, reason := handle_available(alice, "other.example", "second", "handle"); reason != "domain" {
		t.Errorf("alice may reserve on other.example herself, got %q", reason)
	}
	if given, err := handle_give_call(t, root, app, "second", "example.com", "alice@example.com"); err != nil || given["given"] != true {
		t.Errorf("THE POINT: a second gift past the user's limit: %v, %v", given, err)
	}
	// A name under the handle may be given to her as its holder.
	if given, err := handle_give_call(t, root, app, "gift-news", "other.example", "alice@example.com"); err != nil || given["given"] != true || given["parent"] != "gift" {
		t.Errorf("a name under the handle given: %v, %v", given, err)
	}
	// She adds one herself too, on the domain she may not reserve on.
	if h, err := handle_reserve(alice, "other.example", "gift-blog", "handle"); err != nil || h == nil || h.Parent != "gift" {
		t.Errorf("THE POINT: the holder of a given handle adds a name under it: %+v, %v", h, err)
	}
	if err := handle_release(alice, "other.example", "gift"); err != nil {
		t.Fatalf("THE POINT: the holder releases the handle given: %v", err)
	}
	if handle_get("other.example", "gift") != nil || handle_get("other.example", "gift_news") != nil || handle_get("other.example", "gift_blog") != nil {
		t.Error("the released handle and the name under it are still held")
	}

	// The user named by uid as well as by username.
	if given, err := handle_give_call(t, root, app, "byuid", "example.com", "u-frank"); err != nil || given["given"] != true {
		t.Errorf("give by uid: %v, %v", given, err)
	}
	if h := handle_get("example.com", "byuid"); h == nil || h.User != "u-frank" {
		t.Errorf("the handle given by uid is held by %+v", h)
	}
}

// Only an administrator gives a handle, through an app holding accounts/write
// and server/read, on a server with networks.
func TestHandleGiveRefusesCaller(t *testing.T) {
	alice, root, app := create_give_test_env(t)

	if _, err := handle_give_call(t, alice, app, "mine", "example.com", "frank@example.com"); err == nil {
		t.Error("THE POINT: a user who is not an administrator gave a handle")
	}
	if handle_get("example.com", "mine") != nil {
		t.Error("the refused gift was made")
	}

	bare := create_external_app("app2")
	permission_grant(root, bare.id, "server/read")
	if _, err := handle_give_call(t, root, bare, "first", "example.com", "frank@example.com"); err == nil {
		t.Error("a handle was given through an app without accounts/write")
	}
	other := create_external_app("app3")
	permission_grant(root, other.id, "accounts/write")
	if _, err := handle_give_call(t, root, other, "second", "example.com", "frank@example.com"); err == nil {
		t.Error("a handle was given through an app without server/read")
	}

	networks_development = false
	if _, err := handle_give_call(t, root, app, "third", "example.com", "frank@example.com"); err == nil {
		t.Error("a handle was given on a server without networks")
	}
	for _, name := range []string{"first", "second", "third"} {
		if handle_get("example.com", name) != nil {
			t.Errorf("the refused gift %s was made", name)
		}
	}
}

// A gift is refused with the reason: for a user who is not there or may not
// hold one, and for a name the rules close to them.
func TestHandleGiveRefusals(t *testing.T) {
	_, root, app := create_give_test_env(t)
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	if given, err := handle_give_call(t, root, app, "gift", "example.com", "alice@example.com"); err != nil || given["given"] != true {
		t.Fatalf("give: %v, %v", given, err)
	}

	for _, c := range []struct {
		about, name, domain, user, reason string
	}{
		{"no such user", "fresha", "example.com", "nobody@example.com", "unknown"},
		{"no such uid", "freshb", "example.com", "u-nobody", "unknown"},
		{"no user named", "freshc", "example.com", "", "unknown"},
		{"a suspended user", "freshd", "example.com", "carol@example.com", "suspended"},
		{"a user closing their account", "freshe", "example.com", "dave@example.com", "inactive"},
		{"a user mid-restore", "freshf", "example.com", "erin@example.com", "inactive"},
		{"no domain", "freshg", "", "alice@example.com", "domain"},
		{"a domain not registered", "freshh", "nowhere.example", "alice@example.com", "domain"},
		{"a malformed name", "Bad Name", "example.com", "alice@example.com", "invalid"},
		{"a name closed to everyone", "www", "example.com", "alice@example.com", "blocked"},
		{"a protected name for a user", "admin", "example.com", "alice@example.com", "protected"},
		{"a name someone holds", "rooty", "example.com", "alice@example.com", "taken"},
		{"a name the user holds", "gift", "example.com", "alice@example.com", "taken"},
		{"a name under someone else's handle", "gift_news", "example.com", "frank@example.com", "parent"},
		{"a name under no handle", "nobody_news", "example.com", "alice@example.com", "parent"},
	} {
		given, err := handle_give_call(t, root, app, c.name, c.domain, c.user)
		if err != nil {
			t.Errorf("%s: %v", c.about, err)
			continue
		}
		if given["given"] != false || given["reason"] != c.reason {
			t.Errorf("THE POINT: %s answered %v, want reason %s", c.about, given, c.reason)
		}
		if h := handle_get(strings.ToLower(c.domain), handle_normalise(c.name)); h != nil && h.User != "u-root" && h.Name != "gift" {
			t.Errorf("%s: the refused gift was made: %+v", c.about, h)
		}
	}
	if n := len(handles_user("u-frank")); n != 0 {
		t.Errorf("frank holds %d names after refusals", n)
	}

	// What the rules close to a user they open to an administrator, as they
	// would to the administrator reserving it: a protected name, and a name
	// under someone else's handle.
	if given, err := handle_give_call(t, root, app, "admin", "example.com", "root@example.com"); err != nil || given["given"] != true {
		t.Errorf("a protected name given to an administrator: %v, %v", given, err)
	}
	if given, err := handle_give_call(t, root, app, "gift_news", "example.com", "alice@example.com"); err != nil || given["given"] != true {
		t.Errorf("a name under the user's own handle: %v, %v", given, err)
	}
}

// A gift judges the user as they stand under the lock their reservations are
// made under, not as they were read before it: one suspended, closing their
// account or deleted since is refused.
func TestHandleGiveRereadsTheUser(t *testing.T) {
	_, root, _ := create_give_test_env(t)
	users := db_open("db/users.db")
	for _, c := range []struct {
		about, name, change, reason string
	}{
		{"suspended since", "latea", "update users set suspended=1 where uid='u-frank'", "suspended"},
		{"closing since", "lateb", "update users set suspended=0, status='closing' where uid='u-frank'", "inactive"},
		{"deleted since", "latec", "delete from users where uid='u-frank'", "unknown"},
	} {
		read := &User{UID: "u-frank", Username: "frank@example.com", Role: "user", Status: "active"}
		users.exec(c.change)
		h, reason, err := handle_give(root, read, "example.com", c.name)
		if err != nil || h != nil || reason != c.reason {
			t.Errorf("THE POINT: a gift to a user %s = %+v, %q, %v; want refused as %s", c.about, h, reason, err, c.reason)
		}
		if held := handle_get("example.com", c.name); held != nil {
			t.Errorf("THE POINT: the gift to a user %s was made: %+v", c.about, held)
		}
	}
}
