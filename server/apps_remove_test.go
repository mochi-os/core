// Mochi server: removing an installed app. Every version is unregistered, the
// rows naming the app in apps.db and in each user's bindings go, the paths it
// held pass to the app next in line, and its directory is deleted once the
// requests already running in it have had their time.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// remove_call calls mochi.app.remove as user, from an app holding apps/write.
func remove_call(user *User, id string) (sl.Value, error) {
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", user)
	thread.SetLocal("app", &App{id: "apps", internal: &AppVersion{Version: "1.0"}})
	fn := sl.NewBuiltin("mochi.app.remove", api_app_remove)
	return api_app_remove(thread, fn, sl.Tuple{sl.String(id)}, nil)
}

// remove_get calls mochi.app.get for id.
func remove_get(t *testing.T, id string) map[string]any {
	t.Helper()
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: "u1", Username: "user1@example.com"})
	thread.SetLocal("app", &App{id: "apps", internal: &AppVersion{Version: "1.0"}})
	value, err := api_app_get(thread, sl.NewBuiltin("mochi.app.get", api_app_get), sl.Tuple{sl.String(id)}, nil)
	if err != nil {
		t.Fatalf("mochi.app.get: %v", err)
	}
	result, _ := sl_decode(value).(map[string]any)
	return result
}

// remove_rows counts the rows naming id in each of a database's tables.
func remove_rows(db *DB, id string, tables ...string) map[string]int {
	counts := map[string]int{}
	for _, table := range tables {
		if n := db.integer("select count(*) from "+table+" where app=?", id); n > 0 {
			counts[table] = n
		}
	}
	return counts
}

func TestRemoveAnApp(t *testing.T) {
	create_test_routing_env(t)
	saved := apps_removal_grace
	apps_removal_grace = 50 * time.Millisecond
	t.Cleanup(func() { apps_removal_grace = saved })

	const removed = "1RemovedAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXX"
	const next = "1NextAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXXXX"
	paths_installed(t, removed, 100, "thing")
	paths_installed(t, next, 200, "thing")
	paths_restart(t)
	if got := paths_served(t, next); !slices.Equal(got, []string{fingerprint(next)}) {
		t.Fatalf("CONTROL: the app installed second serves %v before the removal", got)
	}

	a := app_by_id(removed)
	a.set_default_version("1.0", "", "")
	app_published_record(removed, map[string]string{"production": "1.0"}, "production", "1.0")
	apps_class_set("klass", removed)
	apps_service_set("svc", removed)
	apps_path_set("thing", removed)
	user := &User{UID: "u1", Username: "user1@example.com"}
	user.set_app_version(removed, "1.0", "production")
	user.set_class_app("klass", removed)
	user.set_service_app("svc", removed)
	user.set_path_app("thing", removed)

	answer, err := remove_call(&User{UID: "u2", Username: "user2@example.com", Role: "administrator"}, removed)
	if err != nil || answer != sl.True {
		t.Fatalf("THE POINT: the removal answered %v %v, want True", answer, err)
	}

	if app_by_id(removed) != nil {
		t.Error("THE POINT: the app is still registered")
	}
	if got := remove_rows(db_apps(), removed, "versions", "tracks", "published", "classes", "services", "paths", "apps"); len(got) > 0 {
		t.Errorf("THE POINT: apps.db still names the removed app: %v", got)
	}
	bindings := db_user(user, "user")
	got := remove_rows(bindings, removed, "versions", "classes", "services", "paths")
	bindings.close()
	if len(got) > 0 {
		t.Errorf("THE POINT: the user's bindings still name the removed app: %v", got)
	}
	if got := paths_served(t, next); !slices.Equal(got, []string{"thing"}) {
		t.Errorf("THE POINT: the app next in line serves %v, want the path the removed app held", got)
	}
	if a := app_for_path(user, "thing"); a == nil || a.id != next {
		t.Errorf("the path opens %v for the user, want the app next in line", a)
	}

	directory := filepath.Join(data_dir, "apps", removed)
	deadline := time.Now().Add(5 * time.Second)
	for file_exists(directory) && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if file_exists(directory) {
		t.Error("THE POINT: the removed app's directory outlived the grace")
	}
	if !file_exists(filepath.Join(data_dir, "apps", next, "1.0", "app.json")) {
		t.Error("another app's directory was deleted")
	}

	if answer, err := remove_call(&User{UID: "u2", Username: "user2@example.com", Role: "administrator"}, removed); err != nil || answer != sl.False {
		t.Errorf("removing an app no longer installed answered %v %v, want False", answer, err)
	}
}

// A default app, a development app and a caller who is no administrator are
// refused, and nothing is removed.
func TestRemoveRefuses(t *testing.T) {
	create_test_routing_env(t)
	administrator := &User{UID: "u2", Username: "user2@example.com", Role: "administrator"}
	login := apps_default[0].ID
	paths_installed(t, login, 100, "login")
	const other = "1OtherAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXXX"
	paths_installed(t, other, 200, "other")
	paths_restart(t)
	development := &AppVersion{Version: "1.0"}
	apps["notes"] = &App{id: "notes", development: true, versions: map[string]*AppVersion{"1.0": development}, latest: development}

	if _, err := remove_call(administrator, login); err == nil {
		t.Error("THE POINT: a default app was removed")
	}
	if _, err := remove_call(administrator, "notes"); err == nil {
		t.Error("a development app was removed")
	}
	if _, err := remove_call(&User{UID: "u1", Username: "user1@example.com", Role: "user"}, other); err == nil {
		t.Error("a user who is no administrator removed an app")
	}
	for _, id := range []string{login, "notes", other} {
		if app_by_id(id) == nil {
			t.Errorf("app %s was removed by a refused call", id)
		}
	}
	if !file_exists(filepath.Join(data_dir, "apps", login, "1.0")) {
		t.Error("the default app's directory went")
	}

	// mochi.app.get says which apps are default ones, which the Apps app
	// offers no removal for.
	if got := remove_get(t, login); got["default"] != true {
		t.Errorf("THE POINT: mochi.app.get gives Login default %v, want True", got["default"])
	}
	if got := remove_get(t, other); got["default"] != false {
		t.Errorf("mochi.app.get gives another app default %v, want False", got["default"])
	}
}

// A version reinstalled during the grace keeps its directory.
func TestRemoveLeavesAReinstallInTheGrace(t *testing.T) {
	create_test_routing_env(t)
	saved := apps_removal_grace
	apps_removal_grace = 200 * time.Millisecond
	t.Cleanup(func() { apps_removal_grace = saved })
	const id = "1ReinstalledAppEntityIdentifierXXXXXXXXXXXXXXXXXXX"
	paths_installed(t, id, 100, "again")
	paths_restart(t)
	if !app_remove(app_by_id(id)) {
		t.Fatal("the removal failed")
	}
	directory := filepath.Join(data_dir, "apps", id, "1.0")
	if err := os.RemoveAll(directory); err != nil {
		t.Fatal(err)
	}
	paths_installed(t, id, 300, "again")

	time.Sleep(time.Second)
	if !file_exists(filepath.Join(directory, "app.json")) {
		t.Error("THE POINT: the delayed delete removed a version installed again during its grace")
	}
}
