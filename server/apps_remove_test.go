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
	// What the user granted the app, revoked from it and its setup record,
	// beside a grant to another app.
	grants := db_user(user, "user")
	grants.permissions_upsert(removed, "url", "example.org", 1)
	grants.permissions_upsert(removed, "groups/read", "", 0)
	grants.permissions_upsert(next, "url", "example.org", 1)
	grants.exec("replace into apps (app, setup) values (?, ?)", removed, 7)
	grants.close()
	// A second user whose file refuses the deletes: the first user's rows
	// still go, and the removal still finishes.
	refused := &User{UID: "u2", Username: "user2@example.com"}
	refused.set_app_version(removed, "1.0", "production")
	refusing := db_user(refused, "user")
	refusing.exec("create trigger refuse before delete on versions begin select raise(fail, 'refused'); end")
	refusing.close()

	answer, err := remove_call(&User{UID: "u2", Username: "user2@example.com", Role: "administrator"}, removed)
	if err != nil || answer != sl.True {
		t.Fatalf("THE POINT: the removal answered %v %v, want True", answer, err)
	}
	grants = db_user(user, "user")
	left := remove_rows(grants, removed, "permissions", "apps")
	kept := remove_rows(grants, next, "permissions")
	grants.close()
	if len(left) > 0 {
		t.Errorf("THE POINT: the user's permissions and setup for the removed app outlived it: %v", left)
	}
	if kept["permissions"] != 1 {
		t.Errorf("the user's grant to another app went with the removal: %v", kept)
	}
	refusing = db_user(refused, "user")
	if got := remove_rows(refusing, removed, "versions"); got["versions"] != 1 {
		t.Errorf("CONTROL: the refusing file's binding was deleted: %v", got)
	}
	refusing.close()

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
	for left, _ := filepath.Glob(filepath.Join(apps_removed(), "*")); len(left) > 0 && time.Now().Before(deadline); left, _ = filepath.Glob(filepath.Join(apps_removed(), "*")) {
		time.Sleep(20 * time.Millisecond)
	}
	if left, _ := filepath.Glob(filepath.Join(apps_removed(), "*")); len(left) > 0 {
		t.Errorf("the removed app's files outlived the grace: %v", left)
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

// A removal holds across a restart inside the grace: the app's directory has
// left apps/ at once, so neither the loader nor the daily pass's listing finds
// it, and the start empties the removal area the grace was left to delete.
func TestRemoveSurvivesARestart(t *testing.T) {
	create_test_routing_env(t)
	saved := apps_removal_grace
	apps_removal_grace = time.Hour
	t.Cleanup(func() { apps_removal_grace = saved })
	saved_directory := dev_apps_dir
	dev_apps_dir = ""
	t.Cleanup(func() { dev_apps_dir = saved_directory })

	const removed = "1RestartedAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXX"
	const kept = "1KeptAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXXXX"
	paths_installed(t, removed, 100, "gone")
	paths_installed(t, kept, 200, "kept")
	paths_restart(t)
	if !app_remove(app_by_id(removed)) {
		t.Fatal("the removal failed")
	}

	if file_exists(filepath.Join(data_dir, "apps", removed)) {
		t.Error("THE POINT: the removed app's directory is still under apps/")
	}
	moved, _ := filepath.Glob(filepath.Join(apps_removed(), "*", removed, "1.0", "app.json"))
	if len(moved) != 1 {
		t.Errorf("the removed app's files are not in the removal area for its grace: %v", moved)
	}
	ids, _ := file_list(apps_dir())
	for _, id := range ids {
		if id == removed || (id != kept && valid(id, "entity")) {
			t.Errorf("THE POINT: the daily pass would check %q again", id)
		}
	}

	apps_lock.Lock()
	apps = map[string]*App{}
	apps_lock.Unlock()
	resolution_invalidate()
	apps_start()
	if app_by_id(removed) != nil {
		t.Error("THE POINT: a restart in the grace loaded the removed app again")
	}
	if app_by_id(kept) == nil {
		t.Error("the restart did not load the app that was kept")
	}
	if file_exists(apps_removed()) {
		t.Error("the start left the removal area for a grace no request is in")
	}
}

// A removal that finds a version installed since it unregistered the app moves
// only the versions it recorded, and leaves the new install in place.
func TestRemoveMovesOnlyTheVersionsItRecorded(t *testing.T) {
	test_data_directory(t)
	const id = "1RecordedAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXX"
	path := filepath.Join(data_dir, "apps", id)
	for _, version := range []string{"1.0", "2.0"} {
		if err := os.MkdirAll(filepath.Join(path, version), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := app_version_mark(filepath.Join(path, version)); err != nil {
			t.Fatal(err)
		}
	}
	dirs := app_version_directories(id, []string{"1.0", "2.0"})
	if err := app_version_mark(filepath.Join(path, "2.0")); err != nil {
		t.Fatal(err)
	}

	area := app_directory_remove(path, dirs)
	if area == "" || !file_exists(filepath.Join(area, id, "1.0")) {
		t.Errorf("the recorded version was not moved into %q", area)
	}
	if file_exists(filepath.Join(path, "1.0")) {
		t.Error("the recorded version is still in place")
	}
	if !file_exists(filepath.Join(path, "2.0")) {
		t.Error("THE POINT: a version installed since the removal was moved away")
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
