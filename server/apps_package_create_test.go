// Mochi server: an app installed from a file under an entity core makes for
// it. mochi.app.package.create makes the private entity and records it as the
// install's own; mochi.app.remove deletes it with the app. An entity core did
// not make - a publisher's own app, an install before the record existed -
// stays with its owner.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/zip"
	"os"
	"path/filepath"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// package_create_setup is package_install_setup with the directory table an
// entity's deletion withdraws from, and a short removal grace.
func package_create_setup(t *testing.T) (*sl.Thread, *User, *App) {
	t.Helper()
	thread, user, caller, _ := package_install_setup(t)
	setup_directory_test_schema()
	saved := apps_removal_grace
	apps_removal_grace = 10 * time.Millisecond
	t.Cleanup(func() { apps_removal_grace = saved })
	return thread, user, caller
}

// package_create_call calls mochi.app.package.create and decodes its answer.
func package_create_call(thread *sl.Thread, file string) (map[string]any, error) {
	fn := sl.NewBuiltin("mochi.app.package.create", api_app_package_create)
	value, err := api_app_package_create(thread, fn, sl.Tuple{sl.String(file)}, nil)
	if err != nil {
		return nil, err
	}
	answer, _ := sl_decode(value).(map[string]any)
	return answer, nil
}

// package_entity reads an entity row, or nil when there is none.
func package_entity(id string) *Entity {
	var e Entity
	if db_open("db/users.db").scan(&e, "select * from entities where id=?", id) {
		return &e
	}
	return nil
}

// package_forget unregisters an app a test installed.
func package_forget(t *testing.T, id string) {
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, id)
		apps_lock.Unlock()
	})
}

// The point: the entity a file install makes is the install's own, so removing
// the app takes it too.
func TestPackageCreateMakesTheEntityAndRemoveDeletesIt(t *testing.T) {
	thread, user, caller := package_create_setup(t)
	package_install_zip(t, api_file_path(user, caller, "made.zip"), "1.0.0", `"made"`)

	answer, err := package_create_call(thread, "made.zip")
	if err != nil {
		t.Fatalf("create: %v", err)
	}
	id, _ := answer["id"].(string)
	package_forget(t, id)
	if answer["version"] != "1.0.0" {
		t.Errorf("create answered version %v, want 1.0.0", answer["version"])
	}
	e := package_entity(id)
	if e == nil {
		t.Fatalf("THE POINT: no entity row for the app create installed under %q", id)
	}
	if e.Class != "app" || e.Privacy != "private" || e.User != user.UID || e.Name != "intruder" {
		t.Errorf("the entity is class %q, privacy %q, owner %q, name %q; want app, private, %q, the package's name", e.Class, e.Privacy, e.User, e.Name, user.UID)
	}
	if n := db_apps().integer("select count(*) from entities where app=?", id); n != 1 {
		t.Fatalf("THE POINT: apps.db records %d entities for the app, want 1", n)
	}
	if app_by_id(id) == nil {
		t.Fatal("the app is not registered after create")
	}

	if answer, err := remove_call(user, id); err != nil || answer != sl.True {
		t.Fatalf("remove answered %v %v, want True", answer, err)
	}
	if package_entity(id) != nil {
		t.Error("THE POINT: the removal left the entity core made for the app")
	}
	if n := db_apps().integer("select count(*) from entities where app=?", id); n != 0 {
		t.Errorf("apps.db still records the removed app's entity (%d rows)", n)
	}
}

// An entity core did not make stays when its app goes: a publisher's own app,
// or an install from before the record, whose entity its owner made.
func TestRemoveKeepsAnEntityCoreDidNotMake(t *testing.T) {
	thread, user, caller := package_create_setup(t)
	e, err := entity_create(user, "app", "Kept", "private", "")
	if err != nil {
		t.Fatalf("entity: %v", err)
	}
	package_install_zip(t, api_file_path(user, caller, "kept.zip"), "1.0.0", `"kept"`)
	if err := package_install_call(t, thread, e.ID, "kept.zip"); err != nil {
		t.Fatalf("install: %v", err)
	}
	package_forget(t, e.ID)

	if answer, err := remove_call(user, e.ID); err != nil || answer != sl.True {
		t.Fatalf("remove answered %v %v, want True", answer, err)
	}
	if package_entity(e.ID) == nil {
		t.Error("THE POINT: the removal deleted an entity core did not make")
	}
}

// A package that cannot be installed leaves no entity behind.
func TestPackageCreateLeavesNoEntityWhenTheInstallFails(t *testing.T) {
	thread, user, caller := package_create_setup(t)
	path := api_file_path(user, caller, "broken.zip")
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := zip.NewWriter(f)
	entry, _ := w.Create("app.json")
	// Readable, so the name is found and the entity made, but it names a
	// Starlark file the package does not carry, so the install refuses it.
	entry.Write([]byte(`{"version": "1.0.0", "label": "broken", "architecture": {"engine": "starlark", "version": 4}, "execute": ["missing.star"]}`))
	w.Close()
	f.Close()

	if _, err := package_create_call(thread, "broken.zip"); err == nil {
		t.Fatal("CONTROL: create installed a package naming a file it does not carry")
	}
	if n := db_open("db/users.db").integer("select count(*) from entities where class='app'"); n != 0 {
		t.Errorf("THE POINT: a failed install left %d app entities", n)
	}
	if n := db_apps().integer("select count(*) from entities"); n != 0 {
		t.Errorf("a failed install left %d entity records", n)
	}
}
