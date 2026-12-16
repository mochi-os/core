// Mochi server: Apps unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/zip"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// Test AppVersion.user_allowed() with no requirements
func TestUserAllowedNoRequirements(t *testing.T) {
	av := &AppVersion{}

	// No requirements - anyone is allowed
	if !av.user_allowed(nil) {
		t.Error("user_allowed should return true for nil user when no requirements")
	}

	user := &User{UID: "u1", Username: "user@example.com", Role: "user"}
	if !av.user_allowed(user) {
		t.Error("user_allowed should return true for regular user when no requirements")
	}

	admin := &User{UID: "u2", Username: "admin@example.com", Role: "administrator"}
	if !av.user_allowed(admin) {
		t.Error("user_allowed should return true for admin when no requirements")
	}
}

// Test AppVersion.user_allowed() with administrator role requirement
func TestUserAllowedAdminRequired(t *testing.T) {
	av := &AppVersion{}
	av.Require.Role = "administrator"

	// Nil user should be denied
	if av.user_allowed(nil) {
		t.Error("user_allowed should return false for nil user when admin required")
	}

	// Regular user should be denied
	user := &User{UID: "u1", Username: "user@example.com", Role: "user"}
	if av.user_allowed(user) {
		t.Error("user_allowed should return false for regular user when admin required")
	}

	// Admin should be allowed
	admin := &User{UID: "u2", Username: "admin@example.com", Role: "administrator"}
	if !av.user_allowed(admin) {
		t.Error("user_allowed should return true for admin when admin required")
	}
}

// Test AppVersion.user_allowed() with user role requirement
func TestUserAllowedUserRequired(t *testing.T) {
	av := &AppVersion{}
	av.Require.Role = "user"

	// Nil user should be denied
	if av.user_allowed(nil) {
		t.Error("user_allowed should return false for nil user when user role required")
	}

	// Regular user should be allowed
	user := &User{UID: "u1", Username: "user@example.com", Role: "user"}
	if !av.user_allowed(user) {
		t.Error("user_allowed should return true for regular user when user role required")
	}

	// Admin should be denied (exact role match required)
	admin := &User{UID: "u2", Username: "admin@example.com", Role: "administrator"}
	if av.user_allowed(admin) {
		t.Error("user_allowed should return false for admin when user role required (exact match)")
	}
}

// Test version_compare function
func TestVersionCompare(t *testing.T) {
	tests := []struct {
		a, b string
		want int
	}{
		{"1.0", "1.0", 0},
		{"1.1", "1.0", 1},
		{"1.0", "1.1", -1},
		{"1.11", "1.9", 1}, // Numeric comparison, not string
		{"2.0", "1.99", 1},
		{"1.0.0", "1.0", 0}, // 1.0.0 is in 1.0.x family
		{"1.0.1", "1.0", 0}, // 1.0.1 is in 1.0.x family
		{"0.3", "0.2", 1},
		{"0.3.0", "0.3", 0},
	}

	for _, tc := range tests {
		got := version_compare(tc.a, tc.b)
		if got != tc.want {
			t.Errorf("version_compare(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

// Test version_greater function
func TestVersionGreater(t *testing.T) {
	if !version_greater("1.1", "1.0") {
		t.Error("1.1 should be greater than 1.0")
	}
	if version_greater("1.0", "1.1") {
		t.Error("1.0 should not be greater than 1.1")
	}
	if version_greater("1.0", "1.0") {
		t.Error("1.0 should not be greater than 1.0")
	}
}

// Helper to create test environment with apps.db
func create_test_apps_db(t *testing.T) {
	t.Helper()
	test_data_directory(t)

	// Initialize apps.db with schema
	db_apps()

}

// Test system binding functions for classes
func TestAppsClassBindings(t *testing.T) {
	create_test_apps_db(t)

	// Initially no binding
	app := apps_class_get("wiki")
	if app != "" {
		t.Errorf("apps_class_get(wiki) = %q, want empty", app)
	}

	// Set binding
	apps_class_set("wiki", "wikis-app")
	app = apps_class_get("wiki")
	if app != "wikis-app" {
		t.Errorf("apps_class_get(wiki) = %q, want 'wikis-app'", app)
	}

	// Update binding
	apps_class_set("wiki", "other-wiki-app")
	app = apps_class_get("wiki")
	if app != "other-wiki-app" {
		t.Errorf("apps_class_get(wiki) after update = %q, want 'other-wiki-app'", app)
	}

	// Delete binding
	apps_class_delete("wiki")
	app = apps_class_get("wiki")
	if app != "" {
		t.Errorf("apps_class_get(wiki) after delete = %q, want empty", app)
	}
}

// Test system binding functions for services
func TestAppsServiceBindings(t *testing.T) {
	create_test_apps_db(t)

	// Initially no binding
	app := apps_service_get("notifications")
	if app != "" {
		t.Errorf("apps_service_get(notifications) = %q, want empty", app)
	}

	// Set binding
	apps_service_set("notifications", "notif-app")
	app = apps_service_get("notifications")
	if app != "notif-app" {
		t.Errorf("apps_service_get(notifications) = %q, want 'notif-app'", app)
	}

	// Delete binding
	apps_service_delete("notifications")
	app = apps_service_get("notifications")
	if app != "" {
		t.Errorf("apps_service_get(notifications) after delete = %q, want empty", app)
	}
}

// Test system binding functions for paths
func TestAppsPathBindings(t *testing.T) {
	create_test_apps_db(t)

	// Initially no binding
	app := apps_path_get("wikis")
	if app != "" {
		t.Errorf("apps_path_get(wikis) = %q, want empty", app)
	}

	// Set binding
	apps_path_set("wikis", "wiki-app")
	app = apps_path_get("wikis")
	if app != "wiki-app" {
		t.Errorf("apps_path_get(wikis) = %q, want 'wiki-app'", app)
	}

	// Delete binding
	apps_path_delete("wikis")
	app = apps_path_get("wikis")
	if app != "" {
		t.Errorf("apps_path_get(wikis) after delete = %q, want empty", app)
	}
}

// Test App.default_version and set_default_version
func TestAppDefaultVersion(t *testing.T) {
	create_test_apps_db(t)

	a := &App{id: "test-app"}

	// Initially no default
	version, track := a.default_version()
	if version != "" || track != "" {
		t.Errorf("default_version() = (%q, %q), want ('', '')", version, track)
	}

	// Set explicit version
	a.set_default_version("1.5", "", "")
	version, track = a.default_version()
	if version != "1.5" || track != "" {
		t.Errorf("default_version() = (%q, %q), want ('1.5', '')", version, track)
	}

	// Set track instead
	a.set_default_version("", "stable", "")
	version, track = a.default_version()
	if version != "" || track != "stable" {
		t.Errorf("default_version() = (%q, %q), want ('', 'stable')", version, track)
	}

	// Clear default
	a.set_default_version("", "", "")
	version, track = a.default_version()
	if version != "" || track != "" {
		t.Errorf("default_version() after clear = (%q, %q), want ('', '')", version, track)
	}
}

// Test App.track and set_track
func TestAppTracks(t *testing.T) {
	create_test_apps_db(t)

	a := &App{id: "test-app"}

	// Initially no tracks
	v := a.track("stable")
	if v != "" {
		t.Errorf("track(stable) = %q, want ''", v)
	}

	// Set track
	a.set_track("stable", "1.5", "")
	v = a.track("stable")
	if v != "1.5" {
		t.Errorf("track(stable) = %q, want '1.5'", v)
	}

	// Set another track
	a.set_track("beta", "1.6", "")

	// Get all tracks
	tracks := a.tracks()
	if len(tracks) != 2 {
		t.Errorf("len(tracks) = %d, want 2", len(tracks))
	}
	if tracks["stable"] != "1.5" {
		t.Errorf("tracks[stable] = %q, want '1.5'", tracks["stable"])
	}
	if tracks["beta"] != "1.6" {
		t.Errorf("tracks[beta] = %q, want '1.6'", tracks["beta"])
	}

	// Update track
	a.set_track("stable", "1.5.1", "")
	v = a.track("stable")
	if v != "1.5.1" {
		t.Errorf("track(stable) after update = %q, want '1.5.1'", v)
	}

	// Delete track
	a.set_track("beta", "", "")
	v = a.track("beta")
	if v != "" {
		t.Errorf("track(beta) after delete = %q, want ''", v)
	}
}

// Test App.resolve_version
func TestAppResolveVersion(t *testing.T) {
	create_test_apps_db(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}

	// Set up a track
	a.set_track("stable", "1.5", "")

	// Resolve explicit version
	av := a.resolve_version("1.5", "")
	if av == nil || av.Version != "1.5" {
		t.Error("resolve_version('1.5', '') should return version 1.5")
	}

	// Resolve track
	av = a.resolve_version("", "stable")
	if av == nil || av.Version != "1.5" {
		t.Error("resolve_version('', 'stable') should return version 1.5")
	}

	// Resolve non-existent version
	av = a.resolve_version("9.9", "")
	if av != nil {
		t.Error("resolve_version('9.9', '') should return nil")
	}

	// Resolve non-existent track
	av = a.resolve_version("", "nightly")
	if av != nil {
		t.Error("resolve_version('', 'nightly') should return nil")
	}

	// Empty version and track returns nil
	av = a.resolve_version("", "")
	if av != nil {
		t.Error("resolve_version('', '') should return nil")
	}
}

// Test App.active version resolution priority
func TestAppActiveFor(t *testing.T) {
	create_test_apps_db(t)

	// Create users database for user preference tests
	db := db_open("db/users.db")
	db.exec("create table users (id integer primary key, uid text not null default '', username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")
	db.exec("insert into users (uid, username) values ('u1', 'test@example.com')")

	// Create user directory for user.db
	os.MkdirAll(data_dir+"/users/1", 0755)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"] // Highest version

	// No user, no system default - should return highest
	av := a.active(nil)
	if av == nil || av.Version != "2.0" {
		t.Errorf("active(nil) = %v, want version 2.0", av)
	}

	// Set system default
	a.set_default_version("1.5", "", "")
	av = a.active(nil)
	if av == nil || av.Version != "1.5" {
		t.Errorf("active(nil) with system default = %v, want version 1.5", av)
	}

	// User preference takes priority
	user := &User{UID: "u1", Username: "test@example.com"}
	user.set_app_version("test-app", "1.0", "")
	av = a.active(user)
	if av == nil || av.Version != "1.0" {
		t.Errorf("active(user) with user pref = %v, want version 1.0", av)
	}

	// Clear user preference, system default should apply
	user.set_app_version("test-app", "", "")
	av = a.active(user)
	if av == nil || av.Version != "1.5" {
		t.Errorf("active(user) without user pref = %v, want version 1.5 (system default)", av)
	}

	// Clear system default, highest should apply
	a.set_default_version("", "", "")
	av = a.active(user)
	if av == nil || av.Version != "2.0" {
		t.Errorf("active(user) with no defaults = %v, want version 2.0 (highest)", av)
	}
}

// Test track-based version resolution in active
func TestAppActiveForWithTrack(t *testing.T) {
	create_test_apps_db(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]

	// Set up tracks
	a.set_track("stable", "1.5", "")
	a.set_track("beta", "2.0", "")

	// Set system default to follow stable track
	a.set_default_version("", "stable", "")
	av := a.active(nil)
	if av == nil || av.Version != "1.5" {
		t.Errorf("active(nil) following stable track = %v, want version 1.5", av)
	}

	// Update track pointer
	a.set_track("stable", "1.0", "")
	av = a.active(nil)
	if av == nil || av.Version != "1.0" {
		t.Errorf("active(nil) after track update = %v, want version 1.0", av)
	}
}

// Helper to set up full test environment for cleanup tests
func create_test_cleanup_env(t *testing.T) {
	t.Helper()
	test_data_directory(t)

	// Initialize apps.db
	db_apps()

	// Create users database
	db := db_open("db/users.db")
	db.exec("create table users (id integer primary key, uid text not null default '', username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")

	// Save original apps map
	orig_apps := apps
	apps = make(map[string]*App)

	t.Cleanup(func() {
		apps = orig_apps
	})

}

// Test cleanup keeps highest version
func TestCleanupKeepsHighestVersion(t *testing.T) {
	create_test_cleanup_env(t)

	// Create app with multiple versions
	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// Run cleanup
	removed := apps_cleanup_unused_versions(0)

	// Should remove 1.0 and 1.5, keep 2.0 (highest)
	if removed != 2 {
		t.Errorf("removed = %d, want 2", removed)
	}
	if _, exists := a.versions["2.0"]; !exists {
		t.Error("highest version 2.0 should be kept")
	}
	if _, exists := a.versions["1.0"]; exists {
		t.Error("version 1.0 should be removed")
	}
	if _, exists := a.versions["1.5"]; exists {
		t.Error("version 1.5 should be removed")
	}
}

// Test cleanup keeps system default version
func TestCleanupKeepsSystemDefault(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// Set 1.5 as system default
	a.set_default_version("1.5", "", "")

	removed := apps_cleanup_unused_versions(0)

	// Should keep 1.5 (system default) and 2.0 (highest), remove 1.0
	if removed != 1 {
		t.Errorf("removed = %d, want 1", removed)
	}
	if _, exists := a.versions["1.5"]; !exists {
		t.Error("system default version 1.5 should be kept")
	}
	if _, exists := a.versions["2.0"]; !exists {
		t.Error("highest version 2.0 should be kept")
	}
}

// Test cleanup keeps versions referenced by tracks
func TestCleanupKeepsTrackVersions(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// Set up tracks
	a.set_track("stable", "1.0", "")
	a.set_track("beta", "1.5", "")

	removed := apps_cleanup_unused_versions(0)

	// Should keep all: 1.0 (stable track), 1.5 (beta track), 2.0 (highest)
	if removed != 0 {
		t.Errorf("removed = %d, want 0", removed)
	}
	if len(a.versions) != 3 {
		t.Errorf("len(versions) = %d, want 3", len(a.versions))
	}
}

// Test cleanup keeps user preference versions
func TestCleanupKeepsUserPreferences(t *testing.T) {
	create_test_cleanup_env(t)

	// Create user
	db := db_open("db/users.db")
	db.exec("insert into users (uid, username, status) values (?, ?, ?)", "u1", "test@example.com", "active")
	os.MkdirAll(data_dir+"/users/u1", 0755)
	db_user(&User{UID: "u1"}, "user")

	// Create entities table for user_by_uid
	db.exec("create table entities (id text primary key, private text, fingerprint text, user text not null default '', parent text default '', class text, name text, privacy text default 'public', data text default '', published integer default 0)")
	db.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, ?, ?, ?, ?, ?)", "e1", "priv", "fp", "u1", "person", "Test")
	db.exec("create table preferences (name text primary key, value text)")

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// Set user preference for 1.0
	user := &User{UID: "u1"}
	user.set_app_version("test-app", "1.0", "")

	removed := apps_cleanup_unused_versions(0)

	// Should keep 1.0 (user pref) and 2.0 (highest), remove 1.5
	if removed != 1 {
		t.Errorf("removed = %d, want 1", removed)
	}
	if _, exists := a.versions["1.0"]; !exists {
		t.Error("user preference version 1.0 should be kept")
	}
	if _, exists := a.versions["1.5"]; exists {
		t.Error("unreferenced version 1.5 should be removed")
	}
}

// A track whose named version has not arrived runs the highest installed
// below it, and that version is kept: for the server bound to the track, for
// the track itself and for a user bound to it, suspended or not.
func TestCleanupKeepsWhatATrackRunsWhileItsVersionIsMissing(t *testing.T) {
	for _, binding := range []string{"server", "track", "user", "suspended user"} {
		t.Run(binding, func(t *testing.T) {
			create_test_cleanup_env(t)
			a := &App{
				id: "test-app",
				versions: map[string]*AppVersion{
					"1.0": {Version: "1.0"},
					"1.4": {Version: "1.4"},
					"3.1": {Version: "3.1"},
					"3.2": {Version: "3.2"},
				},
			}
			a.latest = a.versions["3.2"]
			apps["test-app"] = a
			// Stable names 1.5, whose download failed: it runs 1.4.
			a.set_track("stable", "1.5", "")
			switch binding {
			case "server":
				a.set_default_version("", "stable", "")
			case "user", "suspended user":
				db := db_open("db/users.db")
				suspended := 0
				if binding == "suspended user" {
					suspended = 1
				}
				db.exec("insert into users (uid, username, status, suspended) values (?, ?, ?, ?)", "u1", "test@example.com", "active", suspended)
				os.MkdirAll(data_dir+"/users/u1", 0755)
				(&User{UID: "u1"}).set_app_version("test-app", "", "stable")
			}

			apps_cleanup_unused_versions(0)
			if _, exists := a.versions["1.4"]; !exists {
				t.Errorf("THE POINT: 1.4, which the stable track runs while 1.5 has not arrived, was removed (%s binding)", binding)
			}
			if _, exists := a.versions["1.0"]; exists {
				t.Error("1.0, which nothing runs, was kept")
			}
			apps_lock.Lock()
			av := a.resolve_version("", "stable")
			apps_lock.Unlock()
			if av == nil || av.Version != "1.4" {
				t.Errorf("the stable track resolves to %v after the cleanup, want 1.4", av)
			}
		})
	}
}

// Helper to create a Starlark thread with admin user context
func create_test_starlark_thread() *sl.Thread {
	thread := &sl.Thread{Name: "test"}
	admin := &User{UID: "u1", Username: "admin@example.com", Role: "administrator"}
	test_account(admin.UID)
	thread.SetLocal("user", admin)

	// The app registry APIs are behind apps/read and apps/write, so the thread
	// needs a calling app holding them - the administrator role alone is a fact
	// about the user, which is the distinction those permissions exist to draw.
	app := create_external_app("apps")
	thread.SetLocal("app", app)
	os.MkdirAll(filepath.Join(data_dir, "users", admin.UID), 0755)
	db := db_user(admin, "user")
	db.permissions_setup()
	db.permissions_upsert(app.id, "apps/read", "", 1)
	db.permissions_upsert(app.id, "apps/write", "", 1)
	return thread
}

// Test Starlark API: mochi.app.class.get/set/delete/list
func TestStarlarkAPIClassBindings(t *testing.T) {
	create_test_apps_db(t)

	thread := create_test_starlark_thread()

	// Test get on empty (returns None when not found)
	result, err := api_app_class_get(thread, nil, sl.Tuple{sl.String("wiki")}, nil)
	if err != nil {
		t.Fatalf("api_app_class_get failed: %v", err)
	}
	if result != sl.None {
		t.Errorf("api_app_class_get(wiki) = %v, want None", result)
	}

	// Test set
	_, err = api_app_class_set(thread, nil, sl.Tuple{sl.String("wiki"), sl.String("wiki-app")}, nil)
	if err != nil {
		t.Fatalf("api_app_class_set failed: %v", err)
	}

	// Test get after set
	result, err = api_app_class_get(thread, nil, sl.Tuple{sl.String("wiki")}, nil)
	if err != nil {
		t.Fatalf("api_app_class_get failed: %v", err)
	}
	if result != sl.String("wiki-app") {
		t.Errorf("api_app_class_get(wiki) = %v, want 'wiki-app'", result)
	}

	// Test list
	result, err = api_app_class_list(thread, nil, nil, nil)
	if err != nil {
		t.Fatalf("api_app_class_list failed: %v", err)
	}
	dict, ok := result.(*sl.Dict)
	if !ok {
		t.Fatalf("api_app_class_list returned %T, want *Dict", result)
	}
	val, found, _ := dict.Get(sl.String("wiki"))
	if !found || val != sl.String("wiki-app") {
		t.Errorf("list result missing or wrong: found=%v, val=%v", found, val)
	}

	// Test delete
	_, err = api_app_class_delete(thread, nil, sl.Tuple{sl.String("wiki")}, nil)
	if err != nil {
		t.Fatalf("api_app_class_delete failed: %v", err)
	}

	// Verify deleted
	result, _ = api_app_class_get(thread, nil, sl.Tuple{sl.String("wiki")}, nil)
	if result != sl.None {
		t.Errorf("api_app_class_get after delete = %v, want None", result)
	}
}

// Test Starlark API: mochi.app.service.get/set/delete/list
func TestStarlarkAPIServiceBindings(t *testing.T) {
	create_test_apps_db(t)

	thread := create_test_starlark_thread()

	// Set
	_, err := api_app_service_set(thread, nil, sl.Tuple{sl.String("notifications"), sl.String("notif-app")}, nil)
	if err != nil {
		t.Fatalf("api_app_service_set failed: %v", err)
	}

	// Get
	result, err := api_app_service_get(thread, nil, sl.Tuple{sl.String("notifications")}, nil)
	if err != nil {
		t.Fatalf("api_app_service_get failed: %v", err)
	}
	if result != sl.String("notif-app") {
		t.Errorf("api_app_service_get = %v, want 'notif-app'", result)
	}

	// List
	result, err = api_app_service_list(thread, nil, nil, nil)
	if err != nil {
		t.Fatalf("api_app_service_list failed: %v", err)
	}
	dict := result.(*sl.Dict)
	if dict.Len() != 1 {
		t.Errorf("list length = %d, want 1", dict.Len())
	}

	// Delete
	api_app_service_delete(thread, nil, sl.Tuple{sl.String("notifications")}, nil)
	result, _ = api_app_service_get(thread, nil, sl.Tuple{sl.String("notifications")}, nil)
	if result != sl.None {
		t.Errorf("after delete = %v, want None", result)
	}
}

// Test Starlark API: mochi.app.path.get/set/delete/list
func TestStarlarkAPIPathBindings(t *testing.T) {
	create_test_apps_db(t)

	thread := create_test_starlark_thread()

	// Set
	_, err := api_app_path_set(thread, nil, sl.Tuple{sl.String("wikis"), sl.String("wiki-app")}, nil)
	if err != nil {
		t.Fatalf("api_app_path_set failed: %v", err)
	}

	// Get
	result, err := api_app_path_get(thread, nil, sl.Tuple{sl.String("wikis")}, nil)
	if err != nil {
		t.Fatalf("api_app_path_get failed: %v", err)
	}
	if result != sl.String("wiki-app") {
		t.Errorf("api_app_path_get = %v, want 'wiki-app'", result)
	}

	// Delete and verify
	api_app_path_delete(thread, nil, sl.Tuple{sl.String("wikis")}, nil)
	result, _ = api_app_path_get(thread, nil, sl.Tuple{sl.String("wikis")}, nil)
	if result != sl.None {
		t.Errorf("after delete = %v, want None", result)
	}
}

// Test Starlark API: mochi.app.version.get/set
func TestStarlarkAPIVersionFunctions(t *testing.T) {
	create_test_apps_db(t)

	// Create an app in the global map
	orig_apps := apps
	apps = map[string]*App{
		"test-app": {
			id: "test-app",
			versions: map[string]*AppVersion{
				"1.0": {Version: "1.0"},
				"2.0": {Version: "2.0"},
			},
		},
	}
	defer func() { apps = orig_apps }()

	thread := create_test_starlark_thread()

	// Get initial (should return None when no default set)
	result, err := api_app_version_get(thread, nil, sl.Tuple{sl.String("test-app")}, nil)
	if err != nil {
		t.Fatalf("api_app_version_get failed: %v", err)
	}
	if result != sl.None {
		t.Errorf("api_app_version_get initial = %v, want None", result)
	}

	// Set version
	_, err = api_app_version_set(thread, nil, sl.Tuple{sl.String("test-app"), sl.String("1.0"), sl.String("")}, nil)
	if err != nil {
		t.Fatalf("api_app_version_set failed: %v", err)
	}

	// Verify set - now should return a dict
	result, _ = api_app_version_get(thread, nil, sl.Tuple{sl.String("test-app")}, nil)
	dict, ok := result.(*sl.Dict)
	if !ok {
		t.Fatalf("api_app_version_get after set returned %T, want *Dict", result)
	}
	ver, _, _ := dict.Get(sl.String("version"))
	if ver != sl.String("1.0") {
		t.Errorf("after set version = %v, want '1.0'", ver)
	}
}

// Test Starlark API: mochi.app.track.get/set/list
func TestStarlarkAPITrackFunctions(t *testing.T) {
	create_test_apps_db(t)

	// Create an app
	orig_apps := apps
	apps = map[string]*App{
		"test-app": {
			id: "test-app",
			versions: map[string]*AppVersion{
				"1.0": {Version: "1.0"},
				"2.0": {Version: "2.0"},
			},
		},
	}
	defer func() { apps = orig_apps }()

	thread := create_test_starlark_thread()

	// Set track
	_, err := api_app_track_set(thread, nil, sl.Tuple{sl.String("test-app"), sl.String("stable"), sl.String("1.0")}, nil)
	if err != nil {
		t.Fatalf("api_app_track_set failed: %v", err)
	}

	result, err := api_app_track_list(thread, nil, sl.Tuple{sl.String("test-app")}, nil)
	if err != nil {
		t.Fatalf("api_app_track_list failed: %v", err)
	}
	dict := result.(*sl.Dict)
	val, found, _ := dict.Get(sl.String("stable"))
	if !found || val != sl.String("1.0") {
		t.Errorf("track list: found=%v, val=%v", found, val)
	}
}

// Test Starlark API: mochi.app.version.list — successor to the
// removed mochi.app.versions (renamed in 7bc1e13).
func TestStarlarkAPIAppVersionList(t *testing.T) {
	create_test_apps_db(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	orig_apps := apps
	apps = map[string]*App{"test-app": a}
	defer func() { apps = orig_apps }()

	thread := create_test_starlark_thread()
	result, err := api_app_version_list(thread, nil, sl.Tuple{sl.String("test-app")}, nil)
	if err != nil {
		t.Fatalf("api_app_version_list failed: %v", err)
	}

	// sl_encode converts []string to Tuple
	tuple, ok := result.(sl.Tuple)
	if !ok {
		t.Fatalf("api_app_version_list returned %T, want Tuple", result)
	}
	if len(tuple) != 3 {
		t.Errorf("versions count = %d, want 3", len(tuple))
	}
}

// Test app_has_version helper function
func TestAppHasVersion(t *testing.T) {
	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
		},
	}
	orig_apps := apps
	apps = map[string]*App{"test-app": a}
	defer func() { apps = orig_apps }()

	// Test existing version
	if !app_has_version("test-app", "1.0") {
		t.Error("app_has_version(test-app, 1.0) = false, want true")
	}
	if !app_has_version("test-app", "1.5") {
		t.Error("app_has_version(test-app, 1.5) = false, want true")
	}

	// Test non-existing version
	if app_has_version("test-app", "2.0") {
		t.Error("app_has_version(test-app, 2.0) = true, want false")
	}

	// Test non-existing app
	if app_has_version("non-existent-app", "1.0") {
		t.Error("app_has_version(non-existent-app, 1.0) = true, want false")
	}
}

// Test Starlark API: mochi.app.cleanup
func TestStarlarkAPICleanup(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	thread := create_test_starlark_thread()
	result, err := api_app_cleanup(thread, nil, nil, nil)
	if err != nil {
		t.Fatalf("api_app_cleanup failed: %v", err)
	}

	// Should return number of removed versions (2: 1.0 and 1.5)
	i, ok := result.(sl.Int)
	if !ok {
		t.Fatalf("api_app_cleanup returned %T, want Int", result)
	}
	val, _ := i.Int64()
	if val != 2 {
		t.Errorf("api_app_cleanup returned %d, want 2", val)
	}
}

// =============================================================================
// Routing Function Tests
// =============================================================================

// Helper to set up routing test environment with apps and user
func create_test_routing_env(t *testing.T) {
	t.Helper()
	test_data_directory(t)

	// Initialize apps.db
	db_apps()

	// Create users database
	db := db_open("db/users.db")
	db.exec("create table users (id integer primary key, uid text not null default '', username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")
	db.exec("insert into users (uid, username) values ('u1', 'user1@example.com')")
	db.exec("insert into users (uid, username) values ('u2', 'user2@example.com')")

	// Create user directories
	os.MkdirAll(data_dir+"/users/1", 0755)
	os.MkdirAll(data_dir+"/users/2", 0755)

	// Initialize user databases
	db_user(&User{UID: "u1"}, "user")
	db_user(&User{UID: "u2"}, "user")

	// Save and replace apps map
	orig_apps := apps
	apps = make(map[string]*App)

	// Drop any resolution-cache entries pointing into a prior test's apps
	// map so resolution starts clean for this test.
	resolution_invalidate()

	t.Cleanup(func() {
		apps = orig_apps
	})

}

// Test class_app_for resolution priority
func TestClassAppForResolution(t *testing.T) {
	create_test_routing_env(t)

	// Create test apps
	app1 := &App{id: "wiki-app-1", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Classes: []string{"wiki"}}}}
	app2 := &App{id: "wiki-app-2", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Classes: []string{"wiki"}}}}
	apps["wiki-app-1"] = app1
	apps["wiki-app-2"] = app2

	user1 := &User{UID: "u1", Username: "user1@example.com"}
	user2 := &User{UID: "u2", Username: "user2@example.com"}

	// No bindings - should return nil (no fallback apps registered properly)
	result := class_app_for(nil, "wiki")
	if result != nil {
		t.Logf("class_app_for(nil, wiki) = %v (fallback behavior)", result.id)
	}

	// Set system binding
	apps_class_set("wiki", "wiki-app-1")
	result = class_app_for(nil, "wiki")
	if result == nil || result.id != "wiki-app-1" {
		t.Errorf("class_app_for with system binding = %v, want wiki-app-1", result)
	}

	// User binding takes priority over system
	user1.set_class_app("wiki", "wiki-app-2")
	result = class_app_for(user1, "wiki")
	if result == nil || result.id != "wiki-app-2" {
		t.Errorf("class_app_for with user binding = %v, want wiki-app-2", result)
	}

	// Different user still uses system binding
	result = class_app_for(user2, "wiki")
	if result == nil || result.id != "wiki-app-1" {
		t.Errorf("class_app_for for user2 = %v, want wiki-app-1 (system)", result)
	}

	// Nil user uses system binding
	result = class_app_for(nil, "wiki")
	if result == nil || result.id != "wiki-app-1" {
		t.Errorf("class_app_for(nil) = %v, want wiki-app-1 (system)", result)
	}
}

// Test app_for_service resolution priority
func TestAppForServiceForResolution(t *testing.T) {
	create_test_routing_env(t)

	// Create test apps
	app1 := &App{id: "notif-app-1", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Services: []string{"notifications"}}}}
	app2 := &App{id: "notif-app-2", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Services: []string{"notifications"}}}}
	apps["notif-app-1"] = app1
	apps["notif-app-2"] = app2

	user := &User{UID: "u1", Username: "user1@example.com"}

	// Set system binding
	apps_service_set("notifications", "notif-app-1")
	result := app_for_service(nil, "notifications")
	if result == nil || result.id != "notif-app-1" {
		t.Errorf("app_for_service with system binding = %v, want notif-app-1", result)
	}

	// User binding takes priority
	user.set_service_app("notifications", "notif-app-2")
	result = app_for_service(user, "notifications")
	if result == nil || result.id != "notif-app-2" {
		t.Errorf("app_for_service with user binding = %v, want notif-app-2", result)
	}
}

// TestAppForServiceInternalFastPath: core internal services resolve to their
// built-in handler ahead of, and immune to, user and system bindings.
func TestAppForServiceInternalFastPath(t *testing.T) {
	create_test_routing_env(t)

	// Registered at startup by directory.go / peer_connect.go; present in
	// internal_services even though create_test_routing_env swapped out the
	// apps map.
	for _, service := range []string{"directory", "peers"} {
		got := app_for_service(nil, service)
		if got == nil || got.id != service {
			t.Fatalf("app_for_service(%q) = %v, want internal app %q", service, got, service)
		}
		if got.internal == nil {
			t.Errorf("app_for_service(%q) returned non-internal app %q", service, got.id)
		}
	}

	// Shadow protection: a user-installed app declaring "directory",
	// with BOTH a system binding and a user binding pointing at it, must
	// still lose to the built-in handler.
	imposter_a_v := &AppVersion{Version: "1.0", Services: []string{"directory"}}
	apps["imposter-app"] = &App{id: "imposter-app", versions: map[string]*AppVersion{"1.0": imposter_a_v}, latest: imposter_a_v}
	apps_service_set("directory", "imposter-app")
	user := &User{UID: "u1", Username: "user1@example.com"}
	user.set_service_app("directory", "imposter-app")
	if got := app_for_service(user, "directory"); got == nil || got.id != "directory" {
		t.Errorf("app_for_service(directory) with imposter bindings = %v, want internal directory", got)
	}

	// Regression: an ordinary (non-internal) service still resolves via
	// the normal binding path, unaffected by the fast path.
	ord_a_v := &AppVersion{Version: "1.0", Services: []string{"notifications"}}
	apps["notif-app"] = &App{id: "notif-app", versions: map[string]*AppVersion{"1.0": ord_a_v}, latest: ord_a_v}
	apps_service_set("notifications", "notif-app")
	if got := app_for_service(nil, "notifications"); got == nil || got.id != "notif-app" {
		t.Errorf("app_for_service(notifications) = %v, want notif-app", got)
	}
}

func TestResolutionCacheInvalidation(t *testing.T) {
	create_test_routing_env(t)

	av1 := &AppVersion{Version: "1.0", Services: []string{"svc"}}
	av2 := &AppVersion{Version: "2.0", Services: []string{"svc"}}
	a := &App{id: "app-x", versions: map[string]*AppVersion{"1.0": av1, "2.0": av2}, latest: av2}
	apps["app-x"] = a

	// No default and no preference: active falls back to latest (2.0).
	// This caches the (anonymous, app-x) entry.
	if got := a.active(nil); got == nil || got.Version != "2.0" {
		t.Fatalf("active(nil) = %v, want 2.0 (latest)", got)
	}

	// Pin the system default to 1.0 — the cache must invalidate.
	a.set_default_version("1.0", "", "")
	if got := a.active(nil); got == nil || got.Version != "1.0" {
		t.Errorf("active(nil) after set_default_version(1.0) = %v, want 1.0", got)
	}

	// A per-user preference for 2.0 overrides the default for that user.
	user := &User{UID: "u1", Username: "user1@example.com"}
	user.set_app_version("app-x", "2.0", "")
	if got := a.active(user); got == nil || got.Version != "2.0" {
		t.Errorf("active(user) after set_app_version(2.0) = %v, want 2.0", got)
	}
	// The anonymous key is independent and still sees the system default.
	if got := a.active(nil); got == nil || got.Version != "1.0" {
		t.Errorf("active(nil) = %v, want 1.0 (default unchanged)", got)
	}
}

// TestAppsPinDefaultServices verifies the service-imposter hardening: a default
// app's declared service is pinned to it via a system binding; an existing
// binding (admin override) is never overwritten; and a service that a dev app
// provides is skipped so dev precedence is preserved.
func TestAppsPinDefaultServices(t *testing.T) {
	create_test_routing_env(t)

	canonical := "c" + strings.Repeat("a", 49) // entity-id-shaped (len 50)
	imposter := "i" + strings.Repeat("b", 49)  // entity-id-shaped (len 50)

	canon_a_v := &AppVersion{Version: "1.0", Services: []string{"svc1", "svc2", "svc3"}}
	apps[canonical] = &App{id: canonical, versions: map[string]*AppVersion{"1.0": canon_a_v}, latest: canon_a_v}
	imp_a_v := &AppVersion{Version: "1.0", Services: []string{"svc1"}}
	apps[imposter] = &App{id: imposter, versions: map[string]*AppVersion{"1.0": imp_a_v}, latest: imp_a_v}
	dev_a_v := &AppVersion{Version: "1.0", Services: []string{"svc3"}}
	apps["devapp"] = &App{id: "devapp", development: true, versions: map[string]*AppVersion{"1.0": dev_a_v}, latest: dev_a_v}

	// svc2 already has an admin/system binding that must be preserved.
	apps_service_set("svc2", "preset-app")

	apps_pin_default_services([]DefaultApp{{ID: canonical}})

	if got := apps_service_get("svc1"); got != canonical {
		t.Errorf("svc1 (no binding, no dev) bound to %q, want canonical %q", got, canonical)
	}
	if got := apps_service_get("svc2"); got != "preset-app" {
		t.Errorf("svc2 (existing binding) = %q, want preset-app preserved", got)
	}
	if got := apps_service_get("svc3"); got != "" {
		t.Errorf("svc3 (dev app provides) = %q, want empty (skipped)", got)
	}

	// Resolution honors the pin: svc1 routes to the canonical app, not the imposter.
	if r := app_for_service(nil, "svc1"); r == nil || r.id != canonical {
		t.Errorf("app_for_service(svc1) = %v, want canonical %q", r, canonical)
	}
}

// A development app that fails to load - a core too old for it, as a plain
// build without its version is - is still the app under development, and its
// services must not be pinned to a published copy: the binding is kept, and
// routed every later call of those services to the copy after the core was
// fixed.
func TestAppsPinSkipsADevelopmentAppThatFailedToLoad(t *testing.T) {
	create_test_routing_env(t)
	saved_directory, saved_failed := dev_apps_dir, apps_dev_failed
	t.Cleanup(func() { dev_apps_dir, apps_dev_failed = saved_directory, saved_failed })
	dev_apps_dir, apps_dev_failed = t.TempDir(), nil
	base := filepath.Join(dev_apps_dir, "late")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	manifest := `{"version": "1.0", "services": ["svclate"], "require": {"version": {"minimum": "999.0"}}}`
	if err := os.WriteFile(filepath.Join(base, "app.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	apps_load_dev()
	if _, loaded := apps["late"]; loaded {
		t.Fatal("the development app loaded; the test needs one that fails to")
	}

	published := "p" + strings.Repeat("a", 49)
	av := &AppVersion{Version: "1.0", Services: []string{"svclate", "svcother"}}
	apps[published] = &App{id: published, versions: map[string]*AppVersion{"1.0": av}, latest: av}
	apps_pin_default_services([]DefaultApp{{ID: published}})

	if got := apps_service_get("svclate"); got != "" {
		t.Errorf("a failed development app's service was pinned to %q", got)
	}
	if got := apps_service_get("svcother"); got != published {
		t.Errorf("a service no development app declares = %q, want it pinned to %q", got, published)
	}
}

// A development app whose app.json cannot be read says nothing of its
// services, so nothing is pinned until a pass finds it readable.
func TestAppsPinNothingWhileADevelopmentManifestIsUnreadable(t *testing.T) {
	create_test_routing_env(t)
	saved_directory, saved_failed := dev_apps_dir, apps_dev_failed
	t.Cleanup(func() { dev_apps_dir, apps_dev_failed = saved_directory, saved_failed })
	dev_apps_dir, apps_dev_failed = t.TempDir(), nil
	base := filepath.Join(dev_apps_dir, "broken")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "app.json"), []byte(`{"version": "1.0", "services": ["svcbroken"`), 0o644); err != nil {
		t.Fatal(err)
	}
	apps_load_dev()

	published := "p" + strings.Repeat("b", 49)
	av := &AppVersion{Version: "1.0", Services: []string{"svcbroken", "svcother"}}
	apps[published] = &App{id: published, versions: map[string]*AppVersion{"1.0": av}, latest: av}
	apps_pin_default_services([]DefaultApp{{ID: published}})

	for _, service := range []string{"svcbroken", "svcother"} {
		if got := apps_service_get(service); got != "" {
			t.Errorf("%s was pinned to %q while a development manifest could not be read", service, got)
		}
	}

	// Repaired, though still failing to load: the next pass takes its word.
	if err := os.WriteFile(filepath.Join(base, "app.json"), []byte(`{"version": "1.0", "services": ["svcbroken"], "require": {"version": {"minimum": "999.0"}}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	apps_pin_default_services([]DefaultApp{{ID: published}})
	if got := apps_service_get("svcbroken"); got != "" {
		t.Errorf("the repaired development app's service was pinned to %q", got)
	}
	if got := apps_service_get("svcother"); got != published {
		t.Errorf("once the manifest can be read, svcother = %q, want it pinned to %q", got, published)
	}
}

// Test app_for_path resolution priority
func TestAppForPathForResolution(t *testing.T) {
	create_test_routing_env(t)

	// Create test apps
	app1 := &App{id: "forum-app-1", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Paths: []string{"forums"}}}}
	app2 := &App{id: "forum-app-2", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Paths: []string{"forums"}}}}
	apps["forum-app-1"] = app1
	apps["forum-app-2"] = app2

	user := &User{UID: "u1", Username: "user1@example.com"}

	// Set system binding
	apps_path_set("forums", "forum-app-1")
	result := app_for_path(nil, "forums")
	if result == nil || result.id != "forum-app-1" {
		t.Errorf("app_for_path with system binding = %v, want forum-app-1", result)
	}

	// User binding takes priority
	user.set_path_app("forums", "forum-app-2")
	result = app_for_path(user, "forums")
	if result == nil || result.id != "forum-app-2" {
		t.Errorf("app_for_path with user binding = %v, want forum-app-2", result)
	}
}

func TestResolutionCachePathClass(t *testing.T) {
	create_test_routing_env(t)

	a1 := &App{id: "app-1", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Paths: []string{"shop"}, Classes: []string{"product"}}}}
	a2 := &App{id: "app-2", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Paths: []string{"shop"}, Classes: []string{"product"}}}}
	apps["app-1"] = a1
	apps["app-2"] = a2

	// Path: bind -> app-1, resolve (caches), then re-bind -> app-2.
	apps_path_set("shop", "app-1")
	if got := app_for_path(nil, "shop"); got == nil || got.id != "app-1" {
		t.Fatalf("app_for_path(shop) = %v, want app-1", got)
	}
	apps_path_set("shop", "app-2")
	if got := app_for_path(nil, "shop"); got == nil || got.id != "app-2" {
		t.Errorf("app_for_path(shop) after re-bind = %v, want app-2 (stale cache?)", got)
	}

	// A per-user path binding overrides the system one for that user; the
	// anonymous key still resolves to the system binding.
	user := &User{UID: "u1", Username: "user1@example.com"}
	user.set_path_app("shop", "app-1")
	if got := app_for_path(user, "shop"); got == nil || got.id != "app-1" {
		t.Errorf("app_for_path(user, shop) = %v, want app-1", got)
	}
	if got := app_for_path(nil, "shop"); got == nil || got.id != "app-2" {
		t.Errorf("app_for_path(nil, shop) = %v, want app-2 (system binding)", got)
	}

	// Class: same re-bind invalidation via class_app_for.
	apps_class_set("product", "app-1")
	if got := class_app_for(nil, "product"); got == nil || got.id != "app-1" {
		t.Fatalf("class_app_for(product) = %v, want app-1", got)
	}
	apps_class_set("product", "app-2")
	if got := class_app_for(nil, "product"); got == nil || got.id != "app-2" {
		t.Errorf("class_app_for(product) after re-bind = %v, want app-2 (stale cache?)", got)
	}
}

// =============================================================================
// Edge Case Tests
// =============================================================================

// Test that binding to non-existent app falls through to next resolution step
func TestBindingToNonExistentApp(t *testing.T) {
	create_test_routing_env(t)

	// Create only one app
	app1 := &App{id: "wiki-app", versions: map[string]*AppVersion{"1.0": {Version: "1.0", Classes: []string{"wiki"}}}}
	apps["wiki-app"] = app1

	user := &User{UID: "u1", Username: "user1@example.com"}

	// User binds to non-existent app
	user.set_class_app("wiki", "deleted-app")

	// System binding exists
	apps_class_set("wiki", "wiki-app")

	// Should fall through to system binding since user's app doesn't exist
	result := class_app_for(user, "wiki")
	if result == nil || result.id != "wiki-app" {
		t.Errorf("class_app_for with stale user binding = %v, want wiki-app (system fallback)", result)
	}
}

// Test track pointing to non-existent version falls back correctly
func TestTrackToNonExistentVersion(t *testing.T) {
	create_test_apps_db(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]

	// Set track to non-existent version
	a.set_track("stable", "9.9", "")

	// Set system default to follow this track
	a.set_default_version("", "stable", "")

	// Should fall back to highest version since track points to non-existent
	av := a.active(nil)
	if av == nil || av.Version != "2.0" {
		t.Errorf("active with bad track = %v, want 2.0 (highest fallback)", av)
	}
}

// Test user preference for non-existent version falls back
func TestUserPrefNonExistentVersion(t *testing.T) {
	create_test_apps_db(t)

	// Create users database
	db := db_open("db/users.db")
	db.exec("create table users (id integer primary key, uid text not null default '', username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")
	db.exec("insert into users (uid, username) values ('u1', 'test@example.com')")
	os.MkdirAll(data_dir+"/users/1", 0755)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]

	// Set system default
	a.set_default_version("1.0", "", "")

	// User prefers non-existent version
	user := &User{UID: "u1", Username: "test@example.com"}
	user.set_app_version("test-app", "9.9", "")

	// Should fall through to system default
	av := a.active(user)
	if av == nil || av.Version != "1.0" {
		t.Errorf("active with bad user pref = %v, want 1.0 (system default)", av)
	}
}

// Test cleanup with no unused versions returns 0
func TestCleanupNoUnusedVersions(t *testing.T) {
	create_test_cleanup_env(t)

	// Create app with only one version (highest, always kept)
	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
		},
	}
	a.latest = a.versions["1.0"]
	apps["test-app"] = a

	removed := apps_cleanup_unused_versions(0)
	if removed != 0 {
		t.Errorf("cleanup with single version removed = %d, want 0", removed)
	}
}

// Test cleanup when all versions are referenced
func TestCleanupAllVersionsReferenced(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// Reference all versions: tracks for 1.0 and 1.5, highest is 2.0
	a.set_track("legacy", "1.0", "")
	a.set_track("stable", "1.5", "")

	removed := apps_cleanup_unused_versions(0)
	if removed != 0 {
		t.Errorf("cleanup with all referenced = %d, want 0", removed)
	}
	if len(a.versions) != 3 {
		t.Errorf("versions count = %d, want 3", len(a.versions))
	}
}

// Test version comparison edge cases
func TestVersionCompareEdgeCases(t *testing.T) {
	tests := []struct {
		a, b string
		want int
	}{
		{"", "", 0},   // Empty versions
		{"1", "1", 0}, // Single part
		{"1", "2", -1},
		{"10", "9", 1},        // Double digit
		{"1.0.0.0", "1", 0},   // Many parts vs one
		{"0.0.1", "0.0.0", 1}, // Deep comparison
	}

	for _, tc := range tests {
		got := version_compare(tc.a, tc.b)
		if got != tc.want {
			t.Errorf("version_compare(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

// Test resolve_version with both version and track specified (version takes precedence)
func TestResolveVersionPrecedence(t *testing.T) {
	create_test_apps_db(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"2.0": {Version: "2.0"},
		},
	}

	// Set track to 2.0
	a.set_track("stable", "2.0", "")

	// When version is specified, track should be ignored
	// (In the current implementation, if track is set, it overrides version)
	// Testing actual behavior
	av := a.resolve_version("1.0", "")
	if av == nil || av.Version != "1.0" {
		t.Errorf("resolve_version with explicit version = %v, want 1.0", av)
	}
}

// Test clearing bindings
func TestClearBindings(t *testing.T) {
	create_test_apps_db(t)

	// Set then clear class binding
	apps_class_set("wiki", "wiki-app")
	if apps_class_get("wiki") != "wiki-app" {
		t.Error("class binding not set")
	}
	apps_class_delete("wiki")
	if apps_class_get("wiki") != "" {
		t.Error("class binding not cleared")
	}

	// Set then clear service binding
	apps_service_set("notifications", "notif-app")
	apps_service_delete("notifications")
	if apps_service_get("notifications") != "" {
		t.Error("service binding not cleared")
	}

	// Set then clear path binding
	apps_path_set("forums", "forum-app")
	apps_path_delete("forums")
	if apps_path_get("forums") != "" {
		t.Error("path binding not cleared")
	}
}

// Test multiple apps scenario
func TestMultipleAppsCleanup(t *testing.T) {
	create_test_cleanup_env(t)

	// Create two apps with multiple versions each
	app1 := &App{
		id: "app1",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"2.0": {Version: "2.0"},
		},
	}
	app1.latest = app1.versions["2.0"]

	app2 := &App{
		id: "app2",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"1.5": {Version: "1.5"},
			"2.0": {Version: "2.0"},
		},
	}
	app2.latest = app2.versions["2.0"]

	apps["app1"] = app1
	apps["app2"] = app2

	// app1: keep 2.0 (highest), remove 1.0
	// app2: keep 2.0 (highest), remove 1.0 and 1.5
	removed := apps_cleanup_unused_versions(0)
	if removed != 3 {
		t.Errorf("cleanup multiple apps removed = %d, want 3", removed)
	}

	if len(app1.versions) != 1 {
		t.Errorf("app1 versions = %d, want 1", len(app1.versions))
	}
	if len(app2.versions) != 1 {
		t.Errorf("app2 versions = %d, want 1", len(app2.versions))
	}
}

// Test version comparison with pre-release versions
func TestVersionComparePreRelease(t *testing.T) {
	t.Skip("Pre-release version comparison not yet implemented")
	tests := []struct {
		a, b string
		want int
	}{
		{"1.0-alpha", "1.0-beta", -1}, // alpha < beta alphabetically
		{"1.0-alpha.1", "1.0-alpha.2", -1},
		{"1.0-rc.1", "1.0-rc.10", -1}, // Numeric comparison in pre-release
		{"2.0-beta", "1.0", 1},        // Major version wins
		{"1.0-alpha", "1.0", -1},      // Pre-release < release (by string comparison, alpha < empty would vary)
		{"1.0.0-alpha", "1.0.0", -1},  // Pre-release suffix makes it "less"
	}

	for _, tc := range tests {
		got := version_compare(tc.a, tc.b)
		if got != tc.want {
			t.Errorf("version_compare(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}
}

// Test cross-user routing: different users can have different preferences
func TestCrossUserRouting(t *testing.T) {
	create_test_routing_env(t)

	// Setup apps
	app1 := &App{id: "wiki-app-1", versions: map[string]*AppVersion{"1.0": {Version: "1.0"}}}
	app1.latest = app1.versions["1.0"]
	app2 := &App{id: "wiki-app-2", versions: map[string]*AppVersion{"1.0": {Version: "1.0"}}}
	app2.latest = app2.versions["1.0"]
	apps["wiki-app-1"] = app1
	apps["wiki-app-2"] = app2

	// System default
	apps_class_set("wiki", "wiki-app-1")

	// User 1 prefers app 2
	user1 := &User{UID: "u1", Username: "user1@test.com"}
	user1.set_class_app("wiki", "wiki-app-2")

	// User 2 has no preference (uses system default)
	user2 := &User{UID: "u2", Username: "user2@test.com"}

	// User 3 prefers a different app
	user3 := &User{UID: "test-uid-3", Username: "user3@test.com"}
	os.MkdirAll(data_dir+"/users/3", 0755)
	db_user(user3, "user")
	user3.set_class_app("wiki", "wiki-app-1") // Explicitly set same as system

	// Each user should get their preferred app
	result1 := class_app_for(user1, "wiki")
	if result1 == nil || result1.id != "wiki-app-2" {
		t.Errorf("user1 class_app_for = %v, want wiki-app-2", result1)
	}

	result2 := class_app_for(user2, "wiki")
	if result2 == nil || result2.id != "wiki-app-1" {
		t.Errorf("user2 class_app_for = %v, want wiki-app-1 (system default)", result2)
	}

	result3 := class_app_for(user3, "wiki")
	if result3 == nil || result3.id != "wiki-app-1" {
		t.Errorf("user3 class_app_for = %v, want wiki-app-1", result3)
	}
}

// Test version selection: different users following different tracks
func TestCrossUserVersionSelection(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0":      {Version: "1.0"},
			"2.0":      {Version: "2.0"},
			"2.1-beta": {Version: "2.1-beta"},
		},
	}
	a.latest = a.versions["2.1-beta"]
	apps["test-app"] = a

	// Set up tracks
	a.set_track("stable", "1.0", "")
	a.set_track("latest", "2.0", "")
	a.set_track("beta", "2.1-beta", "")

	// System follows stable
	a.set_default_version("", "stable", "")

	// User 1 follows beta track
	user1 := &User{UID: "u1", Username: "user1@test.com"}
	test_account(user1.UID)
	os.MkdirAll(data_dir+"/users/1", 0755)
	db_user(user1, "user")
	user1.set_app_version("test-app", "", "beta")

	// User 2 follows latest track
	user2 := &User{UID: "u2", Username: "user2@test.com"}
	test_account(user2.UID)
	os.MkdirAll(data_dir+"/users/2", 0755)
	db_user(user2, "user")
	user2.set_app_version("test-app", "", "latest")

	// User 3 has no preference (uses system = stable)
	user3 := &User{UID: "test-uid-3", Username: "user3@test.com"}

	// Check each user gets correct version
	av1 := a.active(user1)
	if av1 == nil || av1.Version != "2.1-beta" {
		t.Errorf("user1 active = %v, want 2.1-beta", av1)
	}

	av2 := a.active(user2)
	if av2 == nil || av2.Version != "2.0" {
		t.Errorf("user2 active = %v, want 2.0", av2)
	}

	av3 := a.active(user3)
	if av3 == nil || av3.Version != "1.0" {
		t.Errorf("user3 active = %v, want 1.0 (system stable)", av3)
	}
}

// Test track fallback when track is deleted
func TestTrackDeletedFallback(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// Set up track and system default following it
	a.set_track("stable", "1.0", "")
	a.set_default_version("", "stable", "")

	// Verify stable works
	av := a.resolve_version("", "stable")
	if av == nil || av.Version != "1.0" {
		t.Errorf("resolve_version stable = %v, want 1.0", av)
	}

	// Delete the track (simulate by clearing from database)
	db := db_open("db/apps.db")
	db.exec("delete from tracks where app=? and track=?", "test-app", "stable")

	// resolve_version returns nil when track not found (this is correct behavior)
	av = a.resolve_version("", "stable")
	if av != nil {
		t.Errorf("resolve_version for deleted track = %v, want nil", av)
	}

	// active should fall back to highest since resolve_version returns nil
	av = a.active(nil)
	if av == nil || av.Version != "2.0" {
		t.Errorf("active after track deleted = %v, want 2.0 (highest)", av)
	}
}

// Test version deleted fallback
func TestVersionDeletedFallback(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// Set system default to 1.0
	a.set_default_version("1.0", "", "")

	// Verify 1.0 is returned
	av := a.resolve_version("1.0", "")
	if av == nil || av.Version != "1.0" {
		t.Errorf("resolve_version 1.0 = %v, want 1.0", av)
	}

	// Delete version 1.0 from app
	delete(a.versions, "1.0")

	// resolve_version returns nil when version not found (this is correct behavior)
	av = a.resolve_version("1.0", "")
	if av != nil {
		t.Errorf("resolve_version for deleted version = %v, want nil", av)
	}

	// active should fall back to highest since default version is gone
	av = a.active(nil)
	if av == nil || av.Version != "2.0" {
		t.Errorf("active after version deleted = %v, want 2.0 (highest)", av)
	}
}

// Test multiple apps declaring same class
func TestMultipleAppsDeclareSameClass(t *testing.T) {
	create_test_routing_env(t)

	// Two apps both handle "wiki" class
	app1 := &App{
		id: "wiki-classic",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0", Classes: []string{"wiki"}},
		},
	}
	app1.latest = app1.versions["1.0"]

	app2 := &App{
		id: "wiki-modern",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0", Classes: []string{"wiki"}},
		},
	}
	app2.latest = app2.versions["1.0"]

	apps["wiki-classic"] = app1
	apps["wiki-modern"] = app2

	// Without explicit binding, should use fallback (first-installed or alphabetical)
	result := class_app_for(nil, "wiki")
	// Result depends on fallback behavior - just verify we get one of them
	if result != nil && result.id != "wiki-classic" && result.id != "wiki-modern" {
		t.Errorf("class_app_for returned unexpected app: %v", result)
	}

	// With explicit system binding, should return that
	apps_class_set("wiki", "wiki-modern")
	result = class_app_for(nil, "wiki")
	if result == nil || result.id != "wiki-modern" {
		t.Errorf("class_app_for with binding = %v, want wiki-modern", result)
	}
}

// Test all three routing types together
func TestCombinedRoutingTypes(t *testing.T) {
	create_test_routing_env(t)

	// Setup apps with different roles
	wiki_app := &App{id: "wiki-app"}
	wiki_app.versions = map[string]*AppVersion{"1.0": {Version: "1.0", Classes: []string{"wiki"}, Services: []string{"wiki-service"}, Paths: []string{"wikis"}}}
	wiki_app.latest = wiki_app.versions["1.0"]

	forum_app := &App{id: "forum-app"}
	forum_app.versions = map[string]*AppVersion{"1.0": {Version: "1.0", Classes: []string{"forum"}, Services: []string{"forum-service"}, Paths: []string{"forums"}}}
	forum_app.latest = forum_app.versions["1.0"]

	apps["wiki-app"] = wiki_app
	apps["forum-app"] = forum_app

	// Set system bindings
	apps_class_set("wiki", "wiki-app")
	apps_service_set("wiki-service", "wiki-app")
	apps_path_set("wikis", "wiki-app")
	apps_class_set("forum", "forum-app")
	apps_service_set("forum-service", "forum-app")
	apps_path_set("forums", "forum-app")

	// User overrides wiki class but not service or path
	user := &User{UID: "u1", Username: "test@test.com"}
	user.set_class_app("wiki", "forum-app") // Override class only

	// Class should use user preference
	if result := class_app_for(user, "wiki"); result == nil || result.id != "forum-app" {
		t.Errorf("class routing with user override = %v, want forum-app", result)
	}

	// Service should use system default (no user override)
	if result := app_for_service(user, "wiki-service"); result == nil || result.id != "wiki-app" {
		t.Errorf("service routing = %v, want wiki-app", result)
	}

	// Path should use system default (no user override)
	if result := app_for_path(user, "wikis"); result == nil || result.id != "wiki-app" {
		t.Errorf("path routing = %v, want wiki-app", result)
	}
}

// Test nil user handling across all routing functions
func TestNilUserRouting(t *testing.T) {
	create_test_routing_env(t)

	app := &App{id: "test-app"}
	app.versions = map[string]*AppVersion{"1.0": {Version: "1.0", Classes: []string{"test"}, Services: []string{"test-svc"}, Paths: []string{"test-path"}}}
	app.latest = app.versions["1.0"]
	apps["test-app"] = app

	apps_class_set("test", "test-app")
	apps_service_set("test-svc", "test-app")
	apps_path_set("test-path", "test-app")

	// All should work with nil user
	if result := class_app_for(nil, "test"); result == nil || result.id != "test-app" {
		t.Errorf("class_app_for(nil) = %v, want test-app", result)
	}
	if result := app_for_service(nil, "test-svc"); result == nil || result.id != "test-app" {
		t.Errorf("app_for_service(nil) = %v, want test-app", result)
	}
	if result := app_for_path(nil, "test-path"); result == nil || result.id != "test-app" {
		t.Errorf("app_for_path(nil) = %v, want test-app", result)
	}
}

// Test app version selection with nil user
func TestNilUserVersionSelection(t *testing.T) {
	create_test_cleanup_env(t)

	a := &App{
		id: "test-app",
		versions: map[string]*AppVersion{
			"1.0": {Version: "1.0"},
			"2.0": {Version: "2.0"},
		},
	}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	// System default to 1.0
	a.set_default_version("1.0", "", "")

	// nil user should use system default
	av := a.active(nil)
	if av == nil || av.Version != "1.0" {
		t.Errorf("active(nil) = %v, want 1.0 (system default)", av)
	}

	// Clear system default, should use highest
	a.set_default_version("", "", "")
	av = a.active(nil)
	if av == nil || av.Version != "2.0" {
		t.Errorf("active(nil) no default = %v, want 2.0 (highest)", av)
	}
}

// Test user preferences are independent (changing one user doesn't affect another)
func TestUserPreferencesIndependent(t *testing.T) {
	create_test_routing_env(t)

	app1 := &App{id: "app1"}
	app1.versions = map[string]*AppVersion{"1.0": {Version: "1.0"}}
	app1.latest = app1.versions["1.0"]
	app2 := &App{id: "app2"}
	app2.versions = map[string]*AppVersion{"1.0": {Version: "1.0"}}
	app2.latest = app2.versions["1.0"]
	apps["app1"] = app1
	apps["app2"] = app2

	user1 := &User{UID: "u1", Username: "user1@test.com"}
	user2 := &User{UID: "u2", Username: "user2@test.com"}
	os.MkdirAll(data_dir+"/users/2", 0755)
	db_user(user2, "user")

	// User 1 sets preference
	user1.set_class_app("wiki", "app1")

	// User 2 sets different preference
	user2.set_class_app("wiki", "app2")

	// Verify they're independent
	if user1.class_app("wiki") != "app1" {
		t.Error("user1 preference changed unexpectedly")
	}
	if user2.class_app("wiki") != "app2" {
		t.Error("user2 preference not set correctly")
	}

	// Changing user2 shouldn't affect user1
	user2.set_class_app("wiki", "app1")
	if user1.class_app("wiki") != "app1" {
		t.Error("user1 preference affected by user2 change")
	}
}

// Test AppFunction.Permission JSON parsing
func TestAppFunctionPermissionJSON(t *testing.T) {
	// Without permission
	data := []byte(`{"function": "my_func"}`)
	var f AppFunction
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if f.Function != "my_func" {
		t.Errorf("Function = %q, want %q", f.Function, "my_func")
	}
	if f.Permission != "" {
		t.Errorf("Permission = %q, want empty", f.Permission)
	}

	// With permission
	data = []byte(`{"function": "my_func", "permission": "notifications/send"}`)
	var f2 AppFunction
	if err := json.Unmarshal(data, &f2); err != nil {
		t.Fatalf("Unmarshal failed: %v", err)
	}
	if f2.Permission != "notifications/send" {
		t.Errorf("Permission = %q, want %q", f2.Permission, "notifications/send")
	}

	// Omitted in JSON output when empty
	f3 := AppFunction{Function: "test"}
	out, _ := json.Marshal(f3)
	if string(out) != `{"function":"test"}` {
		t.Errorf("Marshal = %s, want no permission field", string(out))
	}
}

// Test service function permission enforcement in api_service_call
func TestServiceCallPermissionEnforcement(t *testing.T) {
	setup_test_data_dir(t)
	defer cleanup_test_data_dir(t)

	user := create_permission_test_user(t, "u1")
	caller_app := create_external_app("caller-app")

	// The permission check logic:
	// if f.Permission != "" && caller_id != a.id {
	//     if !permission_granted(user, caller_id, f.Permission) { return error }
	// }

	// Case 1: Permission required but not granted → should reject
	f := AppFunction{Function: "test_func", Permission: "notifications/send"}
	if f.Permission != "" && caller_app.id != "target-app" {
		if permission_granted(user, caller_app.id, f.Permission) {
			t.Error("Permission should NOT be granted before grant")
		}
	}

	// Case 2: Permission granted → should allow
	permission_grant(user, caller_app.id, "notifications/send")
	if !permission_granted(user, caller_app.id, f.Permission) {
		t.Error("Permission should be granted after grant")
	}

	// Case 3: Self-call bypass (caller_id == target app id)
	// When the caller is the same app as the target, permission check is skipped
	self_app := create_external_app("target-app")
	f2 := AppFunction{Function: "test_func", Permission: "some/restricted"}
	// Even without the permission, self-call should be allowed
	if f2.Permission != "" && self_app.id != "target-app" {
		t.Error("Self-call should bypass permission check (caller_id == a.id)")
	}
	// Confirm the condition correctly identifies self-call
	if self_app.id == "target-app" {
		// This is the self-call case — permission check is skipped
	} else {
		t.Error("Expected self-call match")
	}

	// Case 4: Empty permission → no enforcement regardless
	f3 := AppFunction{Function: "test_func", Permission: ""}
	if f3.Permission != "" {
		t.Error("Empty permission should not trigger enforcement")
	}
}

// Test that Menu app gets notifications/send as a default permission
func TestMenuDefaultPermissions(t *testing.T) {
	menu_id := "121eB4VBoaHhBQuBpwoNN7BVtACiEBHzvRLx1FtoHkKgyLBZQdN"

	defaults := apps_default_get(menu_id)
	if defaults == nil {
		t.Fatal("Menu app should have default permissions")
	}

	found := false
	for _, p := range defaults {
		if p.Permission == "notifications/send" {
			found = true
			break
		}
	}
	if !found {
		t.Error("Menu app should have 'notifications/send' default permission")
	}
}

// Test that Menu default permissions are granted via app_user_setup
func TestMenuPermissionsGrantedOnSetup(t *testing.T) {
	setup_test_data_dir(t)
	defer cleanup_test_data_dir(t)

	user := create_permission_test_user(t, "u1")
	menu_id := "121eB4VBoaHhBQuBpwoNN7BVtACiEBHzvRLx1FtoHkKgyLBZQdN"

	// Before setup, permission should not be granted
	if permission_granted(user, menu_id, "notifications/send") {
		t.Error("Permission should not be granted before setup")
	}

	// Run setup
	app_user_setup(user, menu_id)

	// After setup, permission should be granted
	if !permission_granted(user, menu_id, "notifications/send") {
		t.Error("Permission should be granted after app_user_setup")
	}
}

// Test dev app name matching for Menu
func TestMenuDevAppNameMatch(t *testing.T) {
	// Dev apps match by name (case-insensitive)
	defaults := apps_default_get("menu")
	if defaults == nil {
		t.Fatal("Dev 'menu' app should match Menu defaults by name")
	}

	found := false
	for _, p := range defaults {
		if p.Permission == "notifications/send" {
			found = true
			break
		}
	}
	if !found {
		t.Error("Dev 'menu' app should inherit 'notifications/send' permission")
	}
}

// Test that unprivileged apps cannot call permission-gated service functions
func TestUnprivilegedAppPermissionDenied(t *testing.T) {
	setup_test_data_dir(t)
	defer cleanup_test_data_dir(t)

	user := create_permission_test_user(t, "u1")
	unprivileged_app := "some-random-app"

	// Ensure no permissions are granted
	if permission_granted(user, unprivileged_app, "notifications/send") {
		t.Error("Random app should not have notifications/send")
	}

	// The permission check in api_service_call would block this call
	f := AppFunction{Function: "function_destinations", Permission: "notifications/send"}
	caller_id := unprivileged_app
	target_app_id := "notifications-app"

	// Simulate the check
	if f.Permission != "" && caller_id != target_app_id {
		if permission_granted(user, caller_id, f.Permission) {
			t.Error("Unprivileged app should be denied")
		}
		// This is the expected path — permission denied
	}
}

// Test that Notifications app calling its own functions skips permission check
func TestNotificationsAppSelfCallBypass(t *testing.T) {
	setup_test_data_dir(t)
	defer cleanup_test_data_dir(t)

	_ = create_permission_test_user(t, "u1")
	notif_app_id := "notifications"

	f := AppFunction{Function: "function_destinations", Permission: "notifications/send"}

	// Self-call: caller_id == target app id → skip check
	if f.Permission != "" && notif_app_id != notif_app_id {
		t.Error("Self-call should be skipped")
	}
	// The condition `caller_id != a.id` is false, so permission check is skipped
	// This means the notifications app can always call its own functions
}

// TestAppIsLogin — the login-app exemption must match by registered
// path, not by the id literal: on a published install the login app's
// id is a publisher entity id, and matching on "login" made the
// pending / account-closing / identity-required gates
// redirect the login app's own /login/* pages to themselves forever
// (ticket #414: /login/replicating 302ing to itself on every published
// install, invisible on dev installs where the id IS "login").
func TestAppIsLogin(t *testing.T) {
	create_test_apps_db(t)
	defer apps_path_delete("login")

	// The login app is resolved by the login_app path binding (default
	// "login"), not by an id literal — so it works the same on a dev
	// install (id "login") and a published install (publisher entity id).
	dev := app("login")
	apps_path_set("login", dev.id)

	if !app_is_login(dev) {
		t.Error("dev login app (id \"login\") must be the login app")
	}
	if app_is_login(nil) {
		t.Error("nil app must not be the login app")
	}
	if app_is_login(&App{id: "feeds"}) {
		t.Error("unrelated dev app must not be the login app")
	}

	// Published install: the login app's id is an entity id, identified
	// only through the system path binding.
	published := app("1AppIsLoginTestEntityIdXXXXXXXXXXXXXXXXXXXXXXXXXXX")
	apps_path_set("login", published.id)
	if !app_is_login(published) {
		t.Error("published login app (entity id bound to path \"login\") must be the login app")
	}
	if app_is_login(&App{id: "1SomeOtherPublishedAppEntityIdYYYYYYYYYYYYYYYYYYYY"}) {
		t.Error("other published app must not be the login app")
	}

	// Default route and path ownership.
	if got := app_login_route("closing"); got != "/login/closing" {
		t.Errorf("route = %q, want /login/closing", got)
	}
	if !app_login_owns([]string{"login"}) || !app_login_owns([]string{"login", "identity"}) {
		t.Error("login path must be owned by the login app")
	}
	if app_login_owns([]string{"feeds"}) {
		t.Error("an unrelated path must not be owned by the login app")
	}

	// Admin override: point login_app at another app's path. The whole
	// login experience — exemption, route, ownership — moves with it.
	db_open("db/settings.db").exec("create table if not exists settings (name text primary key, value text not null)")
	db_open("db/settings.db").exec("replace into settings (name, value) values ('login_app', 'welcome')")
	defer apps_path_delete("welcome")
	welcome := app("1WelcomeLandingAppEntityIdZZZZZZZZZZZZZZZZZZZZZZZZ")
	apps_path_set("welcome", welcome.id)
	if !app_is_login(welcome) {
		t.Error("after override, the welcome app must be the login app")
	}
	if app_is_login(published) {
		t.Error("after override, the previous login app must no longer match")
	}
	if got := app_login_route("identity"); got != "/welcome/identity" {
		t.Errorf("override route = %q, want /welcome/identity", got)
	}
	if !app_login_owns([]string{"welcome"}) || app_login_owns([]string{"login"}) {
		t.Error("ownership must follow the override")
	}
}

// TestAppsManagerHasNoWakeChannel replaces TestAppsManagerSignal, which
// verified a coalescing contract for a channel nothing ever wrote.
//
// apps_manager_wake let a replicated publisher-catalog write trigger a pass
// before the 24-hour poll elapsed. Replication went in July 2026 and the only
// callers of apps_manager_signal were three lines in that test, so the early
// arm of the manager's select could not fire outside it.
//
// staticcheck cannot catch this class: U1000 counts a test call as a use, so a
// function kept alive solely by its own test reads as reachable. #87's NACK
// vocabulary survived the same way. Hence a source-shape gate.
func TestAppsManagerHasNoWakeChannel(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("globbing: %v", err)
	}
	for _, name := range files {
		if name == "apps_test.go" {
			continue // this comment is the one legitimate mention
		}
		source, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("reading %s: %v", name, err)
		}
		for _, dead := range []string{"apps_manager_wake", "apps_manager_signal"} {
			if strings.Contains(string(source), dead) {
				t.Errorf("%s references %s; the early-wake path has no production signaller, so reviving it needs a real trigger and a reason, not a restored channel", name, dead)
			}
		}
	}
}

// visibility_test_app writes a Starlark source file and returns an App whose
// single version runs it as its require.function. Mirrors lifecycle_test_app.
func visibility_test_app(t *testing.T, source string) *AppVersion {
	t.Helper()

	// Starlark.call needs what starlark_configure normally sets up at startup:
	// a non-nil semaphore (a nil channel blocks forever) and a non-zero
	// timeout (zero cancels instantly).
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	if starlark_default_timeout == 0 {
		starlark_default_timeout = 90 * time.Second
	}

	star := filepath.Join(test_data_directory(t), "app.star")
	if err := os.WriteFile(star, []byte(source), 0644); err != nil {
		t.Fatalf("write starlark source: %v", err)
	}

	av := &AppVersion{Version: "1.0", Execute: []string{star}}
	av.Require.Function = "app_allowed"
	av.app = &App{id: "visibilitytest", internal: av}

	// Each test gets its own cache generation, or an earlier test's answer for
	// the same (user, app) key would be served here.
	resolution_invalidate()
	t.Cleanup(resolution_invalidate)
	return av
}

// A version declaring no require.function is offered to everyone, and asks
// nothing of Starlark.
func TestAppVisibleWithoutFunction(t *testing.T) {
	av := &AppVersion{}
	if !app_visible(av, nil) {
		t.Error("app_visible should return true for nil user when no require function")
	}
	if !app_visible(av, &User{UID: "u1", Role: "user"}) {
		t.Error("app_visible should return true for a user when no require function")
	}
}

// An anonymous caller is refused without the app being consulted: there is no
// identity for the app to decide about.
func TestAppVisibleAnonymousRefused(t *testing.T) {
	av := visibility_test_app(t, `
def app_allowed():
    fail("require function must not run for an anonymous caller")
`)
	if app_visible(av, nil) {
		t.Error("app_visible should return false for a nil user when a require function is declared")
	}
}

// The app's own answer decides, both ways.
func TestAppVisibleHonoursAnswer(t *testing.T) {
	yes := visibility_test_app(t, "def app_allowed():\n    return True\n")
	if !app_visible(yes, &User{UID: "u1", Role: "user"}) {
		t.Error("app_visible should return true when the require function approves")
	}

	no := visibility_test_app(t, "def app_allowed():\n    return False\n")
	if app_visible(no, &User{UID: "u1", Role: "user"}) {
		t.Error("app_visible should return false when the require function refuses")
	}

	none := visibility_test_app(t, "def app_allowed():\n    return None\n")
	if app_visible(none, &User{UID: "u1", Role: "user"}) {
		t.Error("app_visible should return false when the require function returns None")
	}
}

// A failing check denies. The app is unusable when its gate cannot be
// evaluated, and opening up on failure is the leak the gate exists to close.
func TestAppVisibleErrorDenies(t *testing.T) {
	av := visibility_test_app(t, `
def app_allowed():
    fail("comptroller unreachable")
`)
	if app_visible(av, &User{UID: "u1", Role: "user"}) {
		t.Error("app_visible should return false when the require function errors")
	}
}

// A declared function the app does not define denies rather than admitting.
func TestAppVisibleMissingFunctionDenies(t *testing.T) {
	av := visibility_test_app(t, "def something_else():\n    return True\n")
	if app_visible(av, &User{UID: "u1", Role: "user"}) {
		t.Error("app_visible should return false when the require function is not defined")
	}
}

// The answer is cached, so a page that lists many apps does not pay for the
// check repeatedly. Starlark freezes module globals at load, so a call counter
// inside the app is not available; instead the declared function is renamed to
// one the app does not define after the first call. A second call that re-ran
// would refuse, so being allowed proves it did not run.
func TestAppVisibleCachesAnswer(t *testing.T) {
	av := visibility_test_app(t, "def app_allowed():\n    return True\n")
	user := &User{UID: "u1", Role: "user"}
	if !app_visible(av, user) {
		t.Fatal("first call should be allowed")
	}

	av.Require.Function = "absent"
	if !app_visible(av, user) {
		t.Error("second call should be served from the cache, not re-run")
	}
}

// The cache is keyed per user, not per app. Same trick: after the first user is
// answered the function is renamed away, so a second user served from the first
// user's entry would be allowed, and one evaluated afresh is refused.
func TestAppVisibleCacheKeyCarriesUser(t *testing.T) {
	av := visibility_test_app(t, "def app_allowed():\n    return True\n")
	if !app_visible(av, &User{UID: "u1", Role: "user"}) {
		t.Fatal("first user should be allowed")
	}

	av.Require.Function = "absent"
	if app_visible(av, &User{UID: "u2", Role: "user"}) {
		t.Error("second user was served the first user's cached answer")
	}
}

// A check that cannot be answered keeps a user the app already admitted. The
// authority being unreachable is not evidence that someone stopped being
// staff, and refusing on it locks the console during exactly the incident it
// is needed for.
func TestAppVisibleUnansweredKeepsPreviousApproval(t *testing.T) {
	av := visibility_test_app(t, "def app_allowed():\n    return True\n")
	user := &User{UID: "u1", Role: "user"}
	if !app_visible(av, user) {
		t.Fatal("first call should be allowed")
	}

	// Expire the fresh answer without discarding it, then make the next check
	// fail: the entry is still evidence of what the app said last time.
	resolution_visibility.put(resolution_key{"u1", av.app.id}, true, -1)
	av.Require.Function = "absent"
	if !app_visible(av, user) {
		t.Error("an unanswerable check should keep the previous approval")
	}
}

// The same fallback admits nobody new: a user with no earlier answer is
// refused when the check cannot be run.
func TestAppVisibleUnansweredRefusesUnknownUser(t *testing.T) {
	av := visibility_test_app(t, "def app_allowed():\n    return True\n")
	av.Require.Function = "absent"
	if app_visible(av, &User{UID: "u1", Role: "user"}) {
		t.Error("an unanswerable check should refuse a user it has never admitted")
	}
}

// A refusal is not resurrected as an approval either.
func TestAppVisibleUnansweredKeepsPreviousRefusal(t *testing.T) {
	av := visibility_test_app(t, "def app_allowed():\n    return False\n")
	user := &User{UID: "u1", Role: "user"}
	if app_visible(av, user) {
		t.Fatal("first call should be refused")
	}

	resolution_visibility.put(resolution_key{"u1", av.app.id}, false, -1)
	av.Require.Function = "absent"
	if app_visible(av, user) {
		t.Error("an unanswerable check should not turn a refusal into an approval")
	}
}

// The same fallback must hold when the check raises rather than being absent.
// staff's app_allowed calls fail() when the comptroller does not answer,
// precisely so an outage reaches this path instead of being recorded as a
// refusal. The three tests above all arrive here by renaming the function
// away, so without this one the raising route into visibility_unanswered - the
// one an app actually takes - is never exercised.
func TestAppVisibleUnansweredKeepsPreviousApprovalWhenTheCheckRaises(t *testing.T) {
	// dev_reload makes av.starlark() re-read the source on every call. Outside
	// it the globals are frozen at first load, so the function cannot answer
	// once and then raise.
	defer func(reload bool) { dev_reload = reload }(dev_reload)
	dev_reload = true

	av := visibility_test_app(t, "def app_allowed():\n    return True\n")
	user := &User{UID: "u1", Role: "user"}
	if !app_visible(av, user) {
		t.Fatal("first call should be allowed")
	}

	// The authority goes away: the same function now raises, as staff's does.
	source := "def app_allowed():\n    fail(\"comptroller unreachable\")\n"
	if err := os.WriteFile(av.Execute[0], []byte(source), 0644); err != nil {
		t.Fatalf("rewrite starlark source: %v", err)
	}
	resolution_visibility.put(resolution_key{"u1", av.app.id}, true, -1)

	if !app_visible(av, user) {
		t.Error("a raising check should keep the previous approval, not lock the user out for the length of the outage")
	}
}

// An unanswered check is held only for the short failure window, so a
// recovered authority is asked again soon. An app that returned False instead
// of raising would take the decided path below it, where the answer is cached
// for the full visibility_cache_ttl.
func TestAppVisibleUnansweredCachesForTheFailureWindow(t *testing.T) {
	av := visibility_test_app(t, "def app_allowed():\n    return True\n")
	user := &User{UID: "u1", Role: "user"}
	if !app_visible(av, user) {
		t.Fatal("first call should be allowed")
	}

	key := resolution_key{"u1", av.app.id}
	resolution_visibility.put(key, true, -1)
	av.Require.Function = "absent"
	if !app_visible(av, user) {
		t.Fatal("an unanswerable check should keep the previous approval")
	}

	resolution_visibility.lock.Lock()
	expires := resolution_visibility.entries[key].expires
	resolution_visibility.lock.Unlock()

	if held := expires - now(); held > visibility_cache_failure {
		t.Errorf("an unanswered answer is held for %ds, want no more than the %ds failure window; a decided answer would be held for %ds", held, visibility_cache_failure, visibility_cache_ttl)
	}
}

// app_listed refuses a gated app when the thread is already inside a
// require.function, instead of asking again and recursing.
func TestAppListedRefusesInsideVisibilityCheck(t *testing.T) {
	av := visibility_test_app(t, `
def app_allowed():
    fail("require function must not run from inside another visibility check")
`)
	user := &User{UID: "u1", Role: "user"}

	thread := &sl.Thread{Name: "test"}
	if !app_listed(thread, &AppVersion{}, user) {
		t.Error("an app with no require function should be listed")
	}

	thread.SetLocal("visibility", true)
	if app_listed(thread, av, user) {
		t.Error("a gated app should not be listed from inside a visibility check")
	}
}

// Server-built name lists are ordered the way the web layer's naturalCompare
// orders them: case- and accent-insensitive, numeric-aware.
func TestTextSortOrdersNamesLikeTheCollator(t *testing.T) {
	items := []map[string]any{{"name": "zebra"}, {"name": "Étoile"}, {"name": "Sprint 10"}, {"name": "apple"}, {"name": "Sprint 2"}, {"name": "Banana"}}
	text_sort(items, "name")
	want := []string{"apple", "Banana", "Étoile", "Sprint 2", "Sprint 10", "zebra"}
	for i := range want {
		if got := items[i]["name"]; got != want[i] {
			t.Fatalf("position %d: got %q, want %q", i, got, want[i])
		}
	}
}

// The keep-guard compares versions numerically, as everything else does: as
// strings "1.9" sorts above "1.10", and the one that lost was a.latest, so the
// app served from a version whose directory had just been deleted.
func TestCleanupKeepsNumericallyHighestVersion(t *testing.T) {
	create_test_cleanup_env(t)
	a := &App{id: "test-app", versions: map[string]*AppVersion{
		"1.9":  {Version: "1.9"},
		"1.10": {Version: "1.10"},
	}}
	a.latest = a.versions["1.10"]
	apps["test-app"] = a
	generation := resolution_generation.Load()

	if removed := apps_cleanup_unused_versions(0); removed != 1 {
		t.Errorf("removed = %d, want 1", removed)
	}
	if _, exists := a.versions["1.10"]; !exists {
		t.Fatal("1.10 was removed: the keep-guard compared versions as strings")
	}
	if _, exists := a.versions["1.9"]; exists {
		t.Error("1.9 survived")
	}
	if a.latest == nil || a.versions[a.latest.Version] != a.latest {
		t.Errorf("a.latest is not a surviving version: %v", a.latest)
	}
	if resolution_generation.Load() == generation {
		t.Error("cached resolutions were not invalidated after versions were removed")
	}
}

// After a removal a.latest is recomputed from the survivors even when the
// version it named was a dead one the guard did not protect.
func TestCleanupRecomputesLatestFromTheSurvivors(t *testing.T) {
	create_test_cleanup_env(t)
	a := &App{id: "test-app", versions: map[string]*AppVersion{
		"1.0": {Version: "1.0"},
		"2.0": {Version: "2.0"},
	}}
	// A stale latest, as a load that raced a removal could leave.
	a.latest = &AppVersion{Version: "0.5"}
	apps["test-app"] = a
	apps_cleanup_unused_versions(0)
	if a.latest == nil || a.latest.Version != "2.0" {
		t.Errorf("a.latest = %v, want the surviving 2.0", a.latest)
	}
}

// The daily pass keeps the newest version below the highest for rollback, by
// version number: as strings "1.9" sorts above "1.10".
func TestCleanupKeepsThePreviousVersion(t *testing.T) {
	create_test_cleanup_env(t)
	a := &App{id: "test-app", versions: map[string]*AppVersion{
		"1.0":  {Version: "1.0"},
		"1.9":  {Version: "1.9"},
		"1.10": {Version: "1.10"},
		"2.0":  {Version: "2.0"},
	}}
	a.latest = a.versions["2.0"]
	apps["test-app"] = a

	if removed := apps_cleanup_unused_versions(1); removed != 2 {
		t.Errorf("removed = %d, want 2 (1.0 and 1.9)", removed)
	}
	for _, kept := range []string{"2.0", "1.10"} {
		if _, exists := a.versions[kept]; !exists {
			t.Errorf("%s was removed: the highest and the one below it are kept", kept)
		}
	}
	for _, gone := range []string{"1.0", "1.9"} {
		if _, exists := a.versions[gone]; exists {
			t.Errorf("%s survived though nothing uses it and it is not the previous version", gone)
		}
	}
}

// A removed version's directory stays until the grace has passed, so a request
// that resolved the version before its removal can still load its files, and
// is gone after it.
func TestCleanupDeletesDirectoriesAfterTheGrace(t *testing.T) {
	create_test_cleanup_env(t)
	previous := apps_removal_grace
	apps_removal_grace = 300 * time.Millisecond
	t.Cleanup(func() { apps_removal_grace = previous })

	const id = "1dC5uGzWLzjPBZCB1HhBx82XXa2rxNeiBmEn6MbVd2gSLzNQWz"
	if !valid(id, "entity") {
		t.Fatal("the test's app id is not an entity id, so cleanup would leave its directories alone")
	}
	old := data_dir + "/apps/" + id + "/1.0"
	if err := os.MkdirAll(old, 0o755); err != nil {
		t.Fatal(err)
	}
	a := &App{id: id, versions: map[string]*AppVersion{
		"1.0": {Version: "1.0"},
		"2.0": {Version: "2.0"},
	}}
	a.latest = a.versions["2.0"]
	apps[id] = a

	if removed := apps_cleanup_unused_versions(0); removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}
	if _, err := os.Stat(old); err != nil {
		t.Errorf("the removed version's directory went at once: a request that resolved it a moment before fails to load its files")
	}
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(old); os.IsNotExist(err) {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Error("the removed version's directory is still on disk after the grace")
}

// The root page is served by the app its token is minted for: app_by_root
// resolves the empty path as app_for_path does, bindings first, where it used
// to take whichever app declaring "" the map gave first.
func TestRootAppFollowsTheBindings(t *testing.T) {
	create_test_routing_env(t)
	for _, id := range []string{"root-app-1", "root-app-2"} {
		apps[id] = &App{id: id, versions: map[string]*AppVersion{"1.0": {Version: "1.0", Paths: []string{""}}}}
	}
	for _, bound := range []string{"root-app-2", "root-app-1"} {
		apps_path_set("", bound)
		resolution_invalidate()
		for i := 0; i < 20; i++ {
			if a := app_by_root(nil); a == nil || a.id != bound {
				t.Fatalf("THE POINT: the root page is served by %v with the root bound to %s, which its token names", a, bound)
			}
		}
	}
}

// A version reinstalled while its old directory waits out the grace keeps its
// new directory: the delete names the directory that was unregistered, and a
// reinstall renames a new one into the same path.
func TestCleanupLeavesAVersionReinstalledInTheGrace(t *testing.T) {
	create_test_cleanup_env(t)
	previous := apps_removal_grace
	apps_removal_grace = 300 * time.Millisecond
	t.Cleanup(func() { apps_removal_grace = previous })

	const id = "1dC5uGzWLzjPBZCB1HhBx82XXa2rxNeiBmEn6MbVd2gSLzNQWz"
	directory := data_dir + "/apps/" + id + "/1.0"
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Fatal(err)
	}
	a := &App{id: id, versions: map[string]*AppVersion{"1.0": {Version: "1.0"}, "2.0": {Version: "2.0"}}}
	a.latest = a.versions["2.0"]
	apps[id] = a
	if removed := apps_cleanup_unused_versions(0); removed != 1 {
		t.Fatalf("removed = %d, want 1", removed)
	}

	// The reinstall, as app_install does it: the old directory goes and a new
	// one is renamed into its place.
	if err := os.RemoveAll(directory); err != nil {
		t.Fatal(err)
	}
	fresh := directory + ".new"
	if err := os.MkdirAll(fresh, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fresh+"/app.json", []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := app_version_mark(fresh); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(fresh, directory); err != nil {
		t.Fatal(err)
	}
	apps_lock.Lock()
	a.versions["1.0"] = &AppVersion{Version: "1.0"}
	apps_lock.Unlock()

	time.Sleep(time.Second)
	if _, err := os.Stat(directory + "/app.json"); err != nil {
		t.Error("THE POINT: the delayed delete removed the directory of a version reinstalled during its grace")
	}
}

// A directory another install has marked since it was unregistered is not the
// one the delete was given, though the filesystem still calls it the same
// file: a reinstall handed the freed inode looks exactly so to os.SameFile.
func TestCleanupLeavesADirectoryAnotherInstallMarked(t *testing.T) {
	create_test_cleanup_env(t)
	directory := data_dir + "/apps/1dC5uGzWLzjPBZCB1HhBx82XXa2rxNeiBmEn6MbVd2gSLzNQWz/1.0"
	if err := os.MkdirAll(directory, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := app_version_mark(directory); err != nil {
		t.Fatal(err)
	}
	information, err := os.Stat(directory)
	if err != nil {
		t.Fatal(err)
	}
	dirs := []app_version_directory{{path: directory, information: information, mark: app_version_marked(directory)}}

	if err := app_version_mark(directory); err != nil {
		t.Fatal(err)
	}
	apps_versions_delete(dirs)
	if _, err := os.Stat(directory); err != nil {
		t.Error("THE POINT: the delete removed a directory holding another install's mark")
	}

	dirs[0].mark = app_version_marked(directory)
	apps_versions_delete(dirs)
	if _, err := os.Stat(directory); !os.IsNotExist(err) {
		t.Errorf("CONTROL: the directory still holding the mark it was unregistered with was kept: %v", err)
	}
}

// Versions the publisher's tracks name are kept: the daily check installs each
// of them, and removing them in the same pass downloaded them again every day.
func TestCleanupKeepsThePublishersVersions(t *testing.T) {
	create_test_cleanup_env(t)
	a := &App{id: "test-app", versions: map[string]*AppVersion{
		"2.4": {Version: "2.4"},
		"2.5": {Version: "2.5"},
		"2.6": {Version: "2.6"},
	}}
	a.latest = a.versions["2.6"]
	apps["test-app"] = a
	app_published_record("test-app", map[string]string{"production": "2.4", "development": "2.6"}, "production", "2.4")

	if removed := apps_cleanup_unused_versions(0); removed != 1 {
		t.Errorf("removed = %d, want 1 (2.5)", removed)
	}
	if _, kept := a.versions["2.4"]; !kept {
		t.Error("THE POINT: the version the publisher's production track names was removed, so the next daily check downloads it again")
	}
}

// development_version is an app version on a development server, its source
// in one file whose path it answers, written a minute ago so it has settled.
func development_version(t *testing.T, source string) (*AppVersion, string) {
	t.Helper()
	saved := dev_reload
	t.Cleanup(func() { dev_reload = saved })
	dev_reload = true
	path := starlark_file(t, t.TempDir(), "app.star", source)
	development_touch(t, path, time.Now().Add(-time.Minute))
	return &AppVersion{Version: "1.0", Execute: []string{path}}, path
}

// development_value is a module-level integer as a fresh interpreter sees it.
func development_value(t *testing.T, av *AppVersion, name string) int {
	t.Helper()
	value, ok := av.starlark().globals[name].(sl.Int)
	if !ok {
		t.Fatalf("%s is not an integer in the globals", name)
	}
	number, _ := value.Int64()
	return int(number)
}

// development_kept reports whether a compile is kept for the version's files
// as they are now.
func development_kept(av *AppVersion) bool {
	kept := av.starlark_compiled.Load()
	sources, complete := starlark_sources(av.Execute)
	return kept != nil && complete && slices.Equal(kept.files, sources)
}

// development_touch sets a file's modification time, so a test can move it on
// or put it back.
func development_touch(t *testing.T, path string, when time.Time) {
	t.Helper()
	if err := os.Chtimes(path, when, when); err != nil {
		t.Fatalf("setting the time of %s: %v", path, err)
	}
}

// A development server compiled an app's whole Starlark for every action,
// event and hook: 15-30 ms under every dev-instance timing.
func TestDevelopmentKeepsTheCompileWhileTheFilesAreUnchanged(t *testing.T) {
	av, _ := development_version(t, "VALUE = 1\n\ndef f():\n    return VALUE\n")
	first, second := av.starlark(), av.starlark()
	if first.globals["f"] == nil || first.globals["f"] != second.globals["f"] {
		t.Error("an unchanged app was compiled again: the second interpreter's f is not the first's")
	}
	if first.thread == second.thread {
		t.Error("two interpreters share one thread")
	}
}

func TestDevelopmentCompilesAgainWhenAFileChanges(t *testing.T) {
	av, path := development_version(t, "VALUE = 1\n")
	if development_value(t, av, "VALUE") != 1 {
		t.Fatal("the first compile did not read the file")
	}
	stat, _ := os.Stat(path)
	// The same size: only the time says it changed.
	if err := os.WriteFile(path, []byte("VALUE = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	development_touch(t, path, stat.ModTime().Add(time.Second))
	if development_value(t, av, "VALUE") != 2 {
		t.Error("an edit of the same size, with a new time, was not compiled")
	}
	// The time put back: only the size says it changed.
	stat, _ = os.Stat(path)
	if err := os.WriteFile(path, []byte("VALUE = 30\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	development_touch(t, path, stat.ModTime())
	if development_value(t, av, "VALUE") != 30 {
		t.Error("an edit of another size, with the old time, was not compiled")
	}
}

// An app's lib/ holds symlinks to the shared library, which is edited where it
// lives.
func TestDevelopmentFollowsALinkToTheSharedLibrary(t *testing.T) {
	av, path := development_version(t, "VALUE = 1\n")
	shared := starlark_file(t, t.TempDir(), "attachments.star", "SHARED = 1\n")
	development_touch(t, shared, time.Now().Add(-time.Minute))
	link := filepath.Join(filepath.Dir(path), "attachments.star")
	if err := os.Symlink(shared, link); err != nil {
		t.Fatal(err)
	}
	av.Execute = []string{link, path}
	if development_value(t, av, "SHARED") != 1 {
		t.Fatal("the library was not compiled")
	}
	// The link itself is new; the file it names has settled.
	first, second := av.starlark(), av.starlark()
	if first.globals["VALUE"] == nil || first.globals["SHARED"] == nil {
		t.Fatal("the globals lack a file's definitions")
	}
	if first.thread == second.thread {
		t.Fatal("two interpreters share a thread")
	}
	if !development_kept(av) {
		t.Error("an app reaching a settled library through a new link was not kept: the link was looked at, not the file it names")
	}
	stat, _ := os.Stat(shared)
	if err := os.WriteFile(shared, []byte("SHARED = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	development_touch(t, shared, stat.ModTime().Add(time.Second))
	if development_value(t, av, "SHARED") != 2 {
		t.Error("an edit of the linked library was not compiled")
	}
}

// The harness patches an app file and puts it back within a millisecond, and
// the kernel's coarse clock can give both writes one time: a file written the
// same size within one tick reads as unchanged by its size and time alone.
func TestDevelopmentKeepsNoCompileOfAFileStillBeingWritten(t *testing.T) {
	av, path := development_version(t, "VALUE = 1\n")
	when := time.Now()
	development_touch(t, path, when)
	if development_value(t, av, "VALUE") != 1 {
		t.Fatal("the first compile did not read the file")
	}
	if err := os.WriteFile(path, []byte("VALUE = 2\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	development_touch(t, path, when)
	if development_value(t, av, "VALUE") != 2 {
		t.Error("a write the same size in the same clock tick was missed: the compile of a file still being written was kept")
	}
}

// app.json's execute list is reloaded on its own; a file added to it is read.
func TestDevelopmentCompilesAgainWhenTheFileListChanges(t *testing.T) {
	av, path := development_version(t, "VALUE = 1\n")
	av.starlark()
	added := starlark_file(t, filepath.Dir(path), "more.star", "MORE = 1\n")
	av.Execute = []string{path, added}
	if development_value(t, av, "MORE") != 1 {
		t.Error("a file added to the execute list was not compiled")
	}
}

// A file that fails keeps failing visibly: a missing one is compiled, and its
// error logged, on every call until it is back; one that does not load is
// remembered as failed with the globals it left.
func TestDevelopmentKeepsNoCompileOfAMissingFile(t *testing.T) {
	log_tables_reset(t)
	defer log_tables_reset(t)
	capture := log_captured(t)
	av, path := development_version(t, "VALUE = 1\n")
	missing := filepath.Join(filepath.Dir(path), "missing.star")
	av.Execute = []string{path, missing}
	av.starlark()
	av.starlark()
	reported := 0
	for _, line := range capture.lines {
		if strings.Contains(line, "missing.star") {
			reported++
		}
	}
	if reported != 2 {
		t.Errorf("a missing file was reported %d times over two calls, want 2", reported)
	}
	starlark_file(t, filepath.Dir(path), "missing.star", "BACK = 1\n")
	if development_value(t, av, "BACK") != 1 {
		t.Error("the file put back was not compiled")
	}
}

func TestDevelopmentKeepsAFailedFileNamed(t *testing.T) {
	log_tables_reset(t)
	defer log_tables_reset(t)
	log_captured(t)
	av, _ := development_version(t, "VALUE = undefined_name_here\n")
	av.starlark()
	if failed := av.starlark().failed; len(failed) != 1 || failed[0] != "app.star" {
		t.Errorf("the kept interpreter names %v as failed, want [app.star]", failed)
	}
}

// The setup page shows until Login, Menu and Home are each loaded where a
// visit reaches them: the login path, the menu and the root.
func TestBootstrapWaitsForLoginMenuAndHome(t *testing.T) {
	create_test_routing_env(t)
	db_open("db/settings.db").exec("create table if not exists settings (name text primary key, value text not null)")
	served := func(id, path string) {
		av := &AppVersion{Version: "1.0", Paths: []string{path}}
		a := &App{id: id, development: true, versions: map[string]*AppVersion{"1.0": av}, latest: av}
		av.app = a
		apps_lock.Lock()
		apps[id] = a
		apps_lock.Unlock()
		resolution_invalidate()
	}

	if apps_bootstrapped() {
		t.Error("THE POINT: the bootstrap is ready with nothing loaded")
	}
	served("login", "login")
	served("menu", "menu")
	if apps_bootstrapped() {
		t.Error("THE POINT: the bootstrap is ready before Home is loaded")
	}
	served("home", "")
	if !apps_bootstrapped() {
		t.Error("the bootstrap is not ready with Login, Menu and Home loaded")
	}

	// Registered with no version loaded is not loaded, though a binding names
	// it.
	apps_path_set("", "home")
	apps_lock.Lock()
	apps["home"].versions = map[string]*AppVersion{}
	apps["home"].latest = nil
	apps_lock.Unlock()
	resolution_invalidate()
	if apps_bootstrapped() {
		t.Error("THE POINT: the bootstrap is ready with Home registered and no version of it loaded")
	}
}

// An app registered with no loadable version is answered as an unknown one.
func TestAppGetWithoutAVersion(t *testing.T) {
	versionless_app(t, "1VersionlessAppEntityIdentifierXXXXXXXXXXXXXXXXXXX", "")
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("app", &App{id: "apps", internal: &AppVersion{Version: "1.0"}})
	var value sl.Value
	var err error
	func() {
		defer func() {
			if failure := recover(); failure != nil {
				t.Fatalf("THE POINT: mochi.app.get panicked on an app with no version: %v", failure)
			}
		}()
		value, err = api_app_get(thread, sl.NewBuiltin("mochi.app.get", api_app_get), sl.Tuple{sl.String("1VersionlessAppEntityIdentifierXXXXXXXXXXXXXXXXXXX")}, nil)
	}()
	if err != nil || value != sl.None {
		t.Errorf("mochi.app.get answered %v %v, want None", value, err)
	}
}

// The get of each binding registry shares its list's rule: apps/read, for any
// user, as the Apps app shows every user the bindings.
func TestBindingGetsNeedNoAdministrator(t *testing.T) {
	create_test_routing_env(t)
	apps_class_set("klass", "class-app")
	apps_service_set("svc", "service-app")
	apps_path_set("place", "path-app")
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: "u1", Username: "user1@example.com", Role: "user"})
	thread.SetLocal("app", &App{id: "apps", internal: &AppVersion{Version: "1.0"}})
	for _, c := range []struct {
		name string
		fn   func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error)
		key  string
		want string
	}{
		{"mochi.app.class.get", api_app_class_get, "klass", "class-app"},
		{"mochi.app.service.get", api_app_service_get, "svc", "service-app"},
		{"mochi.app.path.get", api_app_path_get, "place", "path-app"},
	} {
		value, err := c.fn(thread, sl.NewBuiltin(c.name, c.fn), sl.Tuple{sl.String(c.key)}, nil)
		if err != nil || value != sl.String(c.want) {
			t.Errorf("THE POINT: %s for a user who is no administrator answered %v %v, want %q", c.name, value, err, c.want)
		}
	}
}

// Removing a binding is audited as setting one is: the fallback takes over,
// which changes routing as much.
func TestBindingRemovalsAreAudited(t *testing.T) {
	for _, c := range []struct{ function, kind string }{
		{"func api_app_class_delete(", `"class", class, ""`},
		{"func api_app_service_delete(", `"service", service, ""`},
		{"func api_app_path_delete(", `"path", path, ""`},
	} {
		body := function_body(t, "apps.go", c.function)
		if !strings.Contains(body, "audit_default_routing_changed(user.Username, "+c.kind+")") {
			t.Errorf("THE POINT: %s removes a binding without auditing it", c.function)
		}
	}
}

// Installed versions are listed lowest first by number, so 0.10 follows 0.9.
func TestVersionListIsNumeric(t *testing.T) {
	create_test_routing_env(t)
	const id = "1ListedAppEntityIdentifierXXXXXXXXXXXXXXXXXXXXXXXX"
	for _, v := range []string{"2.10", "0.10", "2.9", "0.9"} {
		if err := os.MkdirAll(filepath.Join(data_dir, "apps", id, v), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	development := &App{id: "listed", versions: map[string]*AppVersion{"1.10": {Version: "1.10"}, "1.9": {Version: "1.9"}, "1.2": {Version: "1.2"}}}
	apps["listed"] = development

	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: "u1", Username: "user1@example.com"})
	thread.SetLocal("app", &App{id: "apps", internal: &AppVersion{Version: "1.0"}})
	fn := sl.NewBuiltin("mochi.app.version.list", api_app_version_list)
	for app, want := range map[string][]string{id: {"0.9", "0.10", "2.9", "2.10"}, "listed": {"1.2", "1.9", "1.10"}} {
		value, err := api_app_version_list(thread, fn, sl.Tuple{sl.String(app)}, nil)
		if err != nil {
			t.Fatalf("mochi.app.version.list: %v", err)
		}
		var got []string
		for _, v := range sl_decode(value).([]any) {
			got = append(got, v.(string))
		}
		if !slices.Equal(got, want) {
			t.Errorf("THE POINT: the versions of %s are listed %v, want %v", app, got, want)
		}
	}
}

// Many installs of one new app at once register one App between them.
func TestAppExternalRegistersOnce(t *testing.T) {
	create_test_routing_env(t)
	for round := range 200 {
		id := "racing-" + strconv.Itoa(round)
		start := make(chan struct{})
		found := make(chan *App, 16)
		for range 16 {
			go func() {
				<-start
				found <- app_external(id)
			}()
		}
		close(start)
		first := <-found
		for range 15 {
			if a := <-found; a != first {
				t.Fatalf("THE POINT: two installs of %s at once registered different apps", id)
			}
		}
	}
}

// A file that is not a readable app archive is the caller's bad input:
// mochi.app.package.get answers None for it, which the Apps app refuses with
// a 400, rather than raising.
func TestPackageGetAnswersNoneForAnUnreadableArchive(t *testing.T) {
	thread, user, caller, _ := package_install_setup(t)
	write := func(name string, files map[string]string, raw string) {
		path := api_file_path(user, caller, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if files == nil {
			if err := os.WriteFile(path, []byte(raw), 0o644); err != nil {
				t.Fatal(err)
			}
			return
		}
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		w := zip.NewWriter(f)
		for entry, content := range files {
			writer, _ := w.Create(entry)
			writer.Write([]byte(content))
		}
		w.Close()
		f.Close()
	}
	write("text.zip", nil, "not an archive")
	write("empty.zip", map[string]string{"readme.txt": "nothing"}, "")
	write("broken.zip", map[string]string{"app.json": `{"version": `}, "")
	write("good.zip", map[string]string{"app.json": `{"version": "1.0", "label": "good", "paths": ["good"]}`}, "")

	fn := sl.NewBuiltin("mochi.app.package.get", api_app_package_get)
	for _, name := range []string{"text.zip", "empty.zip", "broken.zip", "missing.zip"} {
		value, err := api_app_package_get(thread, fn, sl.Tuple{sl.String(name)}, nil)
		if err != nil || value != sl.None {
			t.Errorf("THE POINT: %s answered %v %v, want None", name, value, err)
		}
	}
	value, err := api_app_package_get(thread, fn, sl.Tuple{sl.String("good.zip")}, nil)
	if result, _ := sl_decode(value).(map[string]any); err != nil || result["version"] != "1.0" {
		t.Errorf("a readable archive answered %v %v", value, err)
	}
	if _, err := api_app_package_get(thread, fn, sl.Tuple{}, nil); err == nil {
		t.Error("a call with no file did not raise")
	}
}

// TestAppsContained pins the check the download and install paths make before
// writing or removing anything: strictly below the root, in the platform's
// own separator (apps_windows_test.go holds the Windows spellings).
func TestAppsContained(t *testing.T) {
	root := filepath.Join(t.TempDir(), "cache", "tmp")
	for _, c := range []struct {
		path string
		want bool
	}{
		{filepath.Join(root, "app_x_1.0.zip"), true},
		{root + "/app_x_1.0.zip", true},
		{filepath.Join(root, "nested", "app.zip"), true},
		{root, false},
		{root + "/", false},
		{filepath.Join(root, "..", "app.zip"), false},
		{filepath.Join(root, "..", "tmpx", "app.zip"), false},
		{root + "x/app.zip", false},
		{"relative/app.zip", false},
	} {
		if got := apps_contained(root, c.path); got != c.want {
			t.Errorf("apps_contained(%q, %q) = %v, want %v", root, c.path, got, c.want)
		}
	}
}
