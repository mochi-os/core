// Mochi server: Settings and preferences unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"testing"

	sl "go.starlark.net/starlark"
)

// Helper to create a test user with preferences
func create_test_user(t *testing.T) *User {
	t.Helper()
	test_data_directory(t)

	// Create a test user
	user := &User{
		UID:         "u1",
		Username:    "testuser",
		Role:        "user",
		Preferences: map[string]string{},
	}

	return user
}

// Test db_user creates database in user directory
func TestDbUser(t *testing.T) {
	user := create_test_user(t)

	db := db_user(user, "user")
	if db == nil {
		t.Fatal("db_user should return a database")
	}

	// Verify preferences table was created
	exists, err := db.exists("SELECT name FROM sqlite_master WHERE type='table' AND name='preferences'")
	if err != nil {
		t.Fatalf("exists query failed: %v", err)
	}
	if !exists {
		t.Error("preferences table should exist in user.db")
	}
}

// Test db_user with non-settings database
func TestDbUserOtherDb(t *testing.T) {
	user := create_test_user(t)

	db := db_user(user, "other")
	if db == nil {
		t.Fatal("db_user should return a database")
	}

	// Verify preferences table was NOT created for non-settings db
	exists, _ := db.exists("SELECT name FROM sqlite_master WHERE type='table' AND name='preferences'")
	if exists {
		t.Error("preferences table should not exist in non-settings database")
	}
}

// Test user_preferences_load with empty database
func TestUserPreferencesLoadEmpty(t *testing.T) {
	user := create_test_user(t)

	prefs := user_preferences_load(user)
	if prefs == nil {
		t.Fatal("user_preferences_load should return a map")
	}
	if len(prefs) != 0 {
		t.Errorf("prefs should be empty, got %d items", len(prefs))
	}
}

// Test user_preferences_load with data
func TestUserPreferencesLoadWithData(t *testing.T) {
	user := create_test_user(t)

	// Insert some preferences directly
	db := db_user(user, "user")
	db.exec("INSERT INTO preferences (name, value) VALUES ('theme', 'dark')")
	db.exec("INSERT INTO preferences (name, value) VALUES ('language', 'de')")
	db.exec("INSERT INTO preferences (name, value) VALUES ('timezone', 'Europe/Berlin')")

	prefs := user_preferences_load(user)
	if len(prefs) != 3 {
		t.Errorf("prefs should have 3 items, got %d", len(prefs))
	}
	if prefs["theme"] != "dark" {
		t.Errorf("prefs['theme'] = %q, want 'dark'", prefs["theme"])
	}
	if prefs["language"] != "de" {
		t.Errorf("prefs['language'] = %q, want 'de'", prefs["language"])
	}
	if prefs["timezone"] != "Europe/Berlin" {
		t.Errorf("prefs['timezone'] = %q, want 'Europe/Berlin'", prefs["timezone"])
	}
}

// Test user_preference_get with existing preference
func TestUserPreferenceGetExisting(t *testing.T) {
	user := create_test_user(t)

	user.Preferences = map[string]string{
		"theme":    "dark",
		"language": "fr",
	}

	result := user_preference_get(user, "theme", "light")
	if result != "dark" {
		t.Errorf("user_preference_get('theme') = %q, want 'dark'", result)
	}

	result = user_preference_get(user, "language", "en")
	if result != "fr" {
		t.Errorf("user_preference_get('language') = %q, want 'fr'", result)
	}
}

// Test user_preference_get with default
func TestUserPreferenceGetDefault(t *testing.T) {
	user := create_test_user(t)

	user.Preferences = map[string]string{}

	result := user_preference_get(user, "theme", "light")
	if result != "light" {
		t.Errorf("user_preference_get('theme') = %q, want 'light' (default)", result)
	}

	result = user_preference_get(user, "timezone", "UTC")
	if result != "UTC" {
		t.Errorf("user_preference_get('timezone') = %q, want 'UTC' (default)", result)
	}
}

// Test user_preference_set creates new preference
func TestUserPreferenceSetNew(t *testing.T) {
	user := create_test_user(t)

	user.Preferences = map[string]string{}

	user_preference_set(user, "theme", "dark")

	// Check in-memory map was updated
	if user.Preferences["theme"] != "dark" {
		t.Errorf("user.Preferences['theme'] = %q, want 'dark'", user.Preferences["theme"])
	}

	// Check database was updated
	db := db_user(user, "user")
	row, _ := db.row("SELECT value FROM preferences WHERE name = ?", "theme")
	if row == nil || row["value"] != "dark" {
		t.Error("preference should be persisted to database")
	}
}

// Test user_preference_set updates existing preference
func TestUserPreferenceSetUpdate(t *testing.T) {
	user := create_test_user(t)

	user.Preferences = map[string]string{"theme": "light"}

	// Insert initial value
	db := db_user(user, "user")
	db.exec("INSERT INTO preferences (name, value) VALUES ('theme', 'light')")

	// Update it
	user_preference_set(user, "theme", "dark")

	// Check in-memory map was updated
	if user.Preferences["theme"] != "dark" {
		t.Errorf("user.Preferences['theme'] = %q, want 'dark'", user.Preferences["theme"])
	}

	// Check database was updated
	row, _ := db.row("SELECT value FROM preferences WHERE name = ?", "theme")
	if row == nil || row["value"] != "dark" {
		t.Error("preference should be updated in database")
	}

	// Ensure only one row exists
	rows, _ := db.rows("SELECT * FROM preferences WHERE name = ?", "theme")
	if len(rows) != 1 {
		t.Errorf("should have exactly 1 row, got %d", len(rows))
	}
}

// Test user_preference_set with multiple preferences
func TestUserPreferenceSetMultiple(t *testing.T) {
	user := create_test_user(t)

	user.Preferences = map[string]string{}

	user_preference_set(user, "theme", "dark")
	user_preference_set(user, "language", "de")
	user_preference_set(user, "timezone", "Europe/Berlin")

	if len(user.Preferences) != 3 {
		t.Errorf("should have 3 preferences, got %d", len(user.Preferences))
	}

	// Verify all persisted
	db := db_user(user, "user")
	rows, _ := db.rows("SELECT * FROM preferences ORDER BY name")
	if len(rows) != 3 {
		t.Errorf("should have 3 rows in database, got %d", len(rows))
	}
}

// Test preferences survive reload
func TestUserPreferencesPersistence(t *testing.T) {
	user := create_test_user(t)

	user.Preferences = map[string]string{}

	// Set some preferences
	user_preference_set(user, "theme", "dark")
	user_preference_set(user, "language", "ja")

	// Simulate reload by creating new user with same ID
	user2 := &User{
		UID:      user.UID,
		Username: user.Username,
		Role:     user.Role,
	}
	user2.Preferences = user_preferences_load(user2)

	if user2.Preferences["theme"] != "dark" {
		t.Errorf("reloaded theme = %q, want 'dark'", user2.Preferences["theme"])
	}
	if user2.Preferences["language"] != "ja" {
		t.Errorf("reloaded language = %q, want 'ja'", user2.Preferences["language"])
	}
}

// Test user_preference_delete
func TestUserPreferenceDelete(t *testing.T) {
	user := create_test_user(t)

	user.Preferences = map[string]string{}

	// Set a preference
	user_preference_set(user, "to_delete", "value")
	if user.Preferences["to_delete"] != "value" {
		t.Error("preference should be set")
	}

	// Delete it
	deleted := user_preference_delete(user, "to_delete")
	if !deleted {
		t.Error("delete should return true for existing preference")
	}

	// Check in-memory map
	if _, ok := user.Preferences["to_delete"]; ok {
		t.Error("preference should be removed from map")
	}

	// Check database: the preference is a versioned register, so a delete is a
	// tombstone (removed=1), not a row removal — it must be gone from the live view.
	db := db_user(user, "user")
	exists, _ := db.exists("SELECT 1 FROM preferences WHERE name = ? AND removed=0", "to_delete")
	if exists {
		t.Error("preference should be removed (tombstoned) from database")
	}

	// Delete again should return false
	deleted = user_preference_delete(user, "to_delete")
	if deleted {
		t.Error("delete should return false for non-existent preference")
	}
}

// Test global setting_get function (existing functionality)
func TestSettingGet(t *testing.T) {
	test_data_directory(t)

	// Create settings table
	db := db_open("db/settings.db")
	db.exec("create table settings (name text primary key, value text not null)")
	db.exec("INSERT INTO settings (name, value) VALUES ('test_key', 'test_value')")

	result := setting_get("test_key", "default")
	if result != "test_value" {
		t.Errorf("setting_get('test_key') = %q, want 'test_value'", result)
	}

	result = setting_get("nonexistent", "default")
	if result != "default" {
		t.Errorf("setting_get('nonexistent') = %q, want 'default'", result)
	}
}

// Test global setting_set function (existing functionality)
func TestSettingSet(t *testing.T) {
	test_data_directory(t)

	// Create settings table
	db := db_open("db/settings.db")
	db.exec("create table settings (name text primary key, value text not null)")

	setting_set("new_key", "new_value")

	result := setting_get("new_key", "")
	if result != "new_value" {
		t.Errorf("setting_get after set = %q, want 'new_value'", result)
	}

	// Update existing
	setting_set("new_key", "updated")
	result = setting_get("new_key", "")
	if result != "updated" {
		t.Errorf("setting_get after update = %q, want 'updated'", result)
	}
}

func TestSettingEffective(t *testing.T) {
	tmp_dir := test_data_directory(t)
	orig_data_dir := data_dir
	data_dir = tmp_dir
	defer func() { data_dir = orig_data_dir }()

	db := db_open("db/settings.db")
	db.exec("create table settings (name text primary key, value text not null)")

	// No stored row: the registered default applies
	for name, definition := range system_settings {
		if got := setting_effective(name); got != definition.Default {
			t.Errorf("setting_effective(%q) with no stored row = %q, want registered default %q", name, got, definition.Default)
		}
	}

	// Stored row wins over the registered default
	setting_set("apps_install_user", "false")
	if got := setting_effective("apps_install_user"); got != "false" {
		t.Errorf("setting_effective('apps_install_user') with stored row = %q, want 'false'", got)
	}

	// Unregistered names fall back to empty
	if got := setting_effective("no_such_setting"); got != "" {
		t.Errorf("setting_effective('no_such_setting') = %q, want ''", got)
	}
}

// Test system_settings map has required fields
func TestSystemSettingsDefinitions(t *testing.T) {
	required_settings := []string{
		"apps_install_user",
		"server_started",
		"server_version",
		"signup_enabled",
	}

	for _, name := range required_settings {
		def, exists := system_settings[name]
		if !exists {
			t.Errorf("system_settings missing %q", name)
			continue
		}
		if def.Name != name {
			t.Errorf("system_settings[%q].Name = %q, want %q", name, def.Name, name)
		}
		if def.Pattern == "" {
			t.Errorf("system_settings[%q].Pattern is empty", name)
		}
		if def.Description == "" {
			t.Errorf("system_settings[%q].Description is empty", name)
		}
	}
}

// Test read-only settings are marked correctly
func TestSystemSettingsReadOnly(t *testing.T) {
	read_only := []string{"server_version", "server_started"}
	editable := []string{"signup_enabled"}

	for _, name := range read_only {
		def := system_settings[name]
		if !def.ReadOnly {
			t.Errorf("system_settings[%q].ReadOnly should be true", name)
		}
	}

	for _, name := range editable {
		def := system_settings[name]
		if def.ReadOnly {
			t.Errorf("system_settings[%q].ReadOnly should be false", name)
		}
	}
}

// Test user-readable settings are marked correctly
func TestSystemSettingsUserReadable(t *testing.T) {
	user_readable := []string{"apps_install_user", "server_version", "server_started"}
	admin_only := []string{"signup_enabled"}

	for _, name := range user_readable {
		def := system_settings[name]
		if !def.UserReadable {
			t.Errorf("system_settings[%q].UserReadable should be true", name)
		}
	}

	for _, name := range admin_only {
		def := system_settings[name]
		if def.UserReadable {
			t.Errorf("system_settings[%q].UserReadable should be false", name)
		}
	}
}

// Test setting_signup_enabled helper
func TestSettingSignupEnabled(t *testing.T) {
	test_data_directory(t)
	db := db_open("db/settings.db")
	db.exec("create table settings (name text primary key, value text not null)")

	// Default should be true
	if !setting_signup_enabled() {
		t.Error("setting_signup_enabled() default should be true")
	}

	// Set to false
	setting_set("signup_enabled", "false")
	if setting_signup_enabled() {
		t.Error("setting_signup_enabled() should be false after setting to 'false'")
	}

	// Set to true
	setting_set("signup_enabled", "true")
	if !setting_signup_enabled() {
		t.Error("setting_signup_enabled() should be true after setting to 'true'")
	}
}

// Test public settings are marked correctly
func TestSystemSettingsPublic(t *testing.T) {
	public := []string{"apps_install_user", "signup_enabled"}
	non_public := []string{"server_version", "server_started", "email_from"}

	for _, name := range public {
		def := system_settings[name]
		if !def.Public {
			t.Errorf("system_settings[%q].Public should be true", name)
		}
	}

	for _, name := range non_public {
		def := system_settings[name]
		if def.Public {
			t.Errorf("system_settings[%q].Public should be false", name)
		}
	}
}

// Test validation patterns are valid for each setting
func TestSystemSettingsValidation(t *testing.T) {
	tests := []struct {
		name    string
		valid   []string
		invalid []string
	}{
		{
			name:    "apps_install_user",
			valid:   []string{"true", "false"},
			invalid: []string{"yes", "no", "1", "0", "TRUE"},
		},
		{
			name:    "signup_enabled",
			valid:   []string{"true", "false"},
			invalid: []string{"yes", "no", "1", "0", "TRUE"},
		},
	}

	for _, tc := range tests {
		def := system_settings[tc.name]
		for _, v := range tc.valid {
			if !valid(v, def.Pattern) {
				t.Errorf("system_settings[%q] pattern should accept %q", tc.name, v)
			}
		}
		for _, v := range tc.invalid {
			if valid(v, def.Pattern) {
				t.Errorf("system_settings[%q] pattern should reject %q", tc.name, v)
			}
		}
	}
}

// preference_thread builds the Starlark context an app's a.user.preference.set
// runs under, granting preferences/write when asked.
func preference_thread(t *testing.T, user *User, app string, granted bool) *sl.Thread {
	t.Helper()
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", user)
	application := create_external_app(app)
	thread.SetLocal("app", application)
	db := db_user(user, "user")
	db.permissions_setup()
	if granted {
		db.permissions_upsert(application.id, "preferences/write", "", 1)
	}
	return thread
}

func preference_set(t *testing.T, thread *sl.Thread, user *User, name, value string) error {
	t.Helper()
	fn := sl.NewBuiltin("a.user.preference.set", nil)
	_, err := (&UserPreference{user: user}).set(thread, fn, sl.Tuple{sl.String(name), sl.String(value)}, nil)
	return err
}

// The keys core reads and renders are the settings app's to write; any other
// key stays every app's own.
func TestPreferenceSetGatesTheKeysCoreReads(t *testing.T) {
	user := create_test_user(t)
	stranger := preference_thread(t, user, "stranger", false)
	if err := preference_set(t, stranger, user, "language", "de"); err == nil {
		t.Error("an app without preferences/write changed the user's language")
	}
	if err := preference_set(t, stranger, user, "theme", ""); err == nil {
		t.Error("an app without preferences/write wrote the theme")
	}
	if err := preference_set(t, stranger, user, "diff_view", "split"); err != nil {
		t.Errorf("an app could not write its own key: %v", err)
	}
	if user.Preferences["diff_view"] != "split" {
		t.Errorf("own key not stored: %q", user.Preferences["diff_view"])
	}
	if err := preference_set(t, stranger, user, "restore.show", "false"); err != nil {
		t.Errorf("restore.show is the home app's flag and must stay open: %v", err)
	}
	if err := preference_set(t, stranger, user, "bad key!", "x"); err == nil {
		t.Error("a key outside the constant shape was accepted")
	}

	settings := preference_thread(t, user, "settings", true)
	if err := preference_set(t, settings, user, "language", "de"); err != nil {
		t.Errorf("the settings app could not set the language: %v", err)
	}
	if user.Preferences["language"] != "de" {
		t.Errorf("language not stored: %q", user.Preferences["language"])
	}
}

// Deleting a key core reads is gated as writing one is: an app without
// preferences/write cannot put the user's language or theme back to the
// default, and may still delete its own keys.
func TestPreferenceDeleteGatesTheKeysCoreReads(t *testing.T) {
	user := create_test_user(t)
	settings := preference_thread(t, user, "settings", true)
	for name, value := range map[string]string{"language": "de", "theme": "", "diff_view": "split"} {
		if err := preference_set(t, settings, user, name, value); err != nil {
			t.Fatalf("CONTROL: the settings app could not set %s: %v", name, err)
		}
	}
	remove := func(thread *sl.Thread, name string) error {
		t.Helper()
		fn := sl.NewBuiltin("a.user.preference.delete", nil)
		_, err := (&UserPreference{user: user}).delete(thread, fn, sl.Tuple{sl.String(name)}, nil)
		return err
	}

	stranger := preference_thread(t, user, "stranger", false)
	for _, name := range []string{"language", "theme"} {
		if err := remove(stranger, name); err == nil {
			t.Errorf("THE POINT: an app without preferences/write deleted %s", name)
		}
		if _, kept := user.Preferences[name]; !kept {
			t.Errorf("THE POINT: %s is gone after a refused delete", name)
		}
	}
	if err := remove(stranger, "diff_view"); err != nil {
		t.Errorf("an app could not delete its own key: %v", err)
	}
	if err := remove(settings, "language"); err != nil {
		t.Errorf("the settings app could not delete the language: %v", err)
	}
	if _, kept := user.Preferences["language"]; kept {
		t.Error("the settings app's delete of the language did not apply")
	}
}

// A value core reads is checked whoever writes it: a zone the runtime cannot
// load, a select outside its options, or a radius outside the theme shape is
// refused even with the permission.
// An unset locale preference means "auto"; an unset link preference means the
// first listed service, since there is nothing to detect one from.
func TestPreferenceDefaultIsAutoOrTheFirstService(t *testing.T) {
	expected := map[string]string{
		"units":        "auto",
		"week_start":   "auto",
		"timezone":     "auto",
		"maps":         "openstreetmap",
		"flights":      "flightradar24",
		"restore.show": "auto",
	}
	for name, want := range expected {
		if got := preference_default(name); got != want {
			t.Errorf("preference_default(%q) = %q, want %q", name, got, want)
		}
	}
}

func TestPreferenceSetValidatesTheKeysCoreReads(t *testing.T) {
	user := create_test_user(t)
	settings := preference_thread(t, user, "settings", true)
	refused := map[string]string{
		"timezone":     "Nowhere/Invalid",
		"appearance":   "neon",
		"radius":       "url(https://x.example)",
		"language":     "not a tag",
		"restore.show": "maybe",
		"week_start":   "someday",
		"maps":         "apple",
		"flights":      "auto",
	}
	for name, value := range refused {
		if err := preference_set(t, settings, user, name, value); err == nil {
			t.Errorf("%s=%q was accepted", name, value)
		}
		if _, stored := user.Preferences[name]; stored {
			t.Errorf("%s=%q was stored despite the refusal", name, value)
		}
	}
	accepted := map[string]string{
		"timezone":   "Europe/Tallinn",
		"appearance": "dark",
		"radius":     "0.75rem",
		"language":   "pt-br",
		"week_start": "monday",
		"theme":      "",
		"maps":       "google",
		"flights":    "flightaware",
	}
	for name, value := range accepted {
		if err := preference_set(t, settings, user, name, value); err != nil {
			t.Errorf("%s=%q was refused: %v", name, value, err)
		}
	}
}

// TestUserPreferenceGet: a function with no action or event reads the calling
// user's preferences as a.user.preference does; an unset one is None, and a
// call with no user is refused.
func TestUserPreferenceGet(t *testing.T) {
	user := create_test_user(t)
	thread := preference_thread(t, user, "chat", false)
	if err := preference_set(t, thread, user, "chat_policy", "anyone"); err != nil {
		t.Fatal(err)
	}
	fn := sl.NewBuiltin("mochi.user.preference.get", nil)
	if value, err := api_user_preference_get(thread, fn, sl.Tuple{sl.String("chat_policy")}, nil); err != nil || value != sl.String("anyone") {
		t.Errorf("chat_policy = %v, %v", value, err)
	}
	if value, err := api_user_preference_get(thread, fn, sl.Tuple{sl.String("chat_typing")}, nil); err != nil || value != sl.None {
		t.Errorf("an unset preference = %v, %v", value, err)
	}
	thread.SetLocal("user", nil)
	if _, err := api_user_preference_get(thread, fn, sl.Tuple{sl.String("chat_policy")}, nil); err == nil {
		t.Error("a call with no user read a preference")
	}
}
