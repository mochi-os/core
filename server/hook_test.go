// Mochi server: core-to-app hooks
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// hook_source records each call of its group/changed handler as an access
// rule of its own, a row the test can read: subject "told", the groups it was
// told of as the operation.
const hook_source = `
def hook_group_changed(e):
    mochi.access.allow("told", "call/" + mochi.uid(), ",".join(e.detail["groups"]), e.code)
`

// hook_test_user is a user with an identity, whose apps can be told.
func hook_test_user(t *testing.T, uid string) *User {
	t.Helper()
	setup_replication_test(t)
	db_create()
	setup_directory_test_schema()
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	if starlark_default_timeout == 0 {
		starlark_default_timeout = 90 * time.Second
	}
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values (?, ?)", uid, uid+"@example.com")
	person := test_entity_id('h')
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', 'Person')", person, fingerprint(person), uid)
	user := user_by_uid(uid)
	if user == nil {
		t.Fatal("the test user could not be read")
	}
	return user
}

// hook_test_app installs a Starlark app declaring the group/changed hook.
func hook_test_app(t *testing.T, id string) *App {
	t.Helper()
	star := filepath.Join(t.TempDir(), id+".star")
	if err := os.WriteFile(star, []byte(hook_source), 0o644); err != nil {
		t.Fatal(err)
	}
	a := app_external(id)
	av := &AppVersion{Version: "1.0", Execute: []string{star}}
	av.Architecture.Engine = "starlark"
	av.Hooks = map[string]AppHook{hook_code_group_changed: {Function: "hook_group_changed"}}
	av.app = a
	apps_lock.Lock()
	a.versions = map[string]*AppVersion{"1.0": av}
	a.latest = av
	a.internal = nil
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, id)
		apps_lock.Unlock()
		resolution_invalidate()
	})
	return a
}

// hook_told answers the groups each call of app's handler was told of, in the
// order the rows sort.
func hook_told(t *testing.T, user *User, app *App) []string {
	t.Helper()
	if !file_exists(filepath.Join(data_dir, "users", user.UID, app.id, "app.db")) {
		return nil
	}
	db := db_app_system(user, app)
	if db == nil {
		t.Fatal("the app's system database could not be opened")
	}
	defer db.close()
	rows, err := db.rows("select operation from access where subject='told' and granter=?", hook_code_group_changed)
	if err != nil {
		t.Fatal(err)
	}
	var told []string
	for _, row := range rows {
		told = append(told, row["operation"].(string))
	}
	sort.Strings(told)
	return told
}

// hook_wait waits for app to have been told count times, and a moment more
// for any telling that should not come.
func hook_wait(t *testing.T, user *User, app *App, count int) []string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) && len(hook_told(t, user, app)) < count {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(4 * group_changes_delay)
	return hook_told(t, user, app)
}

// TestGroupChangesTellTheAppsWhoseRulesNameThem: a change to a group's members
// reaches each app whose rules name that group or a group holding it, once
// for a burst of changes, and no other app; an app with no rules database is
// not given one.
func TestGroupChangesTellTheAppsWhoseRulesNameThem(t *testing.T) {
	user := hook_test_user(t, "u-hooked")
	original := group_changes_delay
	group_changes_delay = 200 * time.Millisecond
	t.Cleanup(func() { group_changes_delay = original })

	forums := hook_test_app(t, "hookforums")
	feeds := hook_test_app(t, "hookfeeds")
	wikis := hook_test_app(t, "hookwikis")
	// Group ids are uids.
	family := "family" + strings.Repeat("0", 26)
	kids := "kids" + strings.Repeat("0", 28)
	work := "work" + strings.Repeat("0", 28)
	for app, subject := range map[*App]string{forums: "@" + family, feeds: "@" + work} {
		db := db_app_system(user, app)
		if db == nil {
			t.Fatal("the app's system database could not be opened")
		}
		db.access_set(subject, "forum/f", "view", true, user.UID)
		db.close()
	}

	people := create_internal_app("hookpeople")
	thread := create_test_thread(user, people)
	call := func(name string, function func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error), args ...sl.Value) {
		t.Helper()
		if _, err := function(thread, sl.NewBuiltin(name, function), sl.Tuple(args), nil); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	// kids sits inside family; the members of kids are members of family.
	call("mochi.group.create", api_group_create, sl.String(family), sl.String("Family"))
	call("mochi.group.create", api_group_create, sl.String(kids), sl.String("Kids"))
	call("mochi.group.add", api_group_add, sl.String(family), sl.String(kids), sl.String("group"))
	if told := hook_wait(t, user, forums, 1); len(told) != 1 || told[0] != family {
		t.Fatalf("CONTROL: after kids joined family, the forums app was told %v, want [family]", told)
	}

	// A burst: two people join kids, one after the other.
	call("mochi.group.add", api_group_add, sl.String(kids), sl.String("someone"), sl.String("user"))
	call("mochi.group.add", api_group_add, sl.String(kids), sl.String("another"), sl.String("user"))
	if told := hook_wait(t, user, forums, 2); len(told) != 2 || told[1] != family {
		t.Errorf("THE POINT: after two people joined kids, inside family, the forums app was told %v, want one more call naming family", told)
	}

	call("mochi.group.remove", api_group_remove, sl.String(kids), sl.String("someone"))
	if told := hook_wait(t, user, forums, 3); len(told) != 3 {
		t.Errorf("THE POINT: after someone left kids, the forums app was told %d times, want 3", len(told))
	}
	call("mochi.group.delete", api_group_delete, sl.String(kids))
	if told := hook_wait(t, user, forums, 4); len(told) != 4 {
		t.Errorf("THE POINT: after kids was deleted from inside family, the forums app was told %d times, want 4", len(told))
	}

	if told := hook_told(t, user, feeds); len(told) != 0 {
		t.Errorf("THE POINT: an app whose rules name no changed group was told %v", told)
	}
	if file_exists(filepath.Join(data_dir, "users", user.UID, wikis.id, "app.db")) {
		t.Error("telling the apps laid a rules database for an app the user had none for")
	}
}

// TestHooksBlockParse: an app.json `hooks` block unmarshals into
// AppVersion.Hooks, and a code outside the catalogue is flagged.
func TestHooksBlockParse(t *testing.T) {
	var av AppVersion
	if err := json.Unmarshal([]byte(`{"version": "1.0", "hooks": {"group/changed": {"function": "hook_group_changed"}, "group/bogus": {"function": "x"}}}`), &av); err != nil {
		t.Fatal(err)
	}
	if got := av.Hooks[hook_code_group_changed].Function; got != "hook_group_changed" {
		t.Errorf("group/changed function = %q, want hook_group_changed", got)
	}
	unknown := hook_catalogue_validate(&av, "test")
	if len(unknown) != 1 || !strings.Contains(unknown[0], "bogus") {
		t.Errorf("unknown hooks = %v, want [group/bogus]", unknown)
	}
}
