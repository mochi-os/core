// Mochi server: which published app serves a path more than one declares.
// The app installed first holds it, or the app the server binds it to, which
// is how a default app keeps its paths - never the order a start happens to
// list the app directories in.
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
	"strings"
	"testing"
)

// paths_login is the Login app's id; paths_imposter sorts before it, as an id
// found by generating keys until one does would.
const (
	paths_login    = "1FLjnMyW4ozYZhNMqkXTWYgjcoHA7Wif3B3UeAe45chxWnuP1F"
	paths_imposter = "1AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
)

// paths_installed writes a published app's version to the apps directory, as
// an install leaves it, declaring paths, and records when it was installed.
func paths_installed(t *testing.T, id string, installed int64, paths ...string) {
	t.Helper()
	base := filepath.Join(data_dir, "apps", id, "1.0")
	if err := os.MkdirAll(base, 0o755); err != nil {
		t.Fatal(err)
	}
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = `"` + p + `"`
	}
	manifest := `{"version": "1.0", "label": "app", "paths": [` + strings.Join(quoted, ", ") + `], "architecture": {"engine": "starlark", "version": 4}}`
	if err := os.WriteFile(filepath.Join(base, "app.json"), []byte(manifest), 0o644); err != nil {
		t.Fatal(err)
	}
	db_apps().exec("insert into apps (app, installed) values (?, ?)", id, installed)
}

// paths_restart empties the registry and loads the apps directory again, as a
// start does.
func paths_restart(t *testing.T) {
	t.Helper()
	apps_lock.Lock()
	apps = map[string]*App{}
	apps_lock.Unlock()
	resolution_invalidate()
	apps_load_published()
}

// paths_served is what the loaded version of an app serves.
func paths_served(t *testing.T, id string) []string {
	t.Helper()
	apps_lock.Lock()
	defer apps_lock.Unlock()
	a := apps[id]
	if a == nil || a.latest == nil {
		t.Fatalf("app %s was not loaded", id)
	}
	return slices.Clone(a.latest.Paths)
}

// A package whose id sorts before Login's and declares `login` was demoted
// when it was installed, and kept `login` after the next start because it
// loaded first. The app installed first holds the path at every start.
func TestPathsStayWithTheAppInstalledFirstAfterARestart(t *testing.T) {
	create_test_routing_env(t)
	paths_installed(t, paths_login, 100, "login")
	paths_installed(t, paths_imposter, 200, "login")

	paths_restart(t)

	if got := paths_served(t, paths_login); !slices.Equal(got, []string{"login"}) {
		t.Errorf("THE POINT: Login serves %v after a restart, want [login]", got)
	}
	if got := paths_served(t, paths_imposter); !slices.Equal(got, []string{fingerprint(paths_imposter)}) {
		t.Errorf("THE POINT: the package installed after Login serves %v, want its fingerprint", got)
	}
	if a := app_for_path(nil, "login"); a == nil || a.id != paths_login {
		t.Errorf("THE POINT: the login path opens %v, want Login", a)
	}
}

// A default app's paths are pinned to it, so one stays its own even against
// an app the install times put first, and the pin is honoured at once and at
// the next start.
func TestPathsOfADefaultAppArePinned(t *testing.T) {
	create_test_routing_env(t)
	paths_installed(t, paths_imposter, 100, "login")
	paths_installed(t, paths_login, 200, "login", "signin")
	paths_restart(t)
	if got := paths_served(t, paths_imposter); !slices.Equal(got, []string{"login"}) {
		t.Fatalf("CONTROL: before the pin the app installed first serves %v, want [login]", got)
	}

	apps_pin_default_paths([]DefaultApp{{ID: paths_login}})

	for _, path := range []string{"login", "signin"} {
		if got := apps_path_get(path); got != paths_login {
			t.Errorf("THE POINT: %s is bound to %q, want Login", path, got)
		}
	}
	if got := paths_served(t, paths_login); !slices.Equal(got, []string{"login", "signin"}) {
		t.Errorf("THE POINT: once pinned Login serves %v, want [login signin]", got)
	}
	if got := paths_served(t, paths_imposter); !slices.Equal(got, []string{fingerprint(paths_imposter)}) {
		t.Errorf("THE POINT: once Login's paths are pinned the other app serves %v, want its fingerprint", got)
	}

	paths_restart(t)
	if got := paths_served(t, paths_login); !slices.Equal(got, []string{"login", "signin"}) {
		t.Errorf("THE POINT: after a restart Login serves %v, want [login signin]", got)
	}
	if a := app_login(); a == nil || a.id != paths_login {
		t.Errorf("THE POINT: the login app is %v, want Login", a)
	}
}

// A pin never replaces a binding the administrator made, nor takes a path a
// development app declares.
func TestPathsPinLeavesBindingsAndDevelopmentApps(t *testing.T) {
	create_test_routing_env(t)
	paths_installed(t, paths_login, 100, "login", "menu", "people")
	paths_restart(t)
	development := &AppVersion{Version: "1.0", Paths: []string{"menu"}}
	apps_lock.Lock()
	apps["menu"] = &App{id: "menu", development: true, versions: map[string]*AppVersion{"1.0": development}, latest: development}
	apps_lock.Unlock()
	apps_path_set("people", "chosen")

	apps_pin_default_paths([]DefaultApp{{ID: paths_login}})

	if got := apps_path_get("login"); got != paths_login {
		t.Errorf("login is bound to %q, want Login", got)
	}
	if got := apps_path_get("menu"); got != "" {
		t.Errorf("a path a development app declares was pinned to %q", got)
	}
	if got := apps_path_get("people"); got != "chosen" {
		t.Errorf("the administrator's binding was replaced by %q", got)
	}
}

// A package installed after the published app holding a path is demoted to
// its fingerprint at install, not only at the next start.
func TestPathsAPackageInstalledLaterIsDemoted(t *testing.T) {
	thread, user, caller, id := package_install_setup(t)
	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
		resolution_invalidate()
	})
	paths_installed(t, paths_login, 100, "login")
	apps_load_published()

	package_install_zip(t, api_file_path(user, caller, "later.zip"), "1.0", `"login"`)
	if err := package_install_call(t, thread, id, "later.zip"); err != nil {
		t.Fatalf("install failed: %v", err)
	}

	if got := installed_paths(t, id); !slices.Equal(got, []string{fingerprint(id)}) {
		t.Errorf("THE POINT: the package installed after Login serves %v, want its fingerprint", got)
	}
	if got := paths_served(t, paths_login); !slices.Equal(got, []string{"login"}) {
		t.Errorf("Login serves %v after the install, want [login]", got)
	}
}
