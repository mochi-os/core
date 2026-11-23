// Mochi server: the order a version's actions are tried in, built once per
// version
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// table_version is a version holding these actions, as a manifest declares
// them.
func table_version(actions ...string) *AppVersion {
	av := &AppVersion{Version: "1.0", Actions: map[string]AppAction{}}
	for _, name := range actions {
		av.Actions[name] = AppAction{Function: "action_" + fmt.Sprint(len(av.Actions)), Public: true}
	}
	av.app = &App{id: "tabletest"}
	return av
}

// Patterns the old keys tied on - files and feature routes, segments, literals
// - are tried in one order: segment by segment a literal ahead of a parameter.
// Ranged over a map, they were tried in whichever order the map gave, which
// changes from call to call, so a path both match went to either. A version
// built in place is ordered afresh on each call, from a fresh range of the map,
// so many calls exercise many orders.
func TestFindActionHasATotalOrder(t *testing.T) {
	cases := []struct {
		actions []string
		path    string
		want    string
	}{
		// forums: a public asset route and a private edit route.
		{[]string{":forum/-/:post/asset/:asset", ":forum/-/:post/:comment/edit"}, "F/-/P/asset/edit", ":forum/-/:post/asset/:asset"},
		// market: a public thumbnail and the owner's photo.
		{[]string{"-/photo/:id/thumbnail", "-/photo/owned/:id"}, "-/photo/owned/thumbnail", "-/photo/owned/:id"},
		// Patterns that match exactly the same paths go by name.
		{[]string{":feed/-/:post", ":feed/-/:comment"}, "F/-/P", ":feed/-/:comment"},
	}
	for _, tt := range cases {
		av := table_version(tt.actions...)
		for round := 0; round < 200; round++ {
			aa := av.find_action(tt.path)
			if aa == nil || aa.name != tt.want {
				got := "nothing"
				if aa != nil {
					got = aa.name
				}
				t.Fatalf("THE POINT: round %d: %q resolved to %s among %q, want %q", round, tt.path, got, tt.actions, tt.want)
			}
		}
	}
}

// Two patterns no path can tell apart are reported when the table is built;
// patterns a literal tells apart are not.
func TestActionTableReportsAlikePatterns(t *testing.T) {
	_, alike := action_table_build(table_version(":feed/-/:post", ":feed/-/:comment", ":feed/-/rss", "-/photo/:id/thumbnail", "-/photo/owned/:id").Actions)
	if len(alike) != 1 || alike[0] != [2]string{":feed/-/:comment", ":feed/-/:post"} {
		t.Errorf("THE POINT: alike pairs %q, want only the two feed patterns, comment first", alike)
	}
	// A pattern of the same shape whose name sorts between them does not
	// hide the pair.
	_, alike = action_table_build(table_version(":a/-/:x", ":m/q/:k", ":z/-/:y").Actions)
	if len(alike) != 1 || alike[0] != [2]string{":a/-/:x", ":z/-/:y"} {
		t.Errorf("alike pairs %q, want the two patterns the literal q does not separate", alike)
	}
}

// table_app writes a manifest declaring these actions to a directory, for
// app_read and a reload to load.
func table_app(t *testing.T, base string, actions ...string) {
	t.Helper()
	manifest := `{"version":"1.0","label":"table","architecture":{"engine":"starlark","version":` + itoa(app_version_maximum) + `},"execute":["app.star"],"actions":{`
	for i, name := range actions {
		if i > 0 {
			manifest += ","
		}
		manifest += fmt.Sprintf(`%q:{"function":"action_%d","public":true}`, name, i)
	}
	manifest += "}}"
	if err := os.WriteFile(filepath.Join(base, "app.json"), []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "app.star"), []byte(""), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A version's table is built when it loads, and a request reads it, not the
// manifest's map: a lookup costs a handful of allocations however many
// actions the app declares, where ordering them per request cost several for
// each. A reload replaces the table with the actions it read.
func TestActionTableBuiltWhenTheVersionLoads(t *testing.T) {
	base := t.TempDir()
	actions := []string{"", "-/list"}
	for i := 0; i < 100; i++ {
		actions = append(actions, fmt.Sprintf(":feed/-/action%d", i), fmt.Sprintf("-/page%d/:item", i))
	}
	table_app(t, base, actions...)
	av, err := app_read("tabletest", base)
	if err != nil {
		t.Fatal(err)
	}
	av.app = &App{id: "tabletest"}
	if av.table.Load() == nil {
		t.Fatal("THE POINT: app_read left the version without its action table")
	}
	if aa := av.find_action("-/page7/x"); aa == nil || aa.name != "-/page7/:item" || aa.parameters["item"] != "x" {
		t.Fatalf("-/page7/x resolved to %+v, want -/page7/:item with item x", aa)
	}
	allocations := testing.AllocsPerRun(50, func() { av.find_action("-/page7/x") })
	if allocations > 10 {
		t.Errorf("THE POINT: a lookup among %d actions made %.0f allocations; the table is being built per request", len(actions), allocations)
	}

	// The map changing in place, as nothing but a reload may, is not what a
	// lookup reads.
	delete(av.Actions, "-/list")
	if aa := av.find_action("-/list"); aa == nil || aa.name != "-/list" {
		t.Errorf("a lookup read the actions map rather than the table built at load: %+v", aa)
	}

	table_app(t, base, "", "-/fresh")
	reload_now(av)
	if aa := av.find_action("-/fresh"); aa == nil || aa.name != "-/fresh" {
		t.Errorf("THE POINT: after a reload -/fresh resolved to %+v, want the reloaded action", aa)
	}
	if aa := av.find_action("-/list"); aa != nil {
		t.Errorf("after a reload that dropped it, -/list resolved to %q", aa.name)
	}
}

// Each lookup answers its own copy, parameters and all: one request's match
// never shows in another's.
func TestFindActionAnswersItsOwnCopy(t *testing.T) {
	av := table_version("-/page/:item")
	first := av.find_action("-/page/one")
	second := av.find_action("-/page/two")
	if first == nil || second == nil || first.parameters["item"] != "one" || second.parameters["item"] != "two" {
		t.Errorf("two lookups answered %+v and %+v, want each its own item", first, second)
	}
	exact := av.find_action("-/page/:item")
	if exact == nil || exact.parameters == nil {
		t.Errorf("an exact name answered %+v, want an empty parameter map", exact)
	}
}
