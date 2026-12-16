// Mochi server: core-to-app hooks
//
// Core tells an app of a change to data core holds that the app's own
// decisions rest on, by calling the handler the app declares for it in
// app.json's `hooks` block. Like an `errors` handler (error_dispatch), a hook
// runs in-process, on this server, for the user whose data changed, and is
// never queued or routed. The catalogue below is core's: apps subscribe to
// codes, they don't invent them.
//
//	"hooks": {
//	    "group/changed": {"function": "hook_group_changed"}
//	}
//
// group/changed: the membership of one or more of the user's groups changed,
// directly or through a group nested in them. detail["groups"] lists the
// groups whose members changed that the app's access rules name ("@<group>"),
// so an app is told only of groups it already knows, and only when its rules
// name one. Changes made close together reach the app as one call.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"path/filepath"
	rd "runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
)

const hook_code_group_changed = "group/changed"

// hook_catalogue is the set of codes core sends, for app-load validation.
var hook_catalogue = map[string]bool{
	hook_code_group_changed: true,
}

// AppHook is one entry in an app's `hooks` block.
type AppHook struct {
	Function string `json:"function"`
}

// HookEvent is the Starlark object bound as `e` in a hook handler.
type HookEvent struct {
	code   string
	when   int64
	detail map[string]any
}

func (e *HookEvent) AttrNames() []string {
	return []string{"code", "detail", "time"}
}

func (e *HookEvent) Attr(name string) (sl.Value, error) {
	switch name {
	case "code":
		return sl.String(e.code), nil
	case "time":
		return sl.MakeInt64(e.when), nil
	case "detail":
		return sl_encode(e.detail), nil
	default:
		return nil, nil
	}
}

func (e *HookEvent) Freeze()               {}
func (e *HookEvent) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable type: hook") }
func (e *HookEvent) String() string        { return "hook" }
func (e *HookEvent) Truth() sl.Bool        { return sl.True }
func (e *HookEvent) Type() string          { return "hook" }

// hook_catalogue_validate warns about `hooks`-block keys that aren't in the
// catalogue, almost always a typo. Returns the unknown codes.
func hook_catalogue_validate(av *AppVersion, id string) []string {
	var unknown []string
	for code := range av.Hooks {
		if !hook_catalogue[code] {
			unknown = append(unknown, code)
			info("App %q declares unknown hook %q (not in the core catalogue)", id, code)
		}
	}
	return unknown
}

// hook_handler answers the function the user's active version of app declares
// for code, or "" where it declares none.
func hook_handler(user *User, app *App, code string) (*AppVersion, string) {
	av := app.active(user)
	if av == nil || av.Architecture.Engine != "starlark" {
		return nil, ""
	}
	apps_lock.Lock()
	hook := av.Hooks[code]
	apps_lock.Unlock()
	return av, hook.Function
}

// hook_dispatch calls the user's active version of app's handler for code,
// in-process. A no-op where the app declares none.
func hook_dispatch(user *User, app *App, code string, detail map[string]any) {
	if user == nil || app == nil {
		return
	}
	av, function := hook_handler(user, app, code)
	if function == "" {
		return
	}
	if detail == nil {
		detail = map[string]any{}
	}
	e := &HookEvent{code: code, when: now(), detail: detail}

	defer func() {
		if r := recover(); r != nil {
			warn("Hook handler panic: %s code=%q app=%q: %v\n\n%s", function, code, app.id, r, string(rd.Stack()))
		}
	}()

	s := av.starlark()
	s.set("event", e)
	s.set("app", app)
	s.set("user", user)
	s.set("owner", user)
	if _, err := s.call(function, sl.Tuple{e}); err != nil {
		warn("Hook handler %s code=%q app=%q failed: %v", function, code, app.id, err)
	}
}

// group_changes_delay is how long after a change to a user's groups the apps
// are told, so a burst of changes (a person added to several groups, several
// people added to one) reaches each app as one call.
var group_changes_delay = 2 * time.Second

// group_changes holds, for each user, the groups changed since the apps were
// last told; a user's entry exists only while a telling is due.
var group_changes = struct {
	sync.Mutex
	pending map[string]map[string]bool
}{pending: map[string]map[string]bool{}}

// group_changed records that the members of groups changed in owner's user.db,
// and has the apps told a moment later (group_changes_tell).
func group_changed(owner *User, groups []string) {
	if owner == nil || len(groups) == 0 {
		return
	}
	group_changes.Lock()
	set := group_changes.pending[owner.UID]
	due := set == nil
	if due {
		set = map[string]bool{}
		group_changes.pending[owner.UID] = set
	}
	for _, group := range groups {
		set[group] = true
	}
	group_changes.Unlock()
	if due {
		uid := owner.UID
		time.AfterFunc(group_changes_delay, func() {
			guard("group changes", nil, func() { group_changes_tell(uid) })
		})
	}
}

// group_changes_tell tells each of the user's apps that declares the
// group/changed hook of the changed groups its rules name. One telling at a
// time for a user: the changes a running one did not take wait for it, and go
// in the next.
func group_changes_tell(uid string) {
	serial := lock("group changes " + uid)
	serial.Lock()
	defer serial.Unlock()

	group_changes.Lock()
	set := group_changes.pending[uid]
	delete(group_changes.pending, uid)
	group_changes.Unlock()
	if len(set) == 0 {
		return
	}
	user := user_by_uid(uid)
	if user == nil {
		return
	}
	var groups []string
	for group := range set {
		groups = append(groups, group)
	}
	sort.Strings(groups)

	apps_lock.Lock()
	list := make([]*App, 0, len(apps))
	for _, a := range apps {
		list = append(list, a)
	}
	apps_lock.Unlock()
	sort.Slice(list, func(i, j int) bool { return list[i].id < list[j].id })

	for _, app := range list {
		if _, function := hook_handler(user, app, hook_code_group_changed); function == "" {
			continue
		}
		named := group_changes_named(user, app, groups)
		if len(named) == 0 {
			continue
		}
		hook_dispatch(user, app, hook_code_group_changed, map[string]any{"groups": named})
	}
}

// group_changes_named answers which of groups the user's access rules in app
// name. An app the user has no rules database for names none; a database that
// cannot be read names them all, since the app may hold a rule on any.
func group_changes_named(user *User, app *App, groups []string) []any {
	path := filepath.Join("users", user.UID, app.id, "app.db")
	if !file_exists(filepath.Join(data_dir, path)) {
		return nil
	}
	everything := func() []any {
		named := make([]any, 0, len(groups))
		for _, group := range groups {
			named = append(named, group)
		}
		return named
	}
	db := db_app_system(user, app)
	if db == nil {
		return nil
	}
	defer db.close()
	subjects := make([]any, 0, len(groups))
	for _, group := range groups {
		subjects = append(subjects, "@"+group)
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(subjects)), ",")
	rows, err := db.rows("select distinct subject from access where subject in ("+placeholders+") order by subject", subjects...)
	if err != nil {
		info("Group changes: rules of app %q for user %q could not be read: %v", app.id, user.UID, err)
		return everything()
	}
	var named []any
	for _, row := range rows {
		if subject, ok := row["subject"].(string); ok {
			named = append(named, strings.TrimPrefix(subject, "@"))
		}
	}
	return named
}
