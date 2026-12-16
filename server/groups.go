// Mochi server: Groups for access control
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.
//
// Provides app-level groups that can be used as subjects in access control.
// Groups can contain users or other groups, nested to any depth. Every walk
// of the nesting visits each group once, which is what ends it, so a loop
// left in the data stops it as surely as the top of the nesting does.

package main

import (
	"fmt"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"strings"
)

type GroupMember struct {
	Parent  string `db:"parent"`
	Member  string `db:"member"`
	Type    string `db:"type"`
	Created int64  `db:"created"`
}

var api_group = sls.FromStringDict(sl.String("mochi.group"), sl.StringDict{
	"create":      sl.NewBuiltin("mochi.group.create", api_group_create),
	"get":         sl.NewBuiltin("mochi.group.get", api_group_get),
	"list":        sl.NewBuiltin("mochi.group.list", api_group_list),
	"update":      sl.NewBuiltin("mochi.group.update", api_group_update),
	"delete":      sl.NewBuiltin("mochi.group.delete", api_group_delete),
	"add":         sl.NewBuiltin("mochi.group.add", api_group_add),
	"remove":      sl.NewBuiltin("mochi.group.remove", api_group_remove),
	"members":     sl.NewBuiltin("mochi.group.members", api_group_members),
	"memberships": sl.NewBuiltin("mochi.group.memberships", api_group_memberships),
})

// reg_groups and reg_members are the upsert definitions for the user.db groups
// table (id → name, description) and group_members (keyed by parent + member).
var (
	reg_groups  = upsert_def{"groups", []string{"id"}, []string{"name", "description", "created"}}
	reg_members = upsert_def{"group_members", []string{"parent", "member"}, []string{"type", "created"}}
)

// Create group tables
func (db *DB) groups_setup() {
	db.exec("create table if not exists groups ( id text not null primary key, name text not null, description text not null default '', created integer not null)")
	db.exec("create table if not exists group_members ( parent text not null, member text not null, type text not null, created integer not null, primary key( parent, member ) )")
	db.exec("create index if not exists group_members_member on group_members( member )")
}

// group_members_remove deletes every group_members row matching the predicate.
// The select-then-delete-by-key shape is what row_remove takes: it deletes by
// primary key, so a predicate over any other column has to be resolved to keys
// first.
func (db *DB) group_members_remove(where string, args ...any) {
	rows, _ := db.rows("select parent, member from group_members where ("+where+")", args...)
	for _, r := range rows {
		db.row_remove(reg_members, map[string]any{"parent": r["parent"], "member": r["member"]})
	}
}

// Get all groups a user belongs to
func (db *DB) group_memberships(user string) []string {
	levels, err := db.group_levels(user)
	if err != nil {
		warn("Database error loading group memberships: %v", err)
	}
	var groups []string
	for _, level := range levels {
		groups = append(groups, level...)
	}
	return groups
}

// group_levels answers the groups a user belongs to by depth: first the groups
// holding the user, then the groups holding those, and so on, to the top of the
// nesting: a "No access" veto holds at any depth. A group reached at more than
// one depth is in the shallowest only, so the walk ends once a level finds no
// group it has not met. On a database error it answers the levels walked so far
// with the error, so access_check_any can refuse rather than decide on part of
// the user's groups.
func (db *DB) group_levels(user string) ([][]string, error) {
	var levels [][]string
	seen := make(map[string]bool)

	// Check direct memberships
	current := []string{user}
	current_type := "user"

	for len(current) > 0 {
		// Build query for current level
		placeholders := strings.Repeat("?,", len(current))
		placeholders = placeholders[:len(placeholders)-1]

		args := make([]any, len(current)+1)
		for i, c := range current {
			args[i] = c
		}
		args[len(current)] = current_type

		query := fmt.Sprintf("select parent, member, type, created from group_members where member in (%s) and type=?", placeholders)
		var gms []GroupMember
		err := db.scans(&gms, query, args...)
		if err != nil {
			return levels, err
		}

		// Collect new groups for next iteration
		var next []string
		for _, gm := range gms {
			if !seen[gm.Parent] {
				seen[gm.Parent] = true
				next = append(next, gm.Parent)
			}
		}
		if len(next) > 0 {
			levels = append(levels, next)
		}

		// Next iteration looks for groups containing these groups
		current = next
		current_type = "group"
	}

	return levels, nil
}

// Get members of a group
func (db *DB) group_members(group string, recursive bool) []map[string]any {
	if !recursive {
		rows, _ := db.rows("select member, type from group_members where parent=?", group)
		return rows
	}

	// Recursive: expand nested groups, each once, depth first with members in
	// row order. The walk keeps its own stack of the groups it is inside, so
	// nesting of any depth costs memory, never the goroutine's stack, whose
	// overflow ends the process.
	var results []map[string]any
	seen := make(map[string]bool)
	expanded := make(map[string]bool)
	type frame struct {
		members []GroupMember
		next    int
	}
	var stack []*frame
	enter := func(group string) {
		expanded[group] = true
		var gms []GroupMember
		err := db.scans(&gms, "select member, type from group_members where parent=?", group)
		if err != nil {
			warn("Database error expanding group %q: %v", group, err)
			return
		}
		stack = append(stack, &frame{members: gms})
	}

	enter(group)
	for len(stack) > 0 {
		top := stack[len(stack)-1]
		if top.next >= len(top.members) {
			stack = stack[:len(stack)-1]
			continue
		}
		gm := top.members[top.next]
		top.next++
		switch gm.Type {
		case "user":
			if !seen[gm.Member] {
				seen[gm.Member] = true
				results = append(results, map[string]any{"member": gm.Member, "type": "user"})
			}

		case "group":
			if !expanded[gm.Member] {
				enter(gm.Member)
			}
		}
	}
	return results
}

// group_would_cycle reports whether making member_group a member of group
// would let a group contain itself: group is member_group, or already sits
// inside member_group directly or through other groups. It climbs from group
// through the groups that contain it, looking for member_group. A group that
// already reaches member_group through a subgroup is not a loop; that
// shortcut edge is a legal part of a directed acyclic graph. The climb goes to
// the top of the nesting, each group once, so a loop of any length is found.
func (db *DB) group_would_cycle(group string, member_group string) bool {
	if group == member_group {
		return true
	}

	seen := make(map[string]bool)
	current := []string{group}

	for len(current) > 0 {
		var next []string
		for _, g := range current {
			if seen[g] {
				continue
			}
			seen[g] = true

			var gms []GroupMember
			err := db.scans(&gms, "select parent, member, type, created from group_members where member=? and type='group'", g)
			if err != nil {
				warn("Database error checking group containment: %v", err)
				return false
			}
			for _, gm := range gms {
				if gm.Parent == member_group {
					return true
				}
				next = append(next, gm.Parent)
			}
		}
		current = next
	}

	return false
}

// group_above answers group and every group that holds it, directly or
// through other groups: the groups whose members change when group's do. The
// climb visits each group once, so a loop left in the data ends it. A read
// that fails ends the climb with the groups found so far.
func (db *DB) group_above(group string) []string {
	above := []string{group}
	seen := map[string]bool{group: true}
	current := []string{group}
	for len(current) > 0 {
		var next []string
		for _, g := range current {
			var gms []GroupMember
			if err := db.scans(&gms, "select parent, member, type, created from group_members where member=? and type='group'", g); err != nil {
				warn("Database error reading the groups holding %q: %v", g, err)
				return above
			}
			for _, gm := range gms {
				if !seen[gm.Parent] {
					seen[gm.Parent] = true
					above = append(above, gm.Parent)
					next = append(next, gm.Parent)
				}
			}
		}
		current = next
	}
	return above
}

// mochi.group.create(id, name, description?) -> dict: Create a new group
func api_group_create(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check groups/write permission
	if err := require_permission(t, fn, "groups/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 2 || len(args) > 3 {
		return sl_error(fn, "syntax: <id: string>, <name: string>, [description: string]")
	}

	id, ok := sl.AsString(args[0])
	if !ok || !valid(id, "id") {
		return sl_error(fn, "invalid id")
	}

	name, ok := sl.AsString(args[1])
	if !ok || name == "" {
		return sl_error(fn, "invalid name")
	}

	description := ""
	if len(args) > 2 {
		description, _ = sl.AsString(args[2])
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()
	db.row_write(reg_groups, map[string]any{"id": id, "name": name, "description": description, "created": now()})

	return sl_encode(map[string]any{"id": id, "name": name, "description": description}), nil
}

// mochi.group.get(id) -> dict or None: Get a group by ID
func api_group_get(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()
	row, err := db.row("select * from groups where id=?", id)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	if row == nil {
		return sl.None, nil
	}
	return sl_encode(row), nil
}

// mochi.group.list() -> list: List all groups
func api_group_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Enumerating groups reveals the user's whole group structure, which is why
	// this is gated and mochi.group.get is not: get resolves an id the app already
	// holds, and ids are unguessable uids. That is an assumption about callers -
	// the people app enforces the uid shape on creation, and anything else that
	// creates groups must do the same or this exemption stops being safe.
	if err := require_permission(t, fn, "groups/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()
	// No ORDER BY name: SQL collation gets accents and locale wrong, and the
	// consumer sorts with naturalCompare. Order by an intrinsic column so the
	// result is at least stable.
	rows, err := db.rows("select * from groups order by id")
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl_encode(rows), nil
}

// mochi.group.update(id, name=..., description=...) -> None: Update a group
func api_group_update(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check groups/write permission
	if err := require_permission(t, fn, "groups/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>, name=..., description=...")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()

	// Whole-row read-modify-write: row_write writes every payload column, so the
	// columns this call is not changing have to be read back first or they would
	// be blanked.
	row, _ := db.row("select name, description, created from groups where id=?", id)
	if row == nil {
		return sl.None, nil
	}
	for _, kw := range kwargs {
		key := string(kw[0].(sl.String))
		val, _ := sl.AsString(kw[1])
		switch key {
		case "name":
			row["name"] = val
		case "description":
			row["description"] = val
		}
	}
	db.row_write(reg_groups, map[string]any{"id": id, "name": row["name"], "description": row["description"], "created": row["created"]})

	return sl.None, nil
}

// mochi.group.delete(id) -> None: Delete a group and its memberships
func api_group_delete(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check groups/write permission
	if err := require_permission(t, fn, "groups/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <id: string>")
	}

	id, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid id")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()

	// Read before the links go: the groups holding this one lose its members.
	above := db.group_above(id)
	db.row_remove(reg_groups, map[string]any{"id": id})
	db.group_members_remove("parent=?", id)
	db.group_members_remove("member=? and type='group'", id)
	group_changed(owner, above)

	return sl.None, nil
}

// mochi.group.add(group, member, type) -> bool: Add a member to a group; False when a group member would put a group inside itself
func api_group_add(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check groups/write permission
	if err := require_permission(t, fn, "groups/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 3 {
		return sl_error(fn, "syntax: <group: string>, <member: string>, <type: 'user' or 'group'>")
	}

	group, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid group")
	}

	member, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid member")
	}

	member_type, ok := sl.AsString(args[2])
	if !ok || (member_type != "user" && member_type != "group") {
		return sl_error(fn, "type must be 'user' or 'group'")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()

	// A group inside itself is the caller's mistake, not a fault: answer False
	// so the app can refuse it in its own words, rather than abort the action.
	if member_type == "group" && db.group_would_cycle(group, member) {
		return sl.False, nil
	}

	db.row_write(reg_members, map[string]any{"parent": group, "member": member, "type": member_type, "created": now()})
	group_changed(owner, db.group_above(group))

	return sl.True, nil
}

// mochi.group.remove(group, member) -> None: Remove a member from a group
func api_group_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Check groups/write permission
	if err := require_permission(t, fn, "groups/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 2 {
		return sl_error(fn, "syntax: <group: string>, <member: string>")
	}

	group, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid group")
	}

	member, ok := sl.AsString(args[1])
	if !ok {
		return sl_error(fn, "invalid member")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()
	db.row_remove(reg_members, map[string]any{"parent": group, "member": member})
	group_changed(owner, db.group_above(group))

	return sl.None, nil
}

// mochi.group.members(group, recursive?) -> list: Get members of a group
func api_group_members(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Who is in a group is social-graph data, the same class as the friend list.
	if err := require_permission(t, fn, "groups/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) < 1 || len(args) > 2 {
		return sl_error(fn, "syntax: <group: string>, [recursive: bool]")
	}

	group, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid group")
	}

	recursive := false
	if len(args) > 1 {
		recursive = bool(args[1].Truth())
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()
	return sl_encode(db.group_members(group, recursive)), nil
}

// mochi.group.memberships(user) -> list: Get groups a user belongs to
func api_group_memberships(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	// Which groups a user belongs to is the same disclosure as group membership,
	// read from the other direction.
	if err := require_permission(t, fn, "groups/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 1 {
		return sl_error(fn, "syntax: <user: string>")
	}

	user, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid user")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_user(owner, "user")
	defer db.close()
	return sl_encode(db.group_memberships(user)), nil
}
