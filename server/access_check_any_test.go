// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// access_check_any answers whether a user holds ANY of the operations. The
// contract that matters is that it is indistinguishable from calling
// access_check once per operation in the same order: apps replace a ladder of
// single calls with one call, and must not thereby change who can see what.
//
// The shared setup — the subject list, which costs a group_memberships walk —
// is what the batch form saves.

// access_test_database builds an app.db with the access table ready.
func access_test_database(t *testing.T) *DB {
	t.Helper()
	test_data_directory(t)
	db := db_open(filepath.Join("users", "u-access", "myapp", "db", "app.db"))
	if db == nil {
		t.Fatal("db_open returned nil")
	}
	t.Cleanup(func() { db.close() })
	db.access_setup()
	return db
}

func access_test_grant(t *testing.T, db *DB, subject string, resource string, operation string, grant int) {
	t.Helper()
	db.access_upsert(subject, resource, operation, grant, "test")
}

// access_test_check is access_check for a test whose rules can be read: an
// error fails the test, so a "no" it answers is the rules' own.
func access_test_check(t *testing.T, db *DB, owner *User, user string, resource string, operation string) bool {
	t.Helper()
	allowed, err := db.access_check(owner, user, "user", resource, operation)
	if err != nil {
		t.Fatalf("access_check(%s, %s, %s): %v", user, resource, operation, err)
	}
	return allowed
}

// access_test_any is access_check_any as access_test_check is access_check.
func access_test_any(t *testing.T, db *DB, owner *User, user string, resource string, operations []string) bool {
	t.Helper()
	allowed, err := db.access_check_any(owner, user, "user", resource, operations)
	if err != nil {
		t.Fatalf("access_check_any(%s, %s, %v): %v", user, resource, operations, err)
	}
	return allowed
}

// ladder reproduces what an app used to do: one access_check per operation,
// stopping at the first true.
func ladder(t *testing.T, db *DB, user string, resource string, operations []string) bool {
	t.Helper()
	for _, operation := range operations {
		if access_test_check(t, db, nil, user, resource, operation) {
			return true
		}
	}
	return false
}

var access_levels = []string{"*", "view", "comment", "write", "design"}

func TestAccessCheckAnyMatchesTheLadder(t *testing.T) {
	// Each case is a set of rows; both forms must agree on every one. These
	// are the shapes the apps actually produce: a wildcard-operation grant, a
	// specific level, a deny, a public grant to subject "*", and a parent
	// resource rule competing with a child one.
	cases := []struct {
		name  string
		rows  [][4]any // subject, resource, operation, grant
		user  string
		allow bool
	}{
		{"no rows at all", nil, "u1", false},
		{"wildcard operation grant", [][4]any{{"u1", "project/p", "*", 1}}, "u1", true},
		{"explicit view grant", [][4]any{{"u1", "project/p", "view", 1}}, "u1", true},
		{"design grant satisfies a view question", [][4]any{{"u1", "project/p", "design", 1}}, "u1", true},
		{"explicit deny on every level", [][4]any{
			{"u1", "project/p", "view", 0}, {"u1", "project/p", "comment", 0},
			{"u1", "project/p", "write", 0}, {"u1", "project/p", "design", 0},
		}, "u1", false},
		{"public grant to subject star", [][4]any{{"*", "project/p", "*", 1}}, "u1", true},
		{"another user's grant does not carry", [][4]any{{"u2", "project/p", "view", 1}}, "u1", false},
		// The case that made dropping the leading "*" probe unsafe: a public
		// grant on the resource against a per-user deny on one level.
		{"public grant with a per-user view deny", [][4]any{
			{"*", "project/p", "*", 1}, {"u1", "project/p", "view", 0},
		}, "u1", true},
		// Parent resource competing with the child. The deny settles the
		// "view" question, but the caller asks about every level and a False
		// only moves on, so "design" is still reached and grants.
		{"parent deny does not stop a child design grant", [][4]any{
			{"u1", "project/p", "design", 1}, {"u1", "project", "view", 0},
		}, "u1", true},
		{"parent grant with no child rule", [][4]any{{"u1", "project", "view", 1}}, "u1", true},
		// The shape that pins the resource walk. Within ONE operation the
		// first row found decides, and resources run most specific first, so
		// the child's deny masks the parent's grant. Deciding each operation
		// against a single resource instead would let the parent grant
		// through - which is why access_decide takes the whole hierarchy.
		{"a child deny masks a parent grant on the same operation", [][4]any{
			{"u1", "project/p", "view", 0}, {"u1", "project", "view", 1},
		}, "u1", false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := access_test_database(t)
			for _, r := range c.rows {
				access_test_grant(t, db, r[0].(string), r[1].(string), r[2].(string), r[3].(int))
			}

			batch := access_test_any(t, db, nil, c.user, "project/p", access_levels)
			stepwise := ladder(t, db, c.user, "project/p", access_levels)

			if batch != stepwise {
				t.Errorf("batch=%v but the per-operation ladder=%v — the two forms must agree", batch, stepwise)
			}
			if batch != c.allow {
				t.Errorf("got %v, want %v", batch, c.allow)
			}
		})
	}
}

// A subject's own rows decide before any lower-priority subject's, its
// wildcard-operation row included: "No access" written as one (user, "*") deny
// must not lose to a group's, "+"'s or "*"'s allow naming the operation.
func TestAccessDecideTriesEachSubjectsWildcardBeforeTheNextSubject(t *testing.T) {
	cases := []struct {
		name      string
		rows      [][4]any // subject, resource, operation, grant
		user      string
		operation string
		allow     bool
	}{
		{"a user star deny beats a group's specific allow", [][4]any{
			{"@team", "repository/r", "write", 1}, {"u1", "repository/r", "*", 0},
		}, "u1", "write", false},
		{"a user star deny beats an authenticated specific allow", [][4]any{
			{"+", "repository/r", "write", 1}, {"u1", "repository/r", "*", 0},
		}, "u1", "write", false},
		{"a user star deny beats an anyone specific allow", [][4]any{
			{"*", "repository/r", "read", 1}, {"u1", "repository/r", "*", 0},
		}, "u1", "read", false},
		{"a group star deny beats an authenticated specific allow", [][4]any{
			{"+", "repository/r", "write", 1}, {"@team", "repository/r", "*", 0},
		}, "u1", "write", false},
		{"a user's specific allow beats the same user's star deny", [][4]any{
			{"u1", "repository/r", "write", 1}, {"u1", "repository/r", "*", 0},
		}, "u1", "write", true},
		{"a group allow applies to a member with no row", [][4]any{
			{"@team", "repository/r", "write", 1},
		}, "u1", "write", true},
		{"a group allow does not apply to a non-member", [][4]any{
			{"@team", "repository/r", "write", 1},
		}, "u2", "write", false},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := access_test_database(t)
			owner := &User{UID: "u-access"}
			members := db_user(owner, "user")
			if members == nil {
				t.Fatal("db_user returned nil")
			}
			defer members.close()
			members.exec("insert into group_members (parent, member, type, created) values ('team', 'u1', 'user', 0)")
			for _, r := range c.rows {
				access_test_grant(t, db, r[0].(string), r[1].(string), r[2].(string), r[3].(int))
			}

			if got := access_test_check(t, db, owner, c.user, "repository/r", c.operation); got != c.allow {
				t.Errorf("access_check(%s, %s) = %v, want %v", c.user, c.operation, got, c.allow)
			}
			if got := access_test_any(t, db, owner, c.user, "repository/r", []string{c.operation}); got != c.allow {
				t.Errorf("access_check_any(%s, [%s]) = %v, want %v", c.user, c.operation, got, c.allow)
			}
		})
	}
}

func TestAccessCheckAnyStopsAtTheFirstMatch(t *testing.T) {
	db := access_test_database(t)
	// Only "design" is granted, so asking for the levels in ladder order has
	// to reach it rather than giving up at "view".
	access_test_grant(t, db, "u1", "project/p", "design", 1)

	if !access_test_any(t, db, nil, "u1", "project/p", access_levels) {
		t.Error("a design grant must satisfy a question that lists design")
	}
	// ...and a question that does not list it must not be satisfied.
	if access_test_any(t, db, nil, "u1", "project/p", []string{"view", "comment"}) {
		t.Error("a design grant must not satisfy a question limited to view and comment")
	}
}

func TestAccessCheckDelegatesToAny(t *testing.T) {
	db := access_test_database(t)
	access_test_grant(t, db, "u1", "project/p", "view", 1)

	// access_check is now a one-element access_check_any; the single-operation
	// behaviour every existing caller relies on must be unchanged.
	if !access_test_check(t, db, nil, "u1", "project/p", "view") {
		t.Error("a view grant must satisfy a view check")
	}
	if access_test_check(t, db, nil, "u1", "project/p", "design") {
		t.Error("a view grant must not satisfy a design check")
	}
}

// mochi.access.revoke's grant keyword limits the removal to one kind of rule,
// so an app can withdraw an allow without lifting a deny. Omitted, it removes
// either kind, which the apps that revoke a subject's rules before rewriting
// them rely on.
func TestAccessRevokeGrantRemovesOnlyThatKind(t *testing.T) {
	test_data_directory(t)
	owner := &User{UID: "u-access"}
	app := create_external_app("myapp")
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("owner", owner)
	thread.SetLocal("app", app)

	db := db_app_system(owner, app)
	if db == nil {
		t.Fatal("db_app_system returned nil")
	}
	defer db.close()

	builtin := sl.NewBuiltin("mochi.access.revoke", api_access_revoke)
	revoke := func(subject string, kwargs []sl.Tuple) error {
		_, err := api_access_revoke(thread, builtin, sl.Tuple{sl.String(subject), sl.String("feed/f"), sl.String("view")}, kwargs)
		return err
	}
	only := func(grant sl.Value) []sl.Tuple {
		return []sl.Tuple{{sl.String("grant"), grant}}
	}

	cases := []struct {
		name   string
		grant  int
		kwargs []sl.Tuple
		remain bool
	}{
		{"grant=True leaves a deny", 0, only(sl.True), true},
		{"grant=True removes an allow", 1, only(sl.True), false},
		{"grant=False removes a deny", 0, only(sl.False), false},
		{"grant=False leaves an allow", 1, only(sl.False), true},
		{"omitted removes a deny", 0, nil, false},
		{"omitted removes an allow", 1, nil, false},
	}
	for i, c := range cases {
		subject := fmt.Sprintf("u%d", i)
		db.access_upsert(subject, "feed/f", "view", c.grant, "test")
		if err := revoke(subject, c.kwargs); err != nil {
			t.Fatalf("%s: revoke returned %v", c.name, err)
		}
		remain := db.integer("select count(*) from access where subject=? and resource='feed/f' and operation='view'", subject) == 1
		if remain != c.remain {
			t.Errorf("%s: rule remains = %v, want %v", c.name, remain, c.remain)
		}
	}

	// A grant that is not a bool, and any other keyword, are refused and remove
	// nothing.
	db.access_upsert("kept", "feed/f", "view", 0, "test")
	for name, kwargs := range map[string][]sl.Tuple{
		"a string grant":  only(sl.String("yes")),
		"a None grant":    only(sl.None),
		"an int grant":    only(sl.MakeInt(1)),
		"another keyword": {{sl.String("allow"), sl.True}},
	} {
		if err := revoke("kept", kwargs); err == nil {
			t.Errorf("%s: revoke accepted it", name)
		}
	}
	if db.integer("select count(*) from access where subject='kept'") != 1 {
		t.Error("a refused revoke removed the rule")
	}
}

// mochi.access.check is no longer a plain builtin - it is a module so that
// .any can hang off it - and CallInternal has to hand the builtin on, or every
// error an app sees from it silently loses its "mochi.access.check()" prefix.
func TestAccessCheckModuleNamesItselfInErrors(t *testing.T) {
	module := &access_check_module{}

	// A bare thread carries no app, so this fails the permission check and
	// returns through sl_error - the same route every other refusal takes.
	_, err := module.CallInternal(&sl.Thread{}, sl.Tuple{sl.None, sl.String("project/p")}, nil)
	if err == nil {
		t.Fatal("a call with no app context must be an error")
	}
	if !strings.Contains(err.Error(), "mochi.access.check()") {
		t.Errorf("error %q does not name the function it came from", err)
	}
}

// TestAccessGroupsDecideTogether: the groups at one depth have no order among
// themselves, so none of them may cap another. A level ceiling written for a
// group (an allow at its level, a deny above it) refused a member another
// group allowed whenever the capped group happened to be listed first. Across
// depths the nearest decides first, so a subgroup caps its parent; and a group's
// "*" deny, "No access", vetoes every group's grant on the resource.
func TestAccessGroupsDecideTogether(t *testing.T) {
	// Family at comment, Kids at view inside it, as the people app writes a
	// level: an allow for each level up to it and a deny for each above.
	family := [][4]any{
		{"@family", "project/p", "view", 1}, {"@family", "project/p", "react", 1}, {"@family", "project/p", "comment", 1},
	}
	kids := [][4]any{
		{"@kids", "project/p", "view", 1}, {"@kids", "project/p", "react", 0}, {"@kids", "project/p", "comment", 0},
	}
	join := func(parts ...[][4]any) [][4]any {
		var rows [][4]any
		for _, part := range parts {
			rows = append(rows, part...)
		}
		return rows
	}
	inside := [][2]string{{"kids", "family"}}
	// Twelve groups, each inside the next: g1 holds the user.
	var deep [][2]string
	for i := 1; i < 12; i++ {
		deep = append(deep, [2]string{fmt.Sprintf("g%d", i), fmt.Sprintf("g%d", i+1)})
	}

	cases := []struct {
		name      string
		groups    []string // the user's memberships, in the order they are made
		rows      [][4]any // subject, resource, operation, grant
		operation string
		allow     bool
		nesting   [][2]string // a group, and the group holding it
	}{
		{"a capped group listed first does not cap another group's grant", []string{"low", "high"}, [][4]any{
			{"@low", "project/p", "view", 1}, {"@low", "project/p", "write", 0},
			{"@high", "project/p", "view", 1}, {"@high", "project/p", "write", 1},
		}, "write", true, nil},
		{"a capped group listed last does not cap another group's grant", []string{"high", "low"}, [][4]any{
			{"@low", "project/p", "view", 1}, {"@low", "project/p", "write", 0},
			{"@high", "project/p", "view", 1}, {"@high", "project/p", "write", 1},
		}, "write", true, nil},
		{"a group's star allow is that group's decision", []string{"low", "high"}, [][4]any{
			{"@low", "project/p", "write", 0}, {"@high", "project/p", "*", 1},
		}, "write", true, nil},
		{"a cap on every one of the user's groups holds against a broader authenticated grant", []string{"low", "other"}, [][4]any{
			{"@low", "project/p", "write", 0}, {"@other", "project/p", "write", 0}, {"+", "project/p", "write", 1},
		}, "write", false, nil},
		{"the user's own deny still beats every group's allow", []string{"high"}, [][4]any{
			{"u1", "project/p", "write", 0}, {"@high", "project/p", "write", 1},
		}, "write", false, nil},
		{"groups with no row for the operation leave it to the next tier", []string{"low", "high"}, [][4]any{
			{"@low", "project/p", "view", 1}, {"+", "project/p", "write", 1},
		}, "write", true, nil},

		// Depth: the nearest groups decide first.
		{"a subgroup's cap holds against its parent's allow", []string{"kids"}, join(family, kids), "comment", false, inside},
		{"a subgroup's cap holds on every level above it", []string{"kids"}, join(family, kids), "react", false, inside},
		{"a subgroup's allow at its own level stands", []string{"kids"}, join(family, kids), "view", true, inside},
		{"a subgroup with no row leaves the operation to its parent", []string{"kids"}, [][4]any{
			{"@kids", "project/p", "view", 1}, {"@family", "project/p", "comment", 1},
		}, "comment", true, inside},
		{"a parent's deny does not cap its subgroup's allow", []string{"kids"}, [][4]any{
			{"@kids", "project/p", "comment", 1}, {"@family", "project/p", "comment", 0},
		}, "comment", true, inside},
		{"a group held directly as well as through a subgroup is at the nearer depth", []string{"kids", "family"}, join(family, kids), "comment", true, inside},
		{"the user's own allow beats a subgroup's cap", []string{"kids"}, join(family, kids, [][4]any{{"u1", "project/p", "comment", 1}}), "comment", true, inside},

		// The veto: a group's "*" deny, "No access", whatever its depth.
		{"a group's star deny vetoes another group's specific allow", []string{"low", "high"}, [][4]any{
			{"@low", "project/p", "*", 0}, {"@high", "project/p", "write", 1},
		}, "write", false, nil},
		{"a group's star deny vetoes another group's star allow", []string{"high", "low"}, [][4]any{
			{"@low", "project/p", "*", 0}, {"@high", "project/p", "*", 1},
		}, "view", false, nil},
		{"a group's star deny vetoes its own specific allow", []string{"low"}, [][4]any{
			{"@low", "project/p", "*", 0}, {"@low", "project/p", "view", 1},
		}, "view", false, nil},
		{"a parent's star deny vetoes its subgroup's allow", []string{"kids"}, [][4]any{
			{"@kids", "project/p", "view", 1}, {"@family", "project/p", "*", 0},
		}, "view", false, inside},
		{"a subgroup's star deny vetoes its parent's allow", []string{"kids"}, [][4]any{
			{"@kids", "project/p", "*", 0}, {"@family", "project/p", "view", 1},
		}, "view", false, inside},
		{"a group's star deny vetoes a broader authenticated grant", []string{"low"}, [][4]any{
			{"@low", "project/p", "*", 0}, {"+", "project/p", "view", 1},
		}, "view", false, nil},
		{"the user's own allow beats a group's star deny", []string{"low"}, [][4]any{
			{"@low", "project/p", "*", 0}, {"u1", "project/p", "view", 1},
		}, "view", true, nil},
		{"a group's deny of one operation is no veto", []string{"low", "high"}, [][4]any{
			{"@low", "project/p", "write", 0}, {"@high", "project/p", "write", 1},
		}, "write", true, nil},
		{"a veto on the parent resource does not reach a grant on the child", []string{"low", "high"}, [][4]any{
			{"@low", "project", "*", 0}, {"@high", "project/p", "view", 1},
		}, "view", true, nil},
		{"a veto twelve groups up holds", []string{"g1"}, [][4]any{
			{"@g12", "project/p", "*", 0}, {"+", "project/p", "view", 1},
		}, "view", false, deep},
		{"a grant twelve groups up reaches the user", []string{"g1"}, [][4]any{
			{"@g12", "project/p", "view", 1}, {"+", "project/p", "view", 0},
		}, "view", true, deep},
		{"a veto on the child resource beats a grant on the parent", []string{"low", "high"}, [][4]any{
			{"@low", "project/p", "*", 0}, {"@high", "project", "view", 1},
		}, "view", false, nil},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := access_test_database(t)
			owner := &User{UID: "u-access"}
			members := db_user(owner, "user")
			if members == nil {
				t.Fatal("db_user returned nil")
			}
			defer members.close()
			for _, group := range c.groups {
				members.exec("insert into group_members (parent, member, type, created) values (?, 'u1', 'user', 0)", group)
			}
			for _, nested := range c.nesting {
				members.exec("insert into group_members (parent, member, type, created) values (?, ?, 'group', 0)", nested[1], nested[0])
			}
			for _, r := range c.rows {
				access_test_grant(t, db, r[0].(string), r[1].(string), r[2].(string), r[3].(int))
			}
			if got := access_test_check(t, db, owner, "u1", "project/p", c.operation); got != c.allow {
				t.Errorf("THE POINT: access_check(u1, %s) = %v, want %v", c.operation, got, c.allow)
			}
		})
	}
}

// TestAccessRefusesOnAFailedGroupWalk: a veto or a cap may be on a group the
// walk of the user's groups did not reach, so a walk that fails neither grants
// nor answers "no": it answers an error, which the builtins raise, so a gate
// refuses by aborting and a caller acting on a "no" acts on nothing.
func TestAccessRefusesOnAFailedGroupWalk(t *testing.T) {
	db := access_test_database(t)
	owner := &User{UID: "u-access"}
	members := db_user(owner, "user")
	if members == nil {
		t.Fatal("db_user returned nil")
	}
	defer members.close()
	access_test_grant(t, db, "+", "project/p", "view", 1)
	if !access_test_check(t, db, owner, "u1", "project/p", "view") {
		t.Fatal("CONTROL: the authenticated allow did not grant while the walk could run")
	}
	// The owner's user.db stops answering.
	members.internal.Close()
	allowed, err := db.access_check(owner, "u1", "user", "project/p", "view")
	if allowed {
		t.Error("THE POINT: a check whose group walk failed granted on the groups it did not see")
	}
	if err == nil {
		t.Error("THE POINT: a check whose group walk failed answered \"no\" as if the rules had said it")
	}
	if _, err := db.access_check_any(owner, "u1", "user", "project/p", []string{"view", "comment"}); err == nil {
		t.Error("THE POINT: check.any whose group walk failed answered \"no\" as if the rules had said it")
	}
	if _, _, err := db.access_decision(owner, "u1", "user", "project/p", "view"); err == nil {
		t.Error("THE POINT: a decision whose group walk failed answered as if the rules had said it")
	}
}

// TestAccessVetoUnreadIsUnknown: a group's "No access" that cannot be read may
// be a veto, so the check answers an error, not a deny it did not read.
func TestAccessVetoUnreadIsUnknown(t *testing.T) {
	db := access_test_database(t)
	owner := &User{UID: "u-access"}
	members := db_user(owner, "user")
	if members == nil {
		t.Fatal("db_user returned nil")
	}
	defer members.close()
	members.exec("insert into group_members (parent, member, type, created) values ('team', 'u1', 'user', 0)")
	db.exec("alter table access rename to rules")
	// The veto's query fails as each row is evaluated (a malformed JSON
	// value), as a busy or damaged file would fail the read; the user's own
	// rows read.
	db.exec("create view access as select subject, resource, operation, case when operation='*' and subject like '@%' then json('{') else grant end as grant, granter, created from rules")
	db.exec("insert into rules (subject, resource, operation, grant, granter, created) values ('@team', 'project/p', '*', 0, 'test', 0), ('+', 'project/p', 'view', 1, 'test', 0)")
	allowed, err := db.access_check(owner, "u1", "user", "project/p", "view")
	if allowed {
		t.Error("THE POINT: a member whose group's veto could not be read was let in by the \"+\" allow")
	}
	if err == nil {
		t.Error("THE POINT: a veto that could not be read was answered as a deny the rules gave")
	}
}

// TestAccessCheckAnyGrantsBesideAnUnreadOperation: an operation the rules
// grant answers true even where another operation's rules could not be read,
// and only an answer with no grant carries the error.
func TestAccessCheckAnyGrantsBesideAnUnreadOperation(t *testing.T) {
	db := access_test_database(t)
	db.exec("alter table access rename to rules")
	db.exec("create view access as select subject, resource, operation, case when operation='view' then json('{') else grant end as grant, granter, created from rules")
	db.exec("insert into rules (subject, resource, operation, grant, granter, created) values ('u1', 'project/p', 'view', 0, 'test', 0), ('u1', 'project/p', 'write', 1, 'test', 0)")
	allowed, err := db.access_check_any(nil, "u1", "user", "project/p", []string{"view", "write"})
	if !allowed || err != nil {
		t.Errorf("THE POINT: a write the rules grant answered %v, %v beside a view that could not be read", allowed, err)
	}
	allowed, err = db.access_check_any(nil, "u1", "user", "project/p", []string{"view", "comment"})
	if allowed || err == nil {
		t.Errorf("an answer with no grant and an unread view answered %v, %v; want false and an error", allowed, err)
	}
}

// TestAccessDecision: mochi.access.decide's answer. A rule on any subject core
// walks decides, the role tiers and a parent resource's rules included, and
// where none does the answer is undecided, not a deny.
func TestAccessDecision(t *testing.T) {
	cases := []struct {
		name      string
		rows      [][4]any // subject, resource, operation, grant
		role      string
		operation string
		decided   bool
		granted   bool
	}{
		{"no rule decides", nil, "user", "comment", false, false},
		{"another operation's rule does not decide", [][4]any{{"+", "feed/f", "view", 1}}, "user", "comment", false, false},
		{"the user's own deny", [][4]any{{"u1", "feed/f", "comment", 0}}, "user", "comment", true, false},
		{"the user's wildcard allow", [][4]any{{"u1", "feed/f", "*", 1}}, "user", "comment", true, true},
		{"a group's deny", [][4]any{{"@team", "feed/f", "comment", 0}}, "user", "comment", true, false},
		{"a group's veto", [][4]any{{"@team", "feed/f", "*", 0}}, "user", "comment", true, false},
		{"a #user deny decides for a user of this server", [][4]any{{"#user", "feed/f", "comment", 0}}, "user", "comment", true, false},
		{"a #user deny does not decide for a stranger", [][4]any{{"#user", "feed/f", "comment", 0}}, "", "comment", false, false},
		{"an #administrator deny decides for an administrator", [][4]any{{"#administrator", "feed/f", "comment", 0}}, "administrator", "comment", true, false},
		{"an #administrator deny does not decide for a user", [][4]any{{"#administrator", "feed/f", "comment", 0}}, "user", "comment", false, false},
		{"a parent resource's rule decides", [][4]any{{"+", "feed", "comment", 0}}, "user", "comment", true, false},
		{"the child's rule decides before the parent's", [][4]any{{"+", "feed", "comment", 0}, {"*", "feed/f", "comment", 1}}, "user", "comment", true, true},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			db := access_test_database(t)
			owner := &User{UID: "u-access"}
			members := db_user(owner, "user")
			if members == nil {
				t.Fatal("db_user returned nil")
			}
			defer members.close()
			members.exec("insert into group_members (parent, member, type, created) values ('team', 'u1', 'user', 0)")
			for _, r := range c.rows {
				access_test_grant(t, db, r[0].(string), r[1].(string), r[2].(string), r[3].(int))
			}
			decided, granted, err := db.access_decision(owner, "u1", c.role, "feed/f", c.operation)
			if err != nil {
				t.Fatal(err)
			}
			if decided != c.decided || granted != c.granted {
				t.Errorf("THE POINT: decided %v granted %v, want %v %v", decided, granted, c.decided, c.granted)
			}
		})
	}
}

// TestAccessDecideBuiltin: mochi.access.decide answers True, False or None to
// Starlark, and raises where the rules could not be read.
func TestAccessDecideBuiltin(t *testing.T) {
	test_data_directory(t)
	owner := &User{UID: "u-access"}
	app := create_internal_app("myapp")
	app.internal = &AppVersion{app: app}
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("owner", owner)
	thread.SetLocal("app", app)

	db := db_app_system(owner, app)
	if db == nil {
		t.Fatal("db_app_system returned nil")
	}
	defer db.close()
	db.access_upsert("u1", "feed/f", "comment", 0, "test")
	db.access_upsert("u2", "feed/f", "comment", 1, "test")

	builtin := sl.NewBuiltin("mochi.access.decide", api_access_decide)
	decide := func(user string) (sl.Value, error) {
		return api_access_decide(thread, builtin, sl.Tuple{sl.String(user), sl.String("feed/f"), sl.String("comment")}, nil)
	}
	for user, want := range map[string]sl.Value{"u1": sl.False, "u2": sl.True, "u3": sl.None} {
		got, err := decide(user)
		if err != nil || got != want {
			t.Errorf("decide(%s) = %v, %v; want %v", user, got, err, want)
		}
	}
	if _, err := api_access_decide(thread, builtin, sl.Tuple{sl.String("@team"), sl.String("feed/f"), sl.String("comment")}, nil); err == nil {
		t.Error("a special subject was taken as a user")
	}

	// The rules stop being readable: the builtins raise rather than answer.
	db.exec("alter table access rename to rules")
	db.exec("create view access as select subject, resource, operation, json('{') as grant, granter, created from rules")
	if _, err := decide("u1"); err == nil {
		t.Error("THE POINT: decide answered where the rules could not be read")
	}
	check := sl.NewBuiltin("mochi.access.check", api_access_check)
	if _, err := api_access_check(thread, check, sl.Tuple{sl.String("u1"), sl.String("feed/f"), sl.String("comment")}, nil); err == nil {
		t.Error("THE POINT: check answered where the rules could not be read")
	}
	batch := sl.NewBuiltin("mochi.access.check.any", api_access_check_any)
	if _, err := api_access_check_any(thread, batch, sl.Tuple{sl.String("u1"), sl.String("feed/f"), sl.NewList([]sl.Value{sl.String("comment")})}, nil); err == nil {
		t.Error("THE POINT: check.any answered where the rules could not be read")
	}
}

// TestAccessReplaceIsTheSubjectsWholeRuleSet: replacing a subject's rules on a
// resource leaves exactly the rules given, in one write, and touches no other
// subject's or resource's.
func TestAccessReplaceIsTheSubjectsWholeRuleSet(t *testing.T) {
	db := access_test_database(t)
	access_test_grant(t, db, "u1", "project/p", "view", 1)
	access_test_grant(t, db, "u1", "project/p", "design", 1)
	access_test_grant(t, db, "u1", "project/q", "view", 1)
	access_test_grant(t, db, "u2", "project/p", "view", 1)

	if err := db.access_replace("u1", "project/p", map[string]bool{"view": true, "write": false}, "owner"); err != nil {
		t.Fatal(err)
	}
	rows, err := db.access_list_subject("u1")
	if err != nil {
		t.Fatal(err)
	}
	held := map[string]int64{}
	for _, row := range rows {
		if row["resource"] == "project/p" {
			held[row["operation"].(string)] = row["grant"].(int64)
		}
	}
	if len(held) != 2 || held["view"] != 1 || held["write"] != 0 {
		t.Errorf("THE POINT: u1 holds %v on project/p, want exactly view allowed and write denied", held)
	}
	if !access_test_check(t, db, nil, "u1", "project/q", "view") {
		t.Error("the subject's rule on another resource went")
	}
	if !access_test_check(t, db, nil, "u2", "project/p", "view") {
		t.Error("another subject's rule on the resource went")
	}
}

// TestAccessReplaceWaitsForAnotherWrite: a replace while another write to the
// database is under way waits for it and then succeeds. A transaction begun
// deferred reads the earlier rules on a snapshot the other write makes stale,
// and its first write fails with "database is locked".
func TestAccessReplaceWaitsForAnotherWrite(t *testing.T) {
	db := access_test_database(t)
	access_test_grant(t, db, "u1", "project/p", "view", 1)

	ctx := context.Background()
	conn, err := db.internal.Connx(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "begin immediate"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "insert into access ( subject, resource, operation, grant, granter, created ) values ( 'u2', 'project/p', 'view', 1, 'test', 0 )"); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() {
		done <- db.access_replace("u1", "project/p", map[string]bool{"write": true}, "owner")
	}()
	// Time for a deferred replace to read before the other write commits.
	time.Sleep(200 * time.Millisecond)
	if _, err := conn.ExecContext(ctx, "commit"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Errorf("THE POINT: a replace beside another write failed: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the replace did not finish")
	}
	if access_test_check(t, db, nil, "u1", "project/p", "view") || !access_test_check(t, db, nil, "u1", "project/p", "write") {
		t.Error("u1's rules on project/p are not the replacement's")
	}
	if !access_test_check(t, db, nil, "u2", "project/p", "view") {
		t.Error("the other write's rule went")
	}
}

// A rule that cannot be read may be a deny: the user's deny that fails to
// load refuses, and never falls through to a later tier's allow.
func TestAccessRefusesARuleItCannotRead(t *testing.T) {
	db := access_test_database(t)
	db.exec("alter table access rename to rules")
	// Reading bob's rows fails as each is evaluated (a malformed JSON value),
	// as a busy or damaged file would fail the read.
	db.exec("create view access as select subject, resource, operation, case when subject='bob' then json('{') else grant end as grant, granter, created from rules")
	db.exec("insert into rules (subject, resource, operation, grant, granter, created) values ('bob', 'feed/f', 'view', 0, 'test', 0), ('*', 'feed/f', 'view', 1, 'test', 0)")
	if !access_test_check(t, db, nil, "carol", "feed/f", "view") {
		t.Fatal("CONTROL: the \"*\" allow did not let in a user with no rule of their own")
	}
	allowed, err := db.access_check(nil, "bob", "user", "feed/f", "view")
	if allowed {
		t.Error("THE POINT: a user whose deny could not be read was let in by the \"*\" allow")
	}
	// Nor is the refusal the rules' own "no" (#228): the deny was not read.
	if err == nil {
		t.Error("THE POINT: a deny that could not be read was answered as the rules' \"no\"")
	}
}
