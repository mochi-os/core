// Mochi server: Access control
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

/* Resolution order. The resources are tried most specific first, "project/p"
before "project". At each resource the subjects are tried in this order, and
the first with a matching row decides, whether it grants or denies:
	1. User's ID
	2. A veto: a * deny held by any of the user's groups, at any depth
	3. User's groups, @groupname, by depth: the groups holding the user, then
	   the groups holding those, and so on, each depth a tier of its own
	4. User's role, #administrator or #user
	5. Authenticated (+)
	6. Anonymous (*), including not logged in
A resource where none of them has a row leaves the operation to the next, less
specific, resource. Apart from the veto there is no deny-over-allow pass: a
deny on * and an allow for the user on the same resource resolves to the
allow. Each subject's row for the named operation is tried before its row for
operation *, and both before the next subject's, so a user's * deny beats a
group's allow for the named operation.

A group's * deny is "No access" for that group's members. It vetoes every
group's grant on the resource, its own included, whatever the depth of either
group, so a member of a group with no access does not gain it through another.
It does not override the user's own rules, which decide before it.

Otherwise the groups decide by depth, nearest first, so a subgroup caps its
parent: a member of Kids, a group inside Family, is decided by Kids' rows, and
Kids at view holds against Family at comment. A group reached at more than one
depth is at the nearest. The groups at one depth have no order among
themselves, so they decide together: each group's own decision is its row for
the operation or else its * row (an allow, since a * deny is a veto), and any
group's allow beats any other group's deny. A member of a group capped at view
and of another allowed to write, at the same depth, may write; a cap on every
group at that depth holds. A depth with no row for the operation leaves it to
the next.

A rule, a veto or a group membership that cannot be read leaves the decision
unknown, since it may be a deny: the check answers an error, which the Starlark
builtins raise, rather than "no". */

package main

import (
	"context"
	"fmt"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"strings"
)

// An app may ask about at most this many operations in one
// mochi.access.check.any call. The access model has four levels plus the
// wildcard, so this is generous; it exists so a malformed caller cannot turn
// one call into an unbounded query loop.
const access_operations_maximum = 32

var api_access = sls.FromStringDict(sl.String("mochi.access"), sl.StringDict{
	"allow": sl.NewBuiltin("mochi.access.allow", api_access_allow),
	"clear": sls.FromStringDict(sl.String("mochi.access.clear"), sl.StringDict{
		"resource": sl.NewBuiltin("mochi.access.clear.resource", api_access_clear_resource),
		"subject":  sl.NewBuiltin("mochi.access.clear.subject", api_access_clear_subject),
	}),
	"check":  &access_check_module{},
	"decide": sl.NewBuiltin("mochi.access.decide", api_access_decide),
	"deny":   sl.NewBuiltin("mochi.access.deny", api_access_deny),
	"list": sls.FromStringDict(sl.String("mochi.access.list"), sl.StringDict{
		"resource": sl.NewBuiltin("mochi.access.list.resource", api_access_list_resource),
		"subject":  sl.NewBuiltin("mochi.access.list.subject", api_access_list_subject),
	}),
	"replace": sl.NewBuiltin("mochi.access.replace", api_access_replace),
	"revoke":  sl.NewBuiltin("mochi.access.revoke", api_access_revoke),
})

// access_check_module is a callable module that also has an .any method
// Usage: mochi.access.check(user, resource, operation) or
// mochi.access.check.any(user, resource, operations)
type access_check_module struct{}

func (m *access_check_module) String() string        { return "mochi.access.check" }
func (m *access_check_module) Type() string          { return "module" }
func (m *access_check_module) Freeze()               {}
func (m *access_check_module) Truth() sl.Bool        { return sl.True }
func (m *access_check_module) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable type: module") }
func (m *access_check_module) AttrNames() []string   { return []string{"any"} }
func (m *access_check_module) Name() string          { return "mochi.access.check" }

func (m *access_check_module) Attr(name string) (sl.Value, error) {
	if name == "any" {
		return sl.NewBuiltin("mochi.access.check.any", api_access_check_any), nil
	}
	return nil, nil
}

// The builtin is passed through rather than nil so sl_error still prefixes its
// message with "mochi.access.check()", exactly as it did when check was a plain
// builtin.
var access_check_builtin = sl.NewBuiltin("mochi.access.check", api_access_check)

func (m *access_check_module) CallInternal(thread *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return api_access_check(thread, access_check_builtin, args, kwargs)
}

// Create access control table in the system database (app.db).
func (db *DB) access_setup() {
	db.exec("create table if not exists access ( subject text not null, resource text not null, operation text not null, grant integer not null, granter text not null, created integer not null, primary key ( subject, resource, operation ) )")
	db.exec("create index if not exists access_resource on access( resource, operation )")
	db.exec("create index if not exists access_subject on access( subject )")
}

// access_upsert applies one allow / deny write.
func (db *DB) access_upsert(subject string, resource string, operation string, grant int, granter string) {
	db.exec("insert into access ( subject, resource, operation, grant, granter, created ) values ( ?, ?, ?, ?, ?, ? ) on conflict ( subject, resource, operation ) do update set grant=excluded.grant, granter=excluded.granter, created=excluded.created", subject, resource, operation, grant, granter, now())
}

// access_check answers whether a user may perform an operation on a resource;
// owner is the user whose user.db holds the groups. An error says the rules
// could not be read, so the answer is not known: a gate refuses on it, and a
// caller that acts on a "no" (removing a member, say) must not take it as one.
func (db *DB) access_check(owner *User, user string, role string, resource string, operation string) (bool, error) {
	return db.access_check_any(owner, user, role, resource, []string{operation})
}

// access_check_any answers whether the user holds ANY of the operations, taken
// in the given order. Each operation is decided exactly as a single
// access_check would decide it, so a caller passing one operation per call and
// a caller passing them all here get the same answer; only the setup is
// shared. That setup is the expensive part - the subject list costs a
// group_levels walk, one query per depth of the user's groups, and the old
// per-operation calling pattern paid for it once per level.
//
// A rule or group that could not be read answers an error, never a "no": a
// deny or a veto may be what was not read. An operation the rules grant still
// answers true when another's could not be read, since a grant read is a grant
// whatever the others say.
func (db *DB) access_check_any(owner *User, user string, role string, resource string, operations []string) (bool, error) {
	resources, levels, tiers, err := access_subjects(owner, user, role, resource)
	if err != nil {
		return false, err
	}
	var failed error
	for _, operation := range operations {
		decided, granted, err := db.access_decide(resources, user, levels, tiers, operation)
		if err != nil {
			audit_access_denied(user, resource, operation)
			if failed == nil {
				failed = err
			}
			continue
		}
		if granted {
			return true, nil
		}
		if decided {
			audit_access_denied(user, resource, operation)
		}
	}
	return false, failed
}

// access_decision answers how the rules decide an operation for a user on a
// resource: whether any rule decides it, and if one does, whether it grants.
// It walks exactly what access_check does, the role tiers and the resource
// hierarchy included, so an app asking "did a rule refuse, or none apply"
// does not have to rebuild core's subject list.
func (db *DB) access_decision(owner *User, user string, role string, resource string, operation string) (bool, bool, error) {
	resources, levels, tiers, err := access_subjects(owner, user, role, resource)
	if err != nil {
		return false, false, err
	}
	return db.access_decide(resources, user, levels, tiers, operation)
}

// access_subjects builds what access_decide walks for a user on a resource:
// the resource hierarchy, most specific first ("project/p" before "project");
// the user's groups by depth, each depth one tier; and after them the role,
// "+" and "*" tiers. The groups are read from the owner's user.db, and a walk
// that fails part-way is an error: a veto or a cap may be on a group it did
// not reach.
func access_subjects(owner *User, user string, role string, resource string) ([]string, [][]string, [][]string, error) {
	var resources []string
	parts := strings.Split(resource, "/")
	for i := len(parts); i > 0; i-- {
		resources = append(resources, strings.Join(parts[:i], "/"))
	}

	var levels [][]string
	var tiers [][]string
	if user != "" {
		if owner != nil {
			user_db := db_user(owner, "user")
			defer user_db.close()
			// A removed owner's (user_absent) reads nothing.
			if user_db == nil || user_db.absent {
				return nil, nil, nil, fmt.Errorf("the owner's groups could not be read")
			}
			found, err := user_db.group_levels(user)
			if err != nil {
				warn("Database error loading group memberships: %v", err)
				return nil, nil, nil, fmt.Errorf("the user's groups could not be read: %w", err)
			}
			for _, level := range found {
				var groups []string
				for _, g := range level {
					groups = append(groups, "@"+g)
				}
				levels = append(levels, groups)
			}
		}

		if role == "administrator" {
			tiers = append(tiers, []string{"#administrator"})
		}
		if role != "" {
			tiers = append(tiers, []string{"#user"})
		}

		tiers = append(tiers, []string{"+"})
	}

	tiers = append(tiers, []string{"*"})
	return resources, levels, tiers, nil
}

// access_decide settles one operation, answering whether a rule decides it and
// whether that rule grants. The resources run most specific to least, and the
// first resource where a subject has a matching row decides, whether it grants
// or denies. At each resource:
//   - the user's own rows decide first, their row for the operation and else
//     their "*" row;
//   - then a "*" deny held by any of the user's groups denies, whatever its
//     depth: "No access" on a group is a veto over every group's grant there;
//   - then the groups by depth (levels), nearest first: the groups at one
//     depth decide together, each by its row for the operation or else its
//     "*" row, and any one's allow beats another's deny;
//   - then the role, "+" and "*" tiers in order, each by its row for the
//     operation or else its "*" row.
//
// A subject's "*" row decides before any later tier is consulted, so a user's
// "*" deny beats a group's or "+"'s allow for the named operation. A rule or
// veto that could not be read answers an error: it may be a deny, so the
// decision is unknown, never a fall through to a later tier's allow.
func (db *DB) access_decide(resources []string, user string, levels [][]string, tiers [][]string, operation string) (bool, bool, error) {
	operations := []string{operation}
	if operation != "*" {
		operations = append(operations, "*")
	}
	var groups []string
	for _, level := range levels {
		groups = append(groups, level...)
	}
	for _, res := range resources {
		decided, granted := false, false
		var err error
		if user != "" {
			decided, granted, err = db.access_tier([]string{user}, res, operations)
		}
		if err == nil && !decided {
			var vetoed bool
			vetoed, err = db.access_vetoed(groups, res)
			if vetoed {
				decided = true
			}
		}
		for _, level := range levels {
			if decided || err != nil {
				break
			}
			decided, granted, err = db.access_tier(level, res, operations)
		}
		for _, tier := range tiers {
			if decided || err != nil {
				break
			}
			decided, granted, err = db.access_tier(tier, res, operations)
		}
		if err != nil {
			info("Access rule lookup failed for %q: %v", res, err)
			return false, false, fmt.Errorf("the access rules could not be read: %w", err)
		}
		if decided {
			return true, granted, nil
		}
	}

	return false, false, nil
}

// access_tier settles one tier at one resource, answering whether any of its
// subjects has a row there and whether the tier grants. Each subject decides
// by its row for the first of the operations it holds a row for, and any
// subject's allow beats another's deny. A read that fails answers its error,
// unless another subject's allow decides the tier whatever the unread rule
// says.
func (db *DB) access_tier(subjects []string, resource string, operations []string) (bool, bool, error) {
	decided := false
	var failed error
	for _, subject := range subjects {
		for _, operation := range operations {
			row, err := db.row("select grant from access where subject=? and resource=? and operation=?", subject, resource, operation)
			if err != nil {
				failed = err
				break
			}
			if row != nil {
				if row_int(row, "grant") == 1 {
					return true, true, nil
				}
				decided = true
				break
			}
		}
	}
	if failed != nil {
		return false, false, failed
	}
	return decided, false, nil
}

// access_vetoed reports whether any of the groups holds a "*" deny on the
// resource, "No access" for its members. A query that fails answers its error:
// it may be a deny that could not be read.
func (db *DB) access_vetoed(groups []string, resource string) (bool, error) {
	if len(groups) == 0 {
		return false, nil
	}
	placeholders := strings.Repeat("?,", len(groups))
	values := []any{resource}
	for _, group := range groups {
		values = append(values, group)
	}
	vetoed, err := db.exists("select 1 from access where resource=? and operation='*' and grant=0 and subject in ("+placeholders[:len(placeholders)-1]+")", values...)
	if err != nil {
		info("Access veto lookup failed for %q: %v", resource, err)
		return false, err
	}
	return vetoed, nil
}

// Grant or deny access
func (db *DB) access_set(subject string, resource string, operation string, grant bool, granter string) {
	g := 0
	if grant {
		g = 1
	}

	db.access_upsert(subject, resource, operation, g, granter)
	audit_permission_changed(granter, subject, resource, operation, grant)
}

// Clear all access rules for a resource (and its sub-resources).
func (db *DB) access_clear_resource(resource string) {
	db.exec("delete from access where resource=? or resource like ?", resource, resource+"/%")
}

// Clear all access rules for a subject.
func (db *DB) access_clear_subject(subject string) {
	db.exec("delete from access where subject=?", subject)
}

// List access rules for a resource. access_revoke deletes the row, so every row
// present is an active rule; there is nothing to filter out.
func (db *DB) access_list_resource(resource string) ([]map[string]any, error) {
	return db.rows("select subject, resource, operation, grant, granter, created from access where resource=? order by subject", resource)
}

// List access rules for a subject. See access_list_resource.
func (db *DB) access_list_subject(subject string) ([]map[string]any, error) {
	return db.rows("select subject, resource, operation, grant, granter, created from access where subject=? order by resource, operation", subject)
}

// Revoke access: remove the rule whether it allows or denies.
func (db *DB) access_revoke(subject string, resource string, operation string) {
	db.exec("delete from access where subject=? and resource=? and operation=?", subject, resource, operation)
}

// access_revoke_grant removes the rule only when it is of the given kind: an
// allow when grant is true, a deny when false. A rule of the other kind stays.
func (db *DB) access_revoke_grant(subject string, resource string, operation string, grant bool) {
	g := 0
	if grant {
		g = 1
	}
	db.exec("delete from access where subject=? and resource=? and operation=? and grant=?", subject, resource, operation, g)
}

// access_arguments reads the user and resource a question about the rules
// names: the user an identity, or None for an anonymous caller.
func access_arguments(args sl.Tuple) (string, string, error) {
	user := ""
	if args[0] != sl.None {
		var ok bool
		user, ok = sl.AsString(args[0])
		if !ok {
			return "", "", fmt.Errorf("invalid user")
		}
		// Reject special subject markers - these are not valid user IDs
		if user == "*" || user == "+" || strings.HasPrefix(user, "#") || strings.HasPrefix(user, "@") {
			return "", "", fmt.Errorf("invalid user: special markers (*, +, #, @) are not valid user IDs")
		}
	}

	resource, ok := sl.AsString(args[1])
	if !ok || resource == "" {
		return "", "", fmt.Errorf("invalid resource")
	}
	return user, resource, nil
}

// access_open opens what a question about the calling app's rules reads: the
// app's system database, which holds the rules, the owner whose groups decide,
// and the role of the user asked about. The caller closes the database.
func access_open(t *sl.Thread, user string) (*DB, *User, string, error) {
	app := principal_app(t)
	if app == nil {
		return nil, nil, "", fmt.Errorf("no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return nil, nil, "", fmt.Errorf("no owner")
	}

	role := ""
	if user != "" {
		if u := user_by_identity(user); u != nil {
			role = u.Role
		}
	}

	db := db_app_system(owner, app) // handle-ok: handed to the caller, which closes it (access_open's contract)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return nil, nil, "", fmt.Errorf("no system database")
	}
	return db, owner, role, nil
}

// mochi.access.check(user, resource, operation) -> bool: Check if a user has access to a resource
// Raises when the rules or the user's groups could not be read, so a gate
// still refuses, by aborting, and a caller that acts on a "no" never takes a
// failed read for one.
func api_access_check(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "access/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 3 {
		return sl_error(fn, "syntax: <user: string or None>, <resource: string>, <operation: string>")
	}

	user, resource, err := access_arguments(args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	operation, ok := sl.AsString(args[2])
	if !ok || operation == "" {
		return sl_error(fn, "invalid operation")
	}

	db, owner, role, err := access_open(t, user)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	defer db.close()
	allowed, err := db.access_check(owner, user, role, resource, operation)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.Bool(allowed), nil
}

// mochi.access.decide(user, resource, operation) -> bool or None: How the rules decide an operation for a user
// True or False where a rule decides it, None where none does. It walks what
// mochi.access.check walks: the user, their groups, their role, "+" and "*",
// up the resource hierarchy. Raises when the rules or the user's groups could
// not be read.
func api_access_decide(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "access/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 3 {
		return sl_error(fn, "syntax: <user: string or None>, <resource: string>, <operation: string>")
	}

	user, resource, err := access_arguments(args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	operation, ok := sl.AsString(args[2])
	if !ok || operation == "" {
		return sl_error(fn, "invalid operation")
	}

	db, owner, role, err := access_open(t, user)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	defer db.close()
	decided, granted, err := db.access_decision(owner, user, role, resource, operation)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if !decided {
		return sl.None, nil
	}
	return sl.Bool(granted), nil
}

// mochi.access.check.any(user, resource, operations) -> bool: True if the user
// holds ANY of the operations. Equivalent to calling mochi.access.check() once
// per operation in the same order and stopping at the first True, but the
// subject list - which costs a group-membership walk - is built once instead of
// once per operation. Raises when none is granted and the rules or the user's
// groups could not be read.
func api_access_check_any(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if err := require_permission_acting(t, fn, "access/read"); err != nil {
		return sl_error(fn, "%v", err)
	}

	if len(args) != 3 {
		return sl_error(fn, "syntax: <user: string or None>, <resource: string>, <operations: list of string>")
	}

	user, resource, err := access_arguments(args)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	// A tuple is accepted as well as a list: core encodes a JSON array as a
	// Starlark tuple, so a caller forwarding one straight through has one.
	sequence, ok := args[2].(sl.Sequence)
	if !ok {
		return sl_error(fn, "invalid operations: expected a list of strings")
	}
	if sequence.Len() == 0 {
		return sl_error(fn, "invalid operations: empty")
	}
	if sequence.Len() > access_operations_maximum {
		return sl_error(fn, "invalid operations: at most %d", access_operations_maximum)
	}
	var operations []string
	iterator := sl.Iterate(sequence)
	defer iterator.Done()
	var element sl.Value
	for iterator.Next(&element) {
		operation, ok := sl.AsString(element)
		if !ok || operation == "" {
			return sl_error(fn, "invalid operation")
		}
		operations = append(operations, operation)
	}

	db, owner, role, err := access_open(t, user)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	defer db.close()
	allowed, err := db.access_check_any(owner, user, role, resource, operations)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.Bool(allowed), nil
}

// mochi.access.allow(subject, resource, operation, granter) -> None: Grant access
func api_access_allow(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return api_access_set(t, fn, args, true)
}

// mochi.access.deny(subject, resource, operation, granter) -> None: Deny access
func api_access_deny(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return api_access_set(t, fn, args, false)
}

// mochi.access.allow/deny helper: Set access rule
func api_access_set(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, grant bool) (sl.Value, error) {
	if len(args) != 4 {
		return sl_error(fn, "syntax: <subject: string>, <resource: string>, <operation: string>, <granter: string>")
	}

	subject, ok := sl.AsString(args[0])
	if !ok || subject == "" {
		return sl_error(fn, "invalid subject")
	}

	resource, ok := sl.AsString(args[1])
	if !ok || resource == "" {
		return sl_error(fn, "invalid resource")
	}

	operation, ok := sl.AsString(args[2])
	if !ok || operation == "" {
		return sl_error(fn, "invalid operation")
	}

	granter, ok := sl.AsString(args[3])
	if !ok {
		return sl_error(fn, "invalid granter")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_app_system(owner, app)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return sl_error(fn, "no system database")
	}
	defer db.close()
	db.access_set(subject, resource, operation, grant, granter)
	return sl.None, nil
}

// access_replace makes rules, operation to allow (true) or deny (false), the
// whole of what subject holds on resource, in one transaction: a crash or a
// failed write leaves the subject's earlier rules, never a mix or none. Each
// earlier rule that rules leaves out is audited as revoked, and each of rules
// as set. It begins immediate (db_transaction_options), taking the write lock
// before it reads the earlier rules: a deferred transaction that reads first
// fails at its first write with "database is locked" when another write
// commits in between, which the busy timeout does not cover.
func (db *DB) access_replace(subject string, resource string, rules map[string]bool, granter string) error {
	tx, err := db.internal.BeginTxx(context.Background(), db_transaction_options)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var earlier []string
	if err := tx.Select(&earlier, "select operation from access where subject=? and resource=?", subject, resource); err != nil {
		return err
	}
	if _, err := tx.Exec("delete from access where subject=? and resource=?", subject, resource); err != nil {
		return err
	}
	for operation, grant := range rules {
		g := 0
		if grant {
			g = 1
		}
		if _, err := tx.Exec("insert into access ( subject, resource, operation, grant, granter, created ) values ( ?, ?, ?, ?, ?, ? )", subject, resource, operation, g, granter, now()); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	for _, operation := range earlier {
		if _, kept := rules[operation]; !kept {
			audit_permission_revoked(granter, subject, resource, operation)
		}
	}
	for operation, grant := range rules {
		audit_permission_changed(granter, subject, resource, operation, grant)
	}
	return nil
}

// mochi.access.replace(subject, resource, rules, granter) -> None: Replace every rule subject holds on resource with rules, a dict of operation to True (allow) or False (deny), in one write.
func api_access_replace(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 4 {
		return sl_error(fn, "syntax: <subject: string>, <resource: string>, <rules: dict of operation to bool>, <granter: string>")
	}

	subject, ok := sl.AsString(args[0])
	if !ok || subject == "" {
		return sl_error(fn, "invalid subject")
	}

	resource, ok := sl.AsString(args[1])
	if !ok || resource == "" {
		return sl_error(fn, "invalid resource")
	}

	dict, ok := args[2].(*sl.Dict)
	if !ok {
		return sl_error(fn, "invalid rules: expected a dict of operation to True or False")
	}
	if dict.Len() > access_operations_maximum {
		return sl_error(fn, "invalid rules: at most %d", access_operations_maximum)
	}
	rules := map[string]bool{}
	for _, item := range dict.Items() {
		operation, ok := sl.AsString(item[0])
		if !ok || operation == "" {
			return sl_error(fn, "invalid rules: an operation is not a string")
		}
		grant, ok := item[1].(sl.Bool)
		if !ok {
			return sl_error(fn, "invalid rules: %q is not True or False", operation)
		}
		rules[operation] = bool(grant)
	}

	granter, ok := sl.AsString(args[3])
	if !ok {
		return sl_error(fn, "invalid granter")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_app_system(owner, app)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return sl_error(fn, "no system database")
	}
	defer db.close()
	if err := db.access_replace(subject, resource, rules, granter); err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl.None, nil
}

// mochi.access.revoke(subject, resource, operation, grant=None) -> None: Remove an access rule.
// grant=True removes it only if it allows, grant=False only if it denies;
// omitted, the rule is removed either way.
func api_access_revoke(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 3 {
		return sl_error(fn, "syntax: <subject: string>, <resource: string>, <operation: string>, [grant=bool]")
	}

	// grant limits the removal to one kind of rule, so "withdraw what was
	// granted" can be said without also lifting a deny.
	var grant *bool
	for _, kv := range kwargs {
		key, _ := sl.AsString(kv[0])
		if key != "grant" {
			return sl_error(fn, "unexpected keyword %q", key)
		}
		b, ok := kv[1].(sl.Bool)
		if !ok {
			return sl_error(fn, "invalid grant: expected True or False")
		}
		value := bool(b)
		grant = &value
	}

	subject, ok := sl.AsString(args[0])
	if !ok || subject == "" {
		return sl_error(fn, "invalid subject")
	}

	resource, ok := sl.AsString(args[1])
	if !ok || resource == "" {
		return sl_error(fn, "invalid resource")
	}

	operation, ok := sl.AsString(args[2])
	if !ok || operation == "" {
		return sl_error(fn, "invalid operation")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_app_system(owner, app)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return sl_error(fn, "no system database")
	}
	defer db.close()
	if grant == nil {
		db.access_revoke(subject, resource, operation)
	} else {
		db.access_revoke_grant(subject, resource, operation, *grant)
	}
	return sl.None, nil
}

// mochi.access.clear.resource(resource) -> None: Clear all access rules for a resource
func api_access_clear_resource(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <resource: string>")
	}

	resource, ok := sl.AsString(args[0])
	if !ok || resource == "" {
		return sl_error(fn, "invalid resource")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_app_system(owner, app)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return sl_error(fn, "no system database")
	}
	defer db.close()
	db.access_clear_resource(resource)
	return sl.None, nil
}

// mochi.access.clear.subject(subject) -> None: Clear all access rules for a subject
func api_access_clear_subject(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <subject: string>")
	}

	subject, ok := sl.AsString(args[0])
	if !ok || subject == "" {
		return sl_error(fn, "invalid subject")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_app_system(owner, app)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return sl_error(fn, "no system database")
	}
	defer db.close()
	db.access_clear_subject(subject)
	return sl.None, nil
}

// mochi.access.list.resource(resource) -> list: List access rules for a resource
func api_access_list_resource(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <resource: string>")
	}

	resource, ok := sl.AsString(args[0])
	if !ok || resource == "" {
		return sl_error(fn, "invalid resource")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_app_system(owner, app)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return sl_error(fn, "no system database")
	}
	defer db.close()
	rows, err := db.access_list_resource(resource)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl_encode(rows), nil
}

// mochi.access.list.subject(subject) -> list: List access rules for a subject
func api_access_list_subject(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <subject: string>")
	}

	subject, ok := sl.AsString(args[0])
	if !ok || subject == "" {
		return sl_error(fn, "invalid subject")
	}

	app := principal_app(t)
	if app == nil {
		return sl_error(fn, "no app")
	}

	owner := principal_owner(t)
	if owner == nil {
		return sl_error(fn, "no owner")
	}

	db := db_app_system(owner, app)
	if db == nil {
		// A removed owner's (user_absent): its storage refuses every call.
		return sl_error(fn, "no system database")
	}
	defer db.close()
	rows, err := db.access_list_subject(subject)
	if err != nil {
		return sl_error(fn, "database error: %v", err)
	}
	return sl_encode(rows), nil
}
