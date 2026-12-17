// Mochi server: App permissions
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.
//
// Fine-grained permissions to control which Starlark APIs third-party apps can access.
// Built-in apps (internal != nil) bypass all permission checks.
// Third-party apps must declare permissions and have them granted by users.

package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strings"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"golang.org/x/net/publicsuffix"
)

// Permission defines a permission with its restriction level and admin requirement
type Permission struct {
	Name       string
	Restricted bool
	AdminOnly  bool
}

// PermissionError is returned when an app lacks a required permission
type PermissionError struct {
	Permission string
	Restricted bool
}

// Error implements the error interface
func (e *PermissionError) Error() string {
	level := "standard"
	if e.Restricted {
		level = "restricted"
	}
	return fmt.Sprintf("permission required: %s (%s)", e.Permission, level)
}

// permissions defines all available permissions except dynamic url permissions.
// Names are <resource>/read and <resource>/write; sign, send, notify, install,
// close, export, create and update are deliberate exceptions naming
// capabilities that do not read or write a resource. Do not fold them into
// write.
var permissions = []Permission{
	// Standard permissions
	{"accounts/read", false, false},
	{"accounts/write", false, false},
	{"accounts/ai", false, false},
	// Using the user's calendar-capable accounts: the CalDAV client sends the
	// account's own credential to its server on the app's behalf.
	{"accounts/calendar", false, false},
	// Standard, not restricted: a restricted permission has no Allow button in the
	// request dialog, and asking to invite a friend is an ordinary request.
	{"friends/read", false, false},
	// The whole address book, friends and plain contacts alike, which is more
	// than friends/read hands out. There is no write counterpart: the people
	// app's DAV functions answer the server alone.
	{"contacts/read", false, false},
	// The user's calendars and events, which the calendars app's CalDAV
	// functions answer the server with; another app needs this to call them.
	{"calendars/read", false, false},
	// entity.owned enumerates every object the user owns across every app, so it
	// is gated - but standard, since picking one's own object is routine.
	{"entity/read", false, false},
	// mochi.access.check resolves the subject's role out of users.db, which
	// accounts/read otherwise gates. The other access APIs touch only the app's
	// own table and stay ungated.
	{"access/read", false, false},
	{"groups/write", false, false},
	{"groups/read", false, false},
	{"camera", false, false},
	{"microphone", false, false},
	{"interests/read", false, false},
	{"interests/write", false, false},
	{"user/authentication/read", false, false},
	{"user/identity/write", false, false},
	// The preferences core itself reads - language, zone, theme, display -
	// are the settings app's to write; any other key is the writing app's own.
	{"preferences/write", false, false},
	{"user/sessions/read", false, false},
	{"user/sessions/write", false, false},
	// Whether the user is online, busy or away, their status text and when
	// they were last seen, without their sessions: what chat shares with the
	// user's contacts as the user allows.
	{"presence/read", false, false},
	// Restricted permissions
	// Speaking on Matrix as stand-ins for the members of a user's group chats,
	// whom the user's server relays (decision 39 of the federation plan).
	{"bridge/write", true, false},
	// The contacts of the user's hosted XMPP accounts and the presence
	// subscriptions with them, which people shows beside friends (phase 25).
	{"roster/read", true, false},
	{"roster/write", true, false},
	{"accounts/notify", true, false},
	// Installing writes executable code to disk under an app's entity id: this is
	// permission to run code as any app. Not admin-only - apps_install_user gates
	// the USER; this gates the calling app.
	{"apps/install", true, false},
	// Signing arbitrary bytes with an entity's private key - checkable by anyone
	// forever, and core reuses those keys for export manifests and pubsub frames.
	{"entity/sign", true, false},
	// The app registry: which app answers a URL prefix, a class or a service
	// name, and which version is active. apps/write can point the login prefix
	// at another app, and core exempts whatever serves that prefix from its own
	// authentication gates, so it stays administrator-only. Reading the registry
	// does not: an ordinary user has to see which apps and versions exist to
	// choose among them, and the per-user overrides they then set live under
	// user/apps/* below. Restricted either way - only a default grant supplies
	// these, not a consent dialog.
	{"apps/read", true, false},
	{"apps/write", true, true},
	// This user's own overrides of the same registry - which version, class,
	// service or path they have chosen for themselves. Not administrator: the
	// whole point is that an ordinary user picks their own, and nothing here
	// reaches another account. Still restricted, because class resolution
	// consults the user binding first: an app that could write one would make
	// itself the handler for a class and then update or delete the user's
	// entities in it, which entity_class_owned otherwise refuses.
	{"user/apps/read", true, false},
	{"user/apps/write", true, false},
	// The operator's own pages - terms, privacy - served to every visitor.
	{"documents/read", true, true},
	{"documents/write", true, true},
	// Domain routing decides which account a hostname serves: read returns the DNS
	// verification token, write repoints the hostname. Not administrator-only -
	// domain_can_manage_route gates the user; these gate the calling app.
	{"domains/read", true, false},
	{"domains/write", true, false},
	{"notifications/write", true, false},
	{"notifications/read", true, false},
	// The user's feeds, as the feeds app serves them to other apps: listing
	// them, and making one - the home feed a hosted account's posts from
	// other apps land in (decision 42), chosen on the consent page and in
	// Settings.
	{"feeds/read", true, false},
	{"feeds/write", true, false},
	// Answering another client's sign-in for the user: the consent page's
	// alone, which lives in the login app (signin.go).
	{"oauth/consent", true, false},
	{"notifications/send", true, false},
	// Reading which permissions an app holds is a display concern; granting
	// and revoking them is not. They were one permission, so an app that only
	// wanted to show the user their grants had to be handed the power to
	// change them - and being restricted, it could not ask for the lesser one.
	{"permissions/read", true, false},
	{"permissions/write", true, false},
	// Repository content is the user's private source code, and the write side
	// can merge branches, so both sit with the permissions a user has to enable
	// deliberately rather than ones any app may ask for in passing.
	{"repositories/read", true, false},
	{"repositories/write", true, false},
	{"server/read", true, true},
	{"server/update", true, true},
	{"settings/write", true, true},
	{"tokens/create", true, false},
	// The shell hosts WebAuthn ceremonies for sandboxed apps, and a ceremony runs
	// on the real Mochi origin - so the assertion is valid for Mochi whoever
	// asked, and the browser prompt names Mochi, not the caller. Restricted:
	// granted from settings, never from a dialog the app raises.
	{"user/authentication/sign", true, false},
	// Rewriting how the account authenticates: recovery.generate invalidates the
	// codes the user holds, and totp.setup drops their authenticator out of the
	// usable factors until re-verified. Restricted; Login and Settings hold it by
	// default.
	{"user/authentication/write", true, false},
	// Spending a step-up proof (mochi.user.session.reauthenticate), which
	// marks the request as one that confirmed it is the user, as removing a
	// hosted account asks. An app that only asks for a step-up holds this,
	// not user/sessions/write, which also revokes the user's sessions and
	// other apps' tokens. Restricted, as the factor checks it follows are.
	{"user/reauthentication/write", true, false},
	// mochi.user.close schedules deletion and revokes every session - recoverable
	// only if the user cancels in time. Restricted, matching user/export.
	{"user/close", true, false},
	{"user/export", true, false},
	// Confirming the account's own address. Sends a code to the user's stored
	// username and consumes it - so it puts mail in someone's inbox, and
	// code_send creates the account when the address is unknown and signup is
	// open. It was gated on user/export, which describes something else.
	{"user/verification/write", true, false},
	{"users/read", true, true},
	{"users/write", true, true},
}

var api_permission = sls.FromStringDict(sl.String("mochi.permission"), sl.StringDict{
	"catalog": sl.NewBuiltin("mochi.permission.catalog", api_permission_catalog),
	"check":   sl.NewBuiltin("mochi.permission.check", api_permission_check),
	"require": sl.NewBuiltin("mochi.permission.require", api_permission_require),
	"grant":   sl.NewBuiltin("mochi.permission.grant", api_permission_grant),
	"level":   sl.NewBuiltin("mochi.permission.level", api_permission_level),
	"list":    sl.NewBuiltin("mochi.permission.list", api_permission_list),
	"name":    sl.NewBuiltin("mochi.permission.name", api_permission_name),
	"revoke":  sl.NewBuiltin("mochi.permission.revoke", api_permission_revoke),
})

// permissions_named lists the permissions that name an object after a colon:
// url:<domain> and account:<id>. The wildcard object "*" makes each restricted;
// a url: object is standard only where domain_grantable says so, an account:
// object only while it names one of the user's accounts (account_owned). None
// needs the administrator role.
var permissions_named = []string{"url", "account"}

// permission_named returns the name and object of a permission that names an
// object, and whether it is one: "url:github.com" -> ("url", "github.com", true).
func permission_named(permission string) (name, object string, ok bool) {
	for _, named := range permissions_named {
		if strings.HasPrefix(permission, named+":") {
			return named, permission[len(named)+1:], true
		}
	}
	return "", "", false
}

// permission_restricted returns whether a permission is restricted.
// Dynamic permissions: url:* and account:* are restricted, as is a url: object
// that is not a grantable host; any other url:<domain> or account:<id> is
// standard. Whether the id is one of the user's accounts needs the user, so
// api_permission_level and permission_grant check that.
func permission_restricted(name string) bool {
	if named, object, ok := permission_named(name); ok {
		if named == "url" {
			return !domain_grantable(object)
		}
		return object == "*"
	}

	// Look up static permission
	for _, p := range permissions {
		if p.Name == name {
			return p.Restricted
		}
	}

	// Unknown permission defaults to restricted for safety
	return true
}

// permission_administrator returns whether a permission requires admin role
func permission_administrator(name string) bool {
	// Dynamic url and account permissions don't require admin
	if _, _, ok := permission_named(name); ok {
		return false
	}

	for _, p := range permissions {
		if p.Name == name {
			return p.AdminOnly
		}
	}

	return false
}

// permission_name resolves the human-readable, translated name for a permission
// code in the given language. Dynamic url:/account:/service: permissions are
// templated, an account permission by the address of the user's account it names;
// everything else resolves a "permissions.<code>" core label, with "/" in the
// code mapped to "." to match the dotted core-label key convention. The user is
// needed only to name an account, and may be nil otherwise.
func permission_name(u *User, language, permission string) string {
	if permission == "url:*" {
		return resolve_core_label(language, "permissions.url.all", nil)
	}
	if strings.HasPrefix(permission, "url:") {
		return resolve_core_label(language, "permissions.url", map[string]any{"domain": permission[4:]})
	}
	if permission == "account:*" {
		return resolve_core_label(language, "permissions.account.all", nil)
	}
	if strings.HasPrefix(permission, "account:") {
		return resolve_core_label(language, "permissions.account", map[string]any{"address": account_address(u, permission[8:])})
	}
	if strings.HasPrefix(permission, "service/") {
		return resolve_core_label(language, "permissions.service", map[string]any{"service": permission[8:]})
	}
	return resolve_core_label(language, "permissions."+strings.ReplaceAll(permission, "/", "."), nil)
}

// account_address returns the address of one of a user's accounts, for naming
// an account:<id> permission: the account's address (hosted_identifier), else
// its label, else the id itself when the account is not one of the user's.
func account_address(u *User, id string) string {
	if u != nil && id != "" {
		db := db_user(u, "user")
		defer db.close()
		if row, _ := db.row("select type, identifier, label, data from accounts where id=?", id); row != nil {
			if identifier := hosted_identifier(u, row); identifier != "" {
				return identifier
			}
			if label, _ := row["label"].(string); label != "" {
				return label
			}
		}
	}
	return id
}

// thread_language resolves the request's language from a Starlark thread, using
// the same priority as api_app_label: signed-in user preference, then the
// thread-local language stashed by the request handler, then English.
func thread_language(t *sl.Thread) string {
	if user := principal_caller(t); user != nil {
		return user_language(user)
	}
	if l, ok := t.Local("language").(string); ok && l != "" {
		return l
	}
	return "en"
}

// permission_split splits a permission into name and object parts
// "url:github.com" -> "url", "github.com"
// "account:f1" -> "account", "f1"
// "group/modify" -> "group/modify", ""
func permission_split(permission string) (name, object string) {
	if name, object, ok := permission_named(permission); ok {
		return name, object
	}
	return permission, ""
}

// permission_join joins a name and object back into a permission string
func permission_join(name, object string) string {
	if slices.Contains(permissions_named, name) {
		return name + ":" + object
	}
	if object != "" {
		return name + "/" + object
	}
	return name
}

// domain_extract extracts the domain from a URL, as the transport dials it
// (url_host).
func domain_extract(rawurl string) (string, error) {
	u, err := url.Parse(rawurl)
	if err != nil {
		return "", err
	}
	if u.Hostname() == "" {
		return "", fmt.Errorf("no host in URL")
	}
	host := url_host(u.Hostname())
	if host == "" {
		return "", fmt.Errorf("invalid host in URL")
	}
	return host, nil
}

// domain_matches checks if a permission domain matches a request domain
// "github.com" matches "github.com" and "api.github.com"
// Subdomain matching: permission for "github.com" allows "api.github.com"
// Both are compared as the transport dials them (url_host), so a host that
// only lowercases to a granted one is not it; an empty or invalid request
// domain matches nothing.
func domain_matches(permission_domain, request_domain string) bool {
	permission_domain = url_host(permission_domain)
	request_domain = url_host(request_domain)
	if request_domain == "" {
		return false
	}

	// Exact match
	if permission_domain == request_domain {
		return true
	}

	// Wildcard matches everything
	if permission_domain == "*" {
		return true
	}

	// Only a grantable host name is a parent: a grant for a public suffix, a
	// single label or an empty host matches that host alone, and so does one
	// for a host that is only itself (an IP literal, localhost). No grantable
	// name is the end of an IP address, whose last label is a number.
	if !domain_grantable(permission_domain) || domain_single(permission_domain) {
		return false
	}

	// Subdomain match: "url:github.com" allows "api.github.com"
	// Must end with ".github.com" (note the dot prefix)
	return strings.HasSuffix(request_domain, "."+permission_domain)
}

// domain_grantable reports whether a url: permission's object is a host an
// app may be granted through the consent dialog, and so one that may stand as
// the parent of other hosts: a lower-case host name of letters, digits,
// hyphens and underscores whose last label is not a number and which is not
// itself a public suffix (com, co.uk, github.io; a single label always is
// one). An IP literal or localhost is grantable too, and matches only itself.
// Anything else - empty, one label, a suffix, free text - would grant every
// host under it.
func domain_grantable(host string) bool {
	if domain_single(host) {
		return true
	}
	labels := strings.Split(host, ".")
	for _, label := range labels {
		if label == "" {
			return false
		}
		for _, c := range label {
			if (c < 'a' || c > 'z') && (c < '0' || c > '9') && c != '-' && c != '_' {
				return false
			}
		}
	}
	if strings.Trim(labels[len(labels)-1], "0123456789") == "" {
		return false
	}
	suffix, _ := publicsuffix.PublicSuffix(host)
	return suffix != host
}

// domain_single reports whether a host names one machine and is the parent of
// none: an IP literal, or localhost, the name reserved for the loopback
// address.
func domain_single(host string) bool {
	return net.ParseIP(host) != nil || host == "localhost"
}

// account_owned reports whether an id names one of the user's accounts.
func account_owned(u *User, id string) bool {
	if u == nil || id == "" {
		return false
	}
	db := db_user(u, "user")
	defer db.close()
	owned, _ := db.exists("select 1 from accounts where id=?", id)
	return owned
}

// app_is_internal returns true for Go-based internal apps that bypass permission checks
func app_is_internal(app *App) bool {
	return app != nil && app.internal != nil
}

// permission_granted checks if a permission is granted for an app to a user.
// For default apps, permissions are lazily granted on first check.
func permission_granted(u *User, app_id string, permission string) bool {
	if u == nil {
		return false
	}

	name, object := permission_split(permission)

	db := db_user(u, "user")
	defer db.close()

	// A permission naming an object is granted by a row for that object or for
	// the wildcard; a url permission also by a row for a parent domain.
	if slices.Contains(permissions_named, name) {
		granted, _ := db.exists("select 1 from permissions where app=? and permission=? and (object=? or object='*') and granted=1", app_id, name, object)
		if granted {
			return true
		}
		if name == "url" {
			rows, err := db.rows("select object from permissions where app=? and permission='url' and granted=1", app_id)
			if err == nil {
				for _, row := range rows {
					if obj, ok := row["object"].(string); ok {
						if domain_matches(obj, object) {
							return true
						}
					}
				}
			}
		}
		return permission_seeded(u, db, app_id, name, "*")
	}

	// For other permissions, check exact match
	granted, _ := db.exists("select 1 from permissions where app=? and permission=? and object=? and granted=1", app_id, name, object)
	if granted {
		return true
	}

	return permission_seeded(u, db, app_id, name, object)
}

// permission_seeded seeds a default grant lazily, and reports whether it did.
// Only while the user is still bootstrapping from another host, the window
// app_user_setup skips. A revoked permission has an explicit granted=0 row, so
// it is never re-granted here.
func permission_seeded(u *User, db *DB, app_id string, name string, object string) bool {
	if !user_pending(u) {
		return false
	}
	if seeded, _ := db.exists("select 1 from permissions where app=? and permission=? and object=?", app_id, name, object); seeded {
		return false
	}
	for _, p := range apps_default_get(app_id) {
		if p.Permission == name && p.Object == object {
			db.exec("insert or ignore into permissions (app, permission, object, granted) values (?, ?, ?, 1)", app_id, name, object) // exec-ok: transient bootstrap-window seed of a re-derivable default grant; app_user_setup writes the authoritative row once the user is active
			return true
		}
	}
	return false
}

// permission_grant grants a permission to an app for a user. An account
// permission names one of the user's own accounts, or every account (*): a
// grant for any other id is refused rather than left to become live when an
// account of that id appears.
func permission_grant(u *User, app_id string, permission string) error {
	if u == nil {
		return fmt.Errorf("no user")
	}

	name, object := permission_split(permission)
	if name == "account" && object != "*" && !account_owned(u, object) {
		return fmt.Errorf("account %q is not one of the user's accounts", object)
	}

	db := db_user(u, "user")
	defer db.close()
	db.permissions_upsert(app_id, name, object, 1)
	return nil
}

// permission_revoke revokes a permission from an app for a user
func permission_revoke(u *User, app_id string, permission string) {
	if u == nil {
		return
	}

	name, object := permission_split(permission)

	db := db_user(u, "user")
	defer db.close()
	// granted=0 rather than a row delete, and the difference matters: the row's
	// presence is the whole reason the revoke sticks. permissions_default is
	// insert-or-ignore, so a later setup pass finds this key already present and
	// skips it instead of re-granting the app's default.
	db.permissions_upsert(app_id, name, object, 0)
}

// permissions_list returns all permissions for an app for a user
func permissions_list(u *User, app_id, language string) []map[string]any {
	if u == nil {
		return nil
	}

	db := db_user(u, "user")
	defer db.close()

	rows, err := db.rows("select permission, object, granted from permissions where app=?", app_id)
	if err != nil {
		return nil
	}

	var result []map[string]any
	for _, row := range rows {
		perm := row["permission"].(string)
		obj := row["object"].(string)
		granted := row["granted"].(int64) == 1
		full := permission_join(perm, obj)

		result = append(result, map[string]any{
			"permission": full,
			"name":       permission_name(u, language, full),
			"granted":    granted,
			"restricted": permission_restricted(full),
			"admin":      permission_administrator(full),
		})
	}
	return result
}

// permissions_setup creates the permissions table: one row per (app,
// permission, object). A revoke writes granted=0 rather than deleting, which is
// what makes permissions_default's insert-or-ignore safe.
func (db *DB) permissions_setup() {
	db.exec("create table if not exists permissions ( app text not null, permission text not null, object text not null default '', granted integer not null default 0, created integer not null default 0, primary key ( app, permission, object ) )")
}

// permissions_upsert applies one explicit user decision (grant granted=1 /
// revoke granted=0).
func (db *DB) permissions_upsert(app string, permission string, object string, granted int) {
	db.exec("insert into permissions ( app, permission, object, granted, created ) values ( ?, ?, ?, ?, ? ) on conflict ( app, permission, object ) do update set granted=excluded.granted, created=excluded.created", app, permission, object, granted, now())
}

// permissions_default seeds an app's default-permission grant. Insert-or-ignore:
// it never overrides an explicit user grant or revoke, so re-running setup after
// the user revoked a default leaves the revoke in place — the user's decision
// sticks.
func (db *DB) permissions_default(app string, permission string, object string) {
	db.exec("insert or ignore into permissions ( app, permission, object, granted, created ) values ( ?, ?, ?, 1, ? )", app, permission, object, now())
}

// apps_setup creates the apps table in user.db for tracking per-user app state
func (db *DB) apps_setup() {
	db.exec("create table if not exists apps (app text primary key, setup integer not null default 0)")
}

// app_user_setup grants default permissions when a user first accesses an app.
// Records a digest of the default set so a changed set, even one of the same
// size, is applied after a server update.
func app_user_setup(u *User, app_id string) {
	if u == nil || app_id == "" {
		return
	}

	// Skip while the user's per-user DBs are being bootstrapped: user.db is
	// rename(2)-swapped underneath us, and opening it mid-swap reads a malformed
	// image. The `setup != expected` check makes the next call a real setup pass.
	if user_pending(u) {
		return
	}

	db := db_user(u, "user")
	defer db.close()
	if db == nil {
		return
	}

	defaults := apps_default_get(app_id)
	expected := permissions_digest(defaults)

	// Check if already set up with the current set of default permissions
	setup := db.integer64("select setup from apps where app=?", app_id)
	if setup == expected {
		return
	}

	// Grant default permissions. permissions_default is insert-or-ignore, so this
	// never resurrects a permission the user revoked: the revoke left a granted=0
	// row behind, and the seed skips any key that already has one.
	for _, p := range defaults {
		db.permissions_default(app_id, p.Permission, p.Object)
	}

	// Record the set's digest so we detect when defaults change. It is an
	// optimisation only - it says the current default set has already been
	// seeded, so the loop above is skipped on later calls. The permissions rows
	// themselves are the authoritative state. A row written before the digest
	// holds the set's size plus one, so it is seeded once more.
	db.exec("replace into apps (app, setup) values (?, ?)", app_id, expected)
}

// permissions_digest identifies a default-permission set by its content: 63
// bits of the SHA-256 of its sorted permission:object pairs, so it fits the
// signed integer setup column and is never negative.
func permissions_digest(defaults []struct{ Permission, Object string }) int64 {
	pairs := make([]string, 0, len(defaults))
	for _, p := range defaults {
		pairs = append(pairs, p.Permission+":"+p.Object)
	}
	slices.Sort(pairs)
	sum := sha256.Sum256([]byte(strings.Join(pairs, "\n")))
	return int64(binary.BigEndian.Uint64(sum[:8]) >> 1)
}

// apps_default_get returns the default permissions for an app.
// Matches by entity ID first, then by name (case-insensitive) for development apps.
func apps_default_get(app_id string) []struct{ Permission, Object string } {
	// First try exact ID match (for published apps)
	for _, app := range apps_default {
		if app.ID == app_id {
			return app.Permissions
		}
	}
	// Then try name match (for development apps like "notifications" -> "Notifications")
	app_id_lower := strings.ToLower(app_id)
	for _, app := range apps_default {
		if strings.ToLower(app.Name) == app_id_lower {
			return app.Permissions
		}
	}
	return nil
}

// require_permission checks if an app has a permission, returning an error if not.
// Internal apps always pass. Returns nil if permission is granted.
func require_permission(t *sl.Thread, fn *sl.Builtin, permission string) error {
	app, _ := t.Local("app").(*App)
	if app == nil {
		return fmt.Errorf("no app context")
	}

	// Internal Go apps bypass permission checks
	if app_is_internal(app) {
		return nil
	}

	user := principal_caller(t)
	if user == nil {
		return fmt.Errorf("no user context")
	}

	// Check if permission requires admin
	if permission_administrator(permission) && !user.administrator() {
		return fmt.Errorf("permission %q requires administrator role", permission)
	}

	// Check if permission is granted
	if permission_granted(user, app.id, permission) {
		return nil
	}

	return &PermissionError{
		Permission: permission,
		Restricted: permission_restricted(permission),
	}
}

// require_permission_acting checks against the user the call acts for, not the
// caller. Use it on APIs that legitimately answer an anonymous caller - a
// public action runs as the owner, where plain require_permission refuses on
// "no user context". Use require_permission everywhere else.
func require_permission_acting(t *sl.Thread, fn *sl.Builtin, permission string) error {
	app, _ := t.Local("app").(*App)
	if app == nil {
		return fmt.Errorf("no app context")
	}
	if app_is_internal(app) {
		return nil
	}

	user, err := principal_storage(t)
	if err != nil || user == nil {
		return fmt.Errorf("no user context")
	}
	if permission_administrator(permission) && !user.administrator() {
		return fmt.Errorf("permission %q requires administrator role", permission)
	}
	if permission_granted(user, app.id, permission) {
		return nil
	}
	return &PermissionError{Permission: permission, Restricted: permission_restricted(permission)}
}

// permission_url_domains returns every url: domain granted to this app, for
// url_request's redirect check. Without a list, CheckRedirect returns early
// (utilities.go), so a granted host can bounce the server to an ungranted one.
func permission_url_domains(t *sl.Thread, app *App) []string {
	if app == nil || app_is_internal(app) {
		return nil
	}
	user, _ := principal_storage(t)
	if user == nil {
		return nil
	}
	db := db_user(user, "user")
	defer db.close()
	rows, _ := db.rows("select object from permissions where app=? and permission='url' and granted=1", app.id)
	var domains []string
	for _, row := range rows {
		if object, ok := row["object"].(string); ok {
			domains = append(domains, object)
		}
	}
	return domains
}

// require_permission_url checks url permission for a specific URL. The grant
// consulted is the storage account's, not the caller's: an outbound request is
// made on behalf of the account whose data the call reads, and a public action
// reached by a webhook or a crawler has no caller at all. permission_url_domains,
// which allowlists the redirects of the same request, already resolves there.
func require_permission_url(t *sl.Thread, fn *sl.Builtin, rawurl string) error {
	domain, err := domain_extract(rawurl)
	if err != nil {
		return fmt.Errorf("invalid URL: %v", err)
	}
	return require_permission_acting(t, fn, "url:"+domain)
}

// require_permission_account checks the account permission for one of the
// user's accounts, by its id. As for url, the grant consulted is the storage
// account's: the account acted through belongs to the user whose data the call
// reads, and a public action reached from outside has no caller.
func require_permission_account(t *sl.Thread, fn *sl.Builtin, id string) error {
	if id == "" || id == "*" {
		return fmt.Errorf("invalid account")
	}
	return require_permission_acting(t, fn, "account:"+id)
}

// mochi.permission.require(permission) -> None: Fail unless the current app
// holds a permission, the way a gated API would. An app calls it before work
// whose gate answers quietly - mochi.url.get returns 403 - so the caller's
// client sees the permission error and can ask the user for the grant first.
// A url:<domain> permission may be passed as the URL itself.
func api_permission_require(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var permission string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "permission", &permission); err != nil {
		return nil, err
	}
	if strings.Contains(permission, "://") {
		if err := require_permission_url(t, fn, permission); err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl.None, nil
	}
	if err := require_permission_acting(t, fn, permission); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.None, nil
}

// mochi.permission.check(permission) -> bool: Check if current app has a permission
func api_permission_check(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <permission: string>")
	}

	permission, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid permission")
	}

	app, _ := t.Local("app").(*App)
	if app == nil {
		return sl.False, nil
	}

	// Internal apps always have all permissions
	if app_is_internal(app) {
		return sl.True, nil
	}

	user := principal_caller(t)
	if user == nil {
		return sl.False, nil
	}

	if permission_granted(user, app.id, permission) {
		return sl.True, nil
	}
	return sl.False, nil
}

// mochi.permission.grant(app, permission) -> None: Grant a permission (requires permissions/write)
func api_permission_grant(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <app: string>, <permission: string>")
	}

	app_id, ok := sl.AsString(args[0])
	if !ok || app_id == "" {
		return sl_error(fn, "invalid app")
	}

	permission, ok := sl.AsString(args[1])
	if !ok || permission == "" {
		return sl_error(fn, "invalid permission")
	}

	// Check that calling app has permissions/write
	if err := require_permission(t, fn, "permissions/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	if err := permission_grant(user, app_id, permission); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.None, nil
}

// mochi.permission.revoke(app, permission) -> None: Revoke a permission (requires permissions/write)
func api_permission_revoke(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 2 {
		return sl_error(fn, "syntax: <app: string>, <permission: string>")
	}

	app_id, ok := sl.AsString(args[0])
	if !ok || app_id == "" {
		return sl_error(fn, "invalid app")
	}

	permission, ok := sl.AsString(args[1])
	if !ok || permission == "" {
		return sl_error(fn, "invalid permission")
	}

	// Check that calling app has permissions/write
	if err := require_permission(t, fn, "permissions/write"); err != nil {
		return sl_error(fn, "%v", err)
	}

	// Prevent an app from revoking its own permissions/write (prevents lockout)
	calling_app, _ := t.Local("app").(*App)
	if permission == "permissions/write" && calling_app != nil && calling_app.id == app_id {
		return sl_error(fn, "cannot revoke permissions/write from self")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	permission_revoke(user, app_id, permission)
	return sl.None, nil
}

// mochi.permission.list(app) -> list: List permissions for an app.
// Apps can list their own permissions freely, but require permissions/read to list other apps.
func api_permission_list(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <app: string>")
	}

	app_id, ok := sl.AsString(args[0])
	if !ok || app_id == "" {
		return sl_error(fn, "invalid app")
	}

	user := principal_caller(t)
	if user == nil {
		return sl_error(fn, "no user")
	}

	// Check if requesting permissions for a different app
	calling_app, _ := t.Local("app").(*App)
	if calling_app == nil || calling_app.id != app_id {
		// Require permissions/read to list other apps' permissions
		if err := require_permission(t, fn, "permissions/read"); err != nil {
			return nil, err
		}
	}

	perms := permissions_list(user, app_id, thread_language(t))
	return sl_encode(perms), nil
}

// mochi.permission.catalog() -> list: List all defined permissions, each with
// its code, translated name, and security flags. Dynamic url:/account:/service:
// permissions are not listed (they are named on demand via mochi.permission.name).
func api_permission_catalog(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 0 {
		return sl_error(fn, "syntax: no arguments")
	}

	language := thread_language(t)
	result := make([]map[string]any, 0, len(permissions))
	for _, p := range permissions {
		result = append(result, map[string]any{
			"permission": p.Name,
			"name":       permission_name(nil, language, p.Name),
			"restricted": p.Restricted,
			"admin":      p.AdminOnly,
		})
	}
	return sl_encode(result), nil
}

// mochi.permission.name(permission) -> string: The human-readable, translated
// name for a permission code, resolved in the request's language. Handles
// dynamic url:/account:/service: codes as well as the static catalog; an
// account: code is named by the address of the caller's account it names.
func api_permission_name(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <permission: string>")
	}

	permission, ok := sl.AsString(args[0])
	if !ok || permission == "" {
		return sl_error(fn, "invalid permission")
	}

	return sl.String(permission_name(principal_caller(t), thread_language(t), permission)), nil
}

// mochi.permission.level(permission) -> string: Returns the permission's security
// level — one of "standard" (freely grantable by any user), "restricted" (requires
// the user to enable it from app settings), or "administrator" (requires the admin
// role to grant). Admin-only is strictly stronger than restricted, so a permission
// with both flags returns "administrator".
func api_permission_level(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	if len(args) != 1 {
		return sl_error(fn, "syntax: <permission: string>")
	}

	permission, ok := sl.AsString(args[0])
	if !ok {
		return sl_error(fn, "invalid permission")
	}

	if permission_administrator(permission) {
		return sl.String("administrator"), nil
	}
	if permission_restricted(permission) {
		return sl.String("restricted"), nil
	}
	// An account permission is standard only for one of the caller's own
	// accounts; permission_grant would refuse any other.
	if name, object, ok := permission_named(permission); ok && name == "account" && !account_owned(principal_caller(t), object) {
		return sl.String("restricted"), nil
	}
	return sl.String("standard"), nil
}
