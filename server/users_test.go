// Mochi server: Users API unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"
	sl "go.starlark.net/starlark"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/go-git/go-billy/v5/osfs"
	"github.com/go-git/go-git/v5/plumbing"
	"github.com/go-git/go-git/v5/plumbing/transport"
	"github.com/jmoiron/sqlx"
	sqlitedrv "github.com/ncruces/go-sqlite3/driver"
)

// Helper to create test environment with users database
func create_test_users_db(t *testing.T) {
	t.Helper()
	test_data_directory(t)

	// Create users table (mirrors db_create — uid is the PK, no integer id).
	db := db_open("db/users.db")
	db.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active', suspended integer not null default 0)")
	db.exec("create unique index users_username on users (username)")

}

// Test user_by_uid returns nil for non-existent user
func TestUserByIdNotFound(t *testing.T) {
	create_test_users_db(t)

	u := user_by_uid("u999")
	if u != nil {
		t.Error("user_by_uid should return nil for non-existent user")
	}
}

// Test user_by_uid returns user for existing user
func TestUserByIdFound(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u1", "test@example.com", "user")

	// Need entities table for user_by_uid to work fully.
	db.exec("create table entities (id text primary key, private text, fingerprint text, user text not null default '', parent text default '', class text, name text, privacy text default 'public', data text default '', published integer default 0)")
	db.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, ?, ?, ?, ?, ?)", "e1", "priv", "fp", "u1", "person", "Test User")

	// Create preferences table
	db.exec("create table preferences (name text primary key, value text)")

	u := user_by_uid("u1")
	if u == nil {
		t.Fatal("user_by_uid should return user for existing id")
	}
	if u.Username != "test@example.com" {
		t.Errorf("username = %q, want 'test@example.com'", u.Username)
	}
	if u.Role != "user" {
		t.Errorf("role = %q, want 'user'", u.Role)
	}
}

// Test User.administrator() method
func TestUserAdministrator(t *testing.T) {
	admin := &User{UID: "u1", Username: "admin@example.com", Role: "administrator"}
	user := &User{UID: "u2", Username: "user@example.com", Role: "user"}

	if !admin.administrator() {
		t.Error("administrator() should return true for admin role")
	}
	if user.administrator() {
		t.Error("administrator() should return false for user role")
	}
}

// Test user creation in database
func TestUserCreate(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u1", "new@example.com", "user")

	var u User
	if !db.scan(&u, "select uid, username, role, methods, status from users where username=?", "new@example.com") {
		t.Fatal("user should exist after insert")
	}

	if u.Username != "new@example.com" {
		t.Errorf("username = %q, want 'new@example.com'", u.Username)
	}
	if u.Role != "user" {
		t.Errorf("role = %q, want 'user'", u.Role)
	}
	if u.UID == "" {
		t.Error("uid should be non-empty after insert")
	}
}

// Test user update in database
func TestUserUpdate(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u1", "update@example.com", "user")

	var u User
	db.scan(&u, "select uid, username, role, methods, status from users where username=?", "update@example.com")

	// Update role
	db.exec("update users set role=? where uid=?", "administrator", u.UID)

	var updated User
	db.scan(&updated, "select uid, username, role, methods, status from users where uid=?", u.UID)

	if updated.Role != "administrator" {
		t.Errorf("role after update = %q, want 'administrator'", updated.Role)
	}
}

// Test user deletion
func TestUserDelete(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u1", "delete@example.com", "user")

	var u User
	db.scan(&u, "select uid, username, role, methods, status from users where username=?", "delete@example.com")

	// Delete user
	db.exec("delete from users where uid=?", u.UID)

	exists, _ := db.exists("select 1 from users where uid=?", u.UID)
	if exists {
		t.Error("user should not exist after delete")
	}
}

// Test user count query
func TestUserCount(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")

	// Initially empty
	row, err := db.row("select count(*) as count from users")
	if err != nil {
		t.Fatalf("count query failed: %v", err)
	}
	if row["count"].(int64) != 0 {
		t.Errorf("initial count = %d, want 0", row["count"])
	}

	// Add users
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u1", "user1@example.com", "user")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u2", "user2@example.com", "user")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u3", "admin@example.com", "administrator")

	row, _ = db.row("select count(*) as count from users")
	if row["count"].(int64) != 3 {
		t.Errorf("count after inserts = %d, want 3", row["count"])
	}
}

// Test user list query with pagination
func TestUserList(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")

	// Add users
	for i := 1; i <= 10; i++ {
		db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u"+itoa(i), "user"+itoa(i)+"@example.com", "user")
	}

	// Test limit
	rows, err := db.rows("select uid, username, role, methods, status from users order by uid limit ? offset ?", 5, 0)
	if err != nil {
		t.Fatalf("list query failed: %v", err)
	}
	if len(rows) != 5 {
		t.Errorf("len(rows) with limit 5 = %d, want 5", len(rows))
	}

	// Test offset
	rows, _ = db.rows("select uid, username, role, methods, status from users order by uid limit ? offset ?", 5, 5)
	if len(rows) != 5 {
		t.Errorf("len(rows) with offset 5 = %d, want 5", len(rows))
	}

	// Test offset beyond count
	rows, _ = db.rows("select uid, username, role, methods, status from users order by uid limit ? offset ?", 5, 20)
	if len(rows) != 0 {
		t.Errorf("len(rows) with offset 20 = %d, want 0", len(rows))
	}
}

// Test lookup by identity
func TestLookupByIdentity(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u1", "test@example.com", "user")

	// Create entities table
	db.exec("create table entities (id text primary key, private text, fingerprint text, user text not null default '', parent text default '', class text, name text, privacy text default 'public', data text default '', published integer default 0)")
	db.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, ?, ?, ?, ?, ?)", "identity123", "priv", "abc123def456", "u1", "person", "Test User")

	// Lookup by identity
	row, err := db.row("select user from entities where id=? and class='person'", "identity123")
	if err != nil || row == nil {
		t.Fatal("should find entity by identity")
	}
	if row["user"].(string) != "u1" {
		t.Errorf("user = %v, want u1", row["user"])
	}

	// Lookup non-existent identity
	row, _ = db.row("select user from entities where id=? and class='person'", "nonexistent")
	if row != nil {
		t.Error("should not find non-existent identity")
	}
}

// Test lookup by fingerprint
func TestLookupByFingerprint(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	db.exec("insert into users (uid, username, role) values (?, ?, ?)", "u1", "test@example.com", "user")

	// Create entities table
	db.exec("create table entities (id text primary key, private text, fingerprint text, user text not null default '', parent text default '', class text, name text, privacy text default 'public', data text default '', published integer default 0)")
	db.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, ?, ?, ?, ?, ?)", "identity123", "priv", "abc123def456", "u1", "person", "Test User")

	// Lookup by fingerprint (without hyphens)
	row, err := db.row("select user from entities where fingerprint=? and class='person'", "abc123def456")
	if err != nil || row == nil {
		t.Fatal("should find entity by fingerprint")
	}
	if row["user"].(string) != "u1" {
		t.Errorf("user = %v, want u1", row["user"])
	}

	// Lookup non-existent fingerprint
	row, _ = db.row("select user from entities where fingerprint=? and class='person'", "nonexistent")
	if row != nil {
		t.Error("should not find non-existent fingerprint")
	}
}

// Test fingerprint hyphen removal
func TestFingerprintHyphenRemoval(t *testing.T) {
	// Test that hyphens are properly removed
	fingerprint := "abc-123-def-456"
	cleaned := strings.ReplaceAll(fingerprint, "-", "")
	if cleaned != "abc123def456" {
		t.Errorf("cleaned = %q, want 'abc123def456'", cleaned)
	}
}

// Helper to create test environment with sessions database
func create_test_sessions_db(t *testing.T) {
	t.Helper()
	test_data_directory(t)

	// Create sessions tables
	db := db_open("db/sessions.db")
	db.exec("create table sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	db.exec("create table if not exists seen (user text primary key, time integer not null)")
	db.exec("create table codes (code text not null, username text not null, expires integer not null, primary key (code, username))")
	db.exec("create table ceremonies (id text primary key, type text not null, user text not null default '', challenge blob not null, data text not null default '', expires integer not null)")
	db.exec("create table partial (id text primary key, user text not null, completed text not null default '', remaining text not null, expires integer not null)")
	db.exec("create table reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	db.exec("create table failures (user text primary key, count integer not null default 0, updated integer not null)")
	db.exec("create table lockouts (user text primary key, count integer not null default 0, trips integer not null default 0, expires integer not null default 0, updated integer not null)")

}

// TestCodeConsume verifies the step-up second factor used by data
// export: a one-time login code is consumed exactly once, only for the
// user it was issued to, and only while unexpired.
func TestCodeConsume(t *testing.T) {
	create_test_sessions_db(t)

	db := db_open("db/sessions.db")
	current := now()
	db.exec("insert into codes (code, username, expires) values ('good', 'alice@example.com', ?)", current+3600)
	db.exec("insert into codes (code, username, expires) values ('stale', 'alice@example.com', ?)", current-1)
	db.exec("insert into codes (code, username, expires) values ('bobs', 'bob@example.com', ?)", current+3600)

	alice := &User{UID: "u-alice", Username: "alice@example.com"}

	// Empty, unknown, expired, and another user's codes all fail.
	if code_consume(alice, "") {
		t.Error("empty code accepted")
	}
	if code_consume(alice, "nope") {
		t.Error("unknown code accepted")
	}
	if code_consume(alice, "stale") {
		t.Error("expired code accepted")
	}
	if code_consume(alice, "bobs") {
		t.Error("another user's code accepted")
	}
	if code_consume(nil, "good") {
		t.Error("nil user accepted")
	}

	// The valid code works once, then is gone (single-use).
	if !code_consume(alice, "good") {
		t.Fatal("valid code rejected")
	}
	if code_consume(alice, "good") {
		t.Error("code reusable after consume")
	}

	// bob's code survived alice's attempts: the consume is username-scoped.
	if any, _ := db.exists("select 1 from codes where code='bobs'"); !any {
		t.Error("another user's code was consumed")
	}
}

// Test sessions_cleanup removes expired sessions
func TestSessionsCleanup(t *testing.T) {
	create_test_sessions_db(t)

	db := db_open("db/sessions.db")
	current := now()

	// Insert expired and valid sessions
	db.exec("insert into sessions (user, code, expires, created, accessed) values (1, 'expired1', ?, ?, ?)", current-3600, current-7200, current-3600)
	db.exec("insert into sessions (user, code, expires, created, accessed) values (1, 'valid1', ?, ?, ?)", current+3600, current, current)
	db.exec("insert into sessions (user, code, expires, created, accessed) values (2, 'expired2', ?, ?, ?)", current-1, current-7200, current-3600)
	db.exec("insert into sessions (user, code, expires, created, accessed) values (2, 'valid2', ?, ?, ?)", current+86400, current, current)

	// Insert expired and valid codes
	db.exec("insert into codes (code, username, expires) values ('expcode1', 'user@test.com', ?)", current-100)
	db.exec("insert into codes (code, username, expires) values ('validcode1', 'user@test.com', ?)", current+100)

	// Insert expired and valid ceremonies
	db.exec("insert into ceremonies (id, type, challenge, expires) values ('expcer1', 'webauthn', x'00', ?)", current-100)
	db.exec("insert into ceremonies (id, type, challenge, expires) values ('validcer1', 'webauthn', x'00', ?)", current+100)

	// Insert expired and valid partial sessions
	db.exec("insert into partial (id, user, remaining, expires) values ('exppart1', 1, 'totp', ?)", current-100)
	db.exec("insert into partial (id, user, remaining, expires) values ('validpart1', 1, 'totp', ?)", current+100)

	// Run cleanup
	sessions_cleanup()

	// Verify expired sessions are deleted
	exists, _ := db.exists("select 1 from sessions where code='expired1'")
	if exists {
		t.Error("expired session 'expired1' should be deleted")
	}
	exists, _ = db.exists("select 1 from sessions where code='expired2'")
	if exists {
		t.Error("expired session 'expired2' should be deleted")
	}

	// Verify valid sessions remain
	exists, _ = db.exists("select 1 from sessions where code='valid1'")
	if !exists {
		t.Error("valid session 'valid1' should not be deleted")
	}
	exists, _ = db.exists("select 1 from sessions where code='valid2'")
	if !exists {
		t.Error("valid session 'valid2' should not be deleted")
	}

	// Verify expired codes are deleted
	exists, _ = db.exists("select 1 from codes where code='expcode1'")
	if exists {
		t.Error("expired code should be deleted")
	}
	exists, _ = db.exists("select 1 from codes where code='validcode1'")
	if !exists {
		t.Error("valid code should not be deleted")
	}

	// Verify expired ceremonies are deleted
	exists, _ = db.exists("select 1 from ceremonies where id='expcer1'")
	if exists {
		t.Error("expired ceremony should be deleted")
	}
	exists, _ = db.exists("select 1 from ceremonies where id='validcer1'")
	if !exists {
		t.Error("valid ceremony should not be deleted")
	}

	// Verify expired partial sessions are deleted
	exists, _ = db.exists("select 1 from partial where id='exppart1'")
	if exists {
		t.Error("expired partial session should be deleted")
	}
	exists, _ = db.exists("select 1 from partial where id='validpart1'")
	if !exists {
		t.Error("valid partial session should not be deleted")
	}
}

// TestUserIsFreshEmpty: a uid with no on-disk presence and no user.db rows
// counts as fresh. The function tolerates the absence of users/<uid>/.
func TestUserIsFreshEmpty(t *testing.T) {
	create_test_users_db(t)

	if !user_is_fresh("u-fresh-empty") {
		t.Error("user_is_fresh should be true for a uid with no data")
	}
}

// TestUserIsFreshContentTables: a row in any of the watched user.db tables
// (accounts, groups, group_members, interests) flips the result to false.
func TestUserIsFreshContentTables(t *testing.T) {
	cases := []struct {
		table string
		ins   string
	}{
		{"accounts", "insert into accounts (id, type, identifier, created) values ('a1', 'email', 'x@example.com', 0)"},
		{"groups", "insert into groups (id, name, created) values ('g1', 'g', 0)"},
		{"group_members", "insert into group_members (parent, member, type, created) values ('g1', 'u-fresh-content', 'user', 0)"},
		{"interests", "insert into interests (qid, weight) values ('x', 1)"},
	}
	for _, c := range cases {
		t.Run(c.table, func(t *testing.T) {
			create_test_users_db(t)
			// Restore inserts the row before it asks.
			test_account("u-fresh-content")

			udb := db_user(&User{UID: "u-fresh-content"}, "user")
			udb.exec(c.ins)

			if user_is_fresh("u-fresh-content") {
				t.Errorf("user_is_fresh should be false when %s has rows", c.table)
			}
		})
	}
}

// TestUserIsFreshAttachment: any file under users/<uid>/<app>/files/ flips
// the result to false (uploaded attachments are never scaffolded).
func TestUserIsFreshAttachment(t *testing.T) {
	create_test_users_db(t)

	dir := fmt.Sprintf("%s/users/u-fresh-attach/some-app/files", data_dir)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(fmt.Sprintf("%s/upload.bin", dir), []byte("hi"), 0644); err != nil {
		t.Fatalf("write: %v", err)
	}

	if user_is_fresh("u-fresh-attach") {
		t.Error("user_is_fresh should be false when an attachment file is present")
	}
}

// TestUserIsFreshEntityDir: a Base58 entity-shaped subdir under users/<uid>/
// counts as entity activity and flips the result to false.
func TestUserIsFreshEntityDir(t *testing.T) {
	create_test_users_db(t)

	// Valid entity-id shape per valid("entity"): [\w]{49,51}.
	entity := strings.Repeat("a", 50)
	dir := fmt.Sprintf("%s/users/u-fresh-ent/%s", data_dir, entity)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	if user_is_fresh("u-fresh-ent") {
		t.Error("user_is_fresh should be false when an entity-shaped subdir is present")
	}
}

// TestUserIsFreshAppDir: app-name subdirs (not entity-shaped, no files in
// files/) do not by themselves flip the result. db_user etc. create empty
// per-app dirs as a side effect of normal use; user_is_fresh ignores them
// as long as no content tables, no attachments, no entity-shaped subdirs.
func TestUserIsFreshAppDir(t *testing.T) {
	create_test_users_db(t)

	dir := fmt.Sprintf("%s/users/u-fresh-app/feeds/db", data_dir)
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}

	if !user_is_fresh("u-fresh-app") {
		t.Error("user_is_fresh should be true when only app-name subdirs (no attachments, no entity-shaped subdirs) are present")
	}
}

// TestUserSearchOffsetAndCount covers paging through search results: the
// offset argument must walk the same ordered set the unpaged search
// returns, and mochi.user.count(query) must report the full match total
// rather than the size of one page.
func TestUserSearchOffsetAndCount(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	// Five matches for "target", plus one that must not match: the
	// administrator searching.
	for _, name := range []string{"target-e", "target-a", "target-c", "target-b", "target-d"} {
		db.exec("insert into users (uid, username) values (?, ?)", "u-"+name, name+"@example.com")
	}
	db.exec("insert into users (uid, username) values (?, ?)", "u-admin", "someone@example.com")

	user := create_test_admin(t, "u-admin")
	app := create_external_app("test-app")
	permission_grant(user, app.id, "users/read")
	thread := create_test_thread(user, app)

	search := sl.NewBuiltin("mochi.user.search", nil)
	usernames := func(v sl.Value) []string {
		rows, ok := v.(sl.Indexable)
		if !ok {
			t.Fatalf("search returned %T, want an indexable sequence", v)
		}
		var out []string
		for i := 0; i < rows.Len(); i++ {
			row, ok := rows.Index(i).(sl.Mapping)
			if !ok {
				t.Fatalf("row %d is %T, want a mapping", i, rows.Index(i))
			}
			value, found, _ := row.Get(sl.String("username"))
			if !found {
				t.Fatalf("row %d has no username", i)
			}
			text, _ := sl.AsString(value)
			out = append(out, text)
		}
		return out
	}

	// The full ordered set, for the paged calls to be checked against.
	all, err := api_user_search(thread, search, sl.Tuple{sl.String("target"), sl.MakeInt(100)}, nil)
	if err != nil {
		t.Fatalf("search failed: %v", err)
	}
	full := usernames(all)
	if len(full) != 5 {
		t.Fatalf("search returned %d rows, want 5", len(full))
	}

	// Two pages of two, then the remainder — offsets must not repeat or
	// skip a row relative to the unpaged order.
	var paged []string
	for offset := 0; offset < 6; offset += 2 {
		page, err := api_user_search(thread, search,
			sl.Tuple{sl.String("target"), sl.MakeInt(2), sl.MakeInt(offset)}, nil)
		if err != nil {
			t.Fatalf("search offset %d failed: %v", offset, err)
		}
		paged = append(paged, usernames(page)...)
	}
	if strings.Join(paged, ",") != strings.Join(full, ",") {
		t.Errorf("paged search = %v, want %v", paged, full)
	}

	// A page past the end is empty, not an error.
	past, err := api_user_search(thread, search, sl.Tuple{sl.String("target"), sl.MakeInt(2), sl.MakeInt(99)}, nil)
	if err != nil {
		t.Fatalf("search past end failed: %v", err)
	}
	if got := usernames(past); len(got) != 0 {
		t.Errorf("search past end returned %v, want empty", got)
	}

	// A negative offset is rejected rather than silently treated as zero.
	if _, err := api_user_search(thread, search,
		sl.Tuple{sl.String("target"), sl.MakeInt(2), sl.MakeInt(-1)}, nil); err == nil {
		t.Error("search should reject a negative offset")
	}

	// count(query) reports every match, not the page size; count() still
	// reports every user including the non-matching one.
	count := sl.NewBuiltin("mochi.user.count", nil)
	matching, err := api_user_count(thread, count, sl.Tuple{sl.String("target")}, nil)
	if err != nil {
		t.Fatalf("count(query) failed: %v", err)
	}
	if fmt.Sprintf("%v", matching) != "5" {
		t.Errorf("count(\"target\") = %v, want 5", matching)
	}
	total, err := api_user_count(thread, count, sl.Tuple{}, nil)
	if err != nil {
		t.Fatalf("count() failed: %v", err)
	}
	if fmt.Sprintf("%v", total) != "6" {
		t.Errorf("count() = %v, want 6", total)
	}
}

// TestUserSearchSort covers the sort/order arguments added so the admin list's
// column headers work while a search is active. Search sorts in memory for the
// same reasons mochi.user.list does, so "last" — which lives in sessions.db and
// cannot be an ORDER BY column — has to work as a sort key.
func TestUserSearchSort(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	for _, name := range []string{"target-b", "target-a", "target-c"} {
		db.exec("insert into users (uid, username) values (?, ?)", "u-"+name, name+"@example.com")
	}
	test_account("u-admin")

	user := create_test_admin(t, "u-admin")
	app := create_external_app("test-app")
	permission_grant(user, app.id, "users/read")
	thread := create_test_thread(user, app)
	fn := sl.NewBuiltin("mochi.user.search", nil)

	names := func(v sl.Value) []string {
		rows, ok := v.(sl.Indexable)
		if !ok {
			t.Fatalf("search returned %T, want an indexable sequence", v)
		}
		var out []string
		for i := 0; i < rows.Len(); i++ {
			row := rows.Index(i).(sl.Mapping)
			value, _, _ := row.Get(sl.String("username"))
			text, _ := sl.AsString(value)
			out = append(out, text)
		}
		return out
	}

	ascending, err := api_user_search(thread, fn,
		sl.Tuple{sl.String("target"), sl.MakeInt(10), sl.MakeInt(0), sl.String("username"), sl.String("asc")}, nil)
	if err != nil {
		t.Fatalf("search asc failed: %v", err)
	}
	got := names(ascending)
	want := []string{"target-a@example.com", "target-b@example.com", "target-c@example.com"}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("ascending = %v, want %v", got, want)
	}

	descending, err := api_user_search(thread, fn,
		sl.Tuple{sl.String("target"), sl.MakeInt(10), sl.MakeInt(0), sl.String("username"), sl.String("desc")}, nil)
	if err != nil {
		t.Fatalf("search desc failed: %v", err)
	}
	got = names(descending)
	for i, j := 0, len(want)-1; i < j; i, j = i+1, j-1 {
		want[i], want[j] = want[j], want[i]
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Errorf("descending = %v, want %v", got, want)
	}

	// Sorting by last-login must be accepted, not rejected as a bad column.
	if _, err := api_user_search(thread, fn,
		sl.Tuple{sl.String("target"), sl.MakeInt(10), sl.MakeInt(0), sl.String("last"), sl.String("desc")}, nil); err != nil {
		t.Errorf("search by last failed: %v", err)
	}

	// Unknown sort and order are refused rather than silently ignored.
	if _, err := api_user_search(thread, fn,
		sl.Tuple{sl.String("target"), sl.MakeInt(10), sl.MakeInt(0), sl.String("password"), sl.String("asc")}, nil); err == nil {
		t.Error("search should reject an unknown sort column")
	}
	if _, err := api_user_search(thread, fn,
		sl.Tuple{sl.String("target"), sl.MakeInt(10), sl.MakeInt(0), sl.String("username"), sl.String("sideways")}, nil); err == nil {
		t.Error("search should reject an unknown order")
	}
}

// TestPurgeTakesNoAccountGoneParameter guards a dead branch staying dead.
//
// The purge's account_gone parameter selected between e.delete() (tombstone
// network-wide) and e.delete_local() (withdraw this host's row only). The
// second was multi-host replication: a host leaving a user's host set removed
// its copy without claiming the account was gone. That went in July 2026, and
// the only caller passed true; the wrapper that caller was, user_delete, is now
// the purge itself, so there is one name for removing an account.
//
// The delete_local half is gated for free: it had exactly one caller, so
// removing the branch orphaned it, and staticcheck's U1000 job fails the build
// if it comes back uncalled. Nothing gates the parameter, hence this.
func TestPurgeTakesNoAccountGoneParameter(t *testing.T) {
	source, err := os.ReadFile("users.go")
	if err != nil {
		t.Fatalf("reading users.go: %v", err)
	}
	text := string(source)

	if !strings.Contains(text, "func user_delete(id string) (string, error)") {
		t.Error("user_delete no longer takes exactly the user id; a mode parameter selecting a directory side effect means one of its branches is unreachable, as account_gone's was")
	}
	if strings.Contains(text, "user_purge_local") {
		t.Error("THE POINT: users.go names user_purge_local again; removing an account has one name, user_delete")
	}
	// The name on its own: xmpp_account_gone, a different function, may be
	// named in users.go.
	if regexp.MustCompile(`\baccount_gone\b`).MatchString(text) {
		t.Error("account_gone is back in users.go; no caller can pass false, so its branch cannot run")
	}
	if strings.Contains(text, "delete_local(") {
		t.Error("user_delete calls delete_local again; that is the leave-set path, and there is no host set to leave")
	}
}

// TestUserPendingRecognisesOnlyRestore. user_pending gated two statuses:
// "pending-restore" and "pending-replication". The second was the per-user
// replication backfill, removed July 2026 — nothing has set it since, so the
// arm selected a state no account could be in, and the function read as
// covering two live bootstrapping paths when it covered one.
//
// The live half must keep working: during a restore the user's databases are
// rename(2)-swapped underneath the request path, and letting an app action
// through mid-swap is what raised "database disk image is malformed" in the
// 2026-05-20/21 incidents.
func TestUserPendingRecognisesOnlyRestore(t *testing.T) {
	if !user_pending(&User{Status: "pending-restore"}) {
		t.Error("a restoring user is not pending; app actions would run against databases being swapped underneath them")
	}
	if user_pending(&User{Status: "pending-replication"}) {
		t.Error("pending-replication is still gated; nothing sets it, so the arm gates a state no account can be in")
	}
	for _, status := range []string{"active", "suspended", ""} {
		if user_pending(&User{Status: status}) {
			t.Errorf("a %q user is reported pending", status)
		}
	}
	if user_pending(nil) {
		t.Error("a nil user is reported pending")
	}
}

// TestReplicationStatusIsGone keeps the string from returning by any route —
// the gate, a comment, or a test fixture that would make the dead arm look
// exercised.
func TestReplicationStatusIsGone(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatalf("globbing: %v", err)
	}
	for _, name := range files {
		if name == "users_test.go" {
			// The two legitimate references live here: the negative assertion
			// above, and this loop's own error message.
			continue
		}
		source, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("reading %s: %v", name, err)
		}
		if strings.Contains(string(source), "pending-replication") {
			t.Errorf("%s mentions pending-replication; nothing sets that status, so any gate or fixture using it is testing a state that cannot occur", name)
		}
	}
}

// Mochi server: login factor-offering test
// TestUserLoginOffered: when the account requires factors, usable-but-not-
// required ones are dropped (they cannot substitute); when nothing is required,
// every usable factor is offered.
func TestUserLoginOffered(t *testing.T) {
	create_test_users_db(t)

	users := db_open("db/users.db")
	users.exec("create table credentials (id blob primary key, user text not null, public_key blob not null, sign_count integer not null default 0, name text not null default '', transports text not null default '', backup_eligible integer not null default 0, backup_state integer not null default 0, created integer not null)")
	users.exec("create table totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")
	users.exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	settings := db_open("db/settings.db")
	settings.exec("create table settings (name text primary key, value text not null)")
	// Register a passkey and a verified authenticator so both count as usable.
	users.exec("insert into credentials (id, user, public_key, created) values (x'01', 'u1', x'00', 1)")
	users.exec("insert into totp (user, secret, verified, created) values ('u1', 's', 1, 1)")

	got := func(methods string) string {
		users.exec("delete from users")
		users.exec("insert into users (uid, username, methods) values ('u1', 'a@example.com', ?)", methods)
		var u User
		users.scan(&u, "select uid, username, role, methods, disabled, status from users where uid='u1'")
		return strings.Join(user_login_offered(&u), ",")
	}

	// Nothing required: any one usable factor suffices, so offer them all.
	if g := got(""); g != "email,passkey,totp" {
		t.Errorf("no required: offered = %q, want email,passkey,totp", g)
	}
	// Email required: only email can complete the login; drop the rest.
	if g := got("email"); g != "email" {
		t.Errorf("email required: offered = %q, want email", g)
	}
	// Two required: offer exactly those, still dropping non-required passkey.
	if g := got("email,totp"); g != "email,totp" {
		t.Errorf("email+totp required: offered = %q, want email,totp", g)
	}
	// System email floor applies even when the user requires nothing.
	setting_set("auth_email", "required")
	if g := got(""); g != "email" {
		t.Errorf("system email floor: offered = %q, want email", g)
	}
}

// Mochi server: last-sign-in-factor removal guard test
// TestUserFactorRemovalBlocked covers the guard shared by passkey-delete and
// authenticator-disable: a factor's last credential cannot be removed while the
// factor is required, or while it is the only remaining way to sign in.
func TestUserFactorRemovalBlocked(t *testing.T) {
	create_test_users_db(t)

	users := db_open("db/users.db")
	users.exec("create table credentials (id blob primary key, user text not null, public_key blob not null, sign_count integer not null default 0, name text not null default '', transports text not null default '', backup_eligible integer not null default 0, backup_state integer not null default 0, created integer not null)")
	users.exec("create table totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")
	users.exec("create table oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null)")
	settings := db_open("db/settings.db")
	settings.exec("create table settings (name text primary key, value text not null)")

	load := func(methods, disabled string) *User {
		users.exec("delete from users")
		users.exec("insert into users (uid, username, methods, disabled) values ('u1', 'a@example.com', ?, ?)", methods, disabled)
		var u User
		users.scan(&u, "select uid, username, role, methods, disabled, status from users where uid='u1'")
		return &u
	}
	reset := func() { users.exec("delete from credentials"); users.exec("delete from totp") }
	passkey := func() {
		users.exec("insert into credentials (id, user, public_key, created) values (x'01', 'u1', x'00', 1)")
	}
	totp := func() { users.exec("insert into totp (user, secret, verified, created) values ('u1', 's', 1, 1)") }

	cases := []struct {
		name              string
		methods, disabled string
		setup             func()
		factor, want      string
	}{
		{"delete passkey, email available", "", "", func() { reset(); passkey() }, "passkey", ""},
		{"delete only passkey, email disabled", "", "email", func() { reset(); passkey() }, "passkey", "last"},
		{"delete passkey while required", "passkey", "", func() { reset(); passkey() }, "passkey", "required"},
		{"delete passkey, totp fallback, email disabled", "", "email", func() { reset(); passkey(); totp() }, "passkey", ""},
		{"disable only totp, email disabled", "", "email", func() { reset(); totp() }, "totp", "last"},
		{"disable totp, email available", "", "", func() { reset(); totp() }, "totp", ""},
		{"disable totp while required", "totp", "", func() { reset(); totp() }, "totp", "required"},
	}
	for _, c := range cases {
		u := load(c.methods, c.disabled)
		c.setup()
		if got := user_factor_removal_blocked(u, c.factor); got != c.want {
			t.Errorf("%s: blocked = %q, want %q", c.name, got, c.want)
		}
	}
}

// purge_test_env builds the tables user_delete touches and one user with
// a directory on disk, and returns that directory.
func purge_test_env(t *testing.T, uid string) string {
	t.Helper()
	setup_replication_test(t)
	setup_users_test_schema()
	for _, table := range []string{"sessions", "ceremonies", "partial", "logins", "accesses", "passkeys", "verifications"} {
		db_open("db/sessions.db").exec("create table if not exists " + table + " (user text not null)")
	}
	db_open("db/schedule.db").exec(`create table if not exists schedule (id integer primary key,
		user text not null, app text not null, due int not null, event text not null,
		data text not null, interval int not null, created int not null)`)
	db_open("db/users.db").exec("insert into users (uid, username) values (?, ?)", uid, uid+"@example.com")
	directory := filepath.Join(data_dir, "users", uid)
	if err := os.MkdirAll(filepath.Join(directory, "keep"), 0o755); err != nil {
		t.Fatal(err)
	}
	return directory
}

// TestPurgeReportsADirectoryItCouldNotRemove. The directory removal is the one
// purge step outside the process; discarding its error left the account's
// databases on disk with nothing to say so.
func TestPurgeReportsADirectoryItCouldNotRemove(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root removes anything; a read-only parent cannot block it")
	}
	directory := purge_test_env(t, "u-stuck")
	parent := filepath.Dir(directory)
	if err := os.Chmod(parent, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(parent, 0o700) })
	capture := log_captured(t)

	if _, err := user_delete("u-stuck"); err != nil {
		t.Fatalf("user_delete: %v", err)
	}
	if _, err := os.Stat(directory); err != nil {
		t.Fatal("the directory was removed despite the read-only parent: the test proves nothing")
	}
	if !strings.Contains(strings.Join(capture.lines, "\n"), "User purge u-stuck: directory not removed") {
		t.Errorf("no warning about the surviving directory: %v", capture.lines)
	}
}

// TestUsersOrphansNamesDirectoriesWithoutARow, and leaves them in place.
func TestUsersOrphansNamesDirectoriesWithoutARow(t *testing.T) {
	purge_test_env(t, "u-live")
	orphan := filepath.Join(data_dir, "users", "u-orphan")
	if err := os.MkdirAll(orphan, 0o755); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(data_dir, "users", "note.txt"), []byte("x"), 0o644)
	capture := log_captured(t)

	users_orphans()
	text := strings.Join(capture.lines, "\n")
	if !strings.Contains(text, "User directory u-orphan has no users row") {
		t.Errorf("the orphan was not reported: %v", capture.lines)
	}
	if strings.Contains(text, "u-live") {
		t.Error("a live user's directory was reported")
	}
	if strings.Contains(text, "note.txt") {
		t.Error("a plain file was reported as a user directory")
	}
	if _, err := os.Stat(orphan); err != nil {
		t.Error("the sweep deleted the orphan; it must only report")
	}
}

// removed_source is an app whose event handler and scheduled event write to
// its database, the scheduled one again after a while.
const removed_source = `
def database_create():
    mochi.db.execute("create table notes (body text not null)")

def event_poke(e):
    mochi.db.execute("insert into notes (body) values ('poked')")

def scheduled_poke(e):
    mochi.db.execute("insert into notes (body) values ('scheduled')")
    for i in range(20000000):
        pass
    mochi.db.execute("insert into notes (body) values ('late')")
`

// removed_test_env is a user with an identity, who can be purged through the
// whole of core's schema, and a Starlark app with a database.
func removed_test_env(t *testing.T, uid string) (*App, *User) {
	t.Helper()
	setup_replication_test(t)
	db_create()
	setup_directory_test_schema()
	// Each apart: a test before this one may have left the semaphore made and
	// the timeout as it found it, zero, which cancels every call at once.
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	if starlark_default_timeout == 0 {
		starlark_default_timeout = 90 * time.Second
	}
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values (?, ?)", uid, uid+"@example.com")
	person := test_entity_id('p')
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', 'Person')", person, fingerprint(person), uid)

	star := filepath.Join(t.TempDir(), "app.star")
	if err := os.WriteFile(star, []byte(removed_source), 0o644); err != nil {
		t.Fatal(err)
	}
	id := "removedtest"
	a := app_external(id)
	av := &AppVersion{Version: "1.0", Execute: []string{star}}
	av.Architecture.Engine = "starlark"
	av.Database.File = "removed.db"
	av.Database.Schema = 1
	av.Database.Create.Function = "database_create"
	av.Events = map[string]AppEvent{"poke": {Function: "event_poke"}}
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
		db_purge_prefix("users")
	})
	return a, &User{UID: uid, Username: uid + "@example.com", Role: "user", Status: "active"}
}

// removed_thread is a call's thread as run_handler and web_action leave it:
// its app and its user, resolved before anything below runs.
func removed_thread(a *App, u *User) *sl.Thread {
	thread := &sl.Thread{Name: "removed"}
	thread.SetLocal("app", a)
	thread.SetLocal("user", u)
	thread.SetLocal("owner", u)
	return thread
}

// removed_insert writes a note through mochi.db.execute.
func removed_insert(thread *sl.Thread) error {
	_, err := api_db_query(thread, sl.NewBuiltin("mochi.db.execute", api_db_query), sl.Tuple{sl.String("insert into notes (body) values ('late')")}, nil)
	return err
}

// removed_absent fails the test when the user's directory exists.
func removed_absent(t *testing.T, uid, why string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(data_dir, "users", uid)); !os.IsNotExist(err) {
		t.Errorf("%s: users/%s is on disk (%v)", why, uid, err)
	}
}

// removed_purge removes the user and checks the purge left nothing.
func removed_purge(t *testing.T, uid string) {
	t.Helper()
	if _, err := user_delete(uid); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(data_dir, "users", uid)); !os.IsNotExist(err) {
		t.Fatalf("CONTROL: the purge left the user's directory: %v", err)
	}
}

// TestARemovedUsersCallLaysNoStorage is the defect: a call that resolved its
// user before the purge - an event handler already running, a request, a
// scheduled run - opened the app's database after it, and laid the user's
// directory again with an empty database in it (two test users' projects
// databases, a second after their purge).
func TestARemovedUsersCallLaysNoStorage(t *testing.T) {
	a, u := removed_test_env(t, "u-called")
	thread := removed_thread(a, u)
	if err := removed_insert(thread); err != nil {
		t.Fatalf("CONTROL: the call failed while the user existed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(data_dir, "users", u.UID, a.id, "db", "removed.db")); err != nil {
		t.Fatalf("CONTROL: the call laid no database while the user existed: %v", err)
	}
	removed_purge(t, u.UID)
	capture := log_captured(t)

	err := removed_insert(thread)
	if err == nil {
		t.Error("the removed user's call wrote to a database")
	} else if !strings.Contains(err.Error(), "no such user") {
		t.Errorf("the call failed, but for another reason: %v", err)
	}
	removed_absent(t, u.UID, "THE POINT: the call laid the removed user's storage again")
	// Answered as no database, not by running its create function on a
	// connection of its own, which would lay the file wherever its directory
	// survived the purge.
	if text := strings.Join(capture.lines, "\n"); strings.Contains(text, "database create error") {
		t.Errorf("the app's create function ran for the removed user: %v", capture.lines)
	}
}

// TestACachedHandleOfARemovedUserIsNotHandedOut: a handle an opener cached
// after the purge evicted the user's is not handed out after it.
func TestACachedHandleOfARemovedUserIsNotHandedOut(t *testing.T) {
	purge_test_env(t, "u-cached-handle")
	if _, err := user_delete("u-cached-handle"); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(data_dir, "users", "u-cached-handle", "user.db")
	pool, err := sqlitedrv.Open(path, db_setup_conn)
	if err != nil {
		t.Fatal(err)
	}
	stale := &DB{key: path, path: path, internal: sqlx.NewDb(pool, "sqlite3"), starlark: sqlx.NewDb(pool, "sqlite3")}
	databases_lock.Lock()
	databases[path] = stale
	databases_lock.Unlock()
	t.Cleanup(func() {
		databases_lock.Lock()
		if databases[path] == stale {
			delete(databases, path)
		}
		databases_lock.Unlock()
		pool.Close()
	})

	db := db_user(&User{UID: "u-cached-handle"}, "user")
	if db == stale || db == nil || !db.absent {
		t.Error("THE POINT: the handle cached after the purge was handed out for the removed user")
	}
}

// TestARemovedUsersDatabaseFileIsNotMade: an opener that found the user
// present before the purge and reaches the making of the file after it makes
// nothing.
func TestARemovedUsersDatabaseFileIsNotMade(t *testing.T) {
	purge_test_env(t, "u-made")
	if _, err := user_delete("u-made"); err != nil {
		t.Fatal(err)
	}
	made, err := db_file_make("u-made", filepath.Join(data_dir, "users", "u-made", "notes", "db", "notes.db"))
	if made || !errors.Is(err, error_user_absent) {
		t.Errorf("making the removed user's database answered (%v, %v), want error_user_absent", made, err)
	}
	removed_absent(t, "u-made", "THE POINT: the removed user's database file was made")
}

// TestADiscardedRemovedHandleLeavesTheRefusalOpen: every removed user's
// handle shares one refusing pool, which discarding one must not close.
func TestADiscardedRemovedHandleLeavesTheRefusalOpen(t *testing.T) {
	purge_test_env(t, "u-discarded")
	if _, err := user_delete("u-discarded"); err != nil {
		t.Fatal(err)
	}
	u := &User{UID: "u-discarded"}
	first, _, reused := db_open_work("users/u-discarded/user.db")
	if first == nil || !first.absent {
		t.Fatal("CONTROL: the removed user's database opened as an ordinary one")
	}
	db_discard(first, reused)
	if _, err := db_user(u, "user").rows("select 1"); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: after one removed handle was discarded another answered %v, not error_user_absent", err)
	}
}

// TestARemovedUsersDatabaseIsNotMade: core's own per-user databases, which
// app_user_setup, a push and a sync signal open for a user they hold, answer
// a removed user with a handle that reads nothing and writes nowhere, rather
// than nil, which their callers do not expect.
func TestARemovedUsersDatabaseIsNotMade(t *testing.T) {
	a, u := removed_test_env(t, "u-opened")
	if db := db_user(u, "user"); db == nil || db.absent {
		t.Fatal("CONTROL: the user's database did not open while they existed")
	}
	removed_purge(t, u.UID)
	capture := log_captured(t)

	db := db_user(u, "user")
	if db == nil {
		t.Fatal("the removed user's database answered nil, which its callers dereference")
	}
	defer db.close()
	if !db.absent {
		t.Error("THE POINT: the removed user's database opened as an ordinary one")
	}
	if _, err := db.rows("select 1"); err == nil {
		t.Error("a read of the removed user's database answered")
	}
	db.exec("insert into preferences (name, value) values ('a', 'b')")
	db.exec_bg("removed", "insert into preferences (name, value) values ('a', 'b')")
	// app.db's callers take nil for no database; a handle that refuses their
	// writes would panic the ones that must() them.
	if system := db_app_system(u, a); system != nil {
		t.Error("the removed user's app.db answered a handle, not nil")
	}
	removed_absent(t, u.UID, "THE POINT: opening the removed user's database laid their storage again")
	// Nothing about a database that is not there is worth a mail.
	text := strings.Join(capture.lines, "\n")
	for _, warning := range []string{"Background DB write failed", "upgrade to version"} {
		if strings.Contains(text, warning) {
			t.Errorf("the removed user's database was reported as failing (%q): %v", warning, capture.lines)
		}
	}
}

// TestARemovedUsersEventIsRefused: a frame a worker resolved for the user
// before the purge is answered as one for an unknown user, as it would have
// been had it arrived after.
func TestARemovedUsersEventIsRefused(t *testing.T) {
	a, u := removed_test_env(t, "u-routed")
	poke := func() error {
		e := &Event{id: event_id(), from: test_entity_id('s'), service: a.id, event: "poke", content: map[string]any{}, user: u}
		return e.route()
	}
	if err := poke(); err != nil {
		t.Fatalf("CONTROL: the event was refused while the user existed: %v", err)
	}
	removed_purge(t, u.UID)

	err := poke()
	var refusal *event_refusal
	if !errors.As(err, &refusal) || refusal.reason != fail_unknown_user {
		t.Errorf("THE POINT: the removed user's event was answered %v, not as one for an unknown user", err)
	}
	removed_absent(t, u.UID, "routing the removed user's event laid their storage again")
}

// TestARemovedUsersFilesAreNotMade: a file written for the user after the
// purge makes no directory. An administrator, whose storage is never walked:
// a walk of a directory that is gone fails first.
func TestARemovedUsersFilesAreNotMade(t *testing.T) {
	a, u := removed_test_env(t, "u-filed")
	u.Role = "administrator"
	thread := removed_thread(a, u)
	write := func() error {
		_, err := api_file_write(thread, sl.NewBuiltin("mochi.file.write", api_file_write), sl.Tuple{sl.String("note.txt"), sl.String("x")}, nil)
		return err
	}
	if err := write(); err != nil {
		t.Fatalf("CONTROL: the write failed while the user existed: %v", err)
	}
	removed_purge(t, u.UID)

	if err := write(); err == nil {
		t.Error("a file was written for the removed user")
	}
	removed_absent(t, u.UID, "THE POINT: the write made the removed user's files directory again")
}

// TestAPurgeWaitsForStorageBeingMade: storage a maker found the user present
// for and is still making when the purge runs is made before the purge
// removes the user's storage, and goes with it.
func TestAPurgeWaitsForStorageBeingMade(t *testing.T) {
	directory := purge_test_env(t, "u-racing")
	// The database the purge itself opens is there already, so the purge does
	// not wait for the lock to make it.
	db_user_brief(&User{UID: "u-racing"}, "user")
	release := storage_hold("u-racing")
	done := make(chan struct{})
	go func() {
		defer close(done)
		user_delete("u-racing")
	}()
	select {
	case <-done:
	case <-time.After(500 * time.Millisecond):
	}
	// The maker, having checked before the purge, makes its directory.
	if err := os.MkdirAll(filepath.Join(directory, "late", "db"), 0o755); err != nil {
		t.Fatal(err)
	}
	release()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the purge did not finish")
	}
	if _, err := os.Stat(directory); !os.IsNotExist(err) {
		t.Errorf("THE POINT: what a maker made as the purge ran outlived it: %v", err)
	}
}

// TestAMakerIsNotKeptWaitingOnThePurgesRemoval: once the user is forgotten, a
// maker for them is refused at once rather than held behind the removal of
// their files, which can take minutes and would hold whatever lock the maker
// holds (apps_lock, encryption_lock) for as long.
func TestAMakerIsNotKeptWaitingOnThePurgesRemoval(t *testing.T) {
	directory := purge_test_env(t, "u-removing")
	db_user_brief(&User{UID: "u-removing"}, "user")
	answered := make(chan error, 1)
	made := make(chan error, 1)
	finished := make(chan struct{})
	previous := purge_remove
	t.Cleanup(func() { purge_remove = previous })
	purge_remove = func(path string) error {
		if path == directory {
			go func() {
				defer close(finished)
				made <- storage_make(filepath.Join(directory, "late"), 0o755)
			}()
			select {
			case err := <-made:
				answered <- err
			case <-time.After(2 * time.Second):
				// Still waiting on the purge's lock; it gets it once the
				// purge returns.
				answered <- errors.New("waited")
			}
		}
		return previous(path)
	}
	if _, err := user_delete("u-removing"); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-answered:
		if !errors.Is(err, error_user_absent) {
			t.Errorf("THE POINT: a maker for the forgotten user was not refused at once during the removal: %v", err)
		}
	default:
		t.Fatal("CONTROL: the removal of the user's directory was never reached")
	}
	select {
	case <-finished:
	case <-time.After(10 * time.Second):
		t.Error("the maker never finished")
	}
	if _, err := os.Stat(directory); !os.IsNotExist(err) {
		t.Errorf("the user's directory outlived the purge: %v", err)
	}
}

// TestARemovedUsersEncryptionStoreIsNotKept: a store asked for after the
// purge is refused and not cached, since one built on the removed user's
// refusing database would fail for as long as the process ran.
func TestARemovedUsersEncryptionStoreIsNotKept(t *testing.T) {
	_, u := removed_test_env(t, "u-encrypted")
	removed_purge(t, u.UID)
	if _, err := encryption_store(u); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: the removed user's encryption store was not refused: %v", err)
	}
	encryption_lock.Lock()
	_, kept := encryption_stores[u.UID]
	encryption_lock.Unlock()
	if kept {
		t.Error("THE POINT: a store on the removed user's database was cached")
	}
	if _, err := os.Stat(filepath.Join(data_dir, "users", u.UID)); !os.IsNotExist(err) {
		t.Errorf("asking for the store laid the removed user's directory: %v", err)
	}
}

// TestARemovedOwnersAccessCallsAreRefused: a call that resolved its owner
// before the purge and reaches mochi.access after it is refused, not
// panicked on the nil system database the removed owner's storage answers.
// The app is an internal one so the permission check, which reads the same
// storage, passes and the call reaches the database.
func TestARemovedOwnersAccessCallsAreRefused(t *testing.T) {
	a, u := removed_test_env(t, "u-accessed")
	a.internal = &AppVersion{app: a}
	t.Cleanup(func() { a.internal = nil })
	removed_purge(t, u.UID)
	thread := removed_thread(a, u)
	calls := []struct {
		name     string
		function func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error)
		args     sl.Tuple
	}{
		{"mochi.access.check", api_access_check, sl.Tuple{sl.String("u-other"), sl.String("thing/1"), sl.String("view")}},
		{"mochi.access.check.any", api_access_check_any, sl.Tuple{sl.String("u-other"), sl.String("thing/1"), sl.NewList([]sl.Value{sl.String("view")})}},
		{"mochi.access.decide", api_access_decide, sl.Tuple{sl.String("u-other"), sl.String("thing/1"), sl.String("view")}},
		{"mochi.access.allow", api_access_allow, sl.Tuple{sl.String("u-other"), sl.String("thing/1"), sl.String("view"), sl.String(u.UID)}},
		{"mochi.access.revoke", api_access_revoke, sl.Tuple{sl.String("u-other"), sl.String("thing/1"), sl.String("view")}},
		{"mochi.access.clear.resource", api_access_clear_resource, sl.Tuple{sl.String("thing/1")}},
		{"mochi.access.clear.subject", api_access_clear_subject, sl.Tuple{sl.String("u-other")}},
		{"mochi.access.list.resource", api_access_list_resource, sl.Tuple{sl.String("thing/1")}},
		{"mochi.access.list.subject", api_access_list_subject, sl.Tuple{sl.String("u-other")}},
	}
	for _, call := range calls {
		func() {
			defer func() {
				if recovered := recover(); recovered != nil {
					t.Errorf("THE POINT: %s panicked for the removed owner: %v", call.name, recovered)
				}
			}()
			if _, err := call.function(thread, sl.NewBuiltin(call.name, call.function), call.args, nil); err == nil {
				t.Errorf("%s answered for the removed owner's storage", call.name)
			}
		}()
	}
	removed_absent(t, u.UID, "the refused access calls")
}

// TestARemovedUsersRepositoryIsNotLaidAgain: a push, repack or repository
// create still running when the user is removed is refused rather than
// laying the repository's folders again behind the purge (git_live, git_init).
func TestARemovedUsersRepositoryIsNotLaidAgain(t *testing.T) {
	a, u := removed_test_env(t, "u-pushed")
	root := git_repo_path(u, a, "repository")
	removed_purge(t, u.UID)
	repository := git_live{Filesystem: osfs.New(root)}
	if _, err := repository.Create(filepath.Join("objects", "ab", "cdef")); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: a file was made in the removed user's repository: %v", err)
	}
	if _, err := repository.OpenFile("packed-refs", os.O_CREATE|os.O_WRONLY, 0o644); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: a file was opened for create in the removed user's repository: %v", err)
	}
	if _, err := repository.TempFile(filepath.Join("objects", "pack"), "pack-"); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: a temporary file was made in the removed user's repository: %v", err)
	}
	if err := repository.MkdirAll(filepath.Join("refs", "heads"), 0o755); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: a folder was made in the removed user's repository: %v", err)
	}
	if err := repository.Rename("a", filepath.Join("refs", "tags", "b")); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: a rename ran in the removed user's repository: %v", err)
	}
	if err := git_init(u, a, "created"); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: a repository was created for the removed user: %v", err)
	}
	removed_absent(t, u.UID, "the refused repository writes")
}

// removed_forget leaves uid as a purge does between forgetting the account and
// removing its folders: no users row, nothing remembered, the storage still on
// disk.
func removed_forget(t *testing.T, uid string) {
	t.Helper()
	if err := db_open("db/users.db").exec_e("delete from users where uid=?", uid); err != nil {
		t.Fatal(err)
	}
	user_forget(uid)
	if !user_absent(uid) {
		t.Fatal("CONTROL: the forgotten user is not absent")
	}
}

// TestARemovedUsersPushIsNotStaged: a push's objects are written first to a
// staging folder inside the repository, whose store makes its folders through
// git_live as the repository's own does, so a push across its owner's purge is
// refused rather than laying the repository's folders again.
func TestARemovedUsersPushIsNotStaged(t *testing.T) {
	a, u := removed_test_env(t, "u-staged")
	if err := git_init(u, a, "repository"); err != nil {
		t.Fatal(err)
	}
	root := git_repo_path(u, a, "repository")
	staging, err := git_quarantine(root)
	if err != nil {
		t.Fatal(err)
	}
	store, err := (&git_loader{staging: staging}).Load(&transport.Endpoint{Path: root})
	if err != nil {
		t.Fatal(err)
	}
	defer git_close(store)
	removed_purge(t, u.UID)

	blob := &plumbing.MemoryObject{}
	blob.SetType(plumbing.BlobObject)
	blob.Write([]byte("pushed across the purge"))
	if _, err := store.SetEncodedObject(blob); !errors.Is(err, error_user_absent) {
		t.Errorf("THE POINT: an object was staged in the removed user's repository: %v", err)
	}
	removed_absent(t, u.UID, "THE POINT: the staged push laid the removed user's repository again")
}

// TestARemovedUsersRepositoryIsNotRewritten: the HEAD settled after a push
// writes a repository through git_live (git_kept), as a push does, so it does
// not write into one whose owner was forgotten while its folders are being
// removed.
func TestARemovedUsersRepositoryIsNotRewritten(t *testing.T) {
	a, u := removed_test_env(t, "u-settled")

	// HEAD names main, and the only branch is master: a settle points HEAD at
	// master.
	if err := git_init(u, a, "settled"); err != nil {
		t.Fatal(err)
	}
	settled := git_repo_path(u, a, "settled")
	store := git_kept(settled)
	master := plumbing.NewHashReference(plumbing.NewBranchReferenceName("master"), plumbing.NewHash("4b825dc642cb6eb9a060e54bf8d69288fbee4904"))
	if err := store.SetReference(master); err != nil {
		t.Fatal(err)
	}
	git_close(store)

	removed_forget(t, u.UID)

	git_head_settle(settled, nil)
	if head, err := os.ReadFile(filepath.Join(settled, "HEAD")); err != nil || string(head) != "ref: refs/heads/main\n" {
		t.Errorf("THE POINT: the settle rewrote the forgotten user's HEAD to %q (%v)", head, err)
	}
}

// TestARemovedUsersRestoreStops: a restore whose account goes while it runs
// stops at its next step rather than laying the account's folders again: its
// progress is written in the user's storage (storage_make), and a step that
// finds the account gone ends the restore there, without going on to fail
// and purge an account that is not there.
func TestARemovedUsersRestoreStops(t *testing.T) {
	uid := "u-restoring"
	directory := purge_test_env(t, uid)
	bundle := filepath.Join(directory, "restore", "staging")
	if err := os.MkdirAll(bundle, 0o700); err != nil {
		t.Fatal(err)
	}
	if !restore_progress(uid, "validated", 5, "") {
		t.Fatal("CONTROL: the restore's progress was refused while the account existed")
	}
	if _, err := os.Stat(filepath.Join(directory, "restore", "progress.json")); err != nil {
		t.Fatalf("CONTROL: no progress was written while the account existed: %v", err)
	}
	if _, err := user_delete(uid); err != nil {
		t.Fatal(err)
	}
	removed_absent(t, uid, "CONTROL: the purge")
	capture := log_captured(t)

	restore_apply(uid, bundle, export_manifest{}, export_account{}, nil, nil)
	removed_absent(t, uid, "THE POINT: the restore laid the removed account's folders again")
	if text := strings.Join(capture.lines, "\n"); strings.Contains(text, "Restore failed") {
		t.Errorf("THE POINT: the restore went on past the account's removal and failed: %v", capture.lines)
	}
}

// removed_opening reports whether a goroutine of the named test is inside
// db_open_work, waiting on a lock.
func removed_opening(test string) bool {
	buffer := make([]byte, 1<<22)
	for {
		n := runtime.Stack(buffer, true)
		if n < len(buffer) {
			for _, routine := range strings.Split(string(buffer[:n]), "\n\n") {
				if strings.Contains(routine, "Mutex") && strings.Contains(routine, ".db_open_work(") && strings.Contains(routine, test) {
					return true
				}
			}
			return false
		}
		buffer = make([]byte, 2*len(buffer))
	}
}

// TestAnOpenerAcrossAPurgeCachesNoHandle: an opener that found the user
// present before a purge forgot them, and reaches the cache after the purge has
// evicted the user's handles, caches none. Its handle would be handed out for
// the removed user, and its next connection lay -wal and -shm in the folder
// being removed.
func TestAnOpenerAcrossAPurgeCachesNoHandle(t *testing.T) {
	uid := "u-across"
	purge_test_env(t, uid)
	file := filepath.Join("users", uid, "user.db")
	// The file is there, so the opener makes nothing: it took no lock at all.
	if db := db_open(file); db == nil || db.absent {
		t.Fatal("CONTROL: the user's database did not open while they existed")
	}
	db_purge_prefix(filepath.Join("users", uid))
	if user_absent(uid) {
		t.Fatal("CONTROL: the user is absent before the purge")
	}
	users := db_open("db/users.db")

	// The opener passes the check and waits at the cache while the purge
	// forgets the user; the user's handles are already evicted.
	databases_lock.Lock()
	opened := make(chan *DB, 1)
	go func() {
		db, _, _ := db_open_work(file)
		opened <- db
	}()
	deadline := time.Now().Add(10 * time.Second)
	for !removed_opening(t.Name()) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !removed_opening(t.Name()) {
		databases_lock.Unlock()
		t.Fatal("CONTROL: the opener never reached the cache")
	}
	if err := users.exec_e("delete from users where uid=?", uid); err != nil {
		databases_lock.Unlock()
		t.Fatal(err)
	}
	user_forget(uid)
	databases_lock.Unlock()

	var db *DB
	select {
	case db = <-opened:
	case <-time.After(10 * time.Second):
		t.Fatal("the opener did not finish")
	}
	if db == nil || !db.absent {
		t.Error("THE POINT: the opener answered an ordinary handle for the removed user")
	}
	databases_lock.Lock()
	cached, found := databases[filepath.Join(data_dir, file)]
	databases_lock.Unlock()
	if found && !cached.absent {
		t.Error("THE POINT: the opener cached a handle for the removed user after the purge evicted theirs")
	}
}

// TestARemovedUsersHandlerFailureIsNotAFault: a handler the removed user's
// storage refused is reported at info, not mailed to the administrator.
func TestARemovedUsersHandlerFailureIsNotAFault(t *testing.T) {
	a, u := removed_test_env(t, "u-handled")
	removed_purge(t, u.UID)
	capture := log_captured(t)

	e := &Event{id: event_id(), from: test_entity_id('s'), service: a.id, event: "poke", content: map[string]any{}, user: u, app: a}
	av := a.latest
	if err := e.run_handler(a, av, av.Events["poke"]); err == nil {
		t.Fatal("CONTROL: the handler wrote for the removed user")
	}
	text := strings.Join(capture.lines, "\n")
	if !strings.Contains(text, "stopped: user \"u-handled\" has no account") {
		t.Errorf("THE POINT: the refused handler was not reported as stopped for a removed user: %v", capture.lines)
	}
	if strings.Contains(text, "() for \"poke\" failed") {
		t.Errorf("the refused handler was warned about, which mails the administrator: %v", capture.lines)
	}
}

// TestARemovedUsersScheduledFailureIsNotAFault: a scheduled event whose user
// is removed while it runs is reported at info, not mailed.
func TestARemovedUsersScheduledFailureIsNotAFault(t *testing.T) {
	a, u := removed_test_env(t, "u-scheduled")
	capture := log_captured(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		schedule_run_event(&ScheduledEvent{User: u.UID, App: a.id, Event: "scheduled_poke"})
	}()
	file := filepath.Join(data_dir, "users", u.UID, a.id, "db", "removed.db")
	for deadline := time.Now().Add(30 * time.Second); ; {
		if _, err := os.Stat(file); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the scheduled event never wrote")
		}
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond)
	removed_purge(t, u.UID)
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		t.Fatal("the scheduled event did not finish")
	}

	text := strings.Join(capture.lines, "\n")
	stopped := strings.Contains(text, "scheduled_poke() stopped: user \"u-scheduled\" has no account")
	failed := strings.Contains(text, "scheduled_poke() failed")
	if !stopped && !failed {
		t.Fatalf("CONTROL: the scheduled event finished before the purge, so its last write was never refused: %v", capture.lines)
	}
	if !stopped || failed {
		t.Errorf("THE POINT: a scheduled event refused for its removed user was warned about, which mails the administrator: %v", capture.lines)
	}
	removed_absent(t, u.UID, "the scheduled event laid the removed user's storage again")
}

// TestAPurgeRemovesTheUsersCache: what the cache holds for the user goes
// with them, and another user's stays.
func TestAPurgeRemovesTheUsersCache(t *testing.T) {
	purge_test_env(t, "u-cached")
	saved := cache_dir
	cache_dir = t.TempDir()
	t.Cleanup(func() { cache_dir = saved })
	mine := filepath.Join(cache_dir, "apps", "u-cached", "files")
	theirs := filepath.Join(cache_dir, "apps", "u-other", "files")
	for _, directory := range []string{mine, theirs} {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(directory, "archive.zip"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := user_delete("u-cached"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(cache_dir, "apps", "u-cached")); !os.IsNotExist(err) {
		t.Errorf("THE POINT: the purged user's cache is still on disk: %v", err)
	}
	if _, err := os.Stat(filepath.Join(theirs, "archive.zip")); err != nil {
		t.Errorf("another user's cache went with the purge: %v", err)
	}
}

// TestAPurgeDrainsEveryEntity: the purge waits for what each of the user's
// entities queued, not only the one whose id sorts first - a project's or a
// feed's farewell to its subscribers is signed by that entity.
func TestAPurgeDrainsEveryEntity(t *testing.T) {
	_, u := removed_test_env(t, "u-drained")
	users := db_open("db/users.db")
	first := "1" + strings.Repeat("a", 49)
	last := "1" + strings.Repeat("z", 49)
	for _, id := range []string{first, last} {
		users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'project', 'Project')", id, fingerprint(id), u.UID)
	}
	queue := db_open("db/queue.db")
	queue.exec("insert into queue (id, target, from_entity, to_entity, service, event, next_retry, created) values ('farewell', 'peer', ?, 'subscriber', 'projects', 'deleted', 0, 0)", last)

	// The sender delivering it, a moment after the purge begins.
	var delivered atomic.Bool
	sent := make(chan struct{})
	go func() {
		defer close(sent)
		time.Sleep(300 * time.Millisecond)
		if queue.integer("select count(*) from queue where id='farewell'") == 1 {
			queue.exec("delete from queue where id='farewell'")
			delivered.Store(true)
		}
	}()
	if _, err := user_delete(u.UID); err != nil {
		t.Fatal(err)
	}
	<-sent
	if !delivered.Load() {
		t.Error("THE POINT: the purge deleted a farewell another of the user's entities had queued, without waiting for it to be sent")
	}
}

// TestAUidThatComesBackIsNotRemoved: a removed uid given to an account again
// opens and makes its storage as any account's.
func TestAUidThatComesBackIsNotRemoved(t *testing.T) {
	purge_test_env(t, "u-back")
	if _, err := user_delete("u-back"); err != nil {
		t.Fatal(err)
	}
	if !user_absent("u-back") {
		t.Fatal("CONTROL: the purged user is not taken as removed")
	}
	db_open("db/users.db").exec("insert into users (uid, username) values (?, ?)", "u-back", "back@example.com")
	if user_absent("u-back") {
		t.Error("THE POINT: an account holding the uid again is taken as removed")
	}
	db := db_user(&User{UID: "u-back"}, "user")
	defer db.close()
	if db == nil || db.absent {
		t.Error("the returned account's database did not open")
	}
	if _, err := os.Stat(filepath.Join(data_dir, "users", "u-back", "user.db")); err != nil {
		t.Errorf("the returned account's database was not made: %v", err)
	}
}

// TestAUidWithNoAccountGetsNoStorage: storage is made only for a uid the users
// table holds, so the refusal outlasts the process that purged the account -
// nothing about the purge is remembered - and covers a uid no account ever
// held.
func TestAUidWithNoAccountGetsNoStorage(t *testing.T) {
	purge_test_env(t, "u-restarted")
	if _, err := user_delete("u-restarted"); err != nil {
		t.Fatal(err)
	}
	// What a restart leaves: nothing cached about any account.
	users_present.Clear()
	for _, uid := range []string{"u-restarted", "u-never"} {
		db := db_user(&User{UID: uid}, "user")
		if db == nil || !db.absent {
			t.Errorf("THE POINT: %s, which no account holds, opened a database", uid)
		}
		db.close()
		if err := storage_make(filepath.Join(data_dir, "users", uid, "files"), 0o755); !errors.Is(err, error_user_absent) {
			t.Errorf("%s's files directory answered %v, want error_user_absent", uid, err)
		}
		removed_absent(t, uid, "THE POINT: storage was made for a uid with no account")
	}
}

// TestAPurgeCancelsTheUsersSyncSignal is the writer of nine orphaned user.db
// files: the signal a window's close sends was still set for a user purged
// within the window, and its send opened their user.db ten seconds after
// their purge.
func TestAPurgeCancelsTheUsersSyncSignal(t *testing.T) {
	_, u := removed_test_env(t, "u-synced")
	sent := account_sync_record(t, 300*time.Millisecond)
	account_sync_signal(u, "contacts")
	account_sync_signal(u, "contacts")
	time.Sleep(50 * time.Millisecond)
	if got := sent(); len(got) != 1 {
		t.Fatalf("CONTROL: the burst's first signal was not sent at once: %v", got)
	}
	removed_purge(t, u.UID)

	account_sync_lock.Lock()
	_, pending := account_sync_states[u.UID+":contacts"]
	account_sync_lock.Unlock()
	if pending {
		t.Error("THE POINT: the purged user's signal is still set to be sent at the window's close")
	}
	time.Sleep(500 * time.Millisecond)
	if got := sent(); len(got) != 1 {
		t.Errorf("a signal was sent for the purged user: %v", got)
	}
}

// TestASyncSignalSetBesideAPurgeIsNotSent: a signal set after the purge forgot
// the user's signals, by work still holding them, finds no account when its
// window closes, and is dropped.
func TestASyncSignalSetBesideAPurgeIsNotSent(t *testing.T) {
	_, u := removed_test_env(t, "u-beside")
	sent := account_sync_record(t, 300*time.Millisecond)
	account_sync_signal(u, "calendars")
	account_sync_signal(u, "calendars")
	// The account goes without a purge's forget: the signal was set after it.
	db_open("db/users.db").exec("delete from users where uid=?", u.UID)
	user_forget(u.UID)
	time.Sleep(500 * time.Millisecond)
	if got := sent(); len(got) != 1 {
		t.Errorf("THE POINT: the window's closing signal was sent for a user with no account: %v", got)
	}
	account_sync_lock.Lock()
	_, kept := account_sync_states[u.UID+":calendars"]
	account_sync_lock.Unlock()
	if kept {
		t.Error("the dropped signal's window was kept for a user with no account")
	}
}

// TestASyncSignalForAUidWithNoAccountIsNotSet: work still holding a purged
// user asks for a signal; none is sent or set.
func TestASyncSignalForAUidWithNoAccountIsNotSet(t *testing.T) {
	_, u := removed_test_env(t, "u-after")
	sent := account_sync_record(t, 300*time.Millisecond)
	removed_purge(t, u.UID)
	account_sync_signal(u, "contacts")
	time.Sleep(50 * time.Millisecond)
	if got := sent(); len(got) != 0 {
		t.Errorf("THE POINT: a signal was sent for a user with no account: %v", got)
	}
	account_sync_lock.Lock()
	_, kept := account_sync_states[u.UID+":contacts"]
	account_sync_lock.Unlock()
	if kept {
		t.Error("a window was kept for a user with no account")
	}
}

// suspension_env is a server's databases as db_create lays them.
func suspension_env(t *testing.T) {
	t.Helper()
	setup_replication_test(t)
	db_create()
}

// suspension_account adds an account in a place in its life, with the person
// entity user_by_uid insists on; the entity's id begins with prefix, which
// each account of a test is given its own.
func suspension_account(t *testing.T, prefix byte, uid string, role string, status string, purge int64) {
	t.Helper()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username, role, status, purge) values (?, ?, ?, ?, ?)", uid, uid+"@example.com", role, status, purge)
	person := test_entity_id(prefix)
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', ?)", person, fingerprint(person), uid, uid)
}

// suspension_row is an account's two columns, as stored.
func suspension_row(uid string) (string, int64) {
	row, _ := db_open("db/users.db").row("select status, suspended from users where uid=?", uid)
	return as_string(row["status"]), as_int64(row["suspended"])
}

// Suspending an account its owner has closed leaves the closure in place, and
// it is purged on its date while suspended: the deletion the owner asked for
// happens. Suspended, it is hidden and no sign-in reaches it.
func TestSuspendingAClosingAccountKeepsItsClosure(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-closing", "user", "closing", now()-1)
	suspension_account(t, 'q', "u-other", "user", "active", 0)

	user_suspend("u-closing")
	if status, suspended := suspension_row("u-closing"); status != "closing" || suspended != 1 {
		t.Fatalf("THE POINT: a suspended closing account is %q with suspended=%d, want closing and suspended", status, suspended)
	}
	if !user_suspended("u-closing") || user_active("u-closing") || user_by_uid("u-closing") != nil {
		t.Error("a suspended account is not hidden from sign-in and service")
	}

	closure_run_due(now())
	if found, _ := db_open("db/users.db").exists("select 1 from users where uid='u-closing'"); found {
		t.Error("THE POINT: a suspended account's closure did not purge it on its date")
	}
	if found, _ := db_open("db/users.db").exists("select 1 from users where uid='u-other'"); !found {
		t.Error("the purge took an account that was not due")
	}
}

// Lifting the suspension of an account mid-restore leaves it restoring, so
// the gates that keep requests off its databases while they are swapped hold;
// of a closing one, closing, with its purge still due.
func TestActivatingKeepsTheAccountWhereItWas(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-restoring", "user", "pending-restore", 0)
	suspension_account(t, 'q', "u-closing", "user", "closing", now()+3600)
	user_suspend("u-restoring")
	user_suspend("u-closing")

	user_activate("u-restoring")
	if status, suspended := suspension_row("u-restoring"); status != "pending-restore" || suspended != 0 {
		t.Errorf("THE POINT: an activated restoring account is %q with suspended=%d, want pending-restore and not suspended", status, suspended)
	}
	if u := user_by_uid("u-restoring"); u == nil || !user_pending(u) {
		t.Error("THE POINT: an activated restoring account is no longer held back from app actions")
	}
	user_activate("u-closing")
	if status, suspended := suspension_row("u-closing"); status != "closing" || suspended != 0 {
		t.Errorf("THE POINT: an activated closing account is %q with suspended=%d, want closing", status, suspended)
	}
	if user_purge("u-closing") == 0 {
		t.Error("activating a closing account cleared its purge date")
	}
}

// The APIs report a suspended account as "suspended", whatever its life, and
// as where it is in its life once the suspension is lifted.
func TestSuspendedAccountIsReportedSuspended(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-admin", "administrator", "active", 0)
	suspension_account(t, 'q', "u-closing", "user", "closing", now()+3600)
	user_suspend("u-closing")

	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: "u-admin", Username: "u-admin@example.com", Role: "administrator"})
	thread.SetLocal("app", &App{id: "settings", internal: &AppVersion{}})
	status := func() (string, string) {
		t.Helper()
		got, err := api_user_get_id(thread, sl.NewBuiltin("mochi.user.get", nil), sl.Tuple{sl.String("u-closing")}, nil)
		if err != nil {
			t.Fatalf("mochi.user.get: %v", err)
		}
		single, _, _ := got.(*sl.Dict).Get(sl.String("status"))
		list, err := api_user_list(thread, sl.NewBuiltin("mochi.user.list", nil), nil, nil)
		if err != nil {
			t.Fatalf("mochi.user.list: %v", err)
		}
		listed := ""
		for _, item := range sl_decode(list).([]any) {
			if row := item.(map[string]any); row["uid"] == "u-closing" {
				listed, _ = row["status"].(string)
			}
		}
		text, _ := sl.AsString(single)
		return text, listed
	}
	if single, listed := status(); single != "suspended" || listed != "suspended" {
		t.Errorf("THE POINT: a suspended closing account is reported %q and listed %q, want suspended", single, listed)
	}
	user_activate("u-closing")
	if single, listed := status(); single != "closing" || listed != "closing" {
		t.Errorf("an activated closing account is reported %q and listed %q, want closing", single, listed)
	}
}

// update_thread is an administrator's thread in the settings app, which holds
// every permission.
func update_thread(uid string) *sl.Thread {
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: uid, Username: uid + "@example.com", Role: "administrator"})
	thread.SetLocal("app", &App{id: "settings", internal: &AppVersion{}})
	return thread
}

// user_update_call runs mochi.user.update(id, username, role), None for an
// empty argument.
func user_update_call(t *testing.T, thread *sl.Thread, id string, username string, role string) sl.Value {
	t.Helper()
	argument := func(s string) sl.Value {
		if s == "" {
			return sl.None
		}
		return sl.String(s)
	}
	result, err := api_user_update(thread, sl.NewBuiltin("mochi.user.update", nil), sl.Tuple{sl.String(id), argument(username), argument(role)}, nil)
	if err != nil {
		t.Fatalf("mochi.user.update(%q, %q, %q): %v", id, username, role, err)
	}
	return result
}

// The last-administrator guard asks whether another administrator, active
// and not suspended, remains: one active administrator may demote a suspended
// one, and demoting the one active administrator is refused with a reason.
func TestDemotingASuspendedAdministrator(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-a", "administrator", "active", 0)
	suspension_account(t, 'q', "u-b", "administrator", "active", 0)
	user_suspend("u-b")
	thread := update_thread("u-a")

	if result := user_update_call(t, thread, "u-b", "", "user"); result != sl.True {
		t.Errorf("THE POINT: demoting a suspended administrator beside an active one answered %v, want True", result)
	}
	if row, _ := db_open("db/users.db").row("select role from users where uid='u-b'"); as_string(row["role"]) != "user" {
		t.Errorf("the suspended administrator is still %q", as_string(row["role"]))
	}
	// u-b is suspended, so u-a is the only administrator anyone could act as.
	db_open("db/users.db").exec("update users set role='administrator' where uid='u-b'")
	if result := user_update_call(t, thread, "u-a", "", "user"); result != sl.String("last") {
		t.Errorf("THE POINT: demoting the one active administrator answered %v, want \"last\"", result)
	}
	if row, _ := db_open("db/users.db").row("select role from users where uid='u-a'"); as_string(row["role"]) != "administrator" {
		t.Error("the refused demotion was applied")
	}
}

// An address another account holds is refused with a reason the caller can
// translate, not by the unique index aborting the action; the address the
// account has already is no change.
func TestUpdateRefusesATakenAddress(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-a", "administrator", "active", 0)
	suspension_account(t, 'q', "u-c", "user", "active", 0)
	thread := update_thread("u-a")
	// The update's own condition refuses, in the statement that writes, so no
	// check made before it is what holds; without the index nothing else would.
	db_open("db/users.db").exec("drop index users_username")

	if result := user_update_call(t, thread, "u-c", "u-a@example.com", ""); result != sl.String("taken") {
		t.Errorf("THE POINT: giving u-c u-a's address answered %v, want \"taken\"", result)
	}
	if row, _ := db_open("db/users.db").row("select username from users where uid='u-c'"); as_string(row["username"]) != "u-c@example.com" {
		t.Errorf("the refused address was applied: %q", as_string(row["username"]))
	}
	// The one statement refuses both changes together.
	if result := user_update_call(t, thread, "u-c", "u-a@example.com", "administrator"); result != sl.String("taken") {
		t.Errorf("a taken address with a promotion answered %v, want \"taken\"", result)
	}
	if row, _ := db_open("db/users.db").row("select role from users where uid='u-c'"); as_string(row["role"]) != "user" {
		t.Error("THE POINT: the promotion was applied although the address was refused")
	}
	if result := user_update_call(t, thread, "u-c", "U-C@Example.com", ""); result != sl.True {
		t.Errorf("the account's own address, spelled differently, answered %v, want True", result)
	}
	if result := user_update_call(t, thread, "u-c", "new@example.com", ""); result != sl.True {
		t.Errorf("a free address answered %v, want True", result)
	}
	if row, _ := db_open("db/users.db").row("select username from users where uid='u-c'"); as_string(row["username"]) != "new@example.com" {
		t.Errorf("a free address was not applied: %q", as_string(row["username"]))
	}
}

// The administrator suspending or reactivating an account is recorded, by
// name, in both audit trails.
func TestSuspensionIsAudited(t *testing.T) {
	for _, pair := range [][2]string{
		{"func api_user_suspend(", "audit_user_suspended(user.Username, "},
		{"func api_user_activate(", "audit_user_activated(user.Username, "},
	} {
		if body := function_body(t, "users.go", pair[0]); !strings.Contains(body, pair[1]) {
			t.Errorf("THE POINT: %s does not record %s", pair[0], pair[1])
		}
	}
	for _, file := range []string{"audit_unix.go", "audit_windows.go"} {
		for _, function := range []string{"audit_user_suspended", "audit_user_activated"} {
			if line := audit_event_line(t, file, function); !strings.HasPrefix(line, strings.TrimPrefix(function, "audit_")+" admin=%s user=%s") {
				t.Errorf("%s %s writes %q", file, function, line)
			}
		}
	}
}

// audit_event_line is the format of the line an audit function writes.
func audit_event_line(t *testing.T, file string, function string) string {
	t.Helper()
	body := function_body(t, file, "func "+function+"(")
	match := regexp.MustCompile(`Sprintf\("([^"]*)"`).FindStringSubmatch(body)
	if match == nil {
		t.Fatalf("%s %s writes no line", file, function)
	}
	return match[1]
}

// A purge the server's databases refuse ends with the error rather than a
// panic, and the closure pass logs it and goes on to the next account due,
// which is purged, and records the purge under the account's name.
func TestClosurePurgeFailureMovesOn(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-refused", "user", "closing", now()-2)
	suspension_account(t, 'q', "u-due", "user", "closing", now()-1)
	// The users row of u-refused cannot be deleted, as a damaged file or a full
	// disk refuses a write.
	db_open("db/users.db").exec("create trigger refuse before delete on users when old.uid='u-refused' begin select raise(abort, 'refused'); end")
	captured := log_captured(t)

	func() {
		defer func() {
			if fault := recover(); fault != nil {
				t.Fatalf("THE POINT: a refused purge panicked: %v", fault)
			}
		}()
		if _, err := user_delete("u-refused"); err == nil {
			t.Error("THE POINT: a refused purge reported success")
		}
		closure_run_due(now())
	}()
	users := db_open("db/users.db")
	if found, _ := users.exists("select 1 from users where uid='u-due'"); found {
		t.Error("THE POINT: the account after the refused one was not purged")
	}
	if found, _ := users.exists("select 1 from users where uid='u-refused'"); !found {
		t.Error("the refused account's row is gone")
	}
	if !strings.Contains(strings.Join(captured.lines, "\n"), `Account closure purge failed for "u-refused"`) {
		t.Errorf("the refused purge was not logged: %v", captured.lines)
	}
	body := function_body(t, "closure.go", "func closure_run_due(")
	if !strings.Contains(body, `audit_user_deleted("closure", target)`) {
		t.Error(`THE POINT: closure_run_due does not record the purge as the closure's, under the account's name`)
	}
}

// A cancel landing after the purge has listed an account due, before it is
// deleted, takes effect, and the purge deletes nothing: the purge claims each
// account it listed with its closure held, and finds it no longer closing.
func TestClosureCancelBeforeTheClaim(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-closing", "user", "closing", now()+60)
	saved := closure_listed
	t.Cleanup(func() { closure_listed = saved })
	// The cancel lands once the pass has listed the account, due by the time
	// it was given, before the pass claims it.
	reached := false
	var refusal *Refusal
	closure_listed = func(uid string) {
		if uid == "u-closing" {
			reached = true
			refusal = closure_cancel(uid)
		}
	}
	closure_run_due(now() + 120)
	if !reached {
		t.Fatal("CONTROL: the pass never came to claim the account it listed due")
	}
	if refusal != nil {
		t.Errorf("THE POINT: the cancel landing before the purge's claim was refused: %v", refusal.Key)
	}
	if status, _ := suspension_row("u-closing"); status != "active" {
		t.Errorf("THE POINT: the account a cancel reactivated after the purge listed it is %q after the purge, want active", status)
	}
}

// A cancel once the purge time has come is refused as one of an account
// being deleted, as one of an account the purge has claimed is, and each is
// left closing; a claimed account still shows its due date, and the next
// pass deletes it, as a pass cut short leaves it. One of an account no longer
// closing is refused as that.
func TestClosureCancelRefusedOnceDue(t *testing.T) {
	suspension_env(t)
	load_core_labels()
	due := now() - 1
	suspension_account(t, 'p', "u-due", "user", "closing", due)
	suspension_account(t, 'q', "u-claimed", "user", "closing", -due)
	suspension_account(t, 'r', "u-active", "user", "active", 0)
	for _, uid := range []string{"u-due", "u-claimed"} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
		c.Set("mochi_login", user_by_uid(uid))
		web_auth_close_cancel(c)
		if w.Code != http.StatusGone || !strings.Contains(w.Body.String(), `"error":"account_deleting"`) || !strings.Contains(w.Body.String(), "can no longer be reactivated") {
			t.Errorf("THE POINT: the cancel of %s answered %d %s, want account_deleting", uid, w.Code, w.Body.String())
		}
		if status, _ := suspension_row(uid); status != "closing" {
			t.Errorf("THE POINT: the refused cancel left %s %q, want closing", uid, status)
		}
	}
	if refusal := closure_cancel("u-active"); refusal == nil || refusal.Key != "errors.account_not_closing" || refusal.Status != http.StatusBadRequest {
		t.Errorf("THE POINT: the cancel of an account no longer closing answered %+v, want account_not_closing", refusal)
	}
	if purge := user_purge("u-claimed"); purge != due {
		t.Errorf("THE POINT: a claimed account shows its deletion date as %d, want %d", purge, due)
	}
	closure_run_due(now())
	for _, uid := range []string{"u-due", "u-claimed"} {
		if found, _ := db_open("db/users.db").exists("select 1 from users where uid=?", uid); found {
			t.Errorf("THE POINT: the purge did not delete %s", uid)
		}
	}
}

// A cancel that panics leaves the account's closure free, for the purge's
// claim, a suspension or another cancel to take.
func TestClosureCancelPanicFreesTheHold(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-cancelling", "user", "closing", now()+3600)
	// The reactivation's write is refused, which panics (DB.exec).
	db_open("db/users.db").exec("create trigger refuse before update of status on users when old.uid='u-cancelling' begin select raise(abort, 'refused'); end")
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
	c.Set("mochi_login", user_by_uid("u-cancelling"))
	fault := func() (fault any) {
		defer func() { fault = recover() }()
		web_auth_close_cancel(c)
		return nil
	}()
	if fault == nil {
		t.Fatal("CONTROL: the cancel whose write is refused did not panic")
	}
	free := make(chan struct{})
	go func() {
		unlock := closure_holding("u-cancelling")
		unlock()
		close(free)
	}()
	select {
	case <-free:
	case <-time.After(2 * time.Second):
		t.Fatal("THE POINT: a cancel that panicked left the account's closure held")
	}
}

// A purge that panics costs that account alone: the pass goes on to the next
// account due, which is purged, and the one that panicked stays claimed, for
// the next pass to take again, its panic logged.
func TestClosurePurgePanicMovesOn(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-panics", "user", "closing", now()-2)
	suspension_account(t, 'q', "u-due", "user", "closing", now()-1)
	// Deleting u-panics' entity is refused, and the purge does not take that
	// write's error, so it panics (DB.exec).
	db_open("db/users.db").exec("create trigger refuse before delete on entities when old.user='u-panics' begin select raise(abort, 'refused'); end")
	captured := log_captured(t)
	func() {
		defer func() {
			if fault := recover(); fault != nil {
				t.Fatalf("THE POINT: a purge that panicked ended the pass: %v", fault)
			}
		}()
		closure_run_due(now())
	}()
	users := db_open("db/users.db")
	if claimed, _ := users.exists("select 1 from users where uid='u-panics' and purge<0"); !claimed {
		t.Fatal("CONTROL: the account whose purge panicked is not left claimed")
	}
	if !strings.Contains(strings.Join(captured.lines, "\n"), "Panic in account closure of u-panics") {
		t.Errorf("CONTROL: the purge's panic was not logged: %v", captured.lines)
	}
	if found, _ := users.exists("select 1 from users where uid='u-due'"); found {
		t.Error("THE POINT: the account after the one whose purge panicked was not purged")
	}
}

// Activating an account the purge has claimed, or one whose purge has come
// and that no pass has claimed yet, which is being deleted either way, lifts
// its suspension and resumes nothing: a block made while it was suspended is
// not applied to it as it is deleted, and its Mochi sessions are not marked
// to return to their rooms. A closing account not yet due is resumed.
func TestActivatingAClaimedAccountResumesNothing(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	users := db_open("db/users.db")
	// The test's users table predates the purge timestamp a closing sets.
	users.exec("alter table users add column purge integer not null default 0")
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, alice.UID)
		xmpp_shown_lock.Unlock()
	})
	followers := db_user(alice, "user")
	followers.exec("insert into followers (account, actor, inbox, created) values ('f1', ?, ?, 1)", bob.id, bob.inbox)
	users.exec("update users set status='closing', purge=?, suspended=1 where uid=?", 1-now(), alice.UID)
	if err := server_blocked_add(bob.id, "", ""); err != nil {
		t.Fatal(err)
	}
	if found, _ := followers.exists("select 1 from followers where actor=?", bob.id); !found {
		t.Fatal("CONTROL: the block reached a suspended user")
	}

	for _, state := range []struct {
		name  string
		purge int64
	}{
		{"claimed", 1 - now()},
		{"due and not yet claimed", now() - 1},
	} {
		users.exec("update users set purge=?, suspended=1 where uid=?", state.purge, alice.UID)
		user_activate(alice.UID)
		if found, _ := followers.exists("select 1 from followers where actor=?", bob.id); !found {
			t.Errorf("THE POINT: activating an account %s applied a block to it", state.name)
		}
		if user_suspended(alice.UID) {
			t.Errorf("activating an account %s left it suspended", state.name)
		}
		xmpp_shown_lock.Lock()
		returning := xmpp_returning[alice.UID]
		xmpp_shown_lock.Unlock()
		if returning {
			t.Errorf("THE POINT: activating an account %s marked its Mochi sessions to return to their rooms", state.name)
		}
	}

	users.exec("update users set purge=?, suspended=1 where uid=?", now()+3600, alice.UID)
	user_activate(alice.UID)
	if found, _ := followers.exists("select 1 from followers where actor=?", bob.id); found {
		t.Error("CONTROL: activating a closing account not yet claimed did not apply the block")
	}

	// The account is read and resumed with its closure held, as its
	// suspension is lifted, so a claim cannot land in between and delete it
	// as it is resumed: the hold is taken at the top of the activation and
	// released as it returns, by no closure of its own before the resume.
	body := function_body(t, "users.go", "func user_activate(")
	hold := strings.Index(body, "unlock := closure_holding(id)\n\tdefer unlock()\n")
	resume := strings.Index(body, "user_resume(user)")
	for _, step := range []string{"user_by_uid(id)", "user_pending(user)", "restore_mark(id)", "user_resume(user)"} {
		if at := strings.Index(body, step); hold < 0 || at < hold || strings.Contains(body[hold:max(resume, hold)], "}()") {
			t.Errorf("THE POINT: the activation runs %s outside the user's closure held", step)
		}
	}
}

// Deleting a user drops the mark an activation left while they were still
// closing, for their Mochi sessions to return to their rooms once they are
// not quiet, which they never are now. Deleting a user whose restore did not
// finish, whose hosted accounts are not ended, drops what was kept of their
// XMPP accounts' presence, and no other account's.
func TestUserDeleteDropsTheReturningMark(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-marked", "user", "closing", now()+3600)
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, "u-marked")
		xmpp_shown_lock.Unlock()
	})
	user_suspend("u-marked")
	user_activate("u-marked")
	xmpp_shown_lock.Lock()
	marked := xmpp_returning["u-marked"]
	xmpp_shown_lock.Unlock()
	if !marked {
		t.Fatal("CONTROL: activating a closing user did not mark their return")
	}
	if _, err := user_delete("u-marked"); err != nil {
		t.Fatal(err)
	}
	xmpp_shown_lock.Lock()
	_, left := xmpp_returning["u-marked"]
	xmpp_shown_lock.Unlock()
	if left {
		t.Error("THE POINT: a deleted user's mark to return to their rooms was kept")
	}

	suspension_account(t, 'q', "u-restoring", "user", "pending-restore", 0)
	restoring := user_held("u-restoring")
	if restoring == nil {
		t.Fatal("CONTROL: the restoring user")
	}
	db_user_brief(restoring, "user").exec(`insert into accounts (id, type, label, identifier, data, created, verified) values ('x9', 'xmpp', '', 'restoring@example.com', '{"hosted":true,"handle":"restoring","domain":"example.com"}', 1, 1)`)
	forget := func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_shown, "x9")
		xmpp_shown_lock.Unlock()
		xmpp_heard_lock.Lock()
		delete(xmpp_heard, "x9")
		delete(xmpp_told, "x9 carol@remote.test")
		delete(xmpp_told, "x90 carol@remote.test")
		xmpp_heard_lock.Unlock()
	}
	t.Cleanup(forget)
	xmpp_shown_lock.Lock()
	xmpp_shown["x9"] = "quiet"
	xmpp_shown_lock.Unlock()
	xmpp_heard_lock.Lock()
	xmpp_heard["x9"] = map[string]map[string][2]string{"carol@remote.test": {"phone": {"online", ""}}}
	xmpp_told["x9 carol@remote.test"] = "online\n"
	xmpp_told["x90 carol@remote.test"] = "online\n"
	xmpp_heard_lock.Unlock()
	if _, err := user_delete("u-restoring"); err != nil {
		t.Fatal(err)
	}
	xmpp_shown_lock.Lock()
	_, shown := xmpp_shown["x9"]
	xmpp_shown_lock.Unlock()
	xmpp_heard_lock.Lock()
	_, heard := xmpp_heard["x9"]
	_, told := xmpp_told["x9 carol@remote.test"]
	_, other := xmpp_told["x90 carol@remote.test"]
	xmpp_heard_lock.Unlock()
	if shown || heard || told {
		t.Errorf("THE POINT: what was kept of a restoring user's XMPP account's presence outlived them: shown %v, heard %v, told %v", shown, heard, told)
	}
	if !other {
		t.Error("what was told of another account, whose id begins with the restoring user's account's, went too")
	}
}

// An activation holding the user's closure as their account is deleted, which
// read the account before its row went and marks their return after, leaves
// no mark behind: the delete drops it with the closure held, once the
// activation is done.
func TestUserDeleteDropsAMarkMadeAsItRan(t *testing.T) {
	suspension_env(t)
	suspension_account(t, 'p', "u-marked", "user", "closing", now()+3600)
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, "u-marked")
		xmpp_shown_lock.Unlock()
	})
	unlock := closure_holding("u-marked")
	done := make(chan error, 1)
	go func() {
		_, err := user_delete("u-marked")
		done <- err
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		if found, _ := db_open("db/users.db").exists("select 1 from users where uid='u-marked'"); !found {
			break
		}
		if time.Now().After(deadline) {
			unlock()
			t.Fatal("CONTROL: the delete never removed the account's row")
		}
		time.Sleep(10 * time.Millisecond)
	}
	// The delete has finished, or is waiting for the closure.
	finished := false
	select {
	case err := <-done:
		finished = true
		if err != nil {
			t.Errorf("CONTROL: the delete failed: %v", err)
		}
	case <-time.After(time.Second):
	}
	xmpp_mochi_return("u-marked")
	unlock()
	if !finished {
		if err := <-done; err != nil {
			t.Errorf("CONTROL: the delete failed: %v", err)
		}
	}
	xmpp_shown_lock.Lock()
	_, left := xmpp_returning["u-marked"]
	xmpp_shown_lock.Unlock()
	if left {
		t.Error("THE POINT: a mark an activation made as the account was deleted outlived the delete")
	}
}

// The two background managers run each pass under guard, so a panic from a
// callee costs one pass, not the process.
func TestBackgroundManagersAreGuarded(t *testing.T) {
	for _, manager := range []struct{ file, function, pass string }{
		{"closure.go", "func closure_manager(", "closure_run_due"},
		{"users.go", "func sessions_manager(", "sessions_cleanup"},
		{"delivery.go", "func delivery_manager(", "delivery_cleanup"},
		{"delivery.go", "func delivery_manager(", "delivery_start"},
		{"delivery.go", "func delivery_worker(", "delivery_host("},
		{"entities.go", "func entities_manager(", "entities_republish"},
		{"users.go", "func sessions_manager(", "ceremonies_cleanup"},
		{"tokens.go", "func tokens_manager(", "tokens_sweep"},
		{"websub.go", "func websub_announce(", "websub_distribute(topic)"},
		{"websub.go", "func api_websub_unsubscribe(", "\tgo "},
		{"interests.go", "func interests_regenerate(", "interests_summarise"},
		{"webmention.go", "func webmention_manager(", "webmention_work"},
		{"webmention.go", "func webmention_work(", "webmention_attempt"},
		{"world.go", "func world_manager(", "world_sweep"},
		{"db.go", "func db_manager(", "qid_prune_due"},
		{"apps.go", "func apps_manager(", "app_check_install"},
		{"apps.go", "func apps_manager(", "apps_pin_default_services"},
		{"apps.go", "func apps_manager(", "apps_pin_default_paths"},
		{"apps.go", "func apps_manager(", "apps_seed_default_permissions"},
		{"apps.go", "func apps_manager(", "apps_cleanup_unused_versions"},
		{"apps.go", "func apps_seed_default_permissions(", "app_user_setup"},
		{"update.go", "func update_manager(", "update_check"},
		{"update.go", "func update_install_start(", "update_install_attempt"},
		{"accounts.go", "func account_changed(", "account_change_send"},
		{"repository.go", "func atproto_manager(", "stream_cleanup"},
		{"repository.go", "func atproto_manager(", "atproto_repair_pass"},
		{"links.go", "func xmpp_links_upkeep(", "xmpp_account_upkeep"},
		{"activitypub.go", "func inbound_manager(", "inbound_process"},
		{"activitypub.go", "func activitypub_cleanup(", "activitypub_cleanup_user"},
		{"pushers.go", "func pushers_send(", "pushers_post"},
		{"mastodon_streaming.go", "func mastodon_heard(", "mastodon_heard_notification"},
		{"mastodon_streaming.go", "func mastodon_heard(", "mastodon_heard_post"},
		{"mastodon_streaming.go", "func mastodon_heard(", "mastodon_heard_direct"},
	} {
		passes := 0
		for _, line := range strings.Split(function_body(t, manager.file, manager.function), "\n") {
			if !strings.Contains(line, manager.pass) {
				continue
			}
			passes++
			if !strings.Contains(line, "guard(") {
				t.Errorf("THE POINT: %s runs %s outside guard: %q", manager.function, manager.pass, strings.TrimSpace(line))
			}
		}
		if passes == 0 {
			t.Errorf("%s no longer runs %s; this test is checking the wrong function", manager.function, manager.pass)
		}
	}
}

// The sign-in ceremonies anyone may start are swept on a short tick of their
// own, an expired one gone, a live one kept.
func TestCeremoniesCleanupSweepsExpiredCeremonies(t *testing.T) {
	create_test_sessions_db(t)
	db := db_open("db/sessions.db")
	db.exec("insert into ceremonies (id, type, challenge, expires) values ('stale', 'login', x'00', ?)", now()-1)
	db.exec("insert into ceremonies (id, type, challenge, expires) values ('live', 'login', x'00', ?)", now()+300)
	ceremonies_cleanup()
	if found, _ := db.exists("select 1 from ceremonies where id='stale'"); found {
		t.Error("THE POINT: an expired ceremony was not swept")
	}
	if found, _ := db.exists("select 1 from ceremonies where id='live'"); !found {
		t.Error("CONTROL: a ceremony still running was swept")
	}
	source, err := os.ReadFile("users.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func sessions_manager("); !strings.Contains(body, "minute := time.NewTicker(time.Minute)") || !strings.Contains(body, "case <-minute.C:\n\t\t\tguard(\"ceremonies cleanup\", nil, ceremonies_cleanup)") {
		t.Errorf("THE POINT: sessions_manager does not sweep the ceremonies every minute:\n%s", body)
	}
}

// A failed restore's reason is kept for the waiting page until it expires,
// and swept with the other expired rows after.
func TestSessionsCleanupSweepsExpiredRestores(t *testing.T) {
	create_test_sessions_db(t)
	db := db_open("db/sessions.db")
	db.exec("create table restores (session text primary key, reason text not null, expires integer not null)")
	db.exec("insert into restores (session, reason, expires) values ('stale', 'errors.bundle_invalid', ?)", now()-1)
	db.exec("insert into restores (session, reason, expires) values ('waiting', 'errors.bundle_invalid', ?)", now()+600)
	sessions_cleanup()
	if found, _ := db.exists("select 1 from restores where session='stale'"); found {
		t.Error("THE POINT: an expired restore reason was not swept")
	}
	if found, _ := db.exists("select 1 from restores where session='waiting'"); !found {
		t.Error("CONTROL: a restore reason the waiting page can still read was swept")
	}
}

// sessions_cleanup writes in the background form: a table it cannot write
// is reported, and the other tables are still cleaned.
func TestSessionsCleanupSurvivesARefusedWrite(t *testing.T) {
	create_test_sessions_db(t)
	db := db_open("db/sessions.db")
	db.exec("drop table reauthentication")
	db.exec("insert into codes (code, username, expires) values ('stale', 'user@test.com', ?)", now()-100)
	func() {
		defer func() {
			if fault := recover(); fault != nil {
				t.Fatalf("THE POINT: sessions_cleanup panicked on a table it could not write: %v", fault)
			}
		}()
		sessions_cleanup()
	}()
	if found, _ := db.exists("select 1 from codes where code='stale'"); found {
		t.Error("the expired code was not removed")
	}
}

// With email disabled by the operator, no code is mailed however the send
// was reached; allowed again, it is.
func TestCodeSendRefusedWhileEmailIsDisabled(t *testing.T) {
	username_test_setup(t)
	setup_settings_test_schema()
	setting_set("auth_email", "disabled")
	if reason := code_send("alice@example.com", nil); reason != "email_disabled" {
		t.Errorf("THE POINT: code_send with email disabled answered %q, want email_disabled", reason)
	}
	if count := db_open("db/sessions.db").integer("select count(*) from codes"); count != 0 {
		t.Errorf("THE POINT: %d code(s) written with email disabled", count)
	}
	setting_set("auth_email", "allowed")
	rate_limit_code.reset("alice@example.com")
	if reason := code_send("alice@example.com", nil); reason != "" {
		t.Errorf("CONTROL: code_send with email allowed answered %q", reason)
	}
}

// A code the mail server refused is reported, and the code goes with it; one
// for an address suppressed as undeliverable is sent nothing and succeeds.
func TestCodeSendReportsAFailedSend(t *testing.T) {
	username_test_setup(t)
	setup_settings_test_schema()
	setting_set("signup_enabled", "true")
	setting_set("email_from", "noreply@mochi-os.org")
	email_closed_relay(t)

	if reason := code_send("bob@mochi-os.org", nil); reason != "unable_to_send" {
		t.Errorf("THE POINT: a code the mail server refused answered %q, want unable_to_send", reason)
	}
	if count := db_open("db/sessions.db").integer("select count(*) from codes where username='bob@mochi-os.org'"); count != 0 {
		t.Errorf("THE POINT: %d unsent code(s) kept", count)
	}
	if reason := code_send("alice@example.com", nil); reason != "" {
		t.Errorf("a suppressed address answered %q, want success", reason)
	}
	if count := db_open("db/sessions.db").integer("select count(*) from codes where username='alice@example.com'"); count != 1 {
		t.Errorf("a suppressed address kept %d code(s), want 1", count)
	}
}
