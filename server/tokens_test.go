// Mochi server: Token unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
	"slices"
	"sort"
)

// Test token generation format
func TestTokenGenerate(t *testing.T) {
	token := token_generate()

	// Should start with mochi- prefix
	if !strings.HasPrefix(token, "mochi-") {
		t.Errorf("Token should start with 'mochi-', got: %s", token)
	}

	// Should be 46 characters total (6 prefix + 40 hex)
	if len(token) != 46 {
		t.Errorf("Token should be 46 characters, got: %d", len(token))
	}

	// Generate another token - should be different
	token2 := token_generate()
	if token == token2 {
		t.Error("Two generated tokens should not be identical")
	}
}

// Test token hashing is deterministic
func TestTokenHash(t *testing.T) {
	token := "mochi-0123456789abcdef0123456789abcdef01234567"

	hash1 := token_hash(token)
	hash2 := token_hash(token)

	if hash1 != hash2 {
		t.Error("Same token should produce same hash")
	}

	// Hash should be 64 characters (SHA256 hex)
	if len(hash1) != 64 {
		t.Errorf("Hash should be 64 characters, got: %d", len(hash1))
	}
}

// Test different tokens produce different hashes
func TestTokenHashUnique(t *testing.T) {
	token1 := token_generate()
	token2 := token_generate()

	hash1 := token_hash(token1)
	hash2 := token_hash(token2)

	if hash1 == hash2 {
		t.Error("Different tokens should produce different hashes")
	}
}

// Test token hash is hex encoded
func TestTokenHashFormat(t *testing.T) {
	token := token_generate()
	hash := token_hash(token)

	for _, c := range hash {
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			t.Errorf("Hash should be lowercase hex, found character: %c", c)
		}
	}
}

// Test generating many tokens are all unique
func TestTokenGenerateUniqueness(t *testing.T) {
	tokens := make(map[string]bool)
	count := 1000

	for i := 0; i < count; i++ {
		token := token_generate()
		if tokens[token] {
			t.Errorf("Duplicate token generated: %s", token)
		}
		tokens[token] = true
	}
}

// Test token prefix is correct
func TestTokenPrefix(t *testing.T) {
	for i := 0; i < 100; i++ {
		token := token_generate()
		if !strings.HasPrefix(token, "mochi-") {
			t.Errorf("Token missing prefix: %s", token)
		}
	}
}

// Test empty token hash
func TestTokenHashEmpty(t *testing.T) {
	hash := token_hash("")
	if hash == "" {
		t.Error("Hash of empty string should not be empty")
	}
	if len(hash) != 64 {
		t.Errorf("Hash should be 64 characters, got: %d", len(hash))
	}
}

// Helper to create test database for token tests
func create_token_test_db(t *testing.T) *DB {
	t.Helper()
	test_data_directory(t)

	// Create users database with tokens table
	db := db_open("db/users.db")
	db.exec(`CREATE TABLE IF NOT EXISTS users (
		id INTEGER PRIMARY KEY,
		username TEXT NOT NULL DEFAULT ''
	)`)
	db.exec(`CREATE TABLE IF NOT EXISTS tokens (
		hash TEXT PRIMARY KEY NOT NULL,
		user INTEGER NOT NULL,
		name TEXT NOT NULL DEFAULT '',
		scopes TEXT NOT NULL DEFAULT '',
		expires TEXT NOT NULL DEFAULT '',
		created TEXT NOT NULL DEFAULT '',
		last_used TEXT NOT NULL DEFAULT '', kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')`)

	// Create a test user
	db.exec("INSERT INTO users (id, username) VALUES (1, 'testuser')")

	t.Cleanup(func() {
		db.close()
	})

	return db
}

// Test token creation in database
func TestTokenCreateInDB(t *testing.T) {
	db := create_token_test_db(t)

	token := token_generate()
	hash := token_hash(token)
	now := time.Now().Format("2006-01-02 15:04:05")

	db.exec(`INSERT INTO tokens (hash, user, name, scopes, created) VALUES (?, ?, ?, ?, ?)`,
		hash, 1, "Test Token", `["read"]`, now)

	// Verify token exists
	row, err := db.row("SELECT user, name, scopes FROM tokens WHERE hash = ?", hash)
	if err != nil {
		t.Fatalf("Failed to query token: %v", err)
	}
	if row == nil {
		t.Fatal("Token not found in database")
	}

	if row["name"] != "Test Token" {
		t.Errorf("Expected name 'Test Token', got: %v", row["name"])
	}
}

// Test token lookup by hash
func TestTokenLookupByHash(t *testing.T) {
	db := create_token_test_db(t)

	token := token_generate()
	hash := token_hash(token)

	db.exec(`INSERT INTO tokens (hash, user, name, created) VALUES (?, ?, ?, ?)`,
		hash, 1, "Lookup Test", time.Now().Format("2006-01-02 15:04:05"))

	// Lookup should work with hash
	exists, _ := db.exists("SELECT 1 FROM tokens WHERE hash = ?", hash)
	if !exists {
		t.Error("Token should exist when looking up by hash")
	}

	// Lookup with wrong hash should fail
	exists, _ = db.exists("SELECT 1 FROM tokens WHERE hash = ?", "wronghash")
	if exists {
		t.Error("Token should not exist with wrong hash")
	}
}

// Test token deletion
func TestTokenDeleteFromDB(t *testing.T) {
	db := create_token_test_db(t)

	token := token_generate()
	hash := token_hash(token)

	db.exec(`INSERT INTO tokens (hash, user, name, created) VALUES (?, ?, ?, ?)`,
		hash, 1, "Delete Test", time.Now().Format("2006-01-02 15:04:05"))

	// Verify exists
	exists, _ := db.exists("SELECT 1 FROM tokens WHERE hash = ?", hash)
	if !exists {
		t.Fatal("Token should exist before delete")
	}

	// Delete
	db.exec("DELETE FROM tokens WHERE hash = ?", hash)

	// Verify deleted
	exists, _ = db.exists("SELECT 1 FROM tokens WHERE hash = ?", hash)
	if exists {
		t.Error("Token should not exist after delete")
	}
}

// Test listing tokens for user
func TestTokenListForUser(t *testing.T) {
	db := create_token_test_db(t)

	// Create multiple tokens for user 1
	for i := 0; i < 5; i++ {
		token := token_generate()
		hash := token_hash(token)
		db.exec(`INSERT INTO tokens (hash, user, name, created) VALUES (?, ?, ?, ?)`,
			hash, 1, "Token", time.Now().Format("2006-01-02 15:04:05"))
	}

	// Create token for different user
	db.exec("INSERT INTO users (id, username) VALUES (2, 'otheruser')")
	other_token := token_generate()
	db.exec(`INSERT INTO tokens (hash, user, name, created) VALUES (?, ?, ?, ?)`,
		token_hash(other_token), 2, "Other", time.Now().Format("2006-01-02 15:04:05"))

	// Count tokens for user 1
	row, _ := db.row("SELECT COUNT(*) as count FROM tokens WHERE user = ?", 1)
	count := row["count"].(int64)
	if count != 5 {
		t.Errorf("Expected 5 tokens for user 1, got: %d", count)
	}

	// Count tokens for user 2
	row, _ = db.row("SELECT COUNT(*) as count FROM tokens WHERE user = ?", 2)
	count = row["count"].(int64)
	if count != 1 {
		t.Errorf("Expected 1 token for user 2, got: %d", count)
	}
}

// Test token scopes stored as JSON
func TestTokenScopesJSON(t *testing.T) {
	db := create_token_test_db(t)

	token := token_generate()
	hash := token_hash(token)
	scopes := `["repositories:read","repositories:write"]`

	db.exec(`INSERT INTO tokens (hash, user, name, scopes, created) VALUES (?, ?, ?, ?, ?)`,
		hash, 1, "Scoped Token", scopes, time.Now().Format("2006-01-02 15:04:05"))

	row, _ := db.row("SELECT scopes FROM tokens WHERE hash = ?", hash)
	if row["scopes"] != scopes {
		t.Errorf("Expected scopes %q, got: %v", scopes, row["scopes"])
	}
}

// Test token last_used update
func TestTokenLastUsedUpdate(t *testing.T) {
	db := create_token_test_db(t)

	token := token_generate()
	hash := token_hash(token)

	db.exec(`INSERT INTO tokens (hash, user, name, created, last_used) VALUES (?, ?, ?, ?, '')`,
		hash, 1, "Usage Test", time.Now().Format("2006-01-02 15:04:05"))

	// Check last_used is empty
	row, _ := db.row("SELECT last_used FROM tokens WHERE hash = ?", hash)
	if row["last_used"] != "" {
		t.Error("last_used should be empty initially")
	}

	// Update last_used
	now := time.Now().Format("2006-01-02 15:04:05")
	db.exec("UPDATE tokens SET last_used = ? WHERE hash = ?", now, hash)

	// Verify update
	row, _ = db.row("SELECT last_used FROM tokens WHERE hash = ?", hash)
	if row["last_used"] != now {
		t.Errorf("last_used should be %q, got: %v", now, row["last_used"])
	}
}

// Test cascade delete when user is deleted
func TestTokenCascadeDelete(t *testing.T) {
	db := create_token_test_db(t)

	// Need to recreate with foreign key support
	db.exec("DROP TABLE tokens")
	db.exec(`CREATE TABLE tokens (
		hash TEXT PRIMARY KEY NOT NULL,
		user INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
		name TEXT NOT NULL DEFAULT '',
		scopes TEXT NOT NULL DEFAULT '',
		expires TEXT NOT NULL DEFAULT '',
		created TEXT NOT NULL DEFAULT '',
		last_used TEXT NOT NULL DEFAULT '', kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default ''
	)`)
	db.exec("PRAGMA foreign_keys = ON")

	token := token_generate()
	hash := token_hash(token)
	db.exec(`INSERT INTO tokens (hash, user, name, created) VALUES (?, ?, ?, ?)`,
		hash, 1, "Cascade Test", time.Now().Format("2006-01-02 15:04:05"))

	// Verify token exists
	exists, _ := db.exists("SELECT 1 FROM tokens WHERE hash = ?", hash)
	if !exists {
		t.Fatal("Token should exist before user delete")
	}

	// Delete user
	db.exec("DELETE FROM users WHERE id = 1")

	// Token should be deleted via cascade
	exists, _ = db.exists("SELECT 1 FROM tokens WHERE hash = ?", hash)
	if exists {
		t.Error("Token should be deleted when user is deleted (cascade)")
	}
}

// TestTokenDeleteByTokenStringAndAppScope verifies mochi.token.delete accepts
// the token itself (not only its hash) — so an app that kept only the token
// string can revoke it — and that the delete stays scoped to the owning app.
func TestTokenDeleteByTokenStringAndAppScope(t *testing.T) {
	test_data_directory(t)

	db := db_open("db/users.db")
	db.exec(`create table tokens (hash text primary key, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null default 0, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')`)
	db_open("db/sessions.db").exec(`create table accesses (hash text primary key, user text not null, used integer not null default 0)`)

	// token_create returns the token STRING (not the hash), stamped app="feeds".
	token := token_create("u1", "feeds", "rss", []string{"rss"}, 0, ":feed/rss", "e1")
	if token == "" || token_lookup(token) == nil {
		t.Fatal("token_create/lookup failed")
	}

	user := &User{UID: "u1"}
	del := sl.NewBuiltin("mochi.token.delete", api_token_delete)

	// A different app must NOT be able to delete it, even holding the token.
	thread_forums := &sl.Thread{Name: "test"}
	thread_forums.SetLocal("user", user)
	thread_forums.SetLocal("app", &App{id: "forums"})
	_, _ = api_token_delete(thread_forums, del, sl.Tuple{sl.String(token)}, nil)
	if token_lookup(token) == nil {
		t.Fatal("forums must not be able to delete feeds' token")
	}

	// The owning app deletes it by the token STRING (the new behaviour).
	thread_feeds := &sl.Thread{Name: "test"}
	thread_feeds.SetLocal("user", user)
	thread_feeds.SetLocal("app", &App{id: "feeds"})
	res, err := api_token_delete(thread_feeds, del, sl.Tuple{sl.String(token)}, nil)
	if err != nil {
		t.Fatalf("delete by token string failed: %v", err)
	}
	if res != sl.True {
		t.Errorf("expected True, got %v", res)
	}
	if token_lookup(token) != nil {
		t.Error("token should be gone after delete-by-string")
	}
}

// A bound token names one entity, but the identifier the URL carries for that
// entity depends on which server is serving it: the creating server resolves
// the entity and knows both its id and its fingerprint, while a subscriber's
// server hosts no entity row and has only the identifier in the URL. The
// binding is on the entity, not on the spelling.
func TestTokenAllowsMatchesEitherEntityIdentifier(t *testing.T) {
	const id = "12YjV6g3x8Q5xiuXBRargzCPqUdVgfj51rWNdJSF4DUiPcPyCM2"
	const fingerprint = "muPqTTtBc"

	cases := []struct {
		name        string
		token       *Token
		route       string
		entity      string
		fingerprint string
		allowed     bool
	}{
		{"bound to the id, route resolved the entity",
			&Token{Action: ":forum/rss", Entity: id}, ":forum/rss", id, fingerprint, true},
		{"bound to the fingerprint, route resolved the entity",
			&Token{Action: ":forum/rss", Entity: fingerprint}, ":forum/rss", id, fingerprint, true},
		{"bound to the fingerprint, entity not hosted here",
			&Token{Action: ":forum/rss", Entity: fingerprint}, ":forum/rss", fingerprint, fingerprint, true},
		{"bound to the id, entity not hosted here so only the URL's fingerprint is known",
			&Token{Action: ":forum/rss", Entity: id}, ":forum/rss", fingerprint, fingerprint, false},
		{"bound to a different entity",
			&Token{Action: ":forum/rss", Entity: "1AnotherEntityEntirely"}, ":forum/rss", id, fingerprint, false},
		{"right entity, wrong action",
			&Token{Action: ":forum/-/delete", Entity: id}, ":forum/rss", id, fingerprint, false},
		{"class-level token on its class-level route",
			&Token{Action: "rss", Entity: ""}, "rss", "", "", true},
		{"class-level token must not reach an entity route",
			&Token{Action: "rss", Entity: ""}, ":forum/rss", id, fingerprint, false},
		{"an unbound token authenticates anywhere in the app",
			&Token{Action: "", Entity: ""}, ":forum/rss", id, fingerprint, true},
		{"a nil token is never allowed",
			nil, ":forum/rss", id, fingerprint, false},
	}

	for _, c := range cases {
		if got := token_allows(c.token, c.route, c.entity, c.fingerprint); got != c.allowed {
			t.Errorf("%s: allowed=%v, want %v", c.name, got, c.allowed)
		}
	}
}

// A credential that travelled in a URL - an RSS token, or the asset JWT a page
// puts in an image address - reads and nothing else, and must not mint or
// revoke the tokens that outlive it: a copied image address would otherwise
// become a permanent credential.
func TestTokenCreateAndDeleteRefuseACarriedCredential(t *testing.T) {
	test_data_directory(t)
	db := db_open("db/users.db")
	db.exec(`create table tokens (hash text primary key, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null default 0, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')`)
	db_open("db/sessions.db").exec(`create table accesses (hash text primary key, user text not null, used integer not null default 0)`)
	app := &App{id: "people"}
	app.internal = &AppVersion{app: app}
	user := &User{UID: "u1"}
	existing := token_create("u1", "people", "iPad", []string{"dav"}, 0, "carddav/*path", "")

	thread := func(carried bool) *sl.Thread {
		th := &sl.Thread{Name: "test"}
		th.SetLocal("user", user)
		th.SetLocal("app", app)
		if carried {
			th.SetLocal("carried", true)
		}
		return th
	}
	create := sl.NewBuiltin("mochi.token.create", api_token_create)
	del := sl.NewBuiltin("mochi.token.delete", api_token_delete)

	if _, err := api_token_create(thread(true), create, sl.Tuple{sl.String("x"), sl.NewList([]sl.Value{sl.String("dav")})}, nil); err == nil {
		t.Fatal("a carried credential minted a token")
	}
	if _, err := api_token_delete(thread(true), del, sl.Tuple{sl.String(existing)}, nil); err == nil {
		t.Fatal("a carried credential deleted a token")
	}
	if token_lookup(existing) == nil {
		t.Fatal("the token is gone")
	}
	if value, err := api_token_create(thread(false), create, sl.Tuple{sl.String("y"), sl.NewList([]sl.Value{sl.String("dav")})}, nil); err != nil || !strings.HasPrefix(string(value.(sl.String)), "mochi-") {
		t.Fatalf("an ordinary request could not mint a token: %v %v", value, err)
	}
}

// TestTokenListAndDeleteShareDeviceCredentials: a device credential (the dav
// scope) is shared by the apps that serve DAV, so mochi.token.list("dav")
// lists the user's from every app and either app may delete one; an app's
// plain listing, and a token of another scope, stay the app's own. The apps
// are Starlark apps holding tokens/create, as people and calendars do, and
// not user/sessions/write, under which the Sessions page revokes any app's.
func TestTokenListAndDeleteShareDeviceCredentials(t *testing.T) {
	dav_auth_env(t)
	user := user_by_uid("u-dav")
	if user == nil {
		t.Fatal("no test user")
	}
	phone := token_create("u-dav", "people", "phone", []string{"dav"}, 0, "carddav/*path", "")
	tablet := token_create("u-dav", "calendars", "tablet", []string{"dav"}, 0, "caldav/*path", "")
	ics := token_create("u-dav", "calendars", "ics", []string{"ics"}, 0, ":calendar/calendar.ics", "c1")
	for _, app := range []string{"people", "calendars"} {
		if err := permission_grant(user, app, "tokens/create"); err != nil {
			t.Fatal(err)
		}
	}
	thread := func(app string) *sl.Thread {
		thread := &sl.Thread{}
		thread.SetLocal("user", user)
		thread.SetLocal("app", &App{id: app})
		return thread
	}
	list := sl.NewBuiltin("mochi.token.list", api_token_list)
	names := func(out sl.Value) []string {
		var names []string
		for _, row := range sl_decode(out).([]any) {
			names = append(names, row.(map[string]any)["name"].(string))
		}
		sort.Strings(names)
		return names
	}

	out, err := api_token_list(thread("people"), list, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(out); !slices.Equal(got, []string{"phone"}) {
		t.Errorf("people's own tokens = %v", got)
	}
	out, err = api_token_list(thread("people"), list, sl.Tuple{sl.String("dav")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(out); !slices.Equal(got, []string{"phone", "tablet"}) {
		t.Errorf("the device credentials from people = %v, want phone and tablet", got)
	}
	out, err = api_token_list(thread("calendars"), list, sl.Tuple{sl.String("dav")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := names(out); !slices.Equal(got, []string{"phone", "tablet"}) {
		t.Errorf("the device credentials from calendars = %v, want phone and tablet", got)
	}

	del := sl.NewBuiltin("mochi.token.delete", api_token_delete)
	if _, err := api_token_delete(thread("people"), del, sl.Tuple{sl.String(ics)}, nil); err == nil {
		t.Error("people deleted calendars' ICS token")
	}
	if out, err := api_token_delete(thread("people"), del, sl.Tuple{sl.String(tablet)}, nil); err != nil || out != sl.True {
		t.Errorf("people revoking the tablet's credential: %v, %v", out, err)
	}
	if token_lookup(tablet) != nil {
		t.Error("the tablet's credential survived")
	}
	if token_lookup(phone) == nil || token_lookup(ics) == nil {
		t.Error("the other tokens did not survive")
	}
}

// TestTokensSweep: the hourly sweep deletes the sign-ins that have ended,
// with their records of use: a Bluesky app's session abandoned past what its
// refresh token lasts, and one with no refresh token once it expired. A
// session whose refresh token can still renew it stays, as does every
// sign-in that never expires, an app's own token and a minted password.
func TestTokensSweep(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	users, sessions := db_open("db/users.db"), db_open("db/sessions.db")
	abandoned, _ := xrpc_signin(t, alice)
	renewable, _ := xrpc_signin(t, alice)
	live, _ := xrpc_signin(t, alice)
	users.exec("update tokens set created=?, expires=? where hash=?", now()-xrpc_refresh_lifetime-xrpc_access_lifetime-60, now()-xrpc_refresh_lifetime-60, token_hash(abandoned))
	sessions.exec("update accesses set used=? where hash=?", now()-xrpc_refresh_lifetime-60, token_hash(abandoned))
	users.exec("update tokens set expires=? where hash=?", now()-86400, token_hash(renewable))
	row := func(name string, expires int64, refresh string, kind string) string {
		hash := token_hash(name)
		users.exec("insert into tokens (hash, user, app, name, scopes, created, expires, kind, account, network, refresh) values (?, ?, '', ?, '[]', ?, ?, ?, 'b1', 'bluesky', ?)", hash, alice.UID, name, now()-200*86400, expires, kind, refresh)
		sessions.exec("insert into accesses (hash, user, used) values (?, ?, ?)", hash, alice.UID, now()-200*86400)
		return hash
	}
	expired := row("lemmy-expired", now()-1, "", token_signin)
	lasting := row("fediverse-lasting", 0, "", token_signin)
	refreshing := row("matrix-lasting", 0, token_hash("refresh"), token_signin)
	current := row("lemmy-current", now()+600, "", token_signin)
	own := row("app-expired", now()-86400, "", "")
	password := row("password", 0, "", token_password)
	var made Token
	users.scan(&made, "select password from tokens where hash=?", token_hash(abandoned))

	tokens_sweep()
	held := func(hash string) bool {
		found, _ := users.exists("select 1 from tokens where hash=?", hash)
		return found
	}
	used := func(hash string) bool {
		found, _ := sessions.exists("select 1 from accesses where hash=?", hash)
		return found
	}
	for name, hash := range map[string]string{"an abandoned session": token_hash(abandoned), "an expired sign-in with no refresh token": expired} {
		if held(hash) || used(hash) {
			t.Errorf("THE POINT: %s outlived the sweep (row %v, use %v)", name, held(hash), used(hash))
		}
	}
	for name, hash := range map[string]string{"a session its refresh token can renew": token_hash(renewable), "a live session": token_hash(live), "a sign-in that never expires": lasting, "a sign-in with a refresh token that never expires": refreshing, "an unexpired sign-in": current, "an app's own token": own, "a minted password": password} {
		if !held(hash) || !used(hash) {
			t.Errorf("%s was swept (row %v, use %v)", name, held(hash), used(hash))
		}
	}
	if made.Password == "" || !held(made.Password) {
		t.Errorf("the password an abandoned session was made with went with it: %q", made.Password)
	}
}

// TestTokensSuspensionHeld: a suspension holds the rest of each sign-in a
// refresh token renews where it was, and its lifting goes on from there: one
// that had rested all but a day of its life before the suspension has that
// day left after it, not a life anew, also where the suspension is lifted
// once the account's purge has come. A listing meanwhile shows no time for
// it. One whose user was suspended by a core that held nothing rests as long
// as it has once the suspension is lifted, and lapses.
func TestTokensSuspensionHeld(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	t.Cleanup(func() {
		xmpp_shown_lock.Lock()
		delete(xmpp_returning, alice.UID)
		xmpp_shown_lock.Unlock()
	})
	users, sessions := db_open("db/users.db"), db_open("db/sessions.db")
	refresh := max(signin_refresh_lifetime, int64(xrpc_refresh_lifetime))
	day := int64(86400)
	created := now() - 200*day
	sign := func(name string, used int64) string {
		hash := token_hash(name)
		users.exec("insert into tokens (hash, user, app, name, scopes, created, expires, kind, account, network, refresh) values (?, ?, '', ?, '[]', ?, ?, ?, 'b1', 'bluesky', ?)", hash, alice.UID, name, created, now()-150*day, token_signin, token_hash("refresh-"+name))
		sessions.exec("insert into accesses (hash, user, used) values (?, ?, ?)", hash, alice.UID, used)
		return hash
	}
	near := sign("near", now()-refresh+day)
	rested, _ := token_idle(near, created)

	user_suspend(alice.UID)
	for _, row := range token_list_kind(alice, token_signin) {
		if used, _ := row["used"].(int64); used < 0 {
			t.Errorf("THE POINT: a held sign-in listed as last used at %d", used)
		}
	}
	// The suspension lasts three seconds, which the rest does not count: the
	// clock counts whole seconds as the rest is held, lifted and read, two at
	// most between them.
	time.Sleep(3100 * time.Millisecond)
	user_activate(alice.UID)
	if idle, _ := token_idle(near, created); idle < rested || idle > rested+2 {
		t.Errorf("THE POINT: a sign-in rested %d seconds before the suspension has rested %d after it", rested, idle)
	}
	tokens_sweep()
	if found, _ := users.exists("select 1 from tokens where hash=?", near); !found {
		t.Error("CONTROL: the sweep ended a sign-in within its life")
	}

	// Lifted once the purge has come, which shows and resumes nothing of an
	// account being deleted: the rest goes on all the same, not held for
	// good.
	if found, _ := users.exists("select 1 from pragma_table_info('users') where name='purge'"); !found {
		users.exec("alter table users add column purge integer not null default 0")
	}
	user_suspend(alice.UID)
	users.exec("update users set status='closing', purge=? where uid=?", now()-1, alice.UID)
	user_activate(alice.UID)
	if used := token_used(near); used <= 0 || now()-used < rested || now()-used > rested+60 {
		t.Errorf("THE POINT: a sign-in's rest held by a suspension lifted once the purge came: used %d, rested %d before", used, rested)
	}
	users.exec("update users set status='active', purge=0 where uid=?", alice.UID)

	// Suspended as a core that held nothing suspended them.
	old := sign("old", now()-refresh-day)
	users.exec("update users set suspended=1 where uid=?", alice.UID)
	user_activate(alice.UID)
	if idle, _ := token_idle(old, created); idle <= refresh {
		t.Errorf("THE POINT: a sign-in rested past its life through an earlier core's suspension rested %d seconds once it was lifted", idle)
	}
	tokens_sweep()
	if found, _ := users.exists("select 1 from tokens where hash=?", old); found {
		t.Error("THE POINT: a sign-in rested past its life through an earlier core's suspension outlived the sweep")
	}
}

// TestXrpcDeleteSession: a session an app signs out of goes with its record
// of use, by its access token or its refresh token.
func TestXrpcDeleteSession(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	sessions := db_open("db/sessions.db")
	for _, by := range []string{"access", "refresh"} {
		access, refresh := xrpc_signin(t, alice)
		token := access
		if by == "refresh" {
			token = refresh
		}
		if w, _ := xrpc_call(t, "POST", "com.atproto.server.deleteSession", token, nil, nil); w.Code != http.StatusOK {
			t.Fatalf("deleteSession = %d", w.Code)
		}
		if found, _ := db_open("db/users.db").exists("select 1 from tokens where hash=?", token_hash(access)); found {
			t.Errorf("deleted by its %s token, the session is held", by)
		}
		if found, _ := sessions.exists("select 1 from accesses where hash=?", token_hash(access)); found {
			t.Errorf("THE POINT: deleted by its %s token, the session's record of use is kept", by)
		}
	}
}

// TestTokensUseUnread: the sweep, and a suspension's holding of each
// sign-in's rest, keep a sign-in whose last use cannot be read rather than
// judge its rest from when it was made, which may be long before it was last
// used: one whose suspension has been lifted, say, its rest held through it.
func TestTokensUseUnread(t *testing.T) {
	alice, _, _, _ := create_xrpc_test_env(t)
	users, sessions := db_open("db/users.db"), db_open("db/sessions.db")
	day := int64(86400)
	// A sign-in made long ago, its access token expired long ago, and used a
	// day ago.
	sign := func(name string) string {
		hash := token_hash(name)
		users.exec("insert into tokens (hash, user, app, name, scopes, created, expires, kind, account, network, refresh) values (?, ?, '', ?, '[]', ?, ?, ?, 'b1', 'bluesky', ?)", hash, alice.UID, name, now()-200*day, now()-150*day, token_signin, token_hash("refresh-"+name))
		sessions.exec("insert into accesses (hash, user, used) values (?, ?, ?)", hash, alice.UID, now()-day)
		return hash
	}
	kept := func(hash string) bool {
		found, _ := users.exists("select 1 from tokens where hash=?", hash)
		return found
	}
	// A panic, as a write that fails raises, is the step's own end.
	run := func(step func()) {
		defer func() { recover() }()
		step()
	}
	var signed []string
	for _, step := range []struct {
		what string
		run  func()
	}{
		{"the sweep", tokens_sweep},
		{"a suspension's holding of its rest", func() { tokens_lapsed(alice.UID) }},
	} {
		hash := sign(step.what)
		signed = append(signed, hash)
		sessions.exec("alter table accesses rename to accesses_held")
		run(step.run)
		sessions.exec("alter table accesses_held rename to accesses")
		if !kept(hash) {
			t.Errorf("THE POINT: %s ended a sign-in whose last use could not be read", step.what)
		}
	}
	tokens_sweep()
	for _, hash := range signed {
		if !kept(hash) {
			t.Error("CONTROL: the sweep ended a sign-in used a day ago")
		}
	}
}

// TestTokenDeleteRefusedWrite: a delete the database refuses answers false
// and leaves the token, without panicking, as the hourly sweep calls it on a
// goroutine of its own; once the write goes through it answers true.
func TestTokenDeleteRefusedWrite(t *testing.T) {
	db := create_token_test_db(t)
	hash := token_hash(token_generate())
	db.exec("insert into tokens (hash, user, name, created) values (?, 1, 'Refused', '')", hash)
	db.exec("create trigger refuse before delete on tokens begin select raise(fail, 'refused'); end")
	deleted := func() (answer bool, failure any) {
		defer func() { failure = recover() }()
		return token_delete(hash), nil
	}
	if answer, failure := deleted(); failure != nil || answer {
		t.Fatalf("THE POINT: a refused delete answered %v, panic %v", answer, failure)
	}
	if exists, _ := db.exists("select 1 from tokens where hash=?", hash); !exists {
		t.Error("the token went although its delete was refused")
	}
	db.exec("drop trigger refuse")
	if answer, failure := deleted(); failure != nil || !answer {
		t.Errorf("CONTROL: a delete that goes through answered %v, panic %v", answer, failure)
	}
}
