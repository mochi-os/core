// Mochi server: databases are laid and changed only by their versioned steps.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/ed25519"
	"crypto/sha1"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
	sl "go.starlark.net/starlark"
	"mellium.im/sasl"
)

// versioning_has reports whether a database holds a table or index of a name.
func versioning_has(db *DB, name string) bool {
	found, _ := db.exists("select 1 from sqlite_master where name=?", name)
	return found
}

// versioning_column reports whether a table has a column.
func versioning_column(db *DB, table, column string) bool {
	found, _ := db.exists("select 1 from pragma_table_info(?) where name=?", table, column)
	return found
}

// TestOpenersLayNothing: opening the server-wide databases makes no table; a
// fresh install's db_create and the numbered steps lay them.
func TestOpenersLayNothing(t *testing.T) {
	test_bare_directory(t)
	for name, db := range map[string]*DB{
		"networks.db": networks_database(),
		"apps.db":     db_apps(),
	} {
		if count := db.integer("select count(*) from sqlite_master"); count != 0 {
			t.Errorf("THE POINT: opening %s laid %d schema objects", name, count)
		}
	}
}

// TestFreshInstallLaysTheNetworkDatabases: db_create lays the databases whose
// openers used to lay them, as they are now, and records the current schema.
func TestFreshInstallLaysTheNetworkDatabases(t *testing.T) {
	test_bare_directory(t)
	db_create()
	if schema := atoi(setting_get("schema", ""), 0); schema != schema_version {
		t.Errorf("a fresh install records schema %d, want %d", schema, schema_version)
	}
	networks := networks_database()
	for _, name := range []string{"deliveries", "actors", "identities", "firehose", "websub", "webmentions", "reports", "pictrs", "copies", "operations", "heads"} {
		if !versioning_has(networks, name) {
			t.Errorf("THE POINT: a fresh networks.db has no %s", name)
		}
	}
	if !versioning_column(networks, "deliveries", "address") {
		t.Error("a fresh deliveries table has no address")
	}
	// The Matrix and XMPP engines' tables are networks.db's, and neither has
	// a file of its own.
	for _, name := range []string{"outbox", "rooms", "events", "devices", "messages", "changes", "stream", "presence", "media", "standins", "pushers", "sent"} {
		if !versioning_has(networks, name) {
			t.Errorf("THE POINT: a fresh networks.db has no Matrix %s", name)
		}
	}
	// What the client interface keeps of one account is its owner's.
	for _, name := range []string{"settings", "rules", "notifications", "filters", "directs", "pending", "notices"} {
		if versioning_has(networks, name) {
			t.Errorf("THE POINT: a fresh networks.db lays Matrix %s, which is each owner's own", name)
		}
	}
	if versioning_column(networks, "pushers", "body") {
		t.Error("THE POINT: a fresh networks.db keeps pushers' bodies, not only their apps and keys")
	}
	if !versioning_column(networks, "outbox", "origin") || !versioning_column(networks, "changes", "gone") {
		t.Error("a fresh networks.db lacks outbox.origin or changes.gone")
	}
	if !versioning_column(networks, "events", "ts") || !versioning_has(networks, "events_time") || !versioning_has(networks, "relations") || !versioning_has(networks, "relations_target") || !versioning_has(networks, "relations_room") {
		t.Error("THE POINT: a fresh networks.db lacks the events' times or their relations")
	}
	if versioning_has(networks, "data") {
		t.Error("THE POINT: a fresh networks.db lays the key store's data table, which nothing reads")
	}
	for _, name := range []string{"conferences", "uploads", "chatlog_archive"} {
		if !versioning_has(networks, name) {
			t.Errorf("THE POINT: a fresh networks.db has no XMPP %s", name)
		}
	}
	for _, name := range []string{"roster", "offline", "seen"} {
		if versioning_has(networks, name) {
			t.Errorf("THE POINT: a fresh networks.db lays %s, which is each user's own", name)
		}
	}
	for _, name := range []string{"matrix.db", "xmpp.db"} {
		if file_exists(filepath.Join(data_dir, "db", name)) {
			t.Errorf("THE POINT: a fresh install lays %s", name)
		}
	}
	if !versioning_has(db_open("db/world.db"), "worlds") {
		t.Error("THE POINT: a fresh world.db has no worlds table")
	}
	if !versioning_has(db_apps(), "classes") {
		t.Error("a fresh apps.db has no classes table")
	}
}

// TestSchema18BringsAnInstallUp: an install at schema 17, whose openers laid
// their tables as they were then, is brought to the current schema once by
// db_upgrade_18: the columns its openers added, the stream rebuild, the legacy
// table dropped, the client interface's backfill, the databases it never had,
// and the commit-hook log left in an app's data database.
func TestSchema18BringsAnInstallUp(t *testing.T) {
	directory := test_bare_directory(t)
	settings := db_open("db/settings.db")
	settings.exec("create table settings ( name text not null primary key, value text not null )")
	settings.exec("insert into settings ( name, value ) values ( 'schema', '17' )")

	networks := networks_database()
	networks.exec("create table deliveries (id text not null primary key, user text not null, account text not null, network text not null, inbox text not null, host text not null, body text not null, attempts integer not null default 0, next integer not null, claimed integer not null default 0, created integer not null)")
	networks.exec("create table firehose (sequence integer primary key, did text not null, kind text not null, body blob not null, created integer not null)")
	networks.exec("insert into firehose (sequence, did, kind, body, created) values (7, 'did:plc:a', 'commit', x'00', 1)")
	networks.exec("create table received (id text not null primary key, created integer not null)")

	matrix := networks
	matrix.exec("create table outbox (id integer primary key autoincrement, destination text not null, kind text not null, body text not null, created integer not null)")
	matrix.exec("create table changes (id integer primary key autoincrement, user text not null, viewer text not null default '', created integer not null)")
	rooms_tables(matrix)
	matrix.exec("insert into events (id, room, type, key, sender, depth, body, received) values ('$a', '!r', 'm.room.message', null, '@x:y', 1, '{}', 1)")
	matrix.exec("create table data (user text not null, type text not null, content text not null, primary key (user, type))")
	matrix.exec("insert into data (user, type, content) values ('@a:b', 'm.secret', '{}')")
	// @a:b is u1's hosted account, whose data schema 25 moves into u1's own
	// networks.db.
	users := db_open("db/users.db")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active')")
	users.exec("create table entities (id text not null primary key, private text not null default '', fingerprint text not null default '', user text not null, parent text not null default '', class text not null default '', name text not null default '', privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	users.exec("insert into users (uid, username) values ('u1', 'a@b')")
	users.exec("insert into entities (id, fingerprint, user, class, name) values ('e-u1', 'fp-u1abc', 'u1', 'person', 'A')")
	// The handle registry, as every install since step 12 has it.
	db_upgrade_12()
	// The tokens, as every install since step 15 has them.
	users.exec("create table tokens (hash text primary key not null, user text not null references users(uid) on delete cascade, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '')")
	networks.exec("create table actors (id text not null primary key, user text not null, domain text not null, handle text not null, network text not null, created integer not null, deleted integer not null default 0, key text not null default '')")
	networks.exec("insert into actors (id, user, domain, handle, network, created) values ('m-a', 'u1', 'b', 'a', 'matrix', 1)")

	app := filepath.Join(directory, "users", "u1", "feeds", "db")
	if err := os.MkdirAll(app, 0755); err != nil {
		t.Fatal(err)
	}
	data := db_open("users/u1/feeds/db/feeds.db")
	data.exec("create table _commit_log (id integer primary key)")
	data.exec("create table posts (id text)")
	// One no handle holds when the walk reaches it, which the walk must close.
	db_open("users/u2/chat/db/chat.db").exec("create table _commit_log (id integer primary key)")
	db_purge_prefix(filepath.Join("users", "u2"))

	db_upgrade()

	if db_cached(filepath.Join(directory, "users", "u2", "chat", "db", "chat.db")) {
		t.Error("THE POINT: the walk over the apps' data databases left one open")
	}
	if versioning_has(db_open("users/u2/chat/db/chat.db"), "_commit_log") {
		t.Error("the commit-hook log survived in a database the walk opened itself")
	}

	if schema := atoi(setting_get("schema", ""), 0); schema != schema_version {
		t.Fatalf("schema after the upgrade is %d, want %d", schema, schema_version)
	}
	if !versioning_column(networks, "deliveries", "address") {
		t.Error("THE POINT: deliveries did not gain address")
	}
	if !versioning_column(users, "tokens", "password") {
		t.Error("THE POINT: tokens did not gain password")
	}
	if versioning_has(networks, "received") {
		t.Error("the server-wide received table survived")
	}
	row, _ := networks.row("select sql from sqlite_master where name='firehose'")
	if !strings.Contains(strings.ToLower(row_string(row, "sql")), "autoincrement") {
		t.Error("THE POINT: the stream table was not rebuilt with AUTOINCREMENT")
	}
	if networks.integer("select count(*) from firehose where sequence=7") != 1 {
		t.Error("the rebuild lost the stream's events")
	}
	if !versioning_has(networks, "actors") || !versioning_has(networks, "pictrs") {
		t.Error("THE POINT: networks.db's newer tables were not laid")
	}
	if !versioning_column(matrix, "outbox", "origin") || !versioning_column(matrix, "changes", "gone") {
		t.Error("THE POINT: the Matrix tables did not gain outbox.origin and changes.gone")
	}
	if matrix.integer("select count(*) from stream where event='$a'") != 1 {
		t.Error("THE POINT: the rooms' timelines were not taken into the client order")
	}
	owner := user_by_uid("u1")
	if owner == nil {
		t.Fatal("the account's owner did not load")
	}
	if db_user_brief(owner, "networks").integer("select count(*) from settings where user='@a:b' and type='m.secret'") != 1 {
		t.Error("THE POINT: the key store's account data was not copied into settings, and on into its owner's networks.db")
	}
	if versioning_has(matrix, "settings") {
		t.Error("THE POINT: the server-wide settings table outlived the move into the owners' networks.db")
	}
	if !versioning_has(networks, "conferences") || !versioning_has(db_open("db/world.db"), "worlds") {
		t.Error("THE POINT: the XMPP tables and world.db were not laid")
	}
	if versioning_has(data, "_commit_log") {
		t.Error("THE POINT: the old commit-hook log survived in the app's data database")
	}
	if !versioning_has(data, "posts") {
		t.Error("the app's own table went with the commit-hook log")
	}
}

// TestMatrixClientTablesMoveToTheirOwners: schema 25 moves what the Matrix
// client interface kept of each hosted account in the server's networks.db
// into its owner's - a suspended owner's too - with filters as sieves, and
// each owner's positions going on from the server's so no client's token goes
// back. The server keeps only pushers' apps and keys and what other servers'
// senders and the chat bridge sent; the rows of an account gone, or of a user
// gone, are dropped.
func TestMatrixClientTablesMoveToTheirOwners(t *testing.T) {
	test_bare_directory(t)
	networks := networks_database()
	networks_create(networks)
	db_upgrade_18_federation(networks)
	users := db_open("db/users.db")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active')")
	users.exec("insert into users (uid, username, status) values ('u-alice', 'alice@example.com', 'active'), ('u-sus', 'sus@example.com', 'suspended'), ('u-bob', 'bob@example.com', 'active'), ('u-carol', 'carol@example.com', 'active'), ('u-dave', 'dave@example.com', 'active')")
	db_upgrade_12()
	// The suspended owner's actor went at a start before (actors_rebuild);
	// their account and handle are theirs still. The taken address's actor
	// still names alice, though its handle and account are now bob's.
	for _, actor := range [][]any{{"m-alice", "u-alice", "alice", 0}, {"m-old", "u-alice", "old", 1}, {"m-ghost", "u-ghost", "ghost", 0}, {"m-stale", "u-alice", "taken", 0}} {
		networks.exec("insert into actors (id, user, domain, handle, network, created, deleted) values (?, ?, 'example.com', ?, 'matrix', 1, ?)", actor...)
	}
	for _, owner := range [][]string{{"u-sus", "m-sus", "sus"}, {"u-bob", "m-taken", "taken"}, {"u-dave", "m-dave", "dave"}} {
		users.exec("insert into handles (domain, name, user, created) values ('example.com', ?, ?, 1)", owner[2], owner[0])
		own := db_open("users/" + owner[0] + "/user.db")
		own.exec("create table if not exists accounts (id text not null primary key, type text not null, data text not null default '')")
		own.exec("insert into accounts (id, type, data) values (?, 'matrix', ?)", owner[1], `{"hosted":true,"domain":"example.com","handle":"`+owner[2]+`"}`)
	}
	for _, address := range []string{"@alice:example.com", "@old:example.com", "@sus:example.com", "@ghost:example.com", "@taken:example.com"} {
		networks.exec("insert into settings (user, type, content) values (?, 'm.direct', '{}')", address)
		networks.exec("insert into rules (user, kind, id, body) values (?, 'override', 'mine', '{}')", address)
		networks.exec("insert into pushers (user, app, key, kind, body, created) values (?, 'org.example', ?, 'http', '{}', 1)", address, "key"+address)
	}
	networks.exec("insert into notifications (user, room, event, position, actions, created) values ('@alice:example.com', '!r:example.com', '$e', 1, '[]', 1)")
	networks.exec("insert into filters (id, user, body) values (7, '@alice:example.com', '{\"room\":{}}')")
	networks.exec("insert into directs (user, room, person) values ('@alice:example.com', '!r:example.com', '@carol:remote.example')")
	networks.exec("insert into pending (room, user, kind, created) values ('!k:remote.example', '@alice:example.com', 'knock', 1)")
	networks.exec("insert into notices (user, account, room, created) values ('u-alice', 'm-alice', '!n:example.com', 1), ('u-alice', 'l-alice', '!ln:example.com', 1), ('u-bob', 'l-bob', '!lb:example.com', 1), ('u-carol', 'l-carol', '!lc:example.com', 1), ('u-ghost', 'l-ghost', '!lg:example.com', 1)")
	for _, row := range [][]string{{"m-alice", "client|PHONE|t1"}, {"@alice:example.com", "todevice|PHONE|t2"}, {"@carol:remote.example", "todevice|remote.example|m1"}, {"!bridged:example.com", "bridge|k1"}, {"@old:example.com", "todevice|PHONE|t3"}} {
		networks.exec("insert into sent (account, key, event, created) values (?, ?, '$s', 1)", row[0], row[1])
	}
	for _, table := range []string{"settings", "rules", "pending", "filters", "notifications"} {
		networks.exec("update sqlite_sequence set seq=500 where name=?", table)
	}

	db_upgrade_25()

	own := db_open("users/u-alice/networks.db")
	for table, want := range map[string]int{"settings": 1, "rules": 1, "pushers": 1, "notifications": 1, "sieves": 1, "directs": 1, "pending": 1} {
		if got := own.integer("select count(*) from " + table + " where user='@alice:example.com'"); got != want {
			t.Errorf("THE POINT: alice's networks.db holds %d of her %s rows, want %d", got, table, want)
		}
		if got := own.integer("select count(*) from " + table + " where user='@old:example.com'"); got != 0 {
			t.Errorf("THE POINT: %d %s rows of her account already gone were moved, not dropped", got, table)
		}
	}
	if own.integer("select count(*) from sieves where id=7") != 1 {
		t.Error("the filter's id, which her clients hold, did not survive the move")
	}
	if own.integer("select count(*) from notices where account='m-alice' and room='!n:example.com'") != 1 {
		t.Error("THE POINT: her notices room did not move")
	}
	if own.integer("select count(*) from notices where account='l-alice' and room='!ln:example.com'") != 1 || db_open("users/u-bob/networks.db").integer("select count(*) from notices where account='l-bob'") != 1 {
		t.Error("THE POINT: the notices rooms of linked accounts, which have no actor here, were dropped")
	}
	if db_open("users/u-carol/networks.db").integer("select count(*) from notices where account='l-carol'") != 1 {
		t.Error("THE POINT: the notices room of a user with no Matrix account here was dropped")
	}
	if db_open("users/u-dave/networks.db").integer("select coalesce((select seq from sqlite_sequence where name='settings'), 0)") < 500 {
		t.Error("THE POINT: an owner with nothing to move starts behind the server's positions, which their clients' tokens hold")
	}
	if own.integer("select count(*) from settings where user='@taken:example.com'") != 0 || db_open("users/u-bob/networks.db").integer("select count(*) from settings where user='@taken:example.com'") != 1 {
		t.Error("THE POINT: an address went by a stale actor row, not to the user whose handle and account it is")
	}
	if own.integer("select count(*) from sent where account in ('m-alice', '@alice:example.com')") != 2 {
		t.Error("THE POINT: what her clients sent, and the to-device messages she sent, did not move")
	}
	for _, table := range []string{"settings", "rules", "pending", "sieves", "notifications"} {
		if seq := own.integer("select coalesce((select seq from sqlite_sequence where name=?), 0)", table); seq < 500 {
			t.Errorf("THE POINT: her %s positions start at %d, behind the server's 500, so her clients' tokens go back", table, seq)
		}
	}
	suspended := db_open("users/u-sus/networks.db")
	if suspended.integer("select count(*) from settings where user='@sus:example.com'") != 1 {
		t.Error("THE POINT: a suspended owner whose actor went at an earlier start lost their account data")
	}
	if suspended.integer("select coalesce((select seq from sqlite_sequence where name='settings'), 0)") < 500 {
		t.Error("the suspended owner's positions start behind the server's")
	}
	for _, table := range []string{"settings", "rules", "notifications", "filters", "directs", "pending", "notices"} {
		if versioning_has(networks, table) {
			t.Errorf("THE POINT: the server's networks.db still has %s", table)
		}
	}
	if versioning_column(networks, "pushers", "body") {
		t.Error("THE POINT: the server's pushers keep more than their apps and keys")
	}
	if got := networks.integer("select count(*) from pushers"); got != 3 || networks.integer("select count(*) from pushers where user='@alice:example.com'") != 1 || networks.integer("select count(*) from pushers where user='@sus:example.com'") != 1 {
		t.Errorf("the server keeps %d pushers' keys, want alice's, bob's and the suspended owner's", got)
	}
	if got := networks.integer("select count(*) from sent"); got != 2 || networks.integer("select count(*) from sent where account in ('@carol:remote.example', '!bridged:example.com')") != 2 {
		t.Errorf("THE POINT: the server's sent holds %d rows, want only another server's sender's and the bridge's", got)
	}
}

// matrix_move_test_server lays a server at schema 24 holding one hosted
// Matrix account's client rows, alice's, in its networks.db.
func matrix_move_test_server(t *testing.T) *DB {
	t.Helper()
	test_bare_directory(t)
	networks := networks_database()
	networks_create(networks)
	db_upgrade_18_federation(networks)
	users := db_open("db/users.db")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default 'email', disabled text not null default '', status text not null default 'active')")
	users.exec("insert into users (uid, username) values ('u-alice', 'alice@example.com')")
	db_upgrade_12()
	networks.exec("insert into actors (id, user, domain, handle, network, created) values ('m-alice', 'u-alice', 'example.com', 'alice', 'matrix', 1)")
	networks.exec("insert into settings (user, type, content) values ('@alice:example.com', 'm.direct', '{}')")
	networks.exec("insert into pushers (user, app, key, kind, body, created) values ('@alice:example.com', 'org.example', 'phone', 'http', '{}', 1)")
	networks.exec("insert into sent (account, key, event, created) values ('@alice:example.com', 'todevice|PHONE|t1', '$s', 1)")
	return networks
}

// TestMatrixClientTablesMoveSurvivesAStartCutShort: a start stopped part-way
// through step 25 leaves the server's tables whole, so the next start runs
// the step again and finishes it, moving nothing twice.
func TestMatrixClientTablesMoveSurvivesAStartCutShort(t *testing.T) {
	networks := matrix_move_test_server(t)
	networks.exec("create trigger cut before delete on sent begin select raise(abort, 'cut short'); end")
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("the step finished through the cut")
			}
		}()
		db_upgrade_25()
	}()
	for _, table := range []string{"settings", "rules", "notifications", "filters", "directs", "pending", "notices"} {
		if !versioning_has(networks, table) {
			t.Errorf("THE POINT: a start cut short dropped the server's %s, so the step is never run again", table)
		}
	}
	if !versioning_column(networks, "pushers", "body") || networks.integer("select count(*) from pushers") != 1 {
		t.Error("THE POINT: a start cut short left the server's pushers half rebuilt")
	}
	networks.exec("drop trigger cut")
	db_upgrade_25()
	own := db_open("users/u-alice/networks.db")
	if own.integer("select count(*) from settings where user='@alice:example.com'") != 1 || own.integer("select count(*) from pushers") != 1 || own.integer("select count(*) from sent") != 1 {
		t.Error("the step run again did not leave alice's rows once each")
	}
	if versioning_has(networks, "settings") || networks.integer("select count(*) from pushers where app='org.example' and key='phone'") != 1 || networks.integer("select count(*) from sent") != 0 {
		t.Error("the step run again did not finish")
	}
}

// TestMatrixClientTablesMoveRefusesADamagedFile: an owner's networks.db that
// cannot take their rows stops the start, naming the file, with nothing
// dropped, so nothing is lost while the file is seen to.
func TestMatrixClientTablesMoveRefusesADamagedFile(t *testing.T) {
	networks := matrix_move_test_server(t)
	path := filepath.Join(data_dir, "users", "u-alice", "networks.db")
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(strings.Repeat("not a database ", 512)), 0600); err != nil {
		t.Fatal(err)
	}
	refused := ""
	func() {
		defer func() { refused = fmt.Sprint(recover()) }()
		db_upgrade_25()
	}()
	if !strings.Contains(refused, filepath.Join("users", "u-alice", "networks.db")) || !strings.Contains(refused, "nothing has been dropped") {
		t.Errorf("THE POINT: the start was not stopped naming the damaged file: %q", refused)
	}
	if !versioning_has(networks, "settings") || networks.integer("select count(*) from settings where user='@alice:example.com'") != 1 || !versioning_column(networks, "pushers", "body") {
		t.Error("THE POINT: alice's rows were dropped though her file could not take them")
	}
}

// TestMatrixClientTablesMoveOpensOnlyWhatItMust: an owner with nothing to
// move and no positions to carry on has no networks.db opened or made, so
// a server whose tables are empty cannot be stopped by one.
func TestMatrixClientTablesMoveOpensOnlyWhatItMust(t *testing.T) {
	networks := matrix_move_test_server(t)
	networks.exec("delete from settings")
	networks.exec("delete from pushers")
	networks.exec("delete from sent")
	networks.exec("delete from sqlite_sequence")
	db_upgrade_25()
	if file_exists(filepath.Join(data_dir, "users", "u-alice", "networks.db")) {
		t.Error("THE POINT: a networks.db was made for an owner with nothing to take")
	}
	if versioning_has(networks, "settings") {
		t.Error("the step did not finish")
	}
}

// TestUserDatabaseIsVersioned: user.db is brought to its version once, its
// legacy shapes changed then, and the changes are not made again on a later
// open; a new user's file is laid whole.
func TestUserDatabaseIsVersioned(t *testing.T) {
	test_data_directory(t)
	alice := &User{UID: "alice"}
	legacy := db_open("users/alice/user.db")
	legacy.exec("create table accounts (id integer primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null, verified integer not null default 0, enabled integer not null default 1, \"default\" text not null default '')")
	legacy.exec("insert into accounts (id, type, identifier, data, created) values (3, 'fediverse', 'alice@example.com', '{\"hosted\":true}', 1)")
	db_purge_prefix(filepath.Join("users", "alice"))

	db := db_user(alice, "user")
	if version := db.integer("pragma user_version"); version != len(db_user_steps["user"]) {
		t.Fatalf("THE POINT: user.db is at version %d, want %d", version, len(db_user_steps["user"]))
	}
	if !versioning_column(db, "accounts", "device") || !versioning_column(db, "accounts", "last_delivered") {
		t.Error("THE POINT: accounts did not gain its later columns")
	}
	if kind, _ := db.exists("select 1 from pragma_table_info('accounts') where name='id' and type='text' collate nocase"); !kind {
		t.Error("accounts ids were not moved to text")
	}
	if identifier, _ := db.row("select identifier from accounts where id='3'"); row_string(identifier, "identifier") != "@alice@example.com" {
		t.Errorf("the hosted address became %q, want @alice@example.com", row_string(identifier, "identifier"))
	}
	for _, name := range []string{"preferences", "permissions", "groups", "keys", "objects", "directory", "apps"} {
		if !versioning_has(db, name) {
			t.Errorf("user.db has no %s", name)
		}
	}
	// What is the user's on the other networks - the client interfaces'
	// tables, written on nearly every request a client makes, the activities
	// each account has taken, the XMPP accounts' rosters, queues and rooms,
	// and the hosted Bluesky repositories with the answers kept for
	// publishing under a key - is their networks.db's, never user.db's.
	networks := db_user(alice, "networks")
	for _, name := range []string{"snowflakes", "snapshots", "markers", "filters", "subscriptions", "alerts", "numbers", "seen", "roster", "offline", "pushes", "nodes", "items", "joined", "repositories", "blocks", "records", "blobs", "waiting", "imports", "requests"} {
		// user.db's blocks are the user's blocked domains (objects.go).
		if name != "blocks" && versioning_has(db, name) {
			t.Errorf("THE POINT: user.db lays %s", name)
		}
		if !versioning_has(networks, name) {
			t.Errorf("THE POINT: the user's networks.db has no %s", name)
		}
	}
	if networks.integer("pragma user_version") != len(db_user_steps["networks"]) {
		t.Error("the user's networks.db was not versioned")
	}

	// Written after the file reached its version: a later open must not
	// rewrite it, as the old open path did every time.
	db.exec("insert into accounts (id, type, identifier, data, created) values ('later', 'fediverse', 'kept@example.com', '{\"hosted\":true}', 2)")
	db_purge_prefix(filepath.Join("users", "alice"))
	again := db_user(alice, "user")
	if identifier, _ := again.row("select identifier from accounts where id='later'"); row_string(identifier, "identifier") != "kept@example.com" {
		t.Errorf("THE POINT: a later open rewrote an account: %q", row_string(identifier, "identifier"))
	}

	fresh := db_user(&User{UID: "bob"}, "user")
	if !versioning_has(fresh, "accounts") || fresh.integer("pragma user_version") != len(db_user_steps["user"]) {
		t.Error("a new user's user.db was not laid and versioned")
	}
	notifications := db_user(&User{UID: "bob"}, "notifications")
	if !versioning_has(notifications, "email_delivered") || notifications.integer("pragma user_version") != len(db_user_steps["notifications"]) {
		t.Error("notifications.db was not laid and versioned")
	}
}

// TestUserDatabaseGivesUpClientTables: a user.db laid by a 2.0.12-2.0.16
// core, as an export of one restores it, still holds the other networks'
// client tables; its next open moves their rows to the user's networks.db,
// with their ids and counters, and drops them from user.db.
func TestUserDatabaseGivesUpClientTables(t *testing.T) {
	test_data_directory(t)
	alice := &User{UID: "alice"}
	old := db_open("users/alice/user.db")
	if err := user_upgrade_1(old); err != nil {
		t.Fatal(err)
	}
	// As 2.0.16 laid them, at user.db version 1.
	for _, table := range []string{
		"create table alerts (id integer primary key autoincrement, account text not null, row text not null, event text not null default '', answer text not null, created integer not null, unique (account, row, event))",
		"create table filters (id integer primary key autoincrement, account text not null, title text not null, context text not null, action text not null default 'warn', keywords text not null default '[]', expires integer not null default 0, created integer not null)",
		"create table markers (account text not null, timeline text not null, position text not null, version integer not null default 0, updated integer not null, primary key (account, timeline))",
		"create table numbers (number integer primary key autoincrement, kind text not null, id text not null, created integer not null, unique (kind, id))",
		"create table snapshots (kind text not null, key text not null, document text not null, created integer not null, updated integer not null, primary key (kind, key))",
		"create table snowflakes (number integer primary key, kind text not null, key text not null, unique (kind, key))",
		"create table subscriptions (token text not null primary key, account text not null, endpoint text not null, auth text not null, key text not null, alerts text not null default '{}', policy text not null default 'all', standard integer not null default 0, created integer not null)",
	} {
		old.exec(table)
	}
	old.exec("insert into alerts (id, account, row, event, answer, created) values (5, 'f1', 'r5', 'e', '{\"type\":\"follow\"}', 10), (9, 'f1', 'r9', 'e', '{\"type\":\"mention\"}', 20), (12, 'f1', 'r12', 'e', '{}', 30)")
	old.exec("delete from alerts where id=12")
	old.exec("insert into filters (id, account, title, context, created) values (3, 'f1', 'No spoilers', '[\"home\"]', 1)")
	old.exec("insert into markers (account, timeline, position, updated) values ('f1', 'home', '42', 1)")
	old.exec("insert into numbers (number, kind, id, created) values (7, 'notification', 'alert:5', 10)")
	old.exec("insert into snapshots (kind, key, document, created, updated) values ('status', 'note:x', '{}', 1, 1)")
	old.exec("insert into snowflakes (number, kind, key) values (99, 'status', 'x')")
	old.exec("insert into subscriptions (token, account, endpoint, auth, key, created) values ('t', 'f1', 'https://push.example', 'a', 'k', 1)")
	old.exec("pragma user_version=1")
	db_purge_prefix(filepath.Join("users", "alice"))

	db := db_user(alice, "user")
	if version := db.integer("pragma user_version"); version != len(db_user_steps["user"]) {
		t.Fatalf("THE POINT: user.db is at version %d, want %d", version, len(db_user_steps["user"]))
	}
	networks := db_user(alice, "networks")
	for table, want := range map[string]int{"alerts": 2, "filters": 1, "markers": 1, "numbers": 1, "snapshots": 1, "snowflakes": 1, "subscriptions": 1} {
		if versioning_has(db, table) {
			t.Errorf("THE POINT: user.db still holds %s", table)
		}
		if got := networks.integer("select count(*) from " + table); got != want {
			t.Errorf("THE POINT: the user's networks.db holds %d rows of %s, want %d", got, table, want)
		}
	}
	if found, _ := networks.exists("select 1 from alerts where id=9 and row='r9' and answer like '%mention%'"); !found {
		t.Error("THE POINT: a notification did not keep its id")
	}
	if found, _ := networks.exists("select 1 from filters where id=3 and title='No spoilers'"); !found {
		t.Error("THE POINT: a filter did not keep its id")
	}
	// The counter past the removed row: a new notification is never given an
	// id a client already saw.
	networks.exec("insert into alerts (account, row, event, answer, created) values ('f1', 'new', 'e', '{}', 40)")
	if id, _ := networks.row("select id from alerts where row='new'"); row_int(id, "id") != 13 {
		t.Errorf("THE POINT: a new notification after the move is %d, want 13", row_int(id, "id"))
	}

	// A user.db laid as now is left as it is.
	fresh := db_user(&User{UID: "bob"}, "user")
	if fresh.integer("pragma user_version") != len(db_user_steps["user"]) || versioning_has(fresh, "alerts") {
		t.Error("a new user's user.db was not laid as now")
	}
}

// TestNotificationsKnowTheirPerson: a user's networks.db laid before the
// notifications kept whom they are from has each one filled in on its next
// open, as the client interface keys the person: by id, else by identity, and
// none for a notification naming no one.
func TestNotificationsKnowTheirPerson(t *testing.T) {
	test_data_directory(t)
	alice := &User{UID: "alice"}
	old := db_open("users/alice/networks.db")
	if err := networks_upgrade_1(old); err != nil {
		t.Fatal(err)
	}
	old.exec("pragma user_version=1")
	old.exec("insert into alerts (account, row, event, answer, created, number, type) values ('f1', 'a', 'e', '{\"type\":\"follow\",\"person\":{\"id\":\"https://remote.example/users/bob\"}}', 1, 1, 'follow'), ('f1', 'b', 'e', '{\"type\":\"mention\",\"person\":{\"id\":\"\",\"identity\":\"abc\"}}', 2, 2, 'mention'), ('f1', 'c', 'e', '{\"type\":\"mention\"}', 3, 3, 'mention')")
	db_purge_prefix(filepath.Join("users", "alice"))

	networks := db_user(alice, "networks")
	if version := networks.integer("pragma user_version"); version != len(db_user_steps["networks"]) {
		t.Fatalf("THE POINT: the user's networks.db is at version %d, want %d", version, len(db_user_steps["networks"]))
	}
	for row, want := range map[string]any{"a": "https://remote.example/users/bob", "b": "identity:abc", "c": nil} {
		kept, _ := networks.row("select person from alerts where row=?", row)
		if got := kept["person"]; fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("THE POINT: notification %s is from %v, want %v", row, got, want)
		}
	}
	if found, _ := networks.exists("select 1 from sqlite_master where type='index' and name='alerts_person'"); !found {
		t.Error("THE POINT: the notifications have no index of persons")
	}
}

// TestSystemDatabaseIsVersioned: an app.db is laid whole when new, and one
// laid before the columns it gained since is brought up to date.
func TestSystemDatabaseIsVersioned(t *testing.T) {
	test_data_directory(t)
	alice := &User{UID: "alice"}
	fresh := db_app_system(alice, &App{id: "fresh"})
	for _, name := range []string{"access", "sequence", "received", "log", "acknowledged", "subscribed", "pending", "commits", "idempotency"} {
		if !versioning_has(fresh, name) {
			t.Errorf("THE POINT: a new app.db has no %s", name)
		}
	}
	if version := fresh.integer("pragma user_version"); version != len(db_system_steps) {
		t.Errorf("a new app.db is at version %d, want %d", version, len(db_system_steps))
	}

	legacy := db_open("users/alice/old/app.db")
	legacy.exec("create table received (sender text not null, key text not null, last integer not null default 0, primary key (sender, key))")
	legacy.exec("create table commits (seq integer primary key autoincrement, name text not null, kind text not null, row_uid text not null default '', ts integer not null, fired integer not null default 0)")
	legacy.exec("create table pending (peer text not null, key text not null, sequence integer not null, source text not null, target text not null, service text not null, event text not null, msg_id text not null default '', sender_app text not null default '', sender_services text not null default '', content blob not null, received integer not null, primary key (peer, key, sequence))")
	db_purge_prefix(filepath.Join("users", "alice", "old"))
	db := db_app_system(alice, &App{id: "old"})
	if !versioning_column(db, "received", "seen") || !versioning_column(db, "commits", "attempts") || !versioning_column(db, "pending", "message") {
		t.Error("THE POINT: a legacy app.db was not brought up to date")
	}
}

// versioning_dump is every table of a database as text: its schema, then
// each row with every value quoted as its type makes it, the rows sorted, to
// compare a file before and after a step.
func versioning_dump(t *testing.T, db *DB) []string {
	t.Helper()
	tables, err := db.rows("select name, sql from sqlite_master where type='table' order by name")
	if err != nil {
		t.Fatal(err)
	}
	var dump []string
	for _, table := range tables {
		name := row_string(table, "name")
		columns, err := db.rows("select name from pragma_table_info(?) order by cid", name)
		if err != nil {
			t.Fatal(err)
		}
		var quoted []string
		for _, column := range columns {
			quoted = append(quoted, "quote("+q(row_string(column, "name"))+")")
		}
		rows, err := db.rows("select " + strings.Join(quoted, " || ', ' || ") + " as row from " + q(name))
		if err != nil {
			t.Fatal(err)
		}
		var values []string
		for _, row := range rows {
			values = append(values, name+": "+row_string(row, "row"))
		}
		slices.Sort(values)
		dump = append(append(dump, row_string(table, "sql")), values...)
	}
	return dump
}

// TestRegistersDropKeepsCurrentFiles: a user.db and an app.db as this server
// lays them, holding rows - some with the empty values a 0.4.181-0.4.195
// core's deletion left, which only its mark made a deletion, and a denial
// granted by no one - come through the steps taking that core's versioning
// out (user_upgrade_7, system_upgrade_4) as they went in: every table,
// column and row.
func TestRegistersDropKeepsCurrentFiles(t *testing.T) {
	test_data_directory(t)
	alice := &User{UID: "alice"}
	db := db_user(alice, "user")
	for _, statement := range []string{
		"insert into preferences (name, value) values ('theme', 'dark'), ('sort', '')",
		"insert into classes (class, app) values ('note', 'notes'), ('photo', '')",
		"insert into services (service, app) values ('search', 'search'), ('mail', '')",
		"insert into paths (path, app) values ('wiki', 'wikis'), ('blog', '')",
		"insert into versions (app, version, track) values ('notes', '1.0', ''), ('wikis', '', '')",
		"insert into accounts (id, type, label, identifier, data, created, verified) values ('e1', 'email', 'Mail', 'alice@example.com', '{}', 1, 1), ('blank', '', '', '', '', '', '')",
		"insert into interests (qid, weight, updated) values ('Q1', 50, 1), ('Q2', '', '')",
		"insert into groups (id, name, description, created) values ('friends', 'Friends', '', 1), ('blank', '', '', '')",
		"insert into group_members (parent, member, type, created) values ('friends', 'carol', 'user', 1), ('friends', 'dave', '', '')",
		"insert into permissions (app, permission, object, granted, created) values ('notes', 'url', '', 1, 1), ('notes', 'files', '', 0, 0)",
	} {
		if err := db.exec_e(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	before := versioning_dump(t, db)
	if !slices.Contains(before, "preferences: 'sort', ''") || !slices.Contains(before, "groups: 'blank', '', '', ''") {
		t.Fatalf("CONTROL: the dump does not hold the rows laid: %q", before)
	}
	db.exec("pragma user_version=6")
	db_purge_prefix(filepath.Join("users", "alice"))
	db = db_user(alice, "user")
	if version := db.integer("pragma user_version"); version != len(db_user_steps["user"]) {
		t.Fatalf("CONTROL: user.db is at version %d, want %d", version, len(db_user_steps["user"]))
	}
	if after := versioning_dump(t, db); !slices.Equal(before, after) {
		t.Errorf("THE POINT: user_upgrade_7 changed a current user.db:\nbefore %q\nafter  %q", before, after)
	}

	system := db_app_system(alice, &App{id: "notes"})
	system.access_set("carol", "notes/1", "view", true, "alice")
	system.access_set("*", "notes/1", "view", false, "")
	before = versioning_dump(t, system)
	if !slices.ContainsFunc(before, func(row string) bool { return strings.HasPrefix(row, "access: '*', 'notes/1', 'view', 0, '', ") }) {
		t.Fatalf("CONTROL: the dump does not hold the rules laid: %q", before)
	}
	system.exec("pragma user_version=3")
	db_purge_prefix(filepath.Join("users", "alice"))
	system = db_app_system(alice, &App{id: "notes"})
	if version := system.integer("pragma user_version"); version != len(db_system_steps) {
		t.Fatalf("CONTROL: app.db is at version %d, want %d", version, len(db_system_steps))
	}
	if after := versioning_dump(t, system); !slices.Equal(before, after) {
		t.Errorf("THE POINT: system_upgrade_4 changed a current app.db:\nbefore %q\nafter  %q", before, after)
	}
}

// TestEncryptionDatabaseIsVersioned: encryption.db is laid by its step.
func TestEncryptionDatabaseIsVersioned(t *testing.T) {
	test_data_directory(t)
	db := encryption_database(&User{UID: "alice"})
	if !versioning_has(db, "devices") || !versioning_has(db, "omemo") || !versioning_has(db, "rooms") || db.integer("pragma user_version") != len(encryption_steps) {
		t.Error("THE POINT: encryption.db was not laid and versioned")
	}
}

// TestUpgradeFileStepFailure: a step that fails leaves the version at the last
// step that worked, is not tried again on that handle, and is tried again on
// the next one.
func TestUpgradeFileStepFailure(t *testing.T) {
	test_bare_directory(t)
	calls := 0
	failing := true
	steps := []func(*DB) error{
		func(db *DB) error { db.exec("create table one (a)"); return nil },
		func(db *DB) error {
			calls++
			if failing {
				return errors.New("not yet")
			}
			db.exec("create table two (a)")
			return nil
		},
	}
	db := db_open("db/steps.db")
	db_upgrade_file(db, "db/steps.db", steps)
	db_upgrade_file(db, "db/steps.db", steps)
	if version := db.integer("pragma user_version"); version != 1 {
		t.Errorf("THE POINT: a failed second step left version %d, want 1", version)
	}
	if calls != 1 {
		t.Errorf("the failing step ran %d times on one handle, want 1", calls)
	}
	failing = false
	db_purge_prefix("db")
	again := db_open("db/steps.db")
	db_upgrade_file(again, "db/steps.db", steps)
	if version := again.integer("pragma user_version"); version != 2 || !versioning_has(again, "two") {
		t.Errorf("the next handle did not finish the steps: version %d", version)
	}
}

// TestUpgradeFileHoldsOpenersUntilLaid: an opener arriving while the steps run
// waits for them, rather than reading a file still being laid.
func TestUpgradeFileHoldsOpenersUntilLaid(t *testing.T) {
	test_bare_directory(t)
	steps := []func(*DB) error{
		func(db *DB) error {
			time.Sleep(100 * time.Millisecond)
			db.exec("create table slow (a)")
			return nil
		},
	}
	db := db_open("db/slow.db")
	var group sync.WaitGroup
	failures := make(chan error, 8)
	for range 8 {
		group.Add(1)
		go func() {
			defer group.Done()
			db_upgrade_file(db, "db/slow.db", steps)
			if _, err := db.exists("select 1 from slow"); err != nil {
				failures <- err
			}
		}()
	}
	group.Wait()
	close(failures)
	for err := range failures {
		t.Errorf("THE POINT: an opener read the file before its steps finished: %v", err)
	}
}

// TestWipedRebuildableDatabasesAreLaidAgain: a directory.db or world.db an
// operator deleted makes the next start lay it again, through db_create.
func TestWipedRebuildableDatabasesAreLaidAgain(t *testing.T) {
	directory := test_bare_directory(t)
	db_create()
	db_purge_prefix("db")
	if missing := db_heal_transient(); len(missing) != 0 {
		t.Fatalf("a healthy install asks for %v to be laid", missing)
	}
	for _, name := range []string{"directory", "world"} {
		path := filepath.Join(directory, "db", name+".db")
		if err := os.Remove(path); err != nil {
			t.Fatal(err)
		}
		if missing := db_heal_transient(); !slices.Equal(missing, []string{name}) {
			t.Errorf("THE POINT: a deleted %s.db makes the start lay %v", name, missing)
		}
		db_prepare(false)
		db_purge_prefix("db")
	}
	if !versioning_has(db_open("db/directory.db"), "entries") || !versioning_has(db_open("db/world.db"), "worlds") {
		t.Error("the start did not lay the deleted databases again")
	}
}

// TestAMissingDatabaseOnAnOlderInstallIsLaidAlone: an install at a schema
// before db_upgrade_15 added tokens.refresh, missing its directory.db, starts:
// only the missing file is laid fresh, and the upgrade brings the rest up.
// Laying every database first met users.db with the index on tokens.refresh
// before the column existed, and the server could not start.
func TestAMissingDatabaseOnAnOlderInstallIsLaidAlone(t *testing.T) {
	directory := test_bare_directory(t)
	db_create()
	users := db_open("db/users.db")
	users.exec("drop index tokens_refresh")
	users.exec("alter table tokens drop column refresh")
	setting_set("schema", "14")
	if err := os.Remove(filepath.Join(directory, "db", "directory.db")); err != nil {
		t.Fatal(err)
	}
	db_purge_prefix("db")

	func() {
		defer func() {
			if failure := recover(); failure != nil {
				t.Fatalf("THE POINT: the start failed: %v", failure)
			}
		}()
		db_prepare(false)
	}()
	if !versioning_column(db_open("db/users.db"), "tokens", "refresh") {
		t.Error("the upgrade did not bring users.db up")
	}
	if !versioning_has(db_open("db/directory.db"), "entries") {
		t.Error("the missing directory.db was not laid")
	}
	if schema := atoi(setting_get("schema", ""), 0); schema != schema_version {
		t.Errorf("schema after the start is %d, want %d", schema, schema_version)
	}
}

// TestActionAccessRequireReadsTheSystemDatabase: a.access.require answers from
// the access rules in the app's system database, where every grant is written.
func TestActionAccessRequireReadsTheSystemDatabase(t *testing.T) {
	test_data_directory(t)
	owner := &User{UID: "owner"}
	app := &App{id: "notes"}
	db_app_system(owner, app).access_set("alice", "notebook", "read", true, "owner")

	thread := &sl.Thread{}
	thread.SetLocal("app", app)
	thread.SetLocal("owner", owner)
	access := &ActionAccess{action: &Action{user: &User{UID: "a", Role: "user", Identity: &Entity{ID: "alice"}}}}
	require := sl.NewBuiltin("require", access.sl_require)
	if _, err := access.sl_require(thread, require, sl.Tuple{sl.String("notebook"), sl.String("read")}, nil); err != nil {
		t.Errorf("THE POINT: a granted operation was refused: %v", err)
	}
	if _, err := access.sl_require(thread, require, sl.Tuple{sl.String("notebook"), sl.String("write")}, nil); err == nil {
		t.Error("an operation never granted was allowed")
	}
}

// versioning_schema is a database's tables, indexes, triggers and views, one
// a line, sorted, as a step's fixture records them.
func versioning_schema(db *DB) string {
	rows, _ := db.rows("select type, name, coalesce(sql, '') as sql from sqlite_master where name not like 'sqlite_%' order by type, name")
	var lines []string
	for _, row := range rows {
		lines = append(lines, row_string(row, "type")+" "+row_string(row, "name")+": "+strings.Join(strings.Fields(row_string(row, "sql")), " "))
	}
	return strings.Join(lines, "\n") + "\n"
}

// TestVersionedStepsKeepTheirSchema: what each released step lays on an empty
// database is pinned in testdata/steps. A step runs on every install and file
// made before it, so once released it never changes: a change is a new step,
// and a function a step shares with db_create is copied into the step as it
// was before db_create's copy changes. A step added since records its fixture
// once with MOCHI_STEP_FIXTURES=write; an existing fixture is never rewritten.
func TestVersionedStepsKeepTheirSchema(t *testing.T) {
	check := func(name, got string) {
		t.Helper()
		path := filepath.Join("testdata", "steps", name+".sql")
		want, err := os.ReadFile(path)
		if errors.Is(err, os.ErrNotExist) {
			if os.Getenv("MOCHI_STEP_FIXTURES") != "write" {
				t.Errorf("%s has no fixture: record it once with MOCHI_STEP_FIXTURES=write", name)
				return
			}
			if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(path, []byte(got), 0644); err != nil {
				t.Fatal(err)
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if string(want) != got {
			t.Errorf("THE POINT: %s lays a different schema from %s. A released step runs on every install and file made before it, so it never changes: make the change a new step, and if a function the step shares with db_create changed, give the step a copy of it as it was.\n--- want\n%s--- got\n%s", name, path, want, got)
		}
	}

	test_bare_directory(t)
	db_upgrade_18()
	for _, file := range []string{"networks", "world"} {
		check("db_upgrade_18."+file, versioning_schema(db_open("db/"+file+".db")))
	}
	db_upgrade_19()
	check("db_upgrade_19.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_20()
	check("db_upgrade_20.networks", versioning_schema(db_open("db/networks.db")))
	// queue.db as schema 20 left it, for db_upgrade_21 to change.
	queue := db_open("db/queue.db")
	queue.exec("create table queue ( id text primary key, type text not null default 'direct', target text not null, from_entity text not null, to_entity text not null, service text not null, event text not null, from_app text not null default '', from_services text not null default '', content blob not null default '', data blob not null default '', file text not null default '', expires integer not null default 0, status text not null default 'pending', attempts integer not null default 0, next_retry integer not null, last_error text not null default '', created integer not null, priority integer not null default 20, claimed integer not null default 0 )")
	queue.exec("create index queue_status_priority_retry on queue (status, priority, next_retry)")
	queue.exec("create index queue_target on queue (target)")
	queue.exec("create index queue_target_priority_retry on queue (target, priority desc, next_retry)")
	db_upgrade_21()
	check("db_upgrade_21.queue", versioning_schema(queue))
	db_upgrade_22()
	check("db_upgrade_22.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_23()
	check("db_upgrade_23.queue", versioning_schema(queue))
	// Step 25 reads the handle registry, which step 12 laid long before.
	db_upgrade_12()
	db_upgrade_25()
	check("db_upgrade_25.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_26()
	check("db_upgrade_26.networks", versioning_schema(db_open("db/networks.db")))
	// users.db's tokens as schema 26 left them, for db_upgrade_27 to change.
	users := db_open("db/users.db")
	users.exec("create table tokens (hash text primary key not null, user text not null references users(uid) on delete cascade, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '')")
	users.exec("create index tokens_refresh on tokens(refresh)")
	users.exec("create index tokens_user on tokens(user)")
	users.exec("create index tokens_app on tokens(app)")
	db_upgrade_27()
	check("db_upgrade_27.users", versioning_schema(users))
	db_upgrade_28()
	check("db_upgrade_28.queue", versioning_schema(queue))
	db_upgrade_29()
	check("db_upgrade_29.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_30()
	check("db_upgrade_30.users", versioning_schema(users))
	db_upgrade_31()
	check("db_upgrade_31.apps", versioning_schema(db_open("db/apps.db")))
	db_upgrade_32()
	check("db_upgrade_32.apps", versioning_schema(db_open("db/apps.db")))
	// sessions.db's sessions and step-ups as schema 32 left them, for
	// db_upgrade_33 to rewrite.
	sessions := db_open("db/sessions.db")
	sessions.exec("create table sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', primary key (user, code))")
	sessions.exec("create unique index sessions_code on sessions(code)")
	sessions.exec("create table reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	db_upgrade_33()
	check("db_upgrade_33.sessions", versioning_schema(sessions))
	// users.db's users as schema 33 left them, for db_upgrade_34 to add the
	// suspension to.
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default '', disabled text not null default '', status text not null default 'active', restore_source text not null default '', restore_passkeys integer not null default 0, purge integer not null default 0)")
	users.exec("create unique index users_username on users (username)")
	db_upgrade_34()
	check("db_upgrade_34.users", versioning_schema(users))
	db_upgrade_35()
	check("db_upgrade_35.sessions", versioning_schema(sessions))
	db_upgrade_36()
	check("db_upgrade_36.sessions", versioning_schema(sessions))
	db_upgrade_37()
	check("db_upgrade_37.users", versioning_schema(users))
	db_upgrade_38()
	check("db_upgrade_38.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_39()
	check("db_upgrade_39.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_40()
	check("db_upgrade_40.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_41()
	check("db_upgrade_41.queue", versioning_schema(queue))
	db_upgrade_42()
	check("db_upgrade_42.users", versioning_schema(users))
	db_upgrade_43()
	check("db_upgrade_43.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_44()
	check("db_upgrade_44.queue", versioning_schema(queue))
	// schedule.db as db_create laid it before schema 45, for db_upgrade_45 to
	// rebuild.
	jobs := schedule_ids_old()
	db_upgrade_45()
	check("db_upgrade_45.schedule", versioning_schema(jobs))
	db_upgrade_46()
	check("db_upgrade_46.sessions", versioning_schema(sessions))
	db_upgrade_47()
	check("db_upgrade_47.directory", versioning_schema(db_open("db/directory.db")))
	db_upgrade_48()
	check("db_upgrade_48.queue", versioning_schema(queue))
	db_upgrade_49()
	check("db_upgrade_49.schedule", versioning_schema(jobs))
	db_upgrade_50()
	check("db_upgrade_50.queue", versioning_schema(queue))
	// directory.db's entries as schema 50 left them, for db_upgrade_51 to add
	// first-seen to.
	directory := db_open("db/directory.db")
	directory.exec("create table entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, message text not null default '', expires text not null default '', signature text not null default '', primary key ( entity, peer ) )")
	db_upgrade_51()
	check("db_upgrade_51.directory", versioning_schema(directory))
	db_upgrade_52()
	check("db_upgrade_52.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_53()
	check("db_upgrade_53.directory", versioning_schema(directory))
	db_upgrade_54()
	check("db_upgrade_54.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_55()
	check("db_upgrade_55.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_56()
	check("db_upgrade_56.networks", versioning_schema(db_open("db/networks.db")))
	// domains.db as db_create laid it before schema 57, for db_upgrade_57 to
	// add to.
	domains := db_open("db/domains.db")
	domains.exec("create table domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null)")
	domains.exec("create table routes (domain text not null, path text not null default '', method text not null default 'app', target text not null, context text not null default '', owner text not null default '', priority integer not null default 0, enabled integer not null default 1, created integer not null, updated integer not null, primary key (domain, path), foreign key (domain) references domains(domain) on delete cascade)")
	domains.exec("create index routes_domain on routes(domain)")
	domains.exec("create table delegations (id integer primary key, domain text not null, path text not null, owner text not null, created integer not null, updated integer not null, unique(domain, path, owner), foreign key (domain) references domains(domain) on delete cascade)")
	domains.exec("create index delegations_domain on delegations(domain)")
	domains.exec("create index delegations_owner on delegations(owner)")
	db_upgrade_57()
	check("db_upgrade_57.domains", versioning_schema(domains))
	db_upgrade_58()
	check("db_upgrade_58.sessions", versioning_schema(sessions))
	db_upgrade_59()
	check("db_upgrade_59.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_60()
	check("db_upgrade_60.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_61()
	check("db_upgrade_61.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_62()
	check("db_upgrade_62.networks", versioning_schema(db_open("db/networks.db")))
	check("db_upgrade_62.directory", versioning_schema(directory))
	db_upgrade_63()
	check("db_upgrade_63.sessions", versioning_schema(sessions))
	db_upgrade_65()
	check("db_upgrade_65.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_66()
	check("db_upgrade_66.schedule", versioning_schema(jobs))
	db_upgrade_67()
	check("db_upgrade_67.users", versioning_schema(users))
	check("db_upgrade_67.sessions", versioning_schema(sessions))
	db_upgrade_68()
	check("db_upgrade_68.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_69()
	check("db_upgrade_69.networks", versioning_schema(db_open("db/networks.db")))
	db_upgrade_70()
	check("db_upgrade_70.networks", versioning_schema(db_open("db/networks.db")))
	// peers.db's records as schema 70 left them, for db_upgrade_71 to change.
	records := db_open("db/peers.db")
	records.exec("create table records ( id text not null primary key, record blob not null, sequence integer not null, updated integer not null )")
	db_upgrade_71()
	check("db_upgrade_71.peers", versioning_schema(records))
	db_upgrade_72()
	check("db_upgrade_72.networks", versioning_schema(db_open("db/networks.db")))

	for name, steps := range map[string][]func(*DB) error{
		"user":          db_user_steps["user"],
		"notifications": db_user_steps["notifications"],
		"networks":      db_user_steps["networks"],
		"encryption":    encryption_steps,
		"system":        db_system_steps,
	} {
		for k := range steps {
			db := db_open(fmt.Sprintf("db/steps-%s-%d.db", name, k+1))
			for _, step := range steps[:k+1] {
				if err := step(db); err != nil {
					t.Fatalf("%s step %d: %v", name, k+1, err)
				}
			}
			check(fmt.Sprintf("%s_upgrade_%d", name, k+1), versioning_schema(db))
		}
	}
}

// TestSchema67DoesWhatASkippedStepLeft: on an install where steps 33, 34, 37
// and 42 passed over their work, as a failed read of whether their table was
// there made them, schema 67 hashes the sessions and step-ups still named by
// their cookie, adds users.suspended and moves a suspension out of the status,
// keeps a minted password under no app and indexes tokens by expiry; run again
// it changes nothing; and a lookup it cannot read stops it.
func TestSchema67DoesWhatASkippedStepLeft(t *testing.T) {
	test_bare_directory(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', primary key (user, code))")
	sessions.exec("create table reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")
	cookie := "ABCDEFGHIJ0123456789"
	sum := sha256.Sum256([]byte(cookie))
	digest := hex.EncodeToString(sum[:])
	sessions.exec("insert into sessions (user, code, expires) values ('u1', ?, 1), ('u2', ?, 1)", cookie, strings.Repeat("a", 64))
	sessions.exec("insert into reauthentication (id, user, session, expires) values ('r1', 'u1', ?, 1)", cookie)
	users := db_open("db/users.db")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default '', disabled text not null default '', status text not null default 'active', restore_source text not null default '', restore_passkeys integer not null default 0, purge integer not null default 0)")
	users.exec("insert into users (uid, username, status) values ('u1', 'one@example.com', 'suspended'), ('u2', 'two@example.com', 'active')")
	users.exec("create table tokens (hash text primary key not null, user text not null, app text not null, created integer not null, expires integer not null default 0, kind text not null default '')")
	users.exec("insert into tokens (hash, user, app, created, kind) values ('p1', 'u1', 'chat', 1, 'password'), ('s1', 'u1', 'chat', 1, 'signin')")

	db_upgrade_67()
	if found, _ := sessions.exists("select 1 from sessions where code=?", digest); !found {
		t.Error("THE POINT: a session still named by its cookie was not named by the cookie's hash")
	}
	if found, _ := sessions.exists("select 1 from reauthentication where session=?", digest); !found {
		t.Error("THE POINT: a step-up still naming its session's cookie was not moved to the hash")
	}
	if found, _ := sessions.exists("select 1 from sessions where code=?", strings.Repeat("a", 64)); !found {
		t.Error("a session already named by its hash was changed")
	}
	if row, err := users.row("select status, suspended from users where uid='u1'"); err != nil || row_string(row, "status") != "active" || row_int(row, "suspended") != 1 {
		t.Errorf("THE POINT: an account suspended by its status read as %v (%v), want active and suspended", row, err)
	}
	if row, _ := users.row("select suspended from users where uid='u2'"); row_int(row, "suspended") != 0 {
		t.Errorf("an active account read as suspended: %v", row)
	}
	if row, _ := users.row("select app from tokens where hash='p1'"); row_string(row, "app") != "" {
		t.Errorf("THE POINT: a minted password is kept under the app %q", row_string(row, "app"))
	}
	if row, _ := users.row("select app from tokens where hash='s1'"); row_string(row, "app") != "chat" {
		t.Errorf("a sign-in token's app was changed to %q", row_string(row, "app"))
	}
	if found, _ := users.exists("select 1 from sqlite_master where type='index' and name='tokens_expires'"); !found {
		t.Error("THE POINT: tokens are not indexed by when they expire")
	}
	db_upgrade_67()
	if row, _ := users.row("select status, suspended from users where uid='u1'"); row_string(row, "status") != "active" || row_int(row, "suspended") != 1 {
		t.Errorf("run again, schema 67 changed the account to %v", row)
	}

	// A lookup that cannot be read stops the step.
	users.internal.Close()
	defer func() {
		if message := fmt.Sprint(recover()); !strings.Contains(message, "Schema upgrade 67: users table lookup") {
			t.Errorf("THE POINT: a lookup that could not be read answered %q, want the step stopped", message)
		}
	}()
	db_upgrade_67()
}

// TestSchema29KeepsTimesAndRelations: schema 29 gives the events kept before
// it their time, read from their bodies, and the relations their bodies name -
// a reply in a thread, a reaction, and the event a redaction redacts, beside
// its content before room version 11 and in it from then - and none where a
// field is not text or a "redaction" is a state event; and it drops the key
// store's data table.
func TestSchema29KeepsTimesAndRelations(t *testing.T) {
	test_bare_directory(t)
	db_upgrade_18()
	db_upgrade_22()
	networks := db_open("db/networks.db")
	if !versioning_has(networks, "data") || versioning_column(networks, "events", "ts") {
		t.Fatal("CONTROL: step 18 did not lay the store as it was")
	}
	for _, e := range []struct{ id, kind, key, body string }{
		{"$reply", "m.room.message", "", `{"origin_server_ts":1234,"content":{"body":"in a thread","m.relates_to":{"rel_type":"m.thread","event_id":"$root"}}}`},
		{"$reaction", "m.reaction", "", `{"origin_server_ts":1235,"content":{"m.relates_to":{"rel_type":"m.annotation","event_id":"$root","key":"+"}}}`},
		{"$old", "m.room.redaction", "", `{"origin_server_ts":1236,"redacts":"$reply","content":{}}`},
		{"$new", "m.room.redaction", "", `{"origin_server_ts":1237,"content":{"redacts":"$reaction"}}`},
		{"$odd", "m.room.message", "", `{"origin_server_ts":"late","content":{"m.relates_to":{"rel_type":7,"event_id":"$root"}}}`},
		{"$state", "m.room.redaction", "x", `{"origin_server_ts":1238,"content":{"redacts":"$root"}}`},
	} {
		var key any
		if e.key != "" {
			key = e.key
		}
		networks.exec("insert into events (id, room, type, key, sender, depth, body, received) values (?, '!r', ?, ?, '@a:b', 1, ?, 1)", e.id, e.kind, key, e.body)
	}
	db_upgrade_29()

	if !versioning_column(networks, "events", "ts") {
		t.Fatal("THE POINT: events has no time")
	}
	for id, want := range map[string]int64{"$reply": 1234, "$new": 1237, "$odd": 0} {
		if row, _ := networks.row("select ts from events where id=?", id); row_int(row, "ts") != want {
			t.Errorf("THE POINT: %s's time = %d, want %d", id, row_int(row, "ts"), want)
		}
	}
	rows, _ := networks.rows("select event, room, target, relation, type from relations order by event, relation")
	var got []string
	for _, row := range rows {
		got = append(got, strings.Join([]string{row_string(row, "event"), row_string(row, "room"), row_string(row, "target"), row_string(row, "relation"), row_string(row, "type")}, " "))
	}
	want := []string{
		"$new !r $reaction  m.room.redaction",
		"$old !r $reply  m.room.redaction",
		"$reaction !r $root m.annotation m.reaction",
		"$reply !r $root m.thread m.room.message",
	}
	if !slices.Equal(got, want) {
		t.Errorf("THE POINT: the relations filled in = %q, want %q", got, want)
	}
	if versioning_has(networks, "data") {
		t.Error("THE POINT: the key store's data table outlived schema 29")
	}
	// Run again, as a start cut short runs it, it changes nothing.
	db_upgrade_29()
	if count := networks.integer("select count(*) from relations"); count != len(want) {
		t.Errorf("the step run again left %d relations", count)
	}
}

// TestSchema30KeepsSCRAMKeys: schema 30 turns each minted password's salted
// forms into the stored key and server key made from them, which sign the
// account in as before and from which no client's proof can be made; a form
// already converted, and a token with none, are left as they are, and the
// step run again changes nothing.
func TestSchema30KeepsSCRAMKeys(t *testing.T) {
	test_bare_directory(t)
	users := db_open("db/users.db")
	users.exec("create table tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	salt := []byte("0123456789abcdef")
	salted := map[string][]byte{"sha1": sasl.SCRAMSaltPassword(sha1.New, []byte("mochi-old"), salt, 4096), "sha256": sasl.SCRAMSaltPassword(sha256.New, []byte("mochi-old"), salt, 4096)}
	old := json_encode(map[string]any{"salt": base64.StdEncoding.EncodeToString(salt), "iterations": 4096, "sha1": base64.StdEncoding.EncodeToString(salted["sha1"]), "sha256": base64.StdEncoding.EncodeToString(salted["sha256"])})
	converted := `{"iterations":4096,"salt":"c2FsdA==","sha1":{"server":"AA==","stored":"AQ=="},"sha256":{"server":"Ag==","stored":"Aw=="}}`
	users.exec("insert into tokens (hash, user, app, created, kind, account, network, scram) values ('old', 'u', '', 1, 'password', 'x1', 'xmpp', ?)", old)
	users.exec("insert into tokens (hash, user, app, created, kind, account, network, scram) values ('new', 'u', '', 1, 'password', 'x1', 'xmpp', ?)", converted)
	users.exec("insert into tokens (hash, user, app, created, kind) values ('app', 'u', 'a', 1, '')")
	db_upgrade_30()

	scram := func(hash string) string {
		row, _ := users.row("select scram from tokens where hash=?", hash)
		return row_string(row, "scram")
	}
	var form struct {
		Salt       string `json:"salt"`
		Iterations int    `json:"iterations"`
		SHA1       struct{ Stored, Server string }
		SHA256     struct{ Stored, Server string }
	}
	if err := json.Unmarshal([]byte(scram("old")), &form); err != nil {
		t.Fatalf("THE POINT: the converted form is not read: %v: %s", err, scram("old"))
	}
	for name, got := range map[string]struct{ Stored, Server string }{"sha1": form.SHA1, "sha256": form.SHA256} {
		hasher := map[string]func() hash.Hash{"sha1": sha1.New, "sha256": sha256.New}[name]
		client := hasher()
		client.Write(xmpp_hmac(hasher, salted[name], "Client Key"))
		if got.Stored != base64.StdEncoding.EncodeToString(client.Sum(nil)) || got.Server != base64.StdEncoding.EncodeToString(xmpp_hmac(hasher, salted[name], "Server Key")) {
			t.Errorf("THE POINT: the %s form converted to %+v, not the stored key and server key of the salted password", name, got)
		}
		if strings.Contains(scram("old"), base64.StdEncoding.EncodeToString(salted[name])) {
			t.Errorf("THE POINT: the %s salted password outlived schema 30", name)
		}
	}
	if form.Salt != base64.StdEncoding.EncodeToString(salt) || form.Iterations != 4096 {
		t.Errorf("the salt and iterations converted to %q %d", form.Salt, form.Iterations)
	}
	if scram("new") != converted || scram("app") != "" {
		t.Errorf("THE POINT: forms the step had nothing to do for changed: %s, %q", scram("new"), scram("app"))
	}
	// Run again, as a start cut short runs it, it changes nothing.
	before := scram("old")
	db_upgrade_30()
	if scram("old") != before || scram("new") != converted {
		t.Error("THE POINT: the step run again changed a converted form")
	}
}

// TestSchema34KeepsSuspensionApart: schema 34 turns an account suspended until
// now into an active one marked suspended, leaves every other status as it
// was, and run again changes nothing.
func TestSchema34KeepsSuspensionApart(t *testing.T) {
	test_bare_directory(t)
	users := db_open("db/users.db")
	users.exec("create table users (uid text not null primary key, username text not null, role text not null default 'user', methods text not null default '', disabled text not null default '', status text not null default 'active', restore_source text not null default '', restore_passkeys integer not null default 0, purge integer not null default 0)")
	for uid, status := range map[string]string{"held": "suspended", "open": "active", "leaving": "closing", "moving": "pending-restore"} {
		users.exec("insert into users (uid, username, status) values (?, ?, ?)", uid, uid+"@example.org", status)
	}
	check := func() {
		t.Helper()
		for uid, want := range map[string][2]any{"held": {"active", int64(1)}, "open": {"active", int64(0)}, "leaving": {"closing", int64(0)}, "moving": {"pending-restore", int64(0)}} {
			row, _ := users.row("select status, suspended from users where uid=?", uid)
			if row_string(row, "status") != want[0] || row["suspended"] != want[1] {
				t.Errorf("THE POINT: %s is %v, want status %v suspended %v", uid, row, want[0], want[1])
			}
		}
	}
	db_upgrade_34()
	check()
	db_upgrade_34()
	check()
}

// TestSchema37KeepsPasswordsUnderNoApp: schema 37 moves every minted account
// password to no app and leaves every other token where it was.
func TestSchema37KeepsPasswordsUnderNoApp(t *testing.T) {
	test_bare_directory(t)
	users := db_open("db/users.db")
	users.exec("create table tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	users.exec("insert into tokens (hash, user, app, created, kind) values ('password', 'u', 'settings', 1, 'password')")
	users.exec("insert into tokens (hash, user, app, created, kind) values ('own', 'u', 'feeds', 1, '')")
	users.exec("insert into tokens (hash, user, app, created, kind) values ('signin', 'u', '', 1, 'signin')")
	db_upgrade_37()
	for hash, want := range map[string]string{"password": "", "own": "feeds", "signin": ""} {
		row, _ := users.row("select app from tokens where hash=?", hash)
		if row_string(row, "app") != want {
			t.Errorf("THE POINT: token %s is under app %q, want %q", hash, row_string(row, "app"), want)
		}
	}
}

// TestSchema54GivesTheStreamItsHosts: schema 54 gives each event the update
// stream kept the host its account is reached at, an account whose actor is
// marked deleted while its identity is held included, and an event of an
// account gone none; run again it changes nothing.
func TestSchema54GivesTheStreamItsHosts(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table firehose (sequence integer not null primary key autoincrement, did text not null, kind text not null, body blob not null, created integer not null)")
	networks.exec("create table identities (did text not null primary key, account text not null, user text not null, created integer not null)")
	networks.exec("create table actors (id text not null primary key, user text not null, domain text not null, handle text not null, network text not null, created integer not null, deleted integer not null default 0, key text not null default '')")
	networks.exec("insert into identities (did, account, user, created) values ('did:plc:here', 'b1', 'u1', 1), ('did:plc:leaving', 'b2', 'u1', 1)")
	networks.exec("insert into actors (id, user, domain, handle, network, created) values ('b1', 'u1', 'example.com', 'alice', 'bluesky', 1)")
	networks.exec("insert into actors (id, user, domain, handle, network, created, deleted) values ('b2', 'u1', 'other.example', 'alice', 'bluesky', 1, 5)")
	networks.exec("insert into firehose (sequence, did, kind, body, created) values (1, 'did:plc:here', '#identity', x'00', 1), (2, 'did:plc:gone', '#account', x'00', 1), (3, 'did:plc:here', '#commit', x'00', 1), (4, 'did:plc:leaving', '#account', x'00', 1)")
	check := func() {
		t.Helper()
		for sequence, want := range map[int]string{1: "example.com", 2: "", 3: "example.com", 4: "other.example"} {
			row, _ := networks.row("select host from firehose where sequence=?", sequence)
			if row == nil || row_string(row, "host") != want {
				t.Errorf("THE POINT: event %d has host %v, want %q", sequence, row, want)
			}
		}
		if !versioning_has(networks, "firehose_host") {
			t.Error("the stream is not indexed by host")
		}
	}
	db_upgrade_54()
	check()
	db_upgrade_54()
	check()
}

// TestSchema55IndexesTheStreamByHostAndTime: schema 55 indexes the update
// stream by host and time, as a new install's stream is, and the budget's
// count of a host's recent events reads that index alone; run again it
// changes nothing.
func TestSchema55IndexesTheStreamByHostAndTime(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table firehose (sequence integer not null primary key autoincrement, did text not null, kind text not null, body blob not null, created integer not null, host text not null default '')")
	networks.exec("create index firehose_host on firehose(host, sequence)")
	networks.exec("create index firehose_created on firehose(created)")
	for range 2 {
		db_upgrade_55()
		if !versioning_has(networks, "firehose_host_created") {
			t.Fatal("THE POINT: the stream is not indexed by host and time")
		}
	}
	// A new install lays the same.
	fresh := db_open("db/fresh.db")
	atproto_tables(fresh)
	if !versioning_has(fresh, "firehose_host_created") {
		t.Error("THE POINT: a new install's stream is not indexed by host and time")
	}
	rows, err := networks.rows("explain query plan select count(*) as n from firehose where host=? and created>?", "example.com", 0)
	if err != nil {
		t.Fatal(err)
	}
	plan := ""
	for _, row := range rows {
		plan += row_string(row, "detail") + "\n"
	}
	if !strings.Contains(plan, "COVERING INDEX firehose_host_created") {
		t.Errorf("THE POINT: a host's recent events are counted by %q, not the host and time index alone", plan)
	}
}

// TestSchema56IndexesTheStreamByIdentifierAndTime: schema 56 indexes the
// update stream by identifier and time, as a new install's stream is, and
// the share's count of an identifier's recent events and the oldest of them
// read that index alone; run again it changes nothing.
func TestSchema56IndexesTheStreamByIdentifierAndTime(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table firehose (sequence integer not null primary key autoincrement, did text not null, kind text not null, body blob not null, created integer not null, host text not null default '')")
	networks.exec("create index firehose_host on firehose(host, sequence)")
	networks.exec("create index firehose_created on firehose(created)")
	networks.exec("create index firehose_host_created on firehose(host, created)")
	for range 2 {
		db_upgrade_56()
		if !versioning_has(networks, "firehose_did_created") {
			t.Fatal("THE POINT: the stream is not indexed by identifier and time")
		}
	}
	// A new install lays the same.
	fresh := db_open("db/fresh.db")
	atproto_tables(fresh)
	if !versioning_has(fresh, "firehose_did_created") {
		t.Error("THE POINT: a new install's stream is not indexed by identifier and time")
	}
	for _, query := range []string{
		"select count(*) as n from firehose where created>? and did=?",
		"select min(created) as oldest from firehose where did=? and created>?",
	} {
		args := []any{0, "did:plc:a"}
		if strings.Contains(query, "did=? and") {
			args = []any{"did:plc:a", 0}
		}
		rows, err := networks.rows("explain query plan "+query, args...)
		if err != nil {
			t.Fatal(err)
		}
		plan := ""
		for _, row := range rows {
			plan += row_string(row, "detail") + "\n"
		}
		if !strings.Contains(plan, "COVERING INDEX firehose_did_created") {
			t.Errorf("THE POINT: %q reads %q, not the identifier and time index alone", query, plan)
		}
	}
}

// TestSchema57MarksAutomaticDomains: schema 57 gives the domains held before
// automatic 0, so none of them loses the handles it offered, and lays the
// refusals; run again it changes nothing. A new install lays the same.
func TestSchema57MarksAutomaticDomains(t *testing.T) {
	test_bare_directory(t)
	domains := db_open("db/domains.db")
	domains.exec("create table domains (domain text primary key, verified integer not null default 0, token text not null default '', tls integer not null default 1, created integer not null, updated integer not null)")
	domains.exec("insert into domains (domain, verified, created, updated) values ('kept.example', 1, 1, 1)")
	for range 2 {
		db_upgrade_57()
		if !versioning_column(domains, "domains", "automatic") || !versioning_has(domains, "refusals") {
			t.Fatal("THE POINT: the domains have no automatic, or there are no refusals")
		}
	}
	if d := domain_get("kept.example"); d == nil || d.Automatic != 0 || d.Verified != 1 {
		t.Errorf("THE POINT: a domain held before is %+v, want automatic 0", d)
	}
	test_bare_directory(t)
	db_create("domains")
	fresh := db_open("db/domains.db")
	if !versioning_column(fresh, "domains", "automatic") || !versioning_has(fresh, "refusals") {
		t.Error("THE POINT: a new install's domains have no automatic, or there are no refusals")
	}
}

// TestSchema58KeepsSessionsHosts: schema 58 gives the sessions held before an
// empty host, which is none, and keeps them; run again it changes nothing. A
// sessions.db with no sessions is left as it is, and a new install's sessions
// have the host.
func TestSchema58KeepsSessionsHosts(t *testing.T) {
	test_bare_directory(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', primary key (user, code))")
	sessions.exec("insert into sessions (user, code, expires) values ('u-kept', 'c-kept', ?)", now()+3600)
	for range 2 {
		db_upgrade_58()
		if !versioning_column(sessions, "sessions", "host") {
			t.Fatal("THE POINT: the sessions have no host")
		}
	}
	if row, _ := sessions.row("select user, host from sessions where code='c-kept'"); row_string(row, "user") != "u-kept" || row_string(row, "host") != "" {
		t.Errorf("THE POINT: a session held before is %v, want it kept with host ''", row)
	}
	test_bare_directory(t)
	db_upgrade_58()
	if versioning_has(db_open("db/sessions.db"), "sessions") {
		t.Error("a sessions.db with no sessions was given them")
	}
	test_bare_directory(t)
	db_create("sessions")
	if !versioning_column(db_open("db/sessions.db"), "sessions", "host") {
		t.Error("THE POINT: a new install's sessions have no host")
	}
}

// TestSchema59KeepsRoomsMakers: schema 59 gives networks.db's XMPP rooms
// their makers, the rooms held before kept with an empty maker, once however
// often it runs; a networks.db with no rooms is given none, and a new
// install's rooms have makers.
func TestSchema59KeepsRoomsMakers(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table conferences (address text not null primary key, name text not null default '', description text not null default '', subject text not null default '', subjector text not null default '', persistent integer not null default 0, members integer not null default 0, public integer not null default 0, moderated integer not null default 0, open integer not null default 0, invite integer not null default 0, whois text not null default 'moderators', history integer not null default 20, locked integer not null default 0, created integer not null, updated integer not null)")
	networks.exec("insert into conferences (address, name, created, updated) values ('club@rooms.example.com', 'Club', 1, 1)")
	for range 2 {
		db_upgrade_59()
		if !versioning_column(networks, "conferences", "maker") {
			t.Fatal("THE POINT: the rooms have no maker")
		}
	}
	if row, _ := networks.row("select name, maker from conferences where address='club@rooms.example.com'"); row_string(row, "name") != "Club" || row_string(row, "maker") != "" {
		t.Errorf("THE POINT: a room held before is %v, want it kept with maker ''", row)
	}
	test_bare_directory(t)
	db_upgrade_59()
	if versioning_has(db_open("db/networks.db"), "conferences") {
		t.Error("a networks.db with no rooms was given them")
	}
	test_bare_directory(t)
	db_create("networks")
	if !versioning_column(db_open("db/networks.db"), "conferences", "maker") {
		t.Error("THE POINT: a new install's rooms have no maker")
	}
}

// TestSchema60KeysRegistrationsByRedirect: schema 60 keys networks.db's
// registrations as a client on other servers by redirect too, keeping every
// registration held before, once however often it runs, so a server holds one
// registration for each redirect; a networks.db with no registrations is given
// none, and a new install's are keyed by redirect.
func TestSchema60KeysRegistrationsByRedirect(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table clients (host text not null, network text not null, id text not null, secret text not null, redirect text not null default '', created integer not null, primary key (host, network))")
	networks.exec("insert into clients (host, network, id, secret, redirect, created) values ('social.example', 'mastodon', 'c-kept', 's-kept', 'https://a.example/_/auth/oauth/mastodon/callback', 1)")
	keyed := func(db *DB) bool {
		found, _ := db.exists("select 1 from pragma_table_info('clients') where name='redirect' and pk>0")
		return found
	}
	for range 2 {
		db_upgrade_60()
		if !keyed(networks) {
			t.Fatal("THE POINT: the registrations are not keyed by redirect")
		}
	}
	if row, _ := networks.row("select id, secret, redirect, created from clients where host='social.example' and network='mastodon'"); row_string(row, "id") != "c-kept" || row_string(row, "secret") != "s-kept" || row_string(row, "redirect") != "https://a.example/_/auth/oauth/mastodon/callback" || row_int(row, "created") != 1 {
		t.Errorf("THE POINT: a registration held before is %v, want it kept", row)
	}
	networks.exec("insert into clients (host, network, id, secret, redirect, created) values ('social.example', 'mastodon', 'c-other', 's-other', 'https://b.example/_/auth/oauth/mastodon/callback', 2)")
	if n := networks.integer("select count(*) from clients where host='social.example' and network='mastodon'"); n != 2 {
		t.Errorf("THE POINT: %d registrations on one server for two redirects, want 2", n)
	}
	test_bare_directory(t)
	db_upgrade_60()
	if versioning_has(db_open("db/networks.db"), "clients") {
		t.Error("a networks.db with no registrations was given them")
	}
	test_bare_directory(t)
	db_create("networks")
	if !keyed(db_open("db/networks.db")) {
		t.Error("THE POINT: a new install's registrations are not keyed by redirect")
	}
}

// TestSchema61MarksRedactionsWithheld: schema 61 gives networks.db's Matrix
// events the mark of a redaction withheld from clients, the events held
// before kept unmarked, once however often it runs; a networks.db with no
// events is given none, and a new install's events have the mark.
func TestSchema61MarksRedactionsWithheld(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table events (id text not null primary key, room text not null, type text not null, key text, membership text not null default '', sender text not null, depth integer not null, body text not null, rejected integer not null default 0, outlier integer not null default 0, redacted integer not null default 0, before integer not null default 0, received integer not null, replaces text, ts integer not null default 0)")
	networks.exec("insert into events (id, room, type, key, sender, depth, body, received) values ('$r', '!r', 'm.room.redaction', null, '@a:b', 1, '{}', 1)")
	for range 2 {
		db_upgrade_61()
		if !versioning_column(networks, "events", "withheld") {
			t.Fatal("THE POINT: the events have no mark of a redaction withheld")
		}
	}
	if row, _ := networks.row("select type, withheld from events where id='$r'"); row_string(row, "type") != "m.room.redaction" || row_int(row, "withheld") != 0 {
		t.Errorf("THE POINT: a redaction held before is %v, want it kept unmarked", row)
	}
	test_bare_directory(t)
	db_upgrade_61()
	if versioning_has(db_open("db/networks.db"), "events") {
		t.Error("a networks.db with no events was given them")
	}
	test_bare_directory(t)
	db_create("networks")
	if !versioning_column(db_open("db/networks.db"), "events", "withheld") {
		t.Error("THE POINT: a new install's events have no mark of a redaction withheld")
	}
}

// TestSchema68JudgesTheRedactionsHeld: schema 68 withholds each redaction
// held unmarked that the server would not apply, judged as rooms_redact
// judges one. A redaction by the event's own sender, by someone on that
// sender's server, or by a member holding the redact power in the state
// before it, read along its chain of changes, stays given; one by a member
// without it, one naming an event not held or in another room, a rejected
// one, an outlier whose state is not kept, one judged against a broken chain
// and one of a room whose version is not held are withheld. Run again it
// changes nothing; a networks.db with no events is left alone, and a lookup
// it cannot read stops it.
func TestSchema68JudgesTheRedactionsHeld(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	rooms_tables(networks)
	const room, elsewhere, unheld = "!r:a.example", "!e:a.example", "!u:a.example"
	networks.exec("insert into rooms (id, version, created) values (?, '10', 1), (?, '10', 1)", room, elsewhere)
	_, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	version, err := gomatrixserverlib.GetRoomVersion(gomatrixserverlib.RoomVersionV10)
	if err != nil {
		t.Fatal(err)
	}
	depth := int64(0)
	store := func(in string, sender string, kind string, key *string, content map[string]any, redacts string, before int64, rejected int, outlier int) string {
		t.Helper()
		depth++
		proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: in, Type: kind, StateKey: key, PrevEvents: []string{}, AuthEvents: []string{}, Depth: depth, Redacts: redacts}
		if err := proto.SetContent(content); err != nil {
			t.Fatal(err)
		}
		event, err := version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), "a.example", gomatrixserverlib.KeyID("ed25519:1"), private)
		if err != nil {
			t.Fatal(err)
		}
		var stored any
		if key != nil {
			stored = *key
		}
		networks.exec("insert into events (id, room, type, key, sender, depth, body, rejected, outlier, before, received) values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)", event.EventID(), in, kind, stored, sender, depth, string(event.JSON()), rejected, outlier, before)
		return event.EventID()
	}
	empty := ""
	alice, bob, carol, moderator, mallory := "@alice:a.example", "@bob:b.example", "@carol:b.example", "@moderator:m.example", "@mallory:m.example"
	create := store(room, alice, spec.MRoomCreate, &empty, map[string]any{"creator": alice, "room_version": "10"}, "", 0, 0, 0)
	levels := store(room, alice, spec.MRoomPowerLevels, &empty, map[string]any{"users": map[string]any{alice: 100, moderator: 50}, "redact": 50}, "", 0, 0, 0)
	// The state before the redactions is a change from a full copy that
	// holds the create event alone, which sets the power levels.
	networks.exec("insert into snapshots (id, room, state, base, depth) values (1, ?, ?, 0, 0)", room, json_encode(map[string]string{rooms_key(spec.MRoomCreate, ""): create}))
	networks.exec("insert into snapshots (id, room, state, base, depth) values (2, ?, ?, 1, 1)", room, json_encode(rooms_delta{Set: map[string]string{rooms_key(spec.MRoomPowerLevels, ""): levels}}))
	message := func(in string) string {
		return store(in, bob, "m.room.message", nil, map[string]any{"body": "hello"}, "", 2, 0, 0)
	}
	redaction := func(in string, sender string, target string, before int64, rejected int, outlier int) string {
		return store(in, sender, spec.MRoomRedaction, nil, map[string]any{}, target, before, rejected, outlier)
	}
	given := map[string]string{
		"its own sender's":                         redaction(room, bob, message(room), 2, 0, 0),
		"one by someone on its sender's server":    redaction(room, carol, message(room), 2, 0, 0),
		"one by a member with the power":           redaction(room, moderator, message(room), 2, 0, 0),
		"an outlier of its own sender's":           redaction(room, bob, message(room), 0, 0, 1),
		"one by the creator with no power levels":  redaction(room, alice, message(room), 1, 0, 0),
		"one by a member with the power, as asked": redaction(room, alice, message(room), 2, 0, 0),
	}
	withheld := map[string]string{
		"one by a member without the power":                 redaction(room, mallory, message(room), 2, 0, 0),
		"one by a member whose power the chain has not set": redaction(room, moderator, message(room), 1, 0, 0),
		"one naming an event not held":                      redaction(room, alice, "$absent", 2, 0, 0),
		"one naming an event in another room":               redaction(room, alice, message(elsewhere), 2, 0, 0),
		"a rejected one":                                    redaction(room, bob, message(room), 2, 1, 0),
		"an outlier whose state is not kept":                redaction(room, moderator, message(room), 0, 0, 1),
		"one judged against a broken chain":                 redaction(room, moderator, message(room), 3, 0, 0),
		"one of a room whose version is not held":           redaction(unheld, bob, message(unheld), 0, 0, 0),
	}
	marked := func(id string) int64 {
		row, _ := networks.row("select withheld from events where id=?", id)
		return row_int(row, "withheld")
	}
	for range 2 {
		db_upgrade_68()
		for name, id := range given {
			if marked(id) != 0 {
				t.Errorf("THE POINT: %s redaction was withheld", name)
			}
		}
		for name, id := range withheld {
			if marked(id) != 1 {
				t.Errorf("THE POINT: %s is given to clients still", name)
			}
		}
	}
	if found, _ := networks.exists("select 1 from events where type!='m.room.redaction' and withheld!=0"); found {
		t.Error("an event that is no redaction was marked")
	}

	test_bare_directory(t)
	db_upgrade_68()
	if versioning_has(db_open("db/networks.db"), "events") {
		t.Error("a networks.db with no events was given them")
	}

	// A lookup that cannot be read stops the step.
	db_open("db/networks.db").internal.Close()
	defer func() {
		if message := fmt.Sprint(recover()); !strings.Contains(message, "Schema upgrade 68: events table lookup") {
			t.Errorf("THE POINT: a lookup that could not be read answered %q, want the step stopped", message)
		}
	}()
	db_upgrade_68()
}

// TestSchema68ReadsTheRedactionsAPageAtATime: schema 68 reads the
// redactions it judges a page at a time by rowid, each going on from where
// the last ended, never every one held, bodies and all, at once; and judges
// every page, more than one of them marked here.
func TestSchema68ReadsTheRedactionsAPageAtATime(t *testing.T) {
	source, err := os.ReadFile("db.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func db_upgrade_68() {")
	reads := 0
	for line := range strings.SplitSeq(body, "\n") {
		if strings.Contains(line, "type='m.room.redaction'") {
			reads++
			if !strings.Contains(line, "rowid>?") || !strings.Contains(line, "order by rowid limit ") {
				t.Errorf("THE POINT: schema 68 reads the redactions with no page: %s", strings.TrimSpace(line))
			}
		}
	}
	if reads == 0 {
		t.Fatal("CONTROL: schema 68 reads no redactions")
	}

	test_bare_directory(t)
	networks := db_open("db/networks.db")
	rooms_tables(networks)
	tx, err := networks.internal.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := range 2500 {
		tx.Exec("insert into events (id, room, type, key, sender, depth, body, received) values (?, '!r:a.example', 'm.room.redaction', null, '@a:a.example', ?, '{}', 1)", fmt.Sprintf("$redaction%d", i), i)
	}
	tx.Exec("insert into events (id, room, type, key, sender, depth, body, received) values ('$message', '!r:a.example', 'm.room.message', null, '@a:a.example', 1, '{}', 1)")
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	db_upgrade_68()
	if n := networks.integer("select count(*) from events where type='m.room.redaction' and withheld=1"); n != 2500 {
		t.Errorf("THE POINT: %d of 2500 redactions of a room whose version is not held marked across the pages", n)
	}
	if n := networks.integer("select count(*) from events where type!='m.room.redaction' and withheld!=0"); n != 0 {
		t.Error("an event that is no redaction was marked")
	}
}

// TestSchema69MarksRegistrationsUsedAndIndexesInvitations: schema 69 gives
// networks.db's Mastodon registrations when each was last used, those held
// before kept as never, and indexes the Matrix invitations by the user
// invited, once however often it runs; a networks.db with neither is given
// neither, and a new install has both.
func TestSchema69MarksRegistrationsUsedAndIndexesInvitations(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table clients (host text not null, network text not null, id text not null, secret text not null, redirect text not null default '', created integer not null, primary key (host, network, redirect))")
	networks.exec("insert into clients (host, network, id, secret, redirect, created) values ('social.example', 'mastodon', 'c-kept', 's-kept', 'https://a.example/_/auth/oauth/mastodon/callback', 1)")
	networks.exec("create table invites (room text not null, user text not null, version text not null, sender text not null, body text not null, state text not null, created integer not null, primary key (room, user, sender))")
	for range 2 {
		db_upgrade_69()
		if !versioning_column(networks, "clients", "used") {
			t.Fatal("THE POINT: the registrations have no time of last use")
		}
		if !versioning_has(networks, "invites_user") {
			t.Fatal("THE POINT: the invitations are not indexed by user")
		}
	}
	if row, _ := networks.row("select id, secret, created, used from clients where host='social.example'"); row_string(row, "id") != "c-kept" || row_string(row, "secret") != "s-kept" || row_int(row, "created") != 1 || row_int(row, "used") != 0 {
		t.Errorf("THE POINT: a registration held before is %v, want it kept, never used", row)
	}
	test_bare_directory(t)
	db_upgrade_69()
	if versioning_has(db_open("db/networks.db"), "clients") || versioning_has(db_open("db/networks.db"), "invites") {
		t.Error("a networks.db with no registrations and no invitations was given them")
	}
	test_bare_directory(t)
	db_create("networks")
	if !versioning_column(db_open("db/networks.db"), "clients", "used") || !versioning_has(db_open("db/networks.db"), "invites_user") {
		t.Error("THE POINT: a new install's registrations have no time of last use, or its invitations no index by user")
	}
}

// TestSchema71GivesPeerRecordsTheirExpires: schema 71 gives peers.db's signed
// records the Expires of the announcement that last refreshed each, the records
// held before kept with 0, once however often it runs; a peers.db with no
// records is given none, and a new install has the column.
func TestSchema71GivesPeerRecordsTheirExpires(t *testing.T) {
	test_bare_directory(t)
	peers := db_open("db/peers.db")
	peers.exec("create table records ( id text not null primary key, record blob not null, sequence integer not null, updated integer not null )")
	peers.exec("insert into records ( id, record, sequence, updated ) values ( 'kept', 'envelope', 7, 9 )")
	for range 2 {
		db_upgrade_71()
		if !versioning_column(peers, "records", "expires") {
			t.Fatal("THE POINT: the records have no Expires")
		}
	}
	if row, _ := peers.row("select record, sequence, updated, expires from records where id='kept'"); row_string(row, "record") != "envelope" || row_int(row, "sequence") != 7 || row_int(row, "updated") != 9 || row_int(row, "expires") != 0 {
		t.Errorf("THE POINT: a record held before is %v, want it kept, with Expires 0", row)
	}
	test_bare_directory(t)
	db_upgrade_71()
	if versioning_has(db_open("db/peers.db"), "records") {
		t.Error("a peers.db with no records was given them")
	}
	test_bare_directory(t)
	db_create("peers")
	if !versioning_column(db_open("db/peers.db"), "records", "expires") {
		t.Error("THE POINT: a new install's records have no Expires")
	}
}

// TestSchema62KeepsMentionAddressesAndIndexesWithdrawals: schema 62 gives
// networks.db's mentions the address each came from, the mentions held before
// kept with none, and indexes directory.db's received withdrawals by peer, so
// a peer's are counted from that index alone, once however often it runs;
// databases with neither are given neither, and a new install has both.
func TestSchema62KeepsMentionAddressesAndIndexesWithdrawals(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table webmentions (id integer primary key autoincrement, direction text not null, source text not null, target text not null, user text not null default '', app text not null default '', entity text not null default '', attempts integer not null default 0, next integer not null, created integer not null, unique (direction, source, target))")
	networks.exec("insert into webmentions (direction, source, target, next, created) values ('received', 'https://a.example/p', 'https://b.example/q', 1, 1)")
	directory := db_open("db/directory.db")
	directory.exec("create table tombstones ( entity text not null, peer text not null, time integer not null, attestation text not null, received integer not null default 0, primary key ( entity, peer ) )")
	for range 2 {
		db_upgrade_62()
		if !versioning_column(networks, "webmentions", "address") {
			t.Fatal("THE POINT: the mentions have no address")
		}
		if !versioning_has(directory, "tombstones_peer") {
			t.Fatal("THE POINT: the withdrawals are not indexed by peer")
		}
		if !versioning_column(directory, "tombstones", "listed") || !versioning_has(directory, "tombstones_unlisted") {
			t.Fatal("THE POINT: the withdrawals do not say whether their row was listed, or the unlisted ones are not indexed")
		}
	}
	if row, _ := networks.row("select source, address from webmentions"); row_string(row, "source") != "https://a.example/p" || row_string(row, "address") != "" {
		t.Errorf("THE POINT: a mention held before is %v, want it kept with address ''", row)
	}
	rows, err := directory.rows("explain query plan select count(*) from tombstones where peer=?", "p")
	if err != nil {
		t.Fatal(err)
	}
	plan := ""
	for _, row := range rows {
		plan += row_string(row, "detail") + "\n"
	}
	if !strings.Contains(plan, "COVERING INDEX tombstones_peer") {
		t.Errorf("THE POINT: a peer's withdrawals are counted by %q, not the index by peer alone", plan)
	}
	test_bare_directory(t)
	db_upgrade_62()
	if versioning_has(db_open("db/networks.db"), "webmentions") || versioning_has(db_open("db/directory.db"), "tombstones") {
		t.Error("databases with no mentions and no withdrawals were given them")
	}
	test_bare_directory(t)
	db_create("networks", "directory")
	if !versioning_column(db_open("db/networks.db"), "webmentions", "address") || !versioning_has(db_open("db/directory.db"), "tombstones_peer") || !versioning_column(db_open("db/directory.db"), "tombstones", "listed") || !versioning_has(db_open("db/directory.db"), "tombstones_unlisted") {
		t.Error("THE POINT: a new install's mentions have no address, or its withdrawals no index by peer, no listed or no index of the unlisted")
	}
}

// TestSchema65IndexesOriginsAndKeysInvitationsBySender: schema 65 indexes
// networks.db's Matrix queue by origin and keys its invitations by sender as
// well as room and user, the invitations held before kept, once however
// often it runs; a networks.db with neither is given neither, and a new
// install has both.
func TestSchema65IndexesOriginsAndKeysInvitationsBySender(t *testing.T) {
	test_bare_directory(t)
	networks := db_open("db/networks.db")
	networks.exec("create table outbox (id integer primary key autoincrement, destination text not null, origin text not null default '', kind text not null, body text not null, created integer not null)")
	networks.exec("create table invites (room text not null, user text not null, version text not null, sender text not null, body text not null, state text not null, created integer not null, primary key (room, user))")
	networks.exec("insert into invites (room, user, version, sender, body, state, created) values ('!r:a.example', '@u:here.example', '10', '@s:a.example', '{}', '[]', 1)")
	keyed := func(db *DB) bool {
		found, _ := db.exists("select 1 from pragma_table_info('invites') where name='sender' and pk>0")
		return found
	}
	for range 2 {
		db_upgrade_65()
		if !versioning_has(networks, "outbox_origin") {
			t.Fatal("THE POINT: the queue is not indexed by origin")
		}
		if !keyed(networks) {
			t.Fatal("THE POINT: the invitations are not keyed by sender")
		}
	}
	if row, _ := networks.row("select version, sender, body, state, created from invites where room='!r:a.example' and user='@u:here.example'"); row_string(row, "sender") != "@s:a.example" || row_string(row, "version") != "10" || row_int(row, "created") != 1 {
		t.Errorf("THE POINT: an invitation held before is %v, want it kept", row)
	}
	networks.exec("insert into invites (room, user, version, sender, body, state, created) values ('!r:a.example', '@u:here.example', '10', '@t:b.example', '{}', '[]', 2)")
	if n := networks.integer("select count(*) from invites where room='!r:a.example' and user='@u:here.example'"); n != 2 {
		t.Errorf("THE POINT: %d invitations to one room from two senders, want 2", n)
	}
	test_bare_directory(t)
	db_upgrade_65()
	if versioning_has(db_open("db/networks.db"), "outbox") || versioning_has(db_open("db/networks.db"), "invites") {
		t.Error("a networks.db with no queue and no invitations was given them")
	}
	test_bare_directory(t)
	db_create("networks")
	if !versioning_has(db_open("db/networks.db"), "outbox_origin") || !keyed(db_open("db/networks.db")) {
		t.Error("THE POINT: a new install's queue is not indexed by origin, or its invitations not keyed by sender")
	}
}

// TestSchema66HoldsClaimsApartFromTheDue: schema 66 gives schedule.db's jobs
// the moment a claim holds each until, the jobs held before kept with their
// due and none, and indexes the jobs by when they are ready, which the next
// job is read by; once however often it runs. A schedule.db with no jobs is
// given none, and a new install has both.
func TestSchema66HoldsClaimsApartFromTheDue(t *testing.T) {
	test_bare_directory(t)
	jobs := schedule_ids_old()
	db_upgrade_45()
	db_upgrade_49()
	jobs.exec("insert into schedule (id, user, app, due, event, data, interval, created) values (7, 'u', 'calendars', 100, 'schedule_reminder', '{}', 0, 1)")
	for range 2 {
		db_upgrade_66()
		if !versioning_column(jobs, "schedule", "claimed") || !versioning_has(jobs, "schedule_ready") {
			t.Fatal("THE POINT: the jobs have no claim of their own, or are not indexed by when they are ready")
		}
	}
	if row, _ := jobs.row("select due, claimed from schedule where id=7"); row_int(row, "due") != 100 || row_int(row, "claimed") != 0 {
		t.Errorf("THE POINT: a job held before is %v, want due 100 and no claim", row)
	}
	rows, err := jobs.rows("explain query plan select * from schedule where started=0 order by " + schedule_ready + " limit 1")
	if err != nil {
		t.Fatal(err)
	}
	plan := ""
	for _, row := range rows {
		plan += row_string(row, "detail") + "\n"
	}
	if !strings.Contains(plan, "schedule_ready") || strings.Contains(plan, "TEMP B-TREE") {
		t.Errorf("THE POINT: the next job is read by %q, not the index of when jobs are ready", plan)
	}
	test_bare_directory(t)
	db_upgrade_66()
	if versioning_has(db_open("db/schedule.db"), "schedule") {
		t.Error("a schedule.db with no jobs was given them")
	}
	test_bare_directory(t)
	db_create("schedule")
	if !versioning_column(db_open("db/schedule.db"), "schedule", "claimed") || !versioning_has(db_open("db/schedule.db"), "schedule_ready") {
		t.Error("THE POINT: a new install's jobs have no claim of their own, or no index of when they are ready")
	}
}

// TestUpgradeFileSurvivesAPanickingStep: a step that panics is a failed step:
// the opener goes on, the version stays, and the handle tries again once the
// retry delay has passed, not on every open before then.
func TestUpgradeFileSurvivesAPanickingStep(t *testing.T) {
	test_bare_directory(t)
	panicking := true
	steps := []func(*DB) error{func(db *DB) error {
		if panicking {
			panic("a damaged file")
		}
		db.exec("create table laid (a)")
		return nil
	}}
	db := db_open("db/panics.db")
	func() {
		defer func() {
			if failure := recover(); failure != nil {
				t.Fatalf("THE POINT: a panicking step took the opener down: %v", failure)
			}
		}()
		db_upgrade_file(db, "db/panics.db", steps)
	}()
	if db.versioned.Load() || db.integer("pragma user_version") != 0 {
		t.Error("THE POINT: a panicking step marked the file done")
	}
	panicking = false
	db_upgrade_file(db, "db/panics.db", steps)
	if versioning_has(db, "laid") {
		t.Error("the step was tried again before the retry delay")
	}
	db.retry = 0
	db_upgrade_file(db, "db/panics.db", steps)
	if !versioning_has(db, "laid") || db.integer("pragma user_version") != 1 {
		t.Error("THE POINT: the step was not tried again after the retry delay")
	}
}

// TestACraftedSystemDatabaseDoesNotStopTheServer: an app.db whose access table
// has another shape, as a crafted restore bundle may carry, fails its step and
// is reported; the restore that brings it up goes on.
func TestACraftedSystemDatabaseDoesNotStopTheServer(t *testing.T) {
	test_data_directory(t)
	db_open("users/mallory/notes/app.db").exec("create table access (x text)")
	db_purge_prefix("users")
	func() {
		defer func() {
			if failure := recover(); failure != nil {
				t.Fatalf("THE POINT: a crafted app.db took the server down: %v", failure)
			}
		}()
		db_app_system_upgrade("mallory")
	}()
	if version := db_open("users/mallory/notes/app.db").integer("pragma user_version"); version != 0 {
		t.Errorf("a failed step moved the version to %d", version)
	}
}

// TestAppSystemUpgradeClosesWhatItOpens: a restore's upgrade walks every app.db
// of the account, so it closes each one it opened rather than holding its
// descriptors.
func TestAppSystemUpgradeClosesWhatItOpens(t *testing.T) {
	directory := test_data_directory(t)
	names := []string{"one", "two", "three"}
	for _, name := range names {
		db_open("users/alice/" + name + "/app.db").exec("create table other (a)")
	}
	db_purge_prefix("users")
	db_app_system_upgrade("alice")
	for _, name := range names {
		path := filepath.Join(directory, "users", "alice", name, "app.db")
		if db_cached(path) {
			t.Errorf("THE POINT: the upgrade left %s open", path)
		}
		if version := db_open("users/alice/" + name + "/app.db").integer("pragma user_version"); version != len(db_system_steps) {
			t.Errorf("%s is at version %d after the upgrade", name, version)
		}
	}
}

// TestRestoreGuardJudgesOnlyAppDatabases: the restore guard compares an app's
// own database, in its db directory, with the app's schema, and leaves core's
// per-user files alone though they share an app's file name and keep versions
// of their own.
func TestRestoreGuardJudgesOnlyAppDatabases(t *testing.T) {
	test_bare_directory(t)
	av := &AppVersion{Version: "1.0", Label: "guarded"}
	av.Database.File = "notifications.db"
	av.Database.Schema = 5
	app := &App{id: "guarded", internal: av}
	av.app = app
	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{"guarded": app}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
	})

	bundle := t.TempDir()
	write := func(relative string, version int) {
		path := filepath.Join(bundle, relative)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		d, err := sql.Open("sqlite3", path)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if _, err := d.Exec(fmt.Sprintf("create table t (a); pragma user_version=%d", version)); err != nil {
			t.Fatal(err)
		}
	}
	write("notifications.db", 9)
	if refused, _ := restore_schema_guard(bundle); refused != "" {
		t.Errorf("THE POINT: core's own notifications.db was judged as the app's, refusing %q", refused)
	}
	write("guarded/db/notifications.db", 9)
	if refused, _ := restore_schema_guard(bundle); refused == "" {
		t.Error("an app database newer than its app was not refused")
	}
}

// TestRestoreSchemaGuardJudgesEachTwinByItsOwnSchema: a development app and
// its published twin share a database file name but not a schema, so each
// database in a bundle is judged by the app whose directory holds it; one in
// a directory no app here has is judged against the lowest of them.
func TestRestoreSchemaGuardJudgesEachTwinByItsOwnSchema(t *testing.T) {
	test_bare_directory(t)
	twin := func(id string, development bool, schema int) *App {
		av := &AppVersion{Version: "1.0", Label: id}
		av.Database.File = "people.db"
		av.Database.Schema = schema
		a := &App{id: id, development: development, internal: av}
		av.app = a
		return a
	}
	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{"people": twin("people", true, 5), "1PublishedPeople": twin("1PublishedPeople", false, 3)}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
	})
	judged := func(relative string, version int) string {
		bundle := t.TempDir()
		path := filepath.Join(bundle, relative)
		if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
			t.Fatal(err)
		}
		d, err := sql.Open("sqlite3", path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := d.Exec(fmt.Sprintf("create table t (a); pragma user_version=%d", version)); err != nil {
			t.Fatal(err)
		}
		d.Close()
		refused, _ := restore_schema_guard(bundle)
		return refused
	}
	// Without the fix the map's order picks which twin's schema a shared
	// file name gets, so each case is asked often enough to meet both.
	for range 64 {
		if refused := judged("people/db/people.db", 5); refused != "" {
			t.Fatalf("the development app's own schema 5 database was refused as %q", refused)
		}
		if refused := judged("1PublishedPeople/db/people.db", 5); refused == "" {
			t.Fatal("a schema 5 database for the published twin, which supports 3, was not refused")
		}
		if refused := judged("elsewhere/db/people.db", 4); refused == "" {
			t.Fatal("a schema 4 database no app here owns was not judged against the lowest schema, 3")
		}
	}
}

// actors_plans answers how networks.db plans each lookup of a hosted account
// by its address, keyed by the function that makes it.
func actors_plans(t *testing.T) map[string]string {
	t.Helper()
	queries := map[string]string{
		"federation_local": "select 1 from actors where network='matrix' and domain=? and deleted=0",
		"federation_user":  "select * from actors where network='matrix' and domain=? and handle=? and deleted=0",
		"xmpp_served":      "select 1 from actors where network='xmpp' and domain=? and deleted=0",
		"reports":          "select 1 from actors where domain=? and deleted=0",
	}
	out := map[string]string{}
	for name, query := range queries {
		values := []any{}
		for range strings.Count(query, "?") {
			values = append(values, "a")
		}
		rows, err := networks_database().internal.Query("explain query plan "+query, values...)
		if err != nil {
			t.Fatal(err)
		}
		var plan []string
		for rows.Next() {
			var id, parent, unused int
			var detail string
			if err := rows.Scan(&id, &parent, &unused, &detail); err != nil {
				t.Fatal(err)
			}
			plan = append(plan, detail)
		}
		rows.Close()
		out[name] = strings.Join(plan, "; ")
	}
	return out
}

// TestActorsAreIndexedByDomain: the Matrix engine looks a hosted account up by
// domain, and by domain and handle, for every room member on every event, and
// XMPP for every stanza. Without an index each lookup reads the whole table,
// which at a few thousand accounts made one event in a 250-member room cost
// most of a second. A fresh install lays the index, and step 19 adds it to an
// install made before it.
func TestActorsAreIndexedByDomain(t *testing.T) {
	judge := func(how string) {
		t.Helper()
		for name, plan := range actors_plans(t) {
			if !strings.Contains(plan, "USING INDEX actors_domain") {
				t.Errorf("THE POINT: on %s, %s's lookup of an account by its address does not use the domain index: %s", how, name, plan)
			}
		}
	}

	test_data_directory(t)
	judge("a fresh install")

	test_bare_directory(t)
	db_upgrade_18()
	for _, plan := range actors_plans(t) {
		if strings.Contains(plan, "actors_domain") {
			t.Fatalf("step 18 already lays the index, so the upgrade below proves nothing: %s", plan)
		}
	}
	db_upgrade_19()
	judge("an install brought up by step 19")
}

// TestAppSystemCurrentLeavesAHandleOthersHoldOpen: db_app brings app.db up
// before an app's migration, on a request, where another opener - an event's
// broadcast state, an access check - can find the same handle meanwhile. It
// used to close the handle it had opened whoever else held it, and their next
// query failed on a closed database.
func TestAppSystemCurrentLeavesAHandleOthersHoldOpen(t *testing.T) {
	test_data_directory(t)
	db_open("users/holder/notes/app.db").exec("create table other (a)")
	db_purge_prefix("users")

	var held *DB
	saved := db_system_steps
	db_system_steps = append(append([]func(*DB) error{}, saved...), func(db *DB) error {
		// Another opener, finding the handle while the steps run.
		held, _, _ = db_open_work("users/holder/notes/app.db")
		return nil
	})
	t.Cleanup(func() { db_system_steps = saved })

	db_app_system_current("holder", "notes")
	if held == nil {
		t.Fatal("setup: the other opener never ran")
	}
	defer held.close()
	if _, err := held.exists("select name from sqlite_master"); err != nil {
		t.Errorf("THE POINT: a handle another opener held was closed under it: %v", err)
	}
}
