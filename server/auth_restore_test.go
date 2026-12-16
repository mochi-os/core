// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"archive/zip"
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/bcrypt"
)

// restore_test_apps puts apps with the given ids, and no others, in the
// registry for the rest of the test.
func restore_test_apps(t *testing.T, ids ...string) {
	t.Helper()
	apps_lock.Lock()
	saved := apps
	apps = map[string]*App{}
	for _, id := range ids {
		apps[id] = &App{id: id}
	}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		apps = saved
		apps_lock.Unlock()
	})
}

// restore_test_json writes value as JSON to name in directory.
func restore_test_json(t *testing.T, directory, name string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, name), data, 0o600); err != nil {
		t.Fatal(err)
	}
}

// restore_test_key makes an entity key pair: the id and the private key, as
// a bundle carries them.
func restore_test_key(t *testing.T) (string, string) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return base58_encode(public), base58_encode(private)
}

// restore_test_database makes a SQLite file at path holding what the
// statements lay.
func restore_test_database(t *testing.T, path string, statements ...string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	database, err := sql.Open("sqlite3", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	for _, statement := range statements {
		if _, err := database.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
}

func TestUserRestoreRoundTrip(t *testing.T) {
	create_test_users_db(t)
	// The bundle's event is for chat, which a restore re-schedules only when
	// it is installed here.
	restore_test_apps(t, "chat")

	db := db_open("db/users.db")
	// create_test_users_db uses the pre-v70 users schema; add the column
	// the restore path writes.
	db.exec("alter table users add column restore_source text not null default ''")
	db.exec("alter table users add column restore_passkeys integer not null default 0")
	db.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null references users(uid) on delete cascade, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	db.exec("create table relinks (user text not null, service text not null, identifier text not null default '', linked integer not null default 0, primary key (user, service))")
	// Tables the auth-restore path reads and writes.
	db.exec("create table totp (user text primary key, secret text not null, verified integer not null default 0, used integer not null default 0, created integer not null)")
	db.exec("create table recovery (id integer primary key, user text not null, hash text not null, created integer not null)")
	db.exec("create table credentials (id text not null primary key, user text not null, public_key blob, sign_count integer, name text, transports text, backup_eligible integer, backup_state integer, created integer)")
	sched := db_open("db/schedule.db")
	sched.exec("create table schedule (id integer primary key, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null)")
	settings := db_open("db/settings.db")
	settings.exec("create table settings ( name text not null primary key, value text not null )")

	// Source server URL so restore_source has a non-empty value to verify:
	// the export is asked by a domain the server serves.
	setup_domains_test_schema().exec("insert into domains (domain, verified, created, updated) values ('test.example', 1, 1, 1)")

	// Source user: a private person entity, a durable schedule event, and
	// one attachment file under an app subtree.
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	id := base58_encode(pub)
	private := base58_encode(priv)
	src := "u-src"
	db.exec("insert into users (uid, username) values (?, ?)", src, "src@example.com")
	db.exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, '', 'person', 'Src', 'private', '', 0)",
		id, private, fingerprint(id), src)
	sched.exec("insert into schedule (user, app, due, event, data, interval, created) values (?, 'chat', 555, 'remind', '{}', 0, 1)", src)

	// Restorable auth credentials: a verified authenticator secret, two
	// recovery-code hashes, and a 2FA requirement (email + authenticator).
	db.exec("update users set methods='email,totp' where uid=?", src)
	db.exec("insert into totp (user, secret, verified, created) values (?, 'JBSWY3DPEHPK3PXP', 1, 100)", src)
	for _, code := range []string{"code-a", "code-b"} {
		hash, err := bcrypt.GenerateFromPassword([]byte(code), bcrypt.DefaultCost)
		if err != nil {
			t.Fatal(err)
		}
		db.exec("insert into recovery (user, hash, created) values (?, ?, 100)", src, string(hash))
	}
	// A registered passkey: not restored (origin-bound), but the destination
	// records that the source had one so the banner can prompt re-registration.
	db.exec("insert into credentials (id, user, created) values ('cred-1', ?, 100)", src)

	attach := filepath.Join(data_dir, "users", src, "chat", "files")
	if err := os.MkdirAll(attach, 0o700); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(attach, "note.txt"), []byte("hello world"), 0o600); err != nil {
		t.Fatalf("write: %v", err)
	}

	// The source follows and is followed by two people, one of whom this
	// server blocks once the bundle is made: the bundle never saw the block.
	networks_create(networks_database())
	followed := db_user(user_by_uid(src), "user")
	for _, actor := range []string{"https://remote.example/u/blocked", "https://remote.example/u/kept"} {
		followed.exec("insert into followers (account, actor, inbox, created) values ('f1', ?, ?, 1)", actor, actor+"/inbox")
		followed.exec("insert into following (account, actor, activity, created) values ('f1', ?, ?, 1)", actor, actor+"#follow")
	}

	passphrase := "correct horse battery staple"
	rel, err := user_export(src, "settings", passphrase, "Test.Example:443")
	if err != nil {
		t.Fatalf("export: %v", err)
	}
	zip_path := filepath.Join(data_dir, "users", src, "settings", "files", rel)

	// ---- Restore into a fresh destination ----
	// Its users row comes first, as the restore handler inserts it before
	// staging anything: storage is made only for a uid with an account.
	dst := "u-dst"
	db.exec("insert into users (uid, username) values (?, ?)", dst, "dst@example.com")
	stage := filepath.Join(data_dir, "users", dst, "restore", "staging")
	bundle, err := restore_unzip(zip_path, stage, file_maximum_storage)
	if err != nil {
		t.Fatalf("unzip: %v", err)
	}

	var manifest export_manifest
	if err := restore_read_json(filepath.Join(bundle, "manifest.json"), &manifest); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	keys, err := restore_decrypt_keys(filepath.Join(bundle, "keys.age"), passphrase)
	if err != nil {
		t.Fatalf("decrypt: %v", err)
	}
	// Decrypt secrets before the swap (the real flow decrypts in
	// web_auth_restore, before restore_apply runs the swap that consumes
	// secrets.age from the bundle).
	secrets, err := restore_decrypt_secrets(filepath.Join(bundle, "secrets.age"), passphrase)
	if err != nil {
		t.Fatalf("decrypt secrets: %v", err)
	}
	var account export_account
	if err := restore_read_json(filepath.Join(bundle, "user.json"), &account); err != nil {
		t.Fatalf("user.json: %v", err)
	}
	if primary := restore_primary_entity(account); primary != id {
		t.Fatalf("primary entity = %q, want %q", primary, id)
	}
	if !export_manifest_signed_by(manifest, id) {
		t.Fatal("manifest signature did not verify")
	}
	if app, _ := restore_schema_guard(bundle); app != "" {
		t.Fatalf("schema guard refused unexpectedly: %q", app)
	}

	networks_database().exec("insert into blocked (actor, created) values ('https://remote.example/u/blocked', 1)")

	if err := restore_swap(dst, bundle); err != nil {
		t.Fatalf("swap: %v", err)
	}
	restore_entities(dst, account, keys)
	restore_schedule(dst, bundle)
	restore_auth(dst, account, secrets)
	restore_finish_account(dst, manifest, bundle)

	// ---- Assertions on the destination ----
	restored := db_user(user_by_uid(dst), "user")
	for _, table := range []string{"followers", "following"} {
		if found, _ := restored.exists("select 1 from " + table + " where actor='https://remote.example/u/blocked'"); found {
			t.Errorf("THE POINT: the restored %s still hold a person this server blocks", table)
		}
		if found, _ := restored.exists("select 1 from " + table + " where actor='https://remote.example/u/kept'"); !found {
			t.Errorf("CONTROL: the restored %s lost a person this server does not block", table)
		}
	}
	var got Entity
	if !db.scan(&got, "select * from entities where id=?", id) {
		t.Fatal("entity not restored")
	}
	if got.User != dst {
		t.Errorf("entity owner = %q, want %q", got.User, dst)
	}
	if got.Private != private {
		t.Error("entity private key not restored")
	}

	data, err := os.ReadFile(filepath.Join(data_dir, "users", dst, "chat", "files", "note.txt"))
	if err != nil || string(data) != "hello world" {
		t.Errorf("attachment = %q (err %v), want 'hello world'", data, err)
	}

	if any, _ := sched.exists("select 1 from schedule where user=? and event='remind' and due=555", dst); !any {
		t.Error("schedule event not re-inserted for the destination uid")
	}

	row, _ := db.row("select restore_source from users where uid=?", dst)
	if row == nil || as_string(row["restore_source"]) != "https://test.example" {
		t.Errorf("restore_source = %v, want https://test.example", row)
	}

	// Authenticator secret restored (device-independent, so it travels).
	trow, _ := db.row("select secret, verified from totp where user=?", dst)
	if trow == nil || as_string(trow["secret"]) != "JBSWY3DPEHPK3PXP" || as_int64(trow["verified"]) != 1 {
		t.Errorf("totp not restored: %v", trow)
	}
	// Recovery-code hashes restored (the user's saved codes keep working).
	if n, _ := db.row("select count(*) as count from recovery where user=?", dst); n == nil || as_int64(n["count"]) != 2 {
		t.Errorf("recovery codes = %v, want 2", n)
	}
	// The 2FA requirement (email + authenticator) carries over, since the
	// authenticator came back verified.
	mrow, _ := db.row("select methods, disabled from users where uid=?", dst)
	if mrow == nil || as_string(mrow["methods"]) != "email,totp" {
		t.Errorf("methods = %v, want email,totp", mrow)
	}
	if mrow != nil && as_string(mrow["disabled"]) != "" {
		t.Errorf("disabled = %q, want empty", as_string(mrow["disabled"]))
	}
	// The source had a passkey; the destination flags it for the re-register
	// banner (passkeys themselves don't travel).
	if prow, _ := db.row("select restore_passkeys from users where uid=?", dst); prow == nil || as_int64(prow["restore_passkeys"]) != 1 {
		t.Errorf("restore_passkeys = %v, want 1", prow)
	}
}

// TestRestoreSafeMethods verifies the filter never carries a requirement onto
// a factor that can't be re-established on the destination, and never leaves
// the user with no usable login path.
func TestRestoreSafeMethods(t *testing.T) {
	cases := []struct {
		name              string
		methods, disabled string
		totp, recovery    bool
		want_methods      string
		want_disabled     string
	}{
		// Authenticator restored: a 2FA requirement carries over intact.
		{"2fa-totp-restored", "email,totp", "", true, true, "email,totp", ""},
		// Authenticator NOT restored: drop the totp requirement (else lockout).
		{"2fa-totp-missing", "email,totp", "", false, false, "email", ""},
		// Passkey-only required, passkey can't be restored: requirement dropped.
		{"passkey-required", "passkey", "", false, false, "", ""},
		// Passkey-only with email explicitly disabled, passkey gone: un-disable
		// email so the user isn't locked out.
		{"passkey-only-email-disabled", "passkey", "email", false, false, "", ""},
		// Disabling an unavailable factor (passkey) is harmless and preserved.
		{"disable-passkey", "", "passkey", false, false, "", "passkey"},
		// Most users: nothing required, nothing disabled.
		{"baseline", "", "", false, false, "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, d := restore_safe_methods(c.methods, c.disabled, c.totp, c.recovery)
			if m != c.want_methods {
				t.Errorf("methods = %q, want %q", m, c.want_methods)
			}
			if d != c.want_disabled {
				t.Errorf("disabled = %q, want %q", d, c.want_disabled)
			}
		})
	}
}

// TestExportSourceServer: a bundle names the server by the domain the export
// was asked by, where the server serves it, and by none otherwise - not the
// first domain row, nor the email sender's domain, no domain being the
// server's own; a bundle naming none restores with no source recorded.
func TestExportSourceServer(t *testing.T) {
	test_data_directory(t)
	setup_domains_test_schema().exec("insert into domains (domain, verified, created, updated) values ('a.example', 1, 1, 1), ('served.example', 1, 1, 1), ('unverified.example', 0, 1, 1)")
	db_open("db/settings.db").exec("create table if not exists settings (name text not null primary key, value text not null)")
	setting_set("email_from", "noreply@mail.example")
	for host, want := range map[string]string{
		"served.example":      "https://served.example",
		"Served.Example:8443": "https://served.example",
		"":                    "",
		"elsewhere.example":   "",
		"unverified.example":  "",
		"127.0.0.1:8081":      "",
	} {
		if got := export_source_server(host); got != want {
			t.Errorf("THE POINT: the source of an export asked by %q = %q, want %q", host, got, want)
		}
	}
	if origin := restore_source_origin(export_source_server("")); origin != "" {
		t.Errorf("a bundle naming no source restored as from %q", origin)
	}
}

func TestRestoreSourceOrigin(t *testing.T) {
	cases := []struct {
		name   string
		source string
		want   string
	}{
		// The shape export_source_server produces survives unchanged.
		{"plain", "https://mochi.example", "https://mochi.example"},
		{"trailing-slash", "https://mochi.example/", "https://mochi.example"},
		{"port", "https://mochi.example:8443", "https://mochi.example:8443"},
		{"case", "HTTPS://Mochi.Example", "https://mochi.example"},
		// Anything a legitimate export can't contain is dropped entirely.
		{"empty", "", ""},
		{"http", "http://mochi.example", ""},
		{"script", "javascript:alert(1)", ""},
		{"script-slashes", "javascript://mochi.example%0aalert(1)", ""},
		{"credentials", "https://user:secret@mochi.example", ""},
		{"path", "https://mochi.example/phish", ""},
		{"query", "https://mochi.example?q=1", ""},
		{"fragment", "https://mochi.example#f", ""},
		{"garbage", "not a url", ""},
		{"relative", "mochi.example", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := restore_source_origin(c.source); got != c.want {
				t.Errorf("restore_source_origin(%q) = %q, want %q", c.source, got, c.want)
			}
		})
	}
}

// restore_integrity_guard quick_checks every *.db in a user-supplied restore
// bundle before it is swapped into place. The manifest file-hash is
// self-attested, so it cannot prove a DB is sound.
//
// Application Interface Exception - see license.txt and license-exception.md.
func TestRestoreIntegrityGuard(t *testing.T) {
	bundle := t.TempDir()
	write := func(rel string, content []byte) {
		p := filepath.Join(bundle, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, content, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	// A clean sqlite DB nested in the bundle.
	clean_path := filepath.Join(bundle, "app", "db", "clean.db")
	if err := os.MkdirAll(filepath.Dir(clean_path), 0o755); err != nil {
		t.Fatal(err)
	}
	c, err := sql.Open("sqlite3", "file:"+clean_path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec("create table t (id integer primary key); insert into t values (1)"); err != nil {
		t.Fatal(err)
	}
	c.Close()

	// Non-.db files and a .db-wal sibling must be ignored (only *.db is checked).
	write("notes.txt", []byte("not a database, and not checked"))
	write("app/db/clean.db-wal", []byte("garbage wal, not a standalone db"))

	// An all-clean bundle passes.
	if bad, err := restore_integrity_guard(bundle); bad != "" || err != nil {
		t.Fatalf("clean bundle rejected: bad=%q err=%v", bad, err)
	}

	// A corrupt .db is rejected and named.
	write("app2/db/corrupt.db", []byte("this is not a sqlite database — it is garbage bytes"))
	bad, err := restore_integrity_guard(bundle)
	if err != nil {
		t.Fatalf("guard errored: %v", err)
	}
	if bad != "corrupt.db" {
		t.Fatalf("corrupt DB not rejected (bad=%q, want corrupt.db)", bad)
	}
}

// restore_panic_bundle stages, for uid, what web_auth_restore hands the
// restore goroutine: a bundle whose user.db is already at version 1 yet has no
// accounts table, a person entity with its key, and a connected-account secret.
// The secret's update then meets the missing table and restore_auth panics.
func restore_panic_bundle(t *testing.T, uid string) (string, export_account, map[string]string, *export_secrets) {
	t.Helper()
	directory := purge_test_env(t, uid)
	// A restore's account is a placeholder until it is made active.
	db_open("db/users.db").exec("update users set status='pending-restore' where uid=?", uid)
	// The core tables the purge's entity tombstone writes to: the directory's
	// rows, and the withdrawals each removed row records until it goes out.
	db_open("db/directory.db").exec("create table if not exists entries (entity text not null, peer text not null, seen integer not null, primary key (entity, peer))")
	db_open("db/directory.db").exec(withdrawals_schema)
	db_open("db/queue.db").exec("create table if not exists queue (id text primary key, from_entity text not null, to_entity text not null)")
	bundle := filepath.Join(directory, "restore", "staging")
	if err := os.MkdirAll(bundle, 0o700); err != nil {
		t.Fatal(err)
	}
	// Its user.db holds the accounts and keys tables as a restore requires
	// them (restore_shape), and its networks.db, past every step, holds no
	// table at all, so putting back a push secret panics.
	for file, statements := range map[string][]string{
		"user.db": {
			"create table preferences (name text primary key, value text not null)",
			"create table accounts (id text not null primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null, verified integer not null default 0, enabled integer not null default 1, \"default\" text not null default '', last_delivered integer not null default 0, device text not null default '', failures integer not null default 0, login text not null default '')",
			"create table keys (account text not null, kind text not null, algorithm text not null, public text not null, private text not null default '', created integer not null, primary key (account, kind))",
			fmt.Sprintf("pragma user_version=%d", len(db_user_steps["user"])),
		},
		"networks.db": {fmt.Sprintf("pragma user_version=%d", len(networks_steps))},
	} {
		raw, err := sql.Open("sqlite3", filepath.Join(bundle, file))
		if err != nil {
			t.Fatal(err)
		}
		for _, statement := range statements {
			if _, err := raw.Exec(statement); err != nil {
				t.Fatal(err)
			}
		}
		raw.Close()
	}

	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id := base58_encode(public)
	account := export_account{Entities: []export_entity{{ID: id, Class: "person", Name: "Panic", Privacy: "private"}}}
	keys := map[string]string{id: base58_encode(private)}
	secrets := &export_secrets{Accounts: []export_account_secret{{Id: "connected", Data: "{}"}}, Subscriptions: []export_subscription_secret{{Token: "token", Auth: "auth", Key: "key"}}}
	return bundle, account, keys, secrets
}

// TestRestorePanicFailsTheRestore: the restore runs on a goroutine of its own,
// where a panic nothing recovers ends the process. A bundle that makes a step
// panic must instead fail its restore and remove the placeholder account, as
// any other failure does - and the removal must survive the same bundle's
// user.db, which also lacks the group memberships table.
func TestRestorePanicFailsTheRestore(t *testing.T) {
	// The bundle must really reach the panic, or the guard is never exercised.
	bundle, account, keys, secrets := restore_panic_bundle(t, "u-probe")
	panicked := func() (fault any) {
		defer func() { fault = recover() }()
		restore_apply("u-probe", bundle, export_manifest{}, account, keys, secrets)
		return nil
	}()
	if !strings.Contains(fmt.Sprint(panicked), "no such table: subscriptions") {
		t.Fatalf("the crafted bundle no longer makes restore_auth panic (got %v); the test proves nothing", panicked)
	}

	uid := "u-panic"
	bundle, account, keys, secrets = restore_panic_bundle(t, uid)
	restore_run(uid, bundle, export_manifest{}, account, keys, secrets)

	users := db_open("db/users.db")
	if exists, _ := users.exists("select 1 from users where uid=?", uid); exists {
		t.Error("the placeholder account survived a restore that panicked")
	}
	if exists, _ := users.exists("select 1 from entities where user=?", uid); exists {
		t.Error("the restored entity survived a restore that panicked")
	}
	if _, err := os.Stat(filepath.Join(data_dir, "users", uid)); !os.IsNotExist(err) {
		t.Errorf("the account's directory survived a restore that panicked: %v", err)
	}
}

// TestRestoreStoppedOnceActive: a restore a panic stops once the user is
// active - in the settling of their hosted accounts, which runs after the
// activation - keeps the user, their data and the mark that settles their
// accounts at the next start; one stopped before still fails and deletes the
// placeholder.
func TestRestoreStoppedOnceActive(t *testing.T) {
	uid := "u-settling"
	directory := purge_test_env(t, uid)
	users := db_open("db/users.db")
	users.exec("update users set status='active' where uid=?", uid)
	if err := os.MkdirAll(filepath.Dir(restore_mark(uid)), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(restore_mark(uid), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	restore_stopped(uid)
	if exists, _ := users.exists("select 1 from users where uid=? and status='active'", uid); !exists {
		t.Error("THE POINT: an active user whose restore stopped while settling was deleted")
	}
	if _, err := os.Stat(filepath.Join(directory, "keep")); err != nil {
		t.Errorf("THE POINT: the active user's data went: %v", err)
	}
	if !file_exists(restore_mark(uid)) {
		t.Error("THE POINT: the mark that settles their accounts at the next start went")
	}

	users.exec("update users set status='pending-restore' where uid=?", uid)
	restore_stopped(uid)
	if exists, _ := users.exists("select 1 from users where uid=?", uid); exists {
		t.Error("CONTROL: a placeholder whose restore stopped before activation was kept")
	}
}

// TestRestoreCleanupSurvivesAPanickingPurge: the startup sweep removes
// placeholders a restart left behind, on a goroutine of its own. A placeholder
// whose purge panics must not end the process at every start, nor keep the
// placeholders after it from being removed.
func TestRestoreCleanupSurvivesAPanickingPurge(t *testing.T) {
	purge_test_env(t, "u-first")
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-second', 'u-second@example.com')")
	users.exec("update users set status='pending-restore'")
	sessions := db_open("db/sessions.db")
	sessions.exec("insert into sessions (user) values ('u-first'), ('u-second')")
	// Every purge now panics part way, after it has ended the sessions.
	users.exec("drop table totp")

	restore_cleanup_orphans()

	if exists, _ := sessions.exists("select 1 from sessions where user='u-second'"); exists {
		t.Error("the sweep stopped at the first placeholder whose purge panicked")
	}
}

// TestRestoreHandlesGoThroughReserve. A bundle's handles were inserted
// straight into the registry, so a hand-edited handles.json took names closed
// to everyone, names kept for administrators, names past the owner's limit,
// names on domains other people run and suffix names under someone else's
// handle, with whatever parent and time the file gave.
func TestRestoreHandlesGoThroughReserve(t *testing.T) {
	alice, root := create_handles_test_env(t)
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	// A domain another user runs, which no one else reserves on.
	db_open("db/domains.db").exec("insert into domains (domain, created, updated) values ('elsewhere.example', 1, 1)")
	if _, err := route_create("elsewhere.example", "/", "app", "feeds", "", "u-root", 0); err != nil {
		t.Fatal(err)
	}
	bundle := t.TempDir()
	restore_test_json(t, bundle, "handles.json", []export_handle{
		{Domain: "example.com", Name: "www", Kind: "handle"},
		{Domain: "example.com", Name: "admin", Kind: "handle"},
		{Domain: "example.com", Name: "rooty_support", Kind: "handle"},
		{Domain: "elsewhere.example", Name: "alicia", Kind: "handle"},
		// Listed before the name it sits under, with no parent and an old time.
		{Domain: "example.com", Name: "alice_news", Kind: "handle", Created: 5},
		{Domain: "example.com", Name: "alice", Kind: "handle", Created: 5},
		{Domain: "example.com", Name: "carol", Kind: "handle"},
	})

	restore_handles(alice.UID, bundle)

	held := map[string]handle{}
	for _, h := range handles_user(alice.UID) {
		held[h.Domain+"/"+h.Name] = h
	}
	for name, rule := range map[string]string{
		"example.com/www":           "closed to everyone",
		"example.com/admin":         "kept for administrators",
		"example.com/rooty_support": "under another user's handle",
		"elsewhere.example/alicia":  "on a domain the user may not reserve on",
		"example.com/carol":         "past the user's limit of one",
	} {
		if _, ok := held[name]; ok {
			t.Errorf("THE POINT: the restore reserved %s, a name %s", name, rule)
		}
	}
	if bare, ok := held["example.com/alice"]; !ok {
		t.Error("CONTROL: the user's own free handle was not reserved again")
	} else if bare.Created < now()-60 {
		t.Errorf("the handle took its time from the file: %d", bare.Created)
	}
	if suffix, ok := held["example.com/alice_news"]; !ok || suffix.Parent != "alice" {
		t.Errorf("the name under the user's handle = %+v, want it reserved under alice", suffix)
	}
}

// TestRestoreRefusesAWorkFactorAboveTheExports. scrypt's work factor is read
// from the uploaded file before the passphrase is tried, and the library
// accepts up to 2^22 - 4 GiB of memory for one request.
func TestRestoreRefusesAWorkFactorAboveTheExports(t *testing.T) {
	path := filepath.Join(t.TempDir(), "keys.age")
	if err := export_encrypt("correct horse battery staple", path, []byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	written, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	stanza := regexp.MustCompile(`(?m)^-> scrypt (\S+) (\d+)$`).FindSubmatch(written)
	if stanza == nil || string(stanza[2]) != strconv.Itoa(export_work_factor) {
		t.Fatalf("the export is not written at export_work_factor (%d): %q", export_work_factor, stanza)
	}
	if keys, err := restore_decrypt_keys(path, "correct horse battery staple"); err != nil || keys == nil {
		t.Fatalf("CONTROL: a file as the export writes it did not decrypt: %v", err)
	}

	// The same file claiming one step more.
	raised := bytes.Replace(written, stanza[0], []byte("-> scrypt "+string(stanza[1])+" "+strconv.Itoa(export_work_factor+1)), 1)
	if err := os.WriteFile(path, raised, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := restore_decrypt_keys(path, "correct horse battery staple"); err == nil || !strings.Contains(err.Error(), "work factor too large") {
		t.Errorf("THE POINT: keys.age above the export's work factor was not refused before the work: %v", err)
	}
	if _, err := restore_decrypt_secrets(path, "correct horse battery staple"); err == nil || !strings.Contains(err.Error(), "work factor too large") {
		t.Errorf("THE POINT: secrets.age above the export's work factor was not refused before the work: %v", err)
	}
}

// TestRestoreUnzipBoundsItsEntries. Empty entries cost no bytes against the
// quota, so five million of them were five million inodes.
func TestRestoreUnzipBoundsItsEntries(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bundle.zip")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	writer := zip.NewWriter(file)
	// One directory, named again and again: the count is of entries, and the
	// disk is spared.
	const entries = 100_001
	for i := 0; i < entries; i++ {
		if _, err := writer.CreateHeader(&zip.FileHeader{Name: "top/same/"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	file.Close()
	if _, err := restore_unzip(path, t.TempDir(), 1<<20); err == nil || !strings.Contains(err.Error(), "too many entries") {
		t.Errorf("THE POINT: a bundle of %d entries was unpacked: %v", entries, err)
	}

	// The count is taken before zip.OpenReader, which holds a File for every
	// record it reads, and of the records themselves: the reader reads on
	// past the count the end record declares, so a bundle declaring 65,536
	// fewer (the same count to the reader's 16-bit check) is refused too.
	archive, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	position := binary.LittleEndian.Uint64(archive[len(archive)-22-20+8:])
	if binary.LittleEndian.Uint32(archive[position:]) != 0x06064b50 {
		t.Fatal("the archive holds no zip64 end record")
	}
	binary.LittleEndian.PutUint64(archive[position+24:], entries-65536)
	binary.LittleEndian.PutUint64(archive[position+32:], entries-65536)
	understated := filepath.Join(t.TempDir(), "understated.zip")
	if err := os.WriteFile(understated, archive, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, archive := range map[string]string{"declared": path, "understated": understated} {
		if _, err := restore_unzip(archive, t.TempDir(), 1<<20); err == nil || !strings.Contains(err.Error(), "zip directory") {
			t.Errorf("THE POINT: the %s bundle of %d entries was not refused before the reader: %v", name, entries, err)
		}
	}

	// The directory's bytes are bounded too: a few records with long fields
	// cost the reader as much as many short ones.
	long := filepath.Join(t.TempDir(), "long.zip")
	file, err = os.Create(long)
	if err != nil {
		t.Fatal(err)
	}
	writer = zip.NewWriter(file)
	comment := strings.Repeat("c", 65000)
	for i := 0; i <= restore_directory_maximum/65000; i++ {
		if _, err := writer.CreateHeader(&zip.FileHeader{Name: "top/same/", Comment: comment}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	file.Close()
	if _, err := restore_unzip(long, t.TempDir(), 1<<20); err == nil || !strings.Contains(err.Error(), "zip directory exceeds") {
		t.Errorf("THE POINT: a zip directory past %d bytes was read: %v", restore_directory_maximum, err)
	}

	// CONTROL: a bundle as the export writes it, zip64 included, passes.
	small := filepath.Join(t.TempDir(), "small.zip")
	file, err = os.Create(small)
	if err != nil {
		t.Fatal(err)
	}
	writer = zip.NewWriter(file)
	for i := 0; i < 70_000; i++ {
		if _, err := writer.CreateHeader(&zip.FileHeader{Name: "top/same/"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	file.Close()
	if err := restore_directory_scan(small); err != nil {
		t.Errorf("CONTROL: a zip64 bundle of 70,000 entries was refused: %v", err)
	}
	if _, err := restore_unzip(small, t.TempDir(), 1<<20); err != nil {
		t.Errorf("CONTROL: a zip64 bundle of 70,000 entries was not unpacked: %v", err)
	}
}

// TestRestoreBoundsItsMetadataFiles. A bundle's metadata files are read whole,
// and restore_unzip bounded only the bundle's total, so one manifest.json of
// the 10 GiB a bundle may unpack to was read into memory before the
// passphrase was tried.
func TestRestoreBoundsItsMetadataFiles(t *testing.T) {
	// restore_unzip: a metadata file at the root is refused past its own
	// maximum; the same bytes deeper are a user's file.
	unzip := func(name string, size int64) error {
		path := filepath.Join(t.TempDir(), "bundle.zip")
		file, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		writer := zip.NewWriter(file)
		if _, err := writer.Create("top/"); err != nil {
			t.Fatal(err)
		}
		entry, err := writer.Create(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := io.CopyN(entry, restore_spaces{}, size); err != nil {
			t.Fatal(err)
		}
		if err := writer.Close(); err != nil {
			t.Fatal(err)
		}
		file.Close()
		_, err = restore_unzip(path, t.TempDir(), file_maximum_storage)
		return err
	}
	for _, c := range []struct {
		name    string
		size    int64
		refused bool
	}{
		{"top/manifest.json", restore_manifest_maximum + 1, true},
		{"top/manifest.json", restore_manifest_maximum, false},
		{"top/user.json", restore_metadata_maximum + 1, true},
		{"top/keys.age", restore_metadata_maximum + 1, true},
		{"top/user.json", restore_metadata_maximum, false},
		{"/top/user.json", restore_metadata_maximum + 1, true},
		{"top/chat/files/notes.json", restore_metadata_maximum + 1, false},
	} {
		err := unzip(c.name, c.size)
		if c.refused && (err == nil || !strings.Contains(err.Error(), "exceeds")) {
			t.Errorf("THE POINT: %s of %d bytes was unpacked: %v", c.name, c.size, err)
		}
		if !c.refused && err != nil {
			t.Errorf("CONTROL: %s of %d bytes was refused: %v", c.name, c.size, err)
		}
	}

	// restore_read_json: whatever put the file there.
	read := func(name string, size int64) error {
		path := filepath.Join(t.TempDir(), name)
		body := []byte(`{"version": 1}`)
		body = append(body, bytes.Repeat([]byte(" "), int(size)-len(body))...)
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		var value map[string]any
		return restore_read_json(path, &value)
	}
	if err := read("user.json", restore_metadata_maximum); err != nil {
		t.Errorf("CONTROL: user.json at its maximum was refused: %v", err)
	}
	if err := read("user.json", restore_metadata_maximum+1); err == nil {
		t.Error("THE POINT: user.json past its maximum was read")
	}
	if err := read("manifest.json", restore_metadata_maximum+1); err != nil {
		t.Errorf("CONTROL: a manifest naming many files was refused: %v", err)
	}
	if err := read("manifest.json", restore_manifest_maximum+1); err == nil {
		t.Error("THE POINT: manifest.json past its maximum was read")
	}

	// restore_decrypt: the plaintext is bounded as it is read.
	encrypted := func(size int64) string {
		path := filepath.Join(t.TempDir(), "secrets.age")
		if err := export_encrypt("correct horse battery staple", path, bytes.Repeat([]byte(" "), int(size))); err != nil {
			t.Fatal(err)
		}
		return path
	}
	if plain, err := restore_decrypt(encrypted(restore_metadata_maximum), "correct horse battery staple"); err != nil || int64(len(plain)) != restore_metadata_maximum {
		t.Errorf("CONTROL: secrets.age at its maximum did not decrypt: %d bytes, %v", len(plain), err)
	}
	if _, err := restore_decrypt(encrypted(restore_metadata_maximum+1), "correct horse battery staple"); err == nil {
		t.Error("THE POINT: secrets.age decrypting past its maximum was read whole")
	}
}

// restore_spaces reads as an endless run of spaces.
type restore_spaces struct{}

func (restore_spaces) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	return len(p), nil
}

// restore_trickle reads its body as an upload arrives, and runs once, part
// way through, as a second upload would arrive.
type restore_trickle struct {
	body  io.Reader
	read  int
	after int
	once  func()
}

func (r *restore_trickle) Read(p []byte) (int, error) {
	if len(p) > 4096 {
		p = p[:4096]
	}
	n, err := r.body.Read(p)
	r.read += n
	if r.once != nil && r.read > r.after {
		r.once()
		r.once = nil
	}
	return n, err
}

// restore_trickle_post posts a restore whose bundle is size bytes of nothing,
// with once run when the upload is past its first after bytes.
func restore_trickle_post(t *testing.T, email, code string, size, after int, once func()) (int, string) {
	t.Helper()
	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	writer.WriteField("email", email)
	writer.WriteField("passphrase", "pp")
	writer.WriteField("code", code)
	part, err := writer.CreateFormFile("bundle", "bundle.zip")
	if err != nil {
		t.Fatal(err)
	}
	part.Write(bytes.Repeat([]byte("a"), size))
	writer.Close()
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("POST", "/_/auth/restore", &restore_trickle{body: body, after: after, once: once})
	c.Request.Header.Set("Content-Type", writer.FormDataContentType())
	web_auth_restore(c)
	var answer struct {
		Error string `json:"error"`
	}
	json.Unmarshal(recorder.Body.Bytes(), &answer)
	return recorder.Code, answer.Error
}

// TestRestoreRunsOneAtATime. Nothing limited concurrent restores, so several
// uploads' unzips, scrypt decrypts and applies stacked on one server.
func TestRestoreRunsOneAtATime(t *testing.T) {
	create_test_users_db(t)
	restore_tables_create(t)
	db_open("db/users.db").exec("insert into users (uid, username) values ('u1', 'first@example.com')")
	users := db_open("db/users.db")

	// Another restore running: refused before the code is spent.
	restore_code_issue(t, "new@example.com", "GOODCODE12", now()+3600)
	restore_slot <- struct{}{}
	status, reason, created := restore_post(t, "new@example.com", "GOODCODE12")
	<-restore_slot
	if status != http.StatusServiceUnavailable || reason != "restore_busy" || created {
		t.Errorf("THE POINT: an upload while a restore runs got %d/%q (account made: %v), want 503/restore_busy", status, reason, created)
	}
	status, reason, _ = restore_post(t, "new@example.com", "GOODCODE12")
	if reason == "invalid_code" || reason == "missing_code" || reason == "restore_busy" {
		t.Errorf("the refusal spent the code: the next attempt got %d/%q", status, reason)
	}
	if len(restore_slot) != 0 {
		t.Error("a refused bundle left the restore slot taken")
	}

	// Another restore starting while this upload was still arriving: refused
	// when the bundle has arrived, and the placeholder removed.
	restore_code_issue(t, "later@example.com", "LATERCODE1", now()+3600)
	taken := false
	status, reason = restore_trickle_post(t, "later@example.com", "LATERCODE1", 256*1024, 128*1024, func() {
		restore_slot <- struct{}{}
		taken = true
	})
	if taken {
		<-restore_slot
	} else {
		t.Fatal("the upload ended before the second restore started: the test proves nothing")
	}
	if status != http.StatusServiceUnavailable || reason != "restore_busy" {
		t.Errorf("THE POINT: a bundle that arrived while another restore ran got %d/%q, want 503/restore_busy", status, reason)
	}
	if exists, _ := users.exists("select 1 from users where username='later@example.com'"); exists {
		t.Error("the refused upload's placeholder account was left behind")
	}
	// Refused for capacity, not for the code: the code is still good.
	if row, _ := db_open("db/sessions.db").row("select 1 from codes where code='LATERCODE1' and username='later@example.com'"); row == nil {
		t.Error("THE POINT: a bundle refused because another restore took the slot spent its emailed code")
	}
}

// TestRestoreTakesOnlyRecoveryHashesThisServerMakes. Every recovery code is
// compared with every hash at the cost the hash names, and Go accepts up to
// 31: a day of a core per comparison.
func TestRestoreTakesOnlyRecoveryHashesThisServerMakes(t *testing.T) {
	test_data_directory(t)
	db_create()
	uid := "u-recovery"
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values (?, ?)", uid, "recovery@example.com")
	good, err := bcrypt.GenerateFromPassword([]byte("code-1"), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	cheap, err := bcrypt.GenerateFromPassword([]byte("code-2"), bcrypt.MinCost)
	if err != nil {
		t.Fatal(err)
	}
	expensive := strings.Replace(string(good), fmt.Sprintf("$%d$", bcrypt.DefaultCost), "$31$", 1)
	if cost, err := bcrypt.Cost([]byte(expensive)); err != nil || cost != 31 {
		t.Fatalf("the crafted hash is not cost 31 (%d, %v): the test proves nothing", cost, err)
	}
	recovery := []export_recovery{{Hash: expensive, Created: 1}, {Hash: string(cheap), Created: 1}, {Hash: "not-a-hash", Created: 1}}
	for i := 0; i < recovery_code_count+2; i++ {
		recovery = append(recovery, export_recovery{Hash: string(good), Created: 1})
	}

	restore_auth(uid, export_account{}, &export_secrets{Recovery: recovery})

	rows, _ := users.rows("select hash from recovery where user=?", uid)
	for _, row := range rows {
		if cost, err := bcrypt.Cost([]byte(as_string(row["hash"]))); err != nil || cost != bcrypt.DefaultCost {
			t.Errorf("THE POINT: the restore took a recovery hash of cost %d (%v)", cost, err)
		}
	}
	if len(rows) != recovery_code_count {
		t.Errorf("the restore took %d recovery hashes, want a set of %d", len(rows), recovery_code_count)
	}
}

// TestRestoreScheduleGoesThroughScheduleCreate. The bundle's events were
// inserted as given: any app, any payload, any repeat - one second, or a
// negative one that fires every minute for ever.
func TestRestoreScheduleGoesThroughScheduleCreate(t *testing.T) {
	test_data_directory(t)
	db_create()
	restore_test_apps(t, "chat")
	bundle := t.TempDir()
	restore_test_json(t, bundle, "schedule.json", []export_schedule{
		{App: "chat", Due: 555, Event: "remind", Data: "{}", Created: 1},
		{App: "chat", Due: 556, Event: "tick", Data: "{}", Interval: 1, Created: 1},
		{App: "chat", Due: 557, Event: "backwards", Data: "{}", Interval: -5, Created: 1},
		{App: "ghost", Due: 558, Event: "haunt", Data: "{}", Created: 1},
		{App: "chat", Due: 559, Event: "heavy", Data: `{"blob":"` + strings.Repeat("x", schedule_data_maximum) + `"}`, Created: 1},
		{App: "chat", Due: 560, Event: "long" + strings.Repeat("e", 100), Data: "{}", Created: 1},
	})

	restore_schedule("u-schedule", bundle)
	if found, _ := schedule_db().exists("select 1 from schedule where user='u-schedule' and length(event)>100"); found {
		t.Error("THE POINT: the restore scheduled an event whose name is no function's")
	}

	stored := map[string]int64{}
	rows, _ := schedule_db().rows("select event, interval from schedule where user='u-schedule'")
	for _, row := range rows {
		stored[as_string(row["event"])] = as_int64(row["interval"])
	}
	for event, why := range map[string]string{
		"backwards": "a negative repeat",
		"haunt":     "an app not installed here",
		"heavy":     "a payload past the cap",
	} {
		if _, found := stored[event]; found {
			t.Errorf("THE POINT: the restore scheduled %s, with %s", event, why)
		}
	}
	if interval, found := stored["tick"]; !found || interval != schedule_interval_floor {
		t.Errorf("a one-second repeat was stored as %d (found %v), want the %d-second floor", interval, found, schedule_interval_floor)
	}
	if interval, found := stored["remind"]; !found || interval != 0 {
		t.Errorf("CONTROL: the one-shot was not restored as one: %d (found %v)", interval, found)
	}
}

// TestRestoreScheduleIsBounded. The schedule table is server-wide and outside
// every quota, and a restore's uploader is unauthenticated: one bundle may not
// put more than restore_schedule_maximum jobs in it.
func TestRestoreScheduleIsBounded(t *testing.T) {
	test_data_directory(t)
	db_create()
	restore_test_apps(t, "chat")
	bundle := t.TempDir()
	events := make([]export_schedule, restore_schedule_maximum+3)
	for i := range events {
		events[i] = export_schedule{App: "chat", Due: 1, Event: "flood", Data: "{}", Created: 1}
	}
	restore_test_json(t, bundle, "schedule.json", events)

	restore_schedule("u-flood", bundle)

	if held := schedule_db().integer("select count(*) from schedule where user='u-flood'"); held != restore_schedule_maximum {
		t.Errorf("THE POINT: one restore put %d jobs in the schedule table, want at most %d", held, restore_schedule_maximum)
	}
}

// TestRestoreSwapCarriesOnlyAnAccountsEntries. Every top-level entry of the
// bundle was renamed into the account's directory, whatever it was: a
// database core keeps beside the account's, a sidecar, or "restore", which
// replaced the staging directory the bundle itself was in.
func TestRestoreSwapCarriesOnlyAnAccountsEntries(t *testing.T) {
	test_data_directory(t)
	uid := "u-swap"
	bundle := filepath.Join(data_dir, "users", uid, "restore", "staging", "bundle")
	for name, content := range map[string]string{
		"user.db":             "user",
		"networks.db":         "networks",
		"chat/files/note.txt": "hello",
		"notifications.db":    "planted",
		"user.db-wal":         "planted",
		"restore/planted.txt": "planted",
		"export/planted.txt":  "planted",
		".hidden/planted.txt": "planted",
		"manifest.json":       "{}",
		"secrets.age":         "secret",
		"keys.age":            "secret",
		"schedule.json":       "[]",
	} {
		path := filepath.Join(bundle, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	if err := restore_swap(uid, bundle); err != nil {
		t.Fatalf("swap: %v", err)
	}

	account := filepath.Join(data_dir, "users", uid)
	for _, name := range []string{"user.db", "networks.db", "chat/files/note.txt"} {
		if !file_exists(filepath.Join(account, filepath.FromSlash(name))) {
			t.Errorf("CONTROL: the account's %s was not carried", name)
		}
	}
	for _, name := range []string{"notifications.db", "user.db-wal", "restore/planted.txt", "export/planted.txt", ".hidden", "manifest.json", "secrets.age"} {
		if _, err := os.Stat(filepath.Join(account, filepath.FromSlash(name))); err == nil {
			t.Errorf("THE POINT: the bundle's %s was put in the account's directory", name)
		}
	}
	if !file_exists(filepath.Join(bundle, "keys.age")) {
		t.Error("the staging directory the bundle is in was replaced")
	}
}

// TestRestoreIntegrityGuardRefusesSchemaObjects. The guard ran quick_check
// alone, which tests pages, not schema: a bundle's database could bring a view
// named for a table core reads, a trigger on one it writes, or a virtual table.
func TestRestoreIntegrityGuardRefusesSchemaObjects(t *testing.T) {
	plain := []string{"create table t (a)", "create index t_a on t(a)", "insert into t values (1)"}
	virtual := ""
	for _, module := range []string{"fts5(a)", "fts4(a)", "rtree(id, x0, x1)"} {
		probe := filepath.Join(t.TempDir(), "probe.db")
		database, err := sql.Open("sqlite3", "file:"+probe)
		if err != nil {
			t.Fatal(err)
		}
		_, err = database.Exec("create virtual table v using " + module)
		database.Close()
		if err == nil {
			virtual = "create virtual table v using " + module
			break
		}
	}
	type guarded struct {
		name       string
		file       string
		statements []string
		refused    bool
	}
	cases := []guarded{
		{"a view in user.db", "user.db", []string{"create table accounts (id)", "create view feeds as with recursive c(x) as (select 1 union all select x+1 from c) select x from c"}, true},
		{"a trigger in an app's database", "chat/db/chat.db", append(plain, "create trigger t_wipe after insert on t begin delete from t; end"), true},
		{"a view in an app.db", "chat/app.db", []string{"create view v as select 1"}, true},
		{"a database under another name", "chat/db/chat.sqlite", []string{"create view v as select 1"}, true},
		{"tables and indexes", "chat/db/chat.db", plain, false},
		{"a user's file that is SQLite", "chat/files/x.db", []string{"create view v as select 1"}, false},
		// Expressions a table or index evaluates on core's reads and writes:
		// zeroblob alone makes one read allocate what the bundle names.
		{"a generated column", "chat/db/chat.db", []string{"create table g (a, b as (zeroblob(1000000)))"}, true},
		{"a stored generated column", "user.db", []string{"create table g (a integer, b integer generated always as (a * 2) stored)"}, true},
		{"a computed default", "chat/db/chat.db", []string{"create table d (a default (randomblob(1000000)))"}, true},
		{"a function in a check constraint", "networks.db", []string{"create table c (a text check (length(a) < 5))"}, true},
		{"a function in a table's second check", "networks.db", []string{"create table c (a check (a > 0), b check (zeroblob(b) != ''))"}, true},
		{"a function in a check behind a comment", "chat/db/chat.db", []string{"create table c (a check /* ( */ (length(a) > 0))"}, true},
		{"an expression index", "chat/db/chat.db", append(plain, "create index t_lower on t(lower(a))"), true},
		{"a function in a partial index", "chat/db/chat.db", append(plain, "create index t_some on t(a) where length(a) > 0"), true},
		// A function called by a quoted name, which a search of the text
		// emptied of quoted names did not see.
		{"a double-quoted function in a check", "chat/db/chat.db", []string{`create table c (a check ("length"("hex"("zeroblob"(4))) > 0))`}, true},
		{"a bracketed function in a check", "chat/db/chat.db", []string{"create table c (a check ([zeroblob](4) is not null))"}, true},
		{"a backquoted function in a check", "chat/db/chat.db", []string{"create table c (a check (`hex`(a) != ''))"}, true},
		{"a double-quoted function in a partial index", "chat/db/chat.db", append(plain, `create index t_some on t(a) where "length"(a) > 0`), true},
		{"a bracketed function in a partial index", "chat/db/chat.db", append(plain, "create index t_some on t(a) where a is [zeroblob](4)"), true},
		// Operators that compute as much as a function.
		{"concatenation in a check", "chat/db/chat.db", []string{"create table c (a check (((a||a)||(a||a)) is not null))"}, true},
		{"a like in a check", "chat/db/chat.db", []string{"create table c (a check (a not like '%a%a%a%'))"}, true},
		{"a glob in a partial index", "chat/db/chat.db", append(plain, "create index t_some on t(a) where a glob '*a*a*'"), true},
		{"arithmetic in a check", "chat/db/chat.db", []string{"create table c (a check (a * a > 0))"}, true},
		{"an expression in a check's list", "chat/db/chat.db", []string{"create table c (a check (a in (1, 2) or a in (1, a || a)))"}, true},
		{"a condition past its bound", "chat/db/chat.db", []string{"create table c (a check (a in (" + strings.Repeat("1, ", 400) + "1)))"}, true},
		// What core and the apps lay: literal defaults, a partial index on a
		// comparison, feeds' and forums' single-row check, and calls inside
		// quoted text, which are not the statement's own.
		{"literal defaults and a partial index", "chat/db/chat.db", []string{
			"create table l (a text not null default '', b integer default -1, c real default 0.5, d default 'it''s', e default null, f default current_timestamp, g text default 'check (length(g))', \"check\" text)",
			"create unique index l_a on l(a, b) where a!='' and a!='lower(x)' and b not in (1, 2)",
		}, false},
		{"feeds' settings table", "feeds/db/feeds.db", []string{
			"create table if not exists settings ( id integer primary key check ( id = 1 ), sort text not null default '', upkeep integer not null default 0 )",
		}, false},
		{"core's queue index and other plain conditions", "chat/db/chat.db", []string{
			"create table q (id integer, type text, status text, attempts integer, \"key\" text, deleted integer, a, check (a is not null or (a == -1.5 and not a <> x'00')), constraint named check ([key] in ('a', 'b')))",
			"create index q_direct on q(id) where type='direct' and status in ('pending', 'sending') and attempts<7",
			"create index q_key on q(\"key\") where \"key\"!='' /* live */ and deleted=0",
		}, false},
	}
	if virtual != "" {
		cases = append(cases, guarded{"a virtual table", "networks.db", []string{virtual}, true})
	} else {
		t.Log("no virtual table module in this build; that case is not exercised")
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			bundle := t.TempDir()
			restore_test_database(t, filepath.Join(bundle, "user.db"), plain...)
			restore_test_database(t, filepath.Join(bundle, filepath.FromSlash(c.file)), c.statements...)
			bad, err := restore_integrity_guard(bundle)
			if err != nil {
				t.Fatalf("guard: %v", err)
			}
			if c.refused && bad == "" {
				t.Errorf("THE POINT: %s was not refused", c.file)
			}
			if !c.refused && bad != "" {
				t.Errorf("CONTROL: %s refused %q", c.file, bad)
			}
		})
	}

	// A user's file under a database's name is theirs, and a sidecar where
	// databases live goes before anything is checked.
	bundle := t.TempDir()
	restore_test_database(t, filepath.Join(bundle, "user.db"), plain...)
	for name, content := range map[string]string{"chat/files/Thumbs.db": "not SQLite", "chat/db/chat.db-wal": "a log to replay"} {
		path := filepath.Join(bundle, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if bad, err := restore_integrity_guard(bundle); bad != "" || err != nil {
		t.Errorf("a user's Thumbs.db failed the bundle: %q, %v", bad, err)
	}
	if file_exists(filepath.Join(bundle, "chat", "db", "chat.db-wal")) {
		t.Error("a log beside a bundled database was left to change it after the check")
	}
}

// TestRestoreIntegrityGuardJudgesTheSchemaFirst. quick_check reads every row
// and computes what the schema has it compute there (a generated column), so
// run first it executed a bundle's schema before database_schema_plain judged
// it. A CHECK constraint, which the schema judgement passes when it calls no
// function, is not evaluated on a bundle's rows.
func TestRestoreIntegrityGuardJudgesTheSchemaFirst(t *testing.T) {
	directory := t.TempDir()
	write := func(name string, statements ...string) string {
		path := filepath.Join(directory, name)
		database, err := sql.Open("sqlite3", "file:"+path+"?_pragma=ignore_check_constraints(1)")
		if err != nil {
			t.Fatal(err)
		}
		defer database.Close()
		database.SetMaxOpenConns(1)
		for _, statement := range statements {
			if _, err := database.Exec(statement); err != nil {
				t.Fatalf("%s: %v", statement, err)
			}
		}
		return path
	}

	// A generated column quick_check computes for each row, here to a NULL
	// its NOT NULL refuses; the row went in before the column was NOT NULL.
	generated := write("generated.db",
		"create table g (a, b as (nullif(a, a)))",
		"insert into g (a) values (1)",
		"pragma writable_schema=on",
		"update sqlite_master set sql='create table g (a, b as (nullif(a, a)) not null)' where name='g'",
	)
	if result, ran := db_quick_check_foreign(generated); !ran || result == "ok" {
		t.Fatalf("CONTROL: quick_check did not compute the generated column: %q, %v", result, ran)
	}
	if err := restore_database_refused(generated); err == nil || !strings.Contains(err.Error(), "the schema holds a generated column") {
		t.Errorf("THE POINT: the file was quick-checked before its schema was judged: %v", err)
	}

	// A CHECK the schema judgement passes, over a row that fails it: a
	// bundle's CHECKs are not evaluated, whatever they compute.
	checked := write("checked.db", "create table c (a check (a > 0))", "insert into c values (0)")
	if result, ran := db_quick_check_source("file:" + checked + "?mode=rw"); !ran || result == "ok" {
		t.Fatalf("CONTROL: quick_check over a writable open did not evaluate the CHECK: %q, %v", result, ran)
	}
	if err := restore_database_refused(checked); err != nil {
		t.Errorf("THE POINT: a bundle's CHECK constraint was evaluated: %v", err)
	}
}

// TestRestoreIntegrityGuardChecksTheFileWithoutItsLog. A database checked
// with its log beside it is checked as the log leaves it; the log is then
// removed, and the file is opened as it was before the log.
func TestRestoreIntegrityGuardChecksTheFileWithoutItsLog(t *testing.T) {
	source := filepath.Join(t.TempDir(), "chat.db")
	database, err := sql.Open("sqlite3", "file:"+source+"?_pragma=journal_mode(wal)&_pragma=wal_autocheckpoint(0)")
	if err != nil {
		t.Fatal(err)
	}
	database.SetMaxOpenConns(1)
	for _, statement := range []string{
		"create table t (a)",
		"create trigger t_wipe after insert on t begin delete from t; end",
		"pragma wal_checkpoint(truncate)",
		// In the log only: the file still holds the trigger.
		"drop trigger t_wipe",
	} {
		if _, err := database.Exec(statement); err != nil {
			t.Fatalf("%s: %v", statement, err)
		}
	}
	bundle := t.TempDir()
	if err := os.MkdirAll(filepath.Join(bundle, "chat", "db"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, suffix := range []string{"", "-wal", "-shm"} {
		content, err := os.ReadFile(source + suffix)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bundle, "chat", "db", "chat.db"+suffix), content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	database.Close()
	restore_test_database(t, filepath.Join(bundle, "user.db"), "create table t (a)")

	if bad, err := restore_integrity_guard(bundle); err != nil || bad != "chat.db" {
		t.Errorf("THE POINT: a trigger its log hid was not refused: %q, %v", bad, err)
	}
}

// TestRestoreEntitiesHoldsFieldsToEntityCreate. The bundle's names, classes,
// privacies, parents and data were written as given, and an account could
// arrive with several person entities.
func TestRestoreEntitiesHoldsFieldsToEntityCreate(t *testing.T) {
	test_data_directory(t)
	db_create()
	person, person_key := restore_test_key(t)
	feed, feed_key := restore_test_key(t)
	keys := map[string]string{person: person_key, feed: feed_key}
	account := func() export_account {
		return export_account{Entities: []export_entity{
			{ID: person, Class: "person", Name: "Restored", Privacy: "private"},
			{ID: feed, Parent: person, Class: "feed", Name: "News", Privacy: "private", Data: "{}"},
		}}
	}
	users := db_open("db/users.db")
	for i, c := range []struct {
		name   string
		change func(*export_entity)
	}{
		{"a name with markup", func(e *export_entity) { e.Name = "<b>News</b>" }},
		{"a name of 1001 characters", func(e *export_entity) { e.Name = strings.Repeat("n", 1001) }},
		{"a name of format characters alone", func(e *export_entity) { e.Name = string([]rune{0x202e, 0x2066}) }},
		{"a class that is not a constant", func(e *export_entity) { e.Class = "feed list" }},
		{"a privacy that is neither", func(e *export_entity) { e.Privacy = "hidden" }},
		{"data with a control character", func(e *export_entity) { e.Data = "a\x01b" }},
		{"a parent that is not the account's person", func(e *export_entity) { e.Parent = feed }},
		{"a second person", func(e *export_entity) {
			e.Class = "person"
			e.Parent = ""
		}},
	} {
		uid := fmt.Sprintf("u-entity-%d", i)
		users.exec("insert into users (uid, username) values (?, ?)", uid, uid+"@example.com")
		bundled := account()
		c.change(&bundled.Entities[1])
		if restore_entities(uid, bundled, keys) {
			t.Errorf("THE POINT: a bundle with %s was restored", c.name)
		}
		if found, _ := users.exists("select 1 from entities where user=?", uid); found {
			t.Errorf("a bundle with %s left entities behind", c.name)
		}
	}
	users.exec("insert into users (uid, username) values ('u-entity-good', 'good@example.com')")
	if !restore_entities("u-entity-good", account(), keys) {
		t.Fatal("CONTROL: a bundle as the export writes it was refused")
	}
	if n := users.integer("select count(*) from entities where user='u-entity-good'"); n != 2 {
		t.Errorf("CONTROL: %d entities restored, want 2", n)
	}

	// A name holding format characters (a bidirectional override, a soft
	// hyphen) is restored without them, as entity_create would write it;
	// the joiners stay.
	users.exec("insert into users (uid, username) values ('u-entity-format', 'format@example.com')")
	bundled := account()
	override, hyphen, joiner := string(rune(0x202e)), string(rune(0x00ad)), string(rune(0x200d))
	bundled.Entities[1].Name = "Ne" + override + "ws" + hyphen + " " + joiner + "feed"
	if !restore_entities("u-entity-format", bundled, keys) {
		t.Fatal("THE POINT: a bundle whose name holds format characters was refused")
	}
	row, _ := users.row("select name from entities where id=?", feed)
	if name := row_string(row, "name"); name != "News "+joiner+"feed" || !valid(name, "display") {
		t.Errorf("THE POINT: the restored name is %q, want the format characters taken out", name)
	}
}

// TestRestoreFailureIsKeptForTheWaitingPage. The reason was written to the
// account's progress file and deleted with the account in the same call, so
// the page could only say that something, somewhere, had gone wrong.
func TestRestoreFailureIsKeptForTheWaitingPage(t *testing.T) {
	test_data_directory(t)
	db_create()
	uid := "u-failed"
	db_open("db/users.db").exec("insert into users (uid, username, status) values (?, ?, 'pending-restore')", uid, "failed@example.com")
	cookie := login_create(uid, "127.0.0.1", "test", "")
	sessions := db_open("db/sessions.db")
	sessions.exec("insert into restores (session, reason, expires) values ('stale', 'panic', ?)", now()-1)

	restore_fail(uid, "bundle_corrupt: chat.db")

	if exists, _ := db_open("db/users.db").exists("select 1 from users where uid=?", uid); exists {
		t.Fatal("the failed restore's account survived")
	}
	row, _ := sessions.row("select reason, expires from restores where session=?", session_hash(cookie))
	if row == nil || as_string(row["reason"]) != "bundle_corrupt: chat.db" {
		t.Fatalf("THE POINT: no reason kept for the upload's session: %v", row)
	}
	if expires := as_int64(row["expires"]); expires < now()+restore_failure_lifetime-10 || expires > now()+restore_failure_lifetime {
		t.Errorf("the reason expires at %d, want ten minutes from now", expires)
	}
	if found, _ := sessions.exists("select 1 from restores where session='stale'"); found {
		t.Error("an expired reason was not swept")
	}

	poll := func(cookie string) (int, map[string]string) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest("GET", "/_/auth/restore/progress", nil)
		if cookie != "" {
			c.Request.AddCookie(&http.Cookie{Name: "session", Value: cookie})
		}
		web_auth_restore_progress(c)
		answer := map[string]string{}
		json.Unmarshal(recorder.Body.Bytes(), &answer)
		return recorder.Code, answer
	}
	status, answer := poll(cookie)
	if status != http.StatusUnauthorized || answer["error"] != "restore_failed" {
		t.Errorf("THE POINT: the page's poll got %d/%v, want 401/restore_failed", status, answer)
	}
	if want := resolve_core_label("en", "errors.bundle_invalid", nil); answer["message"] != want {
		t.Errorf("the page is told %q, want %q", answer["message"], want)
	}
	if _, answer := poll(""); answer["error"] != "authentication_required" {
		t.Errorf("CONTROL: a poll with no session got %v", answer)
	}
	for reason, key := range map[string]string{
		"bundle_tampered":         "errors.bundle_tampered",
		"bundle_corrupt: chat.db": "errors.bundle_invalid",
		"swap: rename chat":       "errors.restore_failed",
		"panic":                   "errors.restore_failed",
	} {
		if got := restore_failure_label(reason); got != key {
			t.Errorf("%q is told as %s, want %s", reason, got, key)
		}
	}
}

// accounts_test_unreadable makes every read of a user's accounts fail, as a
// database that cannot answer one does, with every column a read names still
// there; with unreadable false it puts them back. Such a column cannot come
// from a bundle, whose databases may hold no generated column
// (database_schema_computes).
func accounts_test_unreadable(t *testing.T, user *User, unreadable bool) {
	t.Helper()
	db := db_user_brief(user, "user")
	if unreadable {
		db.exec("alter table accounts rename column created to made")
		db.exec("alter table accounts add column created integer as (json_extract('not json', '$')) virtual")
		if _, err := accounts_network_read(user); err == nil {
			t.Fatal("CONTROL: the accounts still read")
		}
		return
	}
	db.exec("alter table accounts drop column created")
	db.exec("alter table accounts rename column made to created")
}

// TestRestoreSettleEachAccount: a restored user.db whose rows a settling once
// stopped at - a Matrix account on a name no one holds, whose keys are in a
// table lacking the column they are kept by; a Matrix account on alice's
// name; an XMPP account on root's own name naming alice's address - settles
// whole at one settling: the two Matrix accounts are dropped, the keys
// table holding none of theirs, and the XMPP account is carried over at the
// address root's name makes.
func TestRestoreSettleEachAccount(t *testing.T) {
	create_activitypub_test_env(t)
	root := user_by_uid("u-root")
	if _, err := handle_reserve(root, "example.com", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	db := db_user_brief(root, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('a1', 'matrix', '', '@zzz:elsewhere.example', '{\"hosted\":true,\"handle\":\"zzz\",\"domain\":\"elsewhere.example\"}', 1, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m9', 'matrix', '', '@alice:example.com', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.com\"}', 2, 1)")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x9', 'xmpp', '', 'alice@example.com', '{\"hosted\":true,\"handle\":\"rooty\",\"domain\":\"example.com\"}', 3, 1)")
	db.exec("alter table keys rename column account to holder")
	if err := restore_owe(root.UID); err != nil {
		t.Fatal(err)
	}
	restore_resume()
	if file_exists(restore_mark(root.UID)) {
		t.Error("THE POINT: the settling did not settle the accounts")
	}
	for _, id := range []string{"a1", "m9"} {
		if account_network_get(root, id) != nil {
			t.Errorf("THE POINT: the Matrix account %s was kept", id)
		}
	}
	x9 := account_network_get(root, "x9")
	if a := actor_get("x9"); a == nil || a.User != root.UID || row_string(x9, "identifier") != "rooty@example.com" {
		t.Errorf("THE POINT: the XMPP account settled as %v, its actor %v", x9, a)
	}
}

// TestRestoreShapeRefused: a restore whose user.db's accounts or keys table
// is not as this server lays it - another column, a column NOT NULL no
// longer - or holds a value of another type than its column's, or whose
// user.db or networks.db has a foreign key, any of which would keep the user
// from being deleted, is refused as a bundle that is not valid, and its
// placeholder deleted; so is one holding an account whose id takes the form
// the delivery queue names the server's own account by. The user.db as laid
// restores.
func TestRestoreShapeRefused(t *testing.T) {
	loose := []string{
		"create table keys_loose (account text not null, kind text not null, algorithm text not null, public text not null, private text default '', created integer not null, primary key (account, kind))",
		"insert into keys_loose select account, kind, algorithm, public, private, created from keys",
		"drop table keys",
		"alter table keys_loose rename to keys",
	}
	for _, c := range []struct {
		name    string
		file    string
		changes []string
	}{
		{"as laid", "user", nil},
		{"keys private nullable, holding none", "user", loose},
		{"keys private nullable, holding a null", "user", append(slices.Clone(loose), "update keys set private=null where kind='signing'")},
		{"accounts with another column", "user", []string{"alter table accounts add column extra text"}},
		{"accounts holding a blob id", "user", []string{"insert into accounts (id, type, created) values (x'00', 'email', 1)"}},
		{"accounts holding an id in the server account's form", "user", []string{`insert into accounts (id, type, label, identifier, data, created, verified) values ('server:example.com', 'fediverse', '', '@alice@example.com', '{"hosted":true,"handle":"alice","domain":"example.com"}', 1, 1)`}},
		{"keys holding a text time", "user", []string{"insert into keys (account, kind, algorithm, public, private, created) values ('k1', 'signing', 'p256', 'public', 'private', 'yesterday')"}},
		{"a foreign key on accounts", "user", []string{"create table pins (account text references accounts(id))"}},
		{"a foreign key in networks.db", "networks", []string{"create table pins (account text references others(id))"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _, _ := create_appview_test_env(t)
			db_create()
			db := db_user_brief(alice, c.file)
			for _, change := range c.changes {
				db.exec(change)
			}
			capture := log_captured(t)
			restore_test_apply(t, alice, false)
			row, _ := db_open("db/users.db").row("select status from users where uid=?", alice.UID)
			refused := strings.Contains(strings.Join(capture.lines, "\n"), "Restore failed for user \""+alice.UID+"\": bundle_corrupt")
			if c.changes == nil {
				if row_string(row, "status") != "active" || refused {
					t.Errorf("CONTROL: the user.db as laid was not restored: %v", row)
				}
				return
			}
			if row != nil || !refused {
				t.Errorf("THE POINT: the restore was not refused: the user is %v", row)
			}
		})
	}
}

// TestRestoreVersionedBundle: a bundle a 0.4.184-0.4.195 core exported
// restores. Its user.db versions the user's state as those cores did: the
// accounts table laid with a deleted, writer and revision column and without
// its later device column, permissions laid with a writer and version column,
// the other tables given the three columns after, rows kept as deleted among
// the rest, an operation journal, and no version. Its app.db versions the
// access rules with a removed, writer and version column, a rule revoked
// kept as removed. Restored, the rows kept as deleted or removed are gone,
// the rest stay, and the columns and the journal are gone. A bundle as this
// server lays it still restores with its rows.
//
// The bundle has been restored before, by a core that read the marks as
// nothing, and the user has written some of the rows kept as deleted since,
// as that core writes them, leaving the mark: a group's member added again, a
// preference, interest and bindings set, a group made again and another
// renamed, rules allowing and denying set again. Those stay, as written; the
// rows still as their deletion left them go, among them an account whose
// label was set since, which is still of no type.
func TestRestoreVersionedBundle(t *testing.T) {
	for _, versioned := range []bool{true, false} {
		t.Run(fmt.Sprintf("versioned %v", versioned), func(t *testing.T) {
			alice, _, _ := create_appview_test_env(t)
			db_create()
			db := db_user_brief(alice, "user")
			register := func(table string) []string {
				return []string{
					"alter table " + table + " add column deleted integer not null default 0",
					"alter table " + table + " add column writer text not null default ''",
					"alter table " + table + " add column revision integer not null default 1",
				}
			}
			var statements []string
			if versioned {
				statements = append(statements,
					"create table accounts_legacy (id text not null primary key, type text not null, label text not null default '', identifier text not null default '', data text not null default '', created integer not null, verified integer not null default 0, enabled integer not null default 1, \"default\" text not null default '', last_delivered integer not null default 0, deleted integer not null default 0, writer text not null default '', revision integer not null default 1)",
					"insert into accounts_legacy (id, type, label, identifier, data, created, verified, enabled, \"default\", last_delivered) select id, type, label, identifier, data, created, verified, enabled, \"default\", last_delivered from accounts",
					"drop table accounts",
					"alter table accounts_legacy rename to accounts",
					"create index accounts_type on accounts(type)",
					"create table permissions_legacy ( app text not null, permission text not null, object text not null default '', granted integer not null default 0, writer text not null default '', version integer not null default 1, created integer not null default 0, primary key ( app, permission, object ) )",
					"insert into permissions_legacy (app, permission, object, granted, created) select app, permission, object, granted, created from permissions",
					"drop table permissions",
					"alter table permissions_legacy rename to permissions",
					"create table journal (sequence integer primary key, operation text not null)",
				)
				for _, table := range []string{"preferences", "classes", "services", "paths", "versions", "interests", "groups", "group_members"} {
					statements = append(statements, register(table)...)
				}
			}
			statements = append(statements,
				"insert into accounts (id, type, identifier, created) values ('e1', 'email', 'alice@example.com', 1)",
				"insert into groups (id, name, created) values ('friends', 'Friends', 1)",
				"insert into group_members (parent, member, type, created) values ('friends', 'carol', 'user', 1)",
				"insert into preferences (name, value) values ('theme', 'dark')",
				"insert or replace into permissions (app, permission, object, granted, created) values ('notes', 'url', '', 1, 1)",
			)
			if versioned {
				// Deleted as those cores deleted: every column but the key
				// emptied, the row marked deleted.
				statements = append(statements,
					"insert into accounts (id, type, label, identifier, data, created, verified, enabled, \"default\", deleted, writer, revision) values ('gone', '', '', '', '', '', '', '', '', 1, 'host', 2)",
					"insert into groups (id, name, description, created, deleted, writer, revision) values ('old', '', '', '', 1, 'host', 2)",
					"insert into group_members (parent, member, type, created, deleted, writer, revision) values ('friends', 'mallory', '', '', 1, 'host', 2)",
					"insert into preferences (name, value, deleted, writer, revision) values ('language', '', 1, 'host', 2)",
					// Deleted the same way, then some written again since.
					"insert into accounts (id, type, label, identifier, data, created, verified, enabled, \"default\", deleted, writer, revision) values ('labelled', '', '', '', '', '', '', '', '', 1, 'host', 2)",
					"insert into group_members (parent, member, type, created, deleted, writer, revision) values ('friends', 'dave', '', '', 1, 'host', 2)",
					"insert into preferences (name, value, deleted, writer, revision) values ('sort', '', 1, 'host', 2)",
					"insert into interests (qid, weight, updated, deleted, writer, revision) values ('Q1', '', '', 1, 'host', 2), ('Q2', '', '', 1, 'host', 2)",
					"insert into groups (id, name, description, created, deleted, writer, revision) values ('again', '', '', '', 1, 'host', 2), ('renamed', '', '', '', 1, 'host', 2)",
					"insert into classes (class, app, deleted, writer, revision) values ('note', '', 1, 'host', 2), ('photo', '', 1, 'host', 2)",
					"insert into services (service, app, deleted, writer, revision) values ('search', '', 1, 'host', 2), ('mail', '', 1, 'host', 2)",
					"insert into paths (path, app, deleted, writer, revision) values ('wiki', '', 1, 'host', 2), ('blog', '', 1, 'host', 2)",
					"insert into versions (app, version, track, deleted, writer, revision) values ('notes', '', '', 1, 'host', 2), ('wikis', '', '', 1, 'host', 2)",
					"pragma user_version=0",
				)
			}
			for _, statement := range statements {
				if err := db.exec_e(statement); err != nil {
					t.Fatalf("%s: %v", statement, err)
				}
			}
			if versioned {
				// Written since by a core that reads the marks as nothing,
				// as it writes each.
				db.row_write(reg_members, map[string]any{"parent": "friends", "member": "dave", "type": "user", "created": now()})
				db.row_write(reg_preferences, map[string]any{"name": "sort", "value": "newest"})
				db.row_write(reg_interests, map[string]any{"qid": "Q2", "weight": 50, "updated": now()})
				db.row_write(reg_groups, map[string]any{"id": "again", "name": "Again", "description": "", "created": now()})
				renamed, _ := db.row("select name, description, created from groups where id='renamed'")
				db.row_write(reg_groups, map[string]any{"id": "renamed", "name": "Renamed", "description": renamed["description"], "created": renamed["created"]})
				db.row_write(reg_classes, map[string]any{"class": "photo", "app": "photos"})
				db.row_write(reg_services, map[string]any{"service": "mail", "app": "mail"})
				db.row_write(reg_paths, map[string]any{"path": "blog", "app": "blogs"})
				db.row_write(reg_versions, map[string]any{"app": "wikis", "version": "1.2", "track": ""})
				db.account_set("labelled", map[string]any{"label": "Old"})
			}
			system := db_open(fmt.Sprintf("users/%s/legacy/app.db", alice.UID))
			if versioned {
				system.exec("create table access ( subject text not null, resource text not null, operation text not null, grant integer not null, removed integer not null default 0, granter text not null, writer text not null default '', version integer not null default 1, created integer not null, primary key ( subject, resource, operation ) )")
				system.exec("insert into access (subject, resource, operation, grant, removed, granter, writer, version, created) values ('carol', 'notes/1', 'view', 1, 0, ?, 'host', 1, 1), ('mallory', 'notes/1', 'view', 0, 1, '', 'host', 2, 1)", alice.UID)
				// Revoked, then allowed and denied again since.
				system.exec("insert into access (subject, resource, operation, grant, removed, granter, writer, version, created) values ('dave', 'notes/1', 'view', 0, 1, '', 'host', 2, 1), ('erin', 'notes/1', 'view', 0, 1, '', 'host', 2, 1)")
				system.access_set("dave", "notes/1", "view", true, alice.UID)
				system.access_set("erin", "notes/1", "view", false, alice.UID)
			} else {
				if err := system_upgrade_1(system); err != nil {
					t.Fatal(err)
				}
				system.exec("insert into access (subject, resource, operation, grant, granter, created) values ('carol', 'notes/1', 'view', 1, ?, 1)", alice.UID)
			}

			capture := log_captured(t)
			restore_test_apply(t, alice, false)
			row, _ := db_open("db/users.db").row("select status from users where uid=?", alice.UID)
			if row_string(row, "status") != "active" || strings.Contains(strings.Join(capture.lines, "\n"), "bundle_corrupt") {
				t.Fatalf("THE POINT: the bundle was not restored: the user is %v", row)
			}

			db = db_user_brief(alice, "user")
			if version := db.integer("pragma user_version"); version != len(db_user_steps["user"]) {
				t.Errorf("CONTROL: user.db is at version %d, want %d", version, len(db_user_steps["user"]))
			}
			for _, kept := range []string{
				"select 1 from accounts where id='e1'",
				"select 1 from accounts where id='f1'",
				"select 1 from accounts where id='b1'",
				"select 1 from groups where id='friends'",
				"select 1 from group_members where parent='friends' and member='carol' and type='user'",
				"select 1 from preferences where name='theme' and value='dark'",
				"select 1 from permissions where app='notes' and permission='url' and granted=1",
			} {
				if found, err := db.exists(kept); !found {
					t.Errorf("THE POINT: a row the bundle kept is gone: %s (%v)", kept, err)
				}
			}
			for _, gone := range []string{
				"select 1 from accounts where id='gone'",
				"select 1 from groups where id='old'",
				"select 1 from group_members where member='mallory'",
				"select 1 from preferences where name='language'",
			} {
				if found, err := db.exists(gone); found || err != nil {
					t.Errorf("THE POINT: a row the bundle kept as deleted is there: %s (%v)", gone, err)
				}
			}
			if versioned {
				for _, written := range []string{
					"select 1 from group_members where parent='friends' and member='dave' and type='user'",
					"select 1 from preferences where name='sort' and value='newest'",
					"select 1 from interests where qid='Q2' and weight=50",
					"select 1 from groups where id='again' and name='Again'",
					"select 1 from groups where id='renamed' and name='Renamed'",
					"select 1 from classes where class='photo' and app='photos'",
					"select 1 from services where service='mail' and app='mail'",
					"select 1 from paths where path='blog' and app='blogs'",
					"select 1 from versions where app='wikis' and version='1.2'",
				} {
					if found, err := db.exists(written); !found {
						t.Errorf("THE POINT: a row written since its deletion is gone: %s (%v)", written, err)
					}
				}
				for _, gone := range []string{
					"select 1 from accounts where id='labelled'",
					"select 1 from interests where qid='Q1'",
					"select 1 from classes where class='note'",
					"select 1 from services where service='search'",
					"select 1 from paths where path='wiki'",
					"select 1 from versions where app='notes'",
				} {
					if found, err := db.exists(gone); found || err != nil {
						t.Errorf("THE POINT: a row still as its deletion left it is there: %s (%v)", gone, err)
					}
				}
			}
			for _, table := range []string{"preferences", "classes", "services", "paths", "versions", "accounts", "interests", "groups", "group_members", "permissions"} {
				for _, column := range []string{"deleted", "writer", "revision"} {
					if versioning_column(db, table, column) {
						t.Errorf("THE POINT: %s keeps the column %s", table, column)
					}
				}
			}
			if versioning_column(db, "permissions", "version") || versioning_has(db, "journal") {
				t.Error("THE POINT: permissions keeps its version, or the journal is there")
			}
			if columns := db.integer("select count(*) from pragma_table_info('accounts')"); columns != len(restore_tables["accounts"]) || !versioning_column(db, "accounts", "device") {
				t.Errorf("CONTROL: accounts has %d columns", columns)
			}

			system = db_open(fmt.Sprintf("users/%s/legacy/app.db", alice.UID))
			if version := system.integer("pragma user_version"); version != len(db_system_steps) {
				t.Errorf("CONTROL: app.db is at version %d, want %d", version, len(db_system_steps))
			}
			if found, _ := system.exists("select 1 from access where subject='carol' and grant=1"); !found {
				t.Error("THE POINT: the access rule the bundle kept is gone")
			}
			if found, err := system.exists("select 1 from access where subject='mallory'"); found || err != nil {
				t.Errorf("THE POINT: the access rule the bundle kept as removed is there, a denial (%v)", err)
			}
			if versioned {
				if found, err := system.exists("select 1 from access where subject='dave' and grant=1"); !found {
					t.Errorf("THE POINT: the rule allowing again since its revocation is gone (%v)", err)
				}
				if found, err := system.exists("select 1 from access where subject='erin' and grant=0 and granter=?", alice.UID); !found {
					t.Errorf("THE POINT: the rule denying again since its revocation is gone (%v)", err)
				}
			}
			for _, column := range []string{"removed", "writer", "version"} {
				if versioning_column(system, "access", column) {
					t.Errorf("THE POINT: access keeps the column %s", column)
				}
			}
		})
	}
}

// TestRestoreSuspendedUser: a user an administrator suspends while their
// restore runs is restored, not deleted, as user_suspend has it: their
// Bluesky account is kept inactive and owed its settling, which waits, begun
// and counted at no start, until they are activated, and then settles on the
// activation alone, without another start; the blocks made meanwhile, which
// passed them over, are applied once the account is settled, not before. Each
// step of the restore reads the account whatever its status: its hosted
// accounts are marked, rewritten and listed, its handles reserved, its
// credentials, keys and push secrets put back, and the people the server
// blocks dropped. One whose account is gone is answered as gone.
func TestRestoreSuspendedUser(t *testing.T) {
	t.Run("restore", func(t *testing.T) {
		alice, _, plc := create_appview_test_env(t)
		// A failed restore deletes the user, which needs every table.
		db_create()
		did := atproto_did(account_hosted_get(alice, "b1"))
		restore_test_home(t, alice)
		user_suspend(alice.UID)
		restore_test_apply(t, alice, false)
		row, _ := db_open("db/users.db").row("select status, suspended from users where uid=?", alice.UID)
		if row_string(row, "status") != "active" || row_int(row, "suspended") != 1 {
			t.Fatalf("THE POINT: the suspended user's restore did not finish: the user is %v", row)
		}
		if b1 := account_hosted_get(alice, "b1"); b1 == nil || !atproto_restoring(b1) {
			t.Errorf("THE POINT: the Bluesky account was not kept inactive for its settling: %v", b1)
		}
		if owed, err := restore_owed_read(alice.UID); !owed["b1"] {
			t.Errorf("THE POINT: the Bluesky account was not listed owed its settling: %v (%v)", owed, err)
		}
		for range restore_attempts_maximum + 1 {
			restore_resume()
		}
		if text, err := os.ReadFile(restore_mark(alice.UID)); err != nil || strings.TrimSpace(string(text)) != "0" {
			t.Fatalf("THE POINT: the settling was begun or given up while the user was suspended: %q (%v)", text, err)
		}
		// A person following her account whom the server blocks while she is
		// suspended: the block passes her over, for her activation to apply.
		blocked := "https://remote.example/u/blocked"
		db_user_brief(alice, "user").exec("insert into followers (account, actor, inbox, created) values ('b1', ?, 'https://remote.example/inbox', 1)", blocked)
		if err := server_blocked_add(blocked, "", ""); err != nil {
			t.Fatal(err)
		}
		following := func() bool {
			found, _ := db_user_brief(alice, "user").exists("select 1 from followers where actor=?", blocked)
			return found
		}
		if !following() {
			t.Fatal("CONTROL: the block reached the suspended user")
		}
		// The blocks as they stand each time the settling asks the directory
		// of the account it moves.
		asked, applied := 0, 0
		plc.set(func(f *plc_fake) {
			f.hook = func(identity string) {
				if identity != did {
					return
				}
				asked++
				if !following() {
					applied++
				}
			}
		})
		user_activate(alice.UID)
		// The settling runs on its own goroutine, done once the restore's
		// directory is gone and the lock it holds is free.
		directory := filepath.Dir(restore_mark(alice.UID))
		for deadline := time.Now().Add(30 * time.Second); file_exists(directory) && time.Now().Before(deadline); {
			time.Sleep(20 * time.Millisecond)
		}
		unlock := restore_settling(alice.UID)
		unlock()
		plc.set(func(f *plc_fake) { f.hook = nil })
		if file_exists(restore_mark(alice.UID)) {
			t.Fatal("THE POINT: the restore did not settle on the user's activation")
		}
		restore_test_moved(t, alice, plc, did, "alice")
		if asked == 0 || applied != 0 {
			t.Errorf("THE POINT: the directory was asked of the account %d times, %d of them after the blocks were applied", asked, applied)
		}
		if following() {
			t.Error("THE POINT: the person blocked while she was suspended still follows her once her restore settled")
		}
	})

	t.Run("steps", func(t *testing.T) {
		alice, _, _ := create_appview_test_env(t)
		did := atproto_did(account_hosted_get(alice, "b1"))
		restore_test_away(t, alice, did)
		users := db_open("db/users.db")
		users.exec("alter table users add column restore_source text not null default ''")
		users.exec("alter table users add column restore_passkeys integer not null default 0")
		users.exec("update users set status='pending-restore' where uid=?", alice.UID)
		user_suspend(alice.UID)
		db := db_user_brief(alice, "user")
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x9', 'xmpp', '', 'rooty@example.com', '{\"hosted\":true,\"handle\":\"alicia\",\"domain\":\"example.com\"}', 5, 1)")
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('e1', 'email', '', 'alice@example.com', '', 6, 1)")
		db.exec("insert into keys (account, kind, algorithm, public, private, created) values ('x9', 'signing', 'ed25519', 'public', '', 1)")
		db.exec("insert into followers (account, actor, inbox, created) values ('b1', 'https://remote.example/u/blocked', 'https://remote.example/inbox', 1)")
		db_user_brief(alice, "networks").exec("insert into subscriptions (token, account, endpoint, auth, key, created) values ('t1', 'm1', 'https://push.example', '', '', 1)")
		networks_database().exec("insert into blocked (actor, created) values ('https://remote.example/u/blocked', 1)")
		bundle := t.TempDir()
		restore_test_json(t, bundle, "handles.json", []export_handle{{Domain: "example.com", Name: "alicia", Kind: "handle"}})

		if err := restore_deactivate(alice.UID); err != nil {
			t.Errorf("THE POINT: the Bluesky accounts were not marked: %v", err)
		} else if b1 := account_hosted_get(alice, "b1"); !atproto_restoring(b1) {
			t.Errorf("CONTROL: the Bluesky account was not marked: %v", b1)
		}
		restore_auth(alice.UID, export_account{}, &export_secrets{
			Accounts:      []export_account_secret{{Id: "e1", Data: `{"token":"kept"}`}},
			Keys:          []export_key_secret{{Account: "x9", Kind: "signing", Private: "private"}},
			Subscriptions: []export_subscription_secret{{Token: "t1", Auth: "auth", Key: "key"}},
		})
		if found, _ := db.exists("select 1 from accounts where id='e1' and data=?", `{"token":"kept"}`); !found {
			t.Error("THE POINT: the account's credentials were not put back")
		}
		if found, _ := db.exists("select 1 from keys where account='x9' and private='private'"); !found {
			t.Error("THE POINT: the hosted account's key was not put back")
		}
		if found, _ := db_user_brief(alice, "networks").exists("select 1 from subscriptions where token='t1' and auth='auth' and key='key'"); !found {
			t.Error("THE POINT: the push secrets were not put back")
		}
		restore_finish_account(alice.UID, export_manifest{}, bundle)
		if h := handle_get("example.com", "alicia"); h == nil || h.User != alice.UID {
			t.Errorf("THE POINT: the bundle's handle was not reserved again: %+v", h)
		}
		if found, _ := db.exists("select 1 from followers where actor='https://remote.example/u/blocked'"); found {
			t.Error("THE POINT: a person the server blocks stayed a follower")
		}
		if err := restore_addresses(alice.UID); err != nil {
			t.Errorf("THE POINT: the hosted accounts were not rewritten: %v", err)
		} else if x9 := account_network_get(alice, "x9"); row_string(x9, "identifier") != "alicia@example.com" {
			t.Errorf("CONTROL: the XMPP account was not rewritten: %v", x9)
		}
		if err := restore_owe(alice.UID); err != nil {
			t.Errorf("THE POINT: the hosted accounts were not marked owed their settling: %v", err)
		} else if owed, err := restore_owed_read(alice.UID); !owed["b1"] || !owed["x9"] {
			t.Errorf("CONTROL: the accounts owed their settling = %v (%v)", owed, err)
		}
	})

	t.Run("waiting", func(t *testing.T) {
		alice, _, _ := create_appview_test_env(t)
		user_suspend(alice.UID)
		if err := storage_make(filepath.Dir(restore_mark(alice.UID)), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := restore_mark_write(alice.UID, 0); err != nil {
			t.Fatal(err)
		}
		for range restore_attempts_maximum + 1 {
			restore_resume()
		}
		if text, err := os.ReadFile(restore_mark(alice.UID)); err != nil || strings.TrimSpace(string(text)) != "0" {
			t.Errorf("THE POINT: the settling was begun or given up while the user was suspended: %q (%v)", text, err)
		}
	})

	t.Run("gone", func(t *testing.T) {
		alice, _, _ := create_appview_test_env(t)
		db_create()
		if _, err := user_delete(alice.UID); err != nil {
			t.Fatal(err)
		}
		if err := restore_owe(alice.UID); !errors.Is(err, error_user_absent) {
			t.Errorf("CONTROL: a restore whose account is gone was answered %v", err)
		}
	})
}

// TestRestoreSuspendedWhileSettling: a user an administrator suspends while
// their restore's settling runs is left, as it ends, as a suspension leaves
// them: the people the server blocks still follow them, their servers told
// nothing, and their linked accounts' sessions not started; the mark goes.
// Their activation then applies the blocks, telling the blocked person's
// server, and starts the sessions.
func TestRestoreSuspendedWhileSettling(t *testing.T) {
	saved := networks_development
	t.Cleanup(func() { networks_development = saved })
	networks_development = true
	alice := create_linked_test_env(t)
	if _, err := handle_reserve(alice, "example.com", "alice", "handle"); err != nil {
		t.Fatal(err)
	}
	actor_register(alice, "f1", "fediverse", "example.com", "alice")
	server, _ := mastodon_stream_stub(t, 500)
	mastodon_stream_link(alice, "d1", server, now())
	t.Cleanup(func() { linked_stop_user(alice.UID) })
	running := func() bool {
		linked_lock.Lock()
		defer linked_lock.Unlock()
		_, found := linked_sessions[linked_session_key(alice.UID, "d1")]
		return found
	}
	blocked, inbox := "https://remote.example/u/blocked", "https://remote.example/u/blocked/inbox"
	db_user_brief(alice, "user").exec("insert into followers (account, actor, inbox, created) values ('f1', ?, ?, 1)", blocked, inbox)
	networks_database().exec("insert into blocked (actor, created) values (?, 1)", blocked)
	following := func() bool {
		found, _ := db_user_brief(alice, "user").exists("select 1 from followers where actor=?", blocked)
		return found
	}
	if err := restore_owe(alice.UID); err != nil {
		t.Fatal(err)
	}

	// The settling holds the user it loaded as it began, and the suspension
	// lands before it ends.
	user_suspend(alice.UID)
	restore_complete(alice)
	if !following() {
		t.Error("THE POINT: the blocks were applied to a user suspended while their restore settled")
	}
	if rows := delivery_rows(t); len(rows) != 0 {
		t.Errorf("THE POINT: a blocked person's server was told as a suspended user's restore settled: %v", rows)
	}
	if running() {
		t.Error("THE POINT: a user suspended while their restore settled has a session for their linked account")
	}
	if file_exists(restore_mark(alice.UID)) {
		t.Error("CONTROL: the settled restore kept its mark")
	}

	user_activate(alice.UID)
	if following() {
		t.Error("THE POINT: the blocks were not applied on the user's activation")
	}
	if to, activity := delivery_body(t); to != inbox || activity["type"] != "Reject" || activity["actor"] != "https://example.com/~f1" {
		t.Errorf("THE POINT: the blocked person's server was not told the follow ended: %s %v", to, activity)
	}
	if !running() {
		t.Error("THE POINT: the user's activation did not start their linked account's session")
	}
}

// TestRestoreSuspendedOnceLoaded: a settling whose user is suspended once it
// has loaded them settles none of their accounts and answers an error, rather
// than taking them as settled; and a settling given up for a user it cannot
// load, suspended since it began, says the mark is not done with and removes
// nothing, for the activation to give it up.
func TestRestoreSuspendedOnceLoaded(t *testing.T) {
	t.Run("settling", func(t *testing.T) {
		alice, _ := create_activitypub_test_env(t)
		restore_test_account(t, alice, "x8", "xmpp", "zed")
		if err := restore_owe(alice.UID); err != nil {
			t.Fatal(err)
		}
		user_suspend(alice.UID)
		if err := restore_hosted(alice); err == nil {
			t.Error("THE POINT: the settling of a user suspended once it loaded them answered their accounts settled")
		}
		if account_hosted_get(alice, "x8") == nil {
			t.Error("THE POINT: an account of a user suspended once the settling loaded them was settled")
		}
	})

	t.Run("given up", func(t *testing.T) {
		alice, _ := create_activitypub_test_env(t)
		restore_test_account(t, alice, "x8", "xmpp", "zed")
		if err := restore_owe(alice.UID); err != nil {
			t.Fatal(err)
		}
		if err := restore_mark_write(alice.UID, restore_attempts_maximum); err != nil {
			t.Fatal(err)
		}
		user_suspend(alice.UID)
		capture := log_captured(t)
		if restore_abandon(alice.UID) {
			t.Error("THE POINT: giving up the settling of a user it could not load said the mark was done with")
		}
		if logged := strings.Join(capture.lines, "\n"); strings.Contains(logged, "given up after") || !strings.Contains(logged, "given up later") {
			t.Errorf("THE POINT: giving up the settling of a user it could not load logged it given up: %s", logged)
		}
		if account_hosted_get(alice, "x8") == nil {
			t.Error("THE POINT: giving up the settling of a user it could not load removed an account")
		}
		user_activate(alice.UID)
		directory := filepath.Dir(restore_mark(alice.UID))
		for deadline := time.Now().Add(30 * time.Second); file_exists(directory) && time.Now().Before(deadline); {
			time.Sleep(20 * time.Millisecond)
		}
		unlock := restore_settling(alice.UID)
		unlock()
		if file_exists(restore_mark(alice.UID)) {
			t.Error("THE POINT: the settling was not given up on the user's activation")
		}
		if account_hosted_get(alice, "x8") != nil {
			t.Error("CONTROL: the account the restore brought and did not carry over was kept once given up")
		}
	})
}

// TestServerBlockWaitsForSettling: a server block made while a user's
// restore still owes their hosted accounts their settling passes them over,
// as their follows are still the old server's accounts': it sends nothing
// and drops none of them. The settling applies it as it ends, telling the
// person's server from the account now this server's.
func TestServerBlockWaitsForSettling(t *testing.T) {
	alice, bob := create_activitypub_test_env(t)
	db_user_brief(alice, "user").exec("insert into followers (account, actor, inbox, created) values ('f1', ?, ?, 1)", bob.id, bob.inbox)
	following := func() bool {
		found, _ := db_user_brief(alice, "user").exists("select 1 from followers where actor=?", bob.id)
		return found
	}
	// The account is not this server's until the settling registers it.
	networks_database().exec("delete from actors where id='f1'")
	if err := restore_owe(alice.UID); err != nil {
		t.Fatal(err)
	}

	if err := server_blocked_add(bob.id, "", ""); err != nil {
		t.Fatal(err)
	}
	if rows := delivery_rows(t); len(rows) != 0 {
		t.Errorf("THE POINT: the blocked person's server was told while the user's restore owed its settling: %v", rows)
	}
	if !following() {
		t.Error("THE POINT: the block dropped a follow of an account its restore had not settled")
	}

	if !restore_conclude(alice.UID, nil) {
		t.Fatal("CONTROL: the restore's mark was not there to settle")
	}
	if file_exists(restore_mark(alice.UID)) {
		t.Fatal("CONTROL: the restore did not settle")
	}
	if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Deleted != 0 {
		t.Errorf("CONTROL: the settling did not register the account: %+v", a)
	}
	if following() {
		t.Error("THE POINT: the settling did not apply the block made while it was owed")
	}
	if to, activity := delivery_body(t); to != bob.inbox || activity["type"] != "Reject" || activity["actor"] != "https://example.com/~f1" {
		t.Errorf("THE POINT: the blocked person's server was not told the follow ended: %s %v", to, activity)
	}
}

// TestRestoreSettleUnread: a settling whose list of the accounts cannot be
// read settles nothing and keeps the mark, for a later start to settle them
// once it can be read, rather than taking them for none and the mark with
// them.
func TestRestoreSettleUnread(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_home(t, alice)
	if err := restore_deactivate(alice.UID); err != nil {
		t.Fatal(err)
	}
	if err := restore_owe(alice.UID); err != nil {
		t.Fatal(err)
	}
	accounts_test_unreadable(t, alice, true)
	settled := restore_settle(alice.UID)
	restore_resume()
	accounts_test_unreadable(t, alice, false)
	if settled {
		t.Error("THE POINT: accounts that could not be read were taken as settled")
	}
	if !file_exists(restore_mark(alice.UID)) {
		t.Fatal("THE POINT: the mark went with accounts that could not be read")
	}
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) {
		t.Fatalf("CONTROL: the account was moved while its list could not be read: %v", row)
	}
	restore_resume()
	restore_test_moved(t, alice, plc, did, "alice")
	if file_exists(restore_mark(alice.UID)) {
		t.Error("CONTROL: the mark outlived the settling once the accounts could be read")
	}
}

// TestRestoreDeactivateUnread: a restore whose list of the Bluesky accounts
// cannot be read as it marks them inactive fails, rather than leaving them
// unmarked, to be ended as this server's on their removal.
func TestRestoreDeactivateUnread(t *testing.T) {
	alice, _, _ := create_appview_test_env(t)
	accounts_test_unreadable(t, alice, true)
	err := restore_deactivate(alice.UID)
	accounts_test_unreadable(t, alice, false)
	if err == nil {
		t.Error("THE POINT: accounts that could not be read were taken as none to mark")
	}
	if err := restore_deactivate(alice.UID); err != nil || !atproto_restoring(account_hosted_get(alice, "b1")) {
		t.Errorf("CONTROL: the account readable again was not marked: %v", err)
	}
}

// TestRestoreSettledMarkFirst: a settled restore's mark goes, and its going is
// flushed, before the rest of the restore's directory is removed, so a stop
// part way through that removal does not begin the settling again.
func TestRestoreSettledMarkFirst(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	if err := restore_owe(alice.UID); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Dir(restore_mark(alice.UID))
	if err := os.WriteFile(filepath.Join(directory, "progress.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	marked, removed := true, false
	saved := restore_remove
	restore_remove = func(path string) error {
		marked, removed = file_exists(restore_mark(alice.UID)), path == directory
		return saved(path)
	}
	t.Cleanup(func() { restore_remove = saved })
	restore_settled(alice.UID)
	if !removed {
		t.Fatal("CONTROL: the restore's directory was not removed")
	}
	if marked {
		t.Error("THE POINT: the mark was still there as the restore's directory was removed")
	}
	if file_exists(directory) {
		t.Error("CONTROL: the restore's directory outlived its removal")
	}
}

// TestRestoreUnpackedBeforeSettling: the bundle's archive and what was
// unpacked of it are gone by the time the accounts are settled, so a
// settling that fails or stops every time keeps the mark alone, not a
// bundle's worth of disk.
func TestRestoreUnpackedBeforeSettling(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_home(t, alice)
	directory := filepath.Join(data_dir, "users", alice.UID, "restore")
	unpacked := filepath.Join(directory, "staging", "bundle")
	if err := os.MkdirAll(unpacked, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unpacked, "manifest.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(directory, "bundle.zip"), []byte("archive"), 0o600); err != nil {
		t.Fatal(err)
	}
	asked, left, marked := 0, 0, 0
	plc.set(func(f *plc_fake) {
		f.hook = func(identity string) {
			if identity != did {
				return
			}
			asked++
			for _, name := range []string{"bundle.zip", "staging"} {
				if file_exists(filepath.Join(directory, name)) {
					left++
				}
			}
			if file_exists(restore_mark(alice.UID)) {
				marked++
			}
		}
	})
	restore_test_apply(t, alice, false)
	plc.set(func(f *plc_fake) { f.hook = nil })
	if asked == 0 || marked != asked {
		t.Fatalf("CONTROL: the directory was asked %d times while settling, marked %d", asked, marked)
	}
	if left != 0 {
		t.Errorf("THE POINT: the bundle's archive or staging were still there %d times as the accounts were settled", left)
	}
	restore_test_moved(t, alice, plc, did, "alice")
}

// TestRestoreResumeGivesUp: a settling that fails every time - its list of
// accounts unread, or one account's settling refused - is begun at no more
// than restore_attempts_maximum starts, each counted in the mark; at the next
// start it is given up and the mark goes. With the list unread the Bluesky
// account is left inactive for its user to move. With one account failing,
// each settling logs it and settles the rest, so the Bluesky account after it
// moves at the first; giving up removes the failing one, or leaves it where
// it cannot be removed either, logging which, and leaves the people the
// server blocks followed by none of the user's accounts, as a settled restore
// does.
func TestRestoreResumeGivesUp(t *testing.T) {
	blocked := "https://blocked.example/u/eve"
	followed := func(alice *User) bool {
		found, _ := db_user_brief(alice, "user").exists("select 1 from followers where actor=?", blocked)
		return found
	}
	// A fediverse account the bundle brings on a name no one holds here,
	// before the others, is dropped, which the database refuses at every
	// settling.
	brought := func(alice *User) {
		db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f9', 'fediverse', '', '@zed@example.com', '{\"hosted\":true,\"handle\":\"zed\",\"domain\":\"example.com\"}', 0, 1)")
	}
	failing := func(t *testing.T, alice *User, broken bool) {
		if broken {
			db_user_brief(alice, "user").exec("create trigger accounts_refused before delete on accounts when old.id='f9' begin select raise(abort, 'refused for the test'); end")
			db_user_brief(alice, "user").exec("insert into followers (account, actor, inbox, shared, created) values ('b1', ?, 'https://blocked.example/u/eve/inbox', '', 1)", blocked)
			networks_database().exec("insert or ignore into blocked (actor, created) values (?, 1)", blocked)
		} else {
			db_user_brief(alice, "user").exec("drop trigger accounts_refused")
		}
	}
	for _, c := range []struct {
		name   string
		broken func(t *testing.T, alice *User, broken bool)
		moved  bool
		// removable: the account failing at every settling can be removed
		// once they are given up.
		removable bool
	}{
		{"failing", func(t *testing.T, alice *User, broken bool) { accounts_test_unreadable(t, alice, broken) }, false, false},
		{"an account failing", failing, true, false},
		{"an account failing, removable when given up", failing, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			did := atproto_did(account_hosted_get(alice, "b1"))
			restore_test_home(t, alice)
			capture := log_captured(t)
			// The account failing is the bundle's, there before the
			// settling is owed.
			if c.moved {
				brought(alice)
			}
			if err := restore_deactivate(alice.UID); err != nil {
				t.Fatal(err)
			}
			if err := restore_owe(alice.UID); err != nil {
				t.Fatal(err)
			}
			c.broken(t, alice, true)
			for begun := 1; begun <= restore_attempts_maximum; begun++ {
				restore_resume()
				text, err := os.ReadFile(restore_mark(alice.UID))
				if err != nil || strings.TrimSpace(string(text)) != strconv.Itoa(begun) {
					c.broken(t, alice, false)
					t.Fatalf("THE POINT: after %d settlings the mark holds %q (%v)", begun, text, err)
				}
			}
			if c.moved && !followed(alice) {
				t.Fatal("CONTROL: the person the server blocks was removed before the settling was given up")
			}
			if c.removable {
				c.broken(t, alice, false)
			}
			restore_resume()
			if !c.removable {
				c.broken(t, alice, false)
			}
			if file_exists(restore_mark(alice.UID)) {
				t.Error("THE POINT: the settling was not given up")
			}
			if c.moved {
				restore_test_moved(t, alice, plc, did, "alice")
				text := strings.Join(capture.lines, "\n")
				if strings.Count(text, "Restore "+alice.UID+": hosted accounts not all settled: fediverse account f9: ") != restore_attempts_maximum {
					t.Errorf("THE POINT: the account failing was not logged at each settling: %v", capture.lines)
				}
				given := "Restore " + alice.UID + ": hosted fediverse account f9 given up, and not removed"
				if c.removable {
					given = "Restore " + alice.UID + ": hosted fediverse account f9 given up and removed"
				}
				if (account_hosted_get(alice, "f9") == nil) != c.removable || !strings.Contains(text, given) {
					t.Errorf("THE POINT: the account failing was not given up as %q: %v", given, capture.lines)
				}
				if followed(alice) {
					t.Error("THE POINT: the settling given up left the person the server blocks following the user")
				}
				return
			}
			if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) || !atproto_deactivated(row) {
				t.Errorf("THE POINT: the account the settling gave up on is not left inactive: %v", row)
			}
		})
	}
}

// restore_test_account puts a hosted account of a network on a name at
// example.com in a user's database, with a signing key and no actor: as a
// bundle brings one, or as an account made here is between its row and its
// actor's registration (api_account_add).
func restore_test_account(t *testing.T, user *User, id string, network string, name string) {
	t.Helper()
	db := db_user_brief(user, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, ?, '', ?, ?, 1, 1)", id, network, network_address(network, name, "example.com"), json_encode(map[string]any{"hosted": true, "handle": name, "domain": "example.com"}))
	db.exec("insert into keys (account, kind, algorithm, public, private, created) values (?, 'signing', 'p256', 'public', 'private', 1)", id)
	if account_hosted_get(user, id) == nil || len(keypairs(user, id)) == 0 {
		t.Fatalf("the account %s was not made", id)
	}
}

// TestRestoreAbandonRemovesOnlyWhatItBrought: giving up a restore's settling
// removes a hosted account the restore brought that no live actor of the
// user's holds, and no other: not one the user made since, its actor not
// registered yet; not one whose actor could not be read, which may be live;
// and none where the restore listed none of the accounts it brought.
func TestRestoreAbandonRemovesOnlyWhatItBrought(t *testing.T) {
	for _, c := range []struct {
		name string
		// unread: the actors cannot be read as the settling is given up.
		unread bool
		// unlisted: the restore's list of the accounts it brought is gone,
		// as for one a core that listed none marked owed.
		unlisted bool
	}{
		{"as listed", false, false},
		{"its actors not read", true, false},
		{"listed none", false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			if a := actor_get("f1"); a == nil || a.User != alice.UID || a.Deleted != 0 || len(keypairs(alice, "f1")) == 0 {
				t.Fatalf("CONTROL: f1 is not carried over: %+v", a)
			}
			// Brought by the bundle, and not carried over.
			restore_test_account(t, alice, "x8", "xmpp", "zed")
			if err := restore_owe(alice.UID); err != nil {
				t.Fatal(err)
			}
			// Made once the user is active.
			restore_test_account(t, alice, "x7", "xmpp", "alice")
			if c.unlisted {
				if err := os.Remove(restore_owed(alice.UID)); err != nil {
					t.Fatal(err)
				}
			}
			if err := restore_mark_write(alice.UID, restore_attempts_maximum); err != nil {
				t.Fatal(err)
			}
			capture := log_captured(t)
			if c.unread {
				networks_database().exec("alter table actors rename to actors_hidden")
			}
			restore_resume()
			if c.unread {
				networks_database().exec("alter table actors_hidden rename to actors")
			}
			if file_exists(restore_mark(alice.UID)) || !strings.Contains(strings.Join(capture.lines, "\n"), "given up after") {
				t.Fatal("CONTROL: the settling was not given up")
			}
			kept := func(id string) bool {
				return account_hosted_get(alice, id) != nil && len(keypairs(alice, id)) > 0
			}
			if !kept("x7") {
				t.Error("THE POINT: an account the user made since, its actor not registered yet, was removed")
			}
			switch {
			case c.unread:
				if !kept("f1") || !kept("x8") {
					t.Errorf("THE POINT: an account whose actor could not be read was removed: f1 kept %v, x8 kept %v", kept("f1"), kept("x8"))
				}
				if a := actor_get("f1"); a == nil || a.Deleted != 0 {
					t.Errorf("CONTROL: f1's actor is not live: %+v", a)
				}
			case c.unlisted:
				if !kept("x8") {
					t.Error("THE POINT: an account was removed where the restore listed none of those it brought")
				}
			default:
				if !kept("f1") {
					t.Error("CONTROL: the account carried over was removed")
				}
				if account_hosted_get(alice, "x8") != nil || len(keypairs(alice, "x8")) > 0 {
					t.Error("CONTROL: the account the restore brought and did not carry over was kept")
				}
			}
		})
	}
}

// TestRestoreSettleOnlyWhatItBrought: a restore's settling settles the hosted
// accounts the restore brought, and leaves one the user made since as they
// made it, even on a name the settling does not read as theirs, as one
// reserved after it read them: the bundle's account on a name no one holds
// is dropped, the user's is not. Where the restore listed none of the
// accounts it brought, every hosted account is settled, as before the list.
func TestRestoreSettleOnlyWhatItBrought(t *testing.T) {
	for _, unlisted := range []bool{false, true} {
		t.Run(fmt.Sprintf("listed none %v", unlisted), func(t *testing.T) {
			alice, _ := create_activitypub_test_env(t)
			restore_test_account(t, alice, "x8", "xmpp", "zed")
			if err := restore_owe(alice.UID); err != nil {
				t.Fatal(err)
			}
			restore_test_account(t, alice, "m7", "matrix", "zoe")
			if unlisted {
				if err := os.Remove(restore_owed(alice.UID)); err != nil {
					t.Fatal(err)
				}
			}
			restore_resume()
			if file_exists(restore_mark(alice.UID)) {
				t.Fatal("CONTROL: the settling did not settle the accounts")
			}
			if account_hosted_get(alice, "x8") != nil {
				t.Error("CONTROL: the account the restore brought on a name no one holds was kept")
			}
			made := account_hosted_get(alice, "m7") != nil && len(keypairs(alice, "m7")) > 0
			if !unlisted && !made {
				t.Error("THE POINT: the settling dropped an account the user made since")
			}
			if unlisted && made {
				t.Error("CONTROL: where the restore listed none, the account was not settled with the rest")
			}
		})
	}
}
