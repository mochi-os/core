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
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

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

	// Source server URL so restore_source has a non-empty value to verify.
	// export_source_server falls back to the email_from domain when no
	// directory domain is configured.
	setting_set("email_from", "noreply@test.example")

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
	rel, err := user_export(src, "settings", passphrase, "")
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
	// The core tables the purge's entity tombstone writes to: the directory's
	// rows, and the withdrawals each removed row records until it goes out.
	db_open("db/directory.db").exec("create table if not exists entries (entity text not null, peer text not null, seen integer not null, primary key (entity, peer))")
	db_open("db/directory.db").exec(withdrawals_schema)
	db_open("db/queue.db").exec("create table if not exists queue (id text primary key, from_entity text not null, to_entity text not null)")
	bundle := filepath.Join(directory, "restore", "staging")
	if err := os.MkdirAll(bundle, 0o700); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("sqlite3", filepath.Join(bundle, "user.db"))
	if err != nil {
		t.Fatal(err)
	}
	for _, statement := range []string{"create table preferences (name text primary key, value text not null)", "pragma user_version=1"} {
		if _, err := raw.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	raw.Close()

	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id := base58_encode(public)
	account := export_account{Entities: []export_entity{{ID: id, Class: "person", Name: "Panic", Privacy: "private"}}}
	keys := map[string]string{id: base58_encode(private)}
	secrets := &export_secrets{Accounts: []export_account_secret{{Id: "connected", Data: "{}"}}}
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
	if !strings.Contains(fmt.Sprint(panicked), "no such table: accounts") {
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
	if _, err := handle_reserve(root, "", "rooty", "handle"); err != nil {
		t.Fatal(err)
	}
	db_open("db/domains.db").exec("insert into domains (domain, created, updated) values ('elsewhere.example', 1, 1)")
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
	})

	restore_schedule("u-schedule", bundle)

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
}

// TestRestoreFailureIsKeptForTheWaitingPage. The reason was written to the
// account's progress file and deleted with the account in the same call, so
// the page could only say that something, somewhere, had gone wrong.
func TestRestoreFailureIsKeptForTheWaitingPage(t *testing.T) {
	test_data_directory(t)
	db_create()
	uid := "u-failed"
	db_open("db/users.db").exec("insert into users (uid, username, status) values (?, ?, 'pending-restore')", uid, "failed@example.com")
	cookie := login_create(uid, "127.0.0.1", "test")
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
