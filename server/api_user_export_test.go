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
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

func TestUserExportRoundTrip(t *testing.T) {
	create_test_users_db(t)

	db := db_open("db/users.db")
	db.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null references users(uid) on delete cascade, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	sched := db_open("db/schedule.db")
	sched.exec("create table schedule (id integer primary key, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null)")

	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	id := base58_encode(pub)
	private := base58_encode(priv)
	uid := "u-export"
	db.exec("insert into users (uid, username) values (?, ?)", uid, "alice@example.com")
	db.exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, '', 'person', 'Alice', 'public', '', 0)",
		id, private, fingerprint(id), uid)
	sched.exec("insert into schedule (user, app, due, event, data, interval, created) values (?, 'chat', 100, 'remind', '{}', 0, 1)", uid)
	// A filter a Mastodon client made, kept in the user's networks.db.
	networks := db_user(&User{UID: uid}, "networks")
	networks.exec("insert into filters (account, title, context, created) values ('f1', 'No spoilers please', '[]', 1)")
	networks.close()

	passphrase := "correct horse battery staple"
	rel, err := user_export(uid, "settings", passphrase, "")
	if err != nil {
		t.Fatalf("user_export: %v", err)
	}
	if !strings.HasPrefix(rel, "mochi-export/") || !strings.HasSuffix(rel, ".zip") {
		t.Fatalf("unexpected relative path %q", rel)
	}

	zip_path := data_dir + "/users/" + uid + "/settings/files/" + rel
	zr, err := zip.OpenReader(zip_path)
	if err != nil {
		t.Fatalf("open zip %q: %v", zip_path, err)
	}
	defer zr.Close()

	files := map[string][]byte{}
	for _, f := range zr.File {
		if f.FileInfo().IsDir() {
			continue
		}
		name := f.Name
		if i := strings.IndexByte(name, '/'); i >= 0 {
			name = name[i+1:] // strip top-level bundle directory
		}
		rc, err := f.Open()
		if err != nil {
			t.Fatalf("open zip entry %q: %v", f.Name, err)
		}
		b, _ := io.ReadAll(rc)
		rc.Close()
		files[name] = b
	}

	for _, want := range []string{"manifest.json", "user.json", "schedule.json", "linked.json", "keys.age"} {
		if _, ok := files[want]; !ok {
			t.Errorf("bundle missing %s", want)
		}
	}
	if !bytes.Contains(files["networks.db"], []byte("No spoilers please")) {
		t.Errorf("THE POINT: the bundle carries no networks.db with the user's filter (%d bytes)", len(files["networks.db"]))
	}

	var manifest export_manifest
	if err := json.Unmarshal(files["manifest.json"], &manifest); err != nil {
		t.Fatalf("manifest: %v", err)
	}
	if manifest.Version != export_manifest_version {
		t.Errorf("version = %d, want %d", manifest.Version, export_manifest_version)
	}
	if !export_manifest_signed_by(manifest, id) {
		t.Error("manifest signature did not verify against the primary entity key")
	}

	tmp := t.TempDir() + "/keys.age"
	if err := os.WriteFile(tmp, files["keys.age"], 0o600); err != nil {
		t.Fatalf("write keys.age: %v", err)
	}
	keys, err := restore_decrypt_keys(tmp, passphrase)
	if err != nil {
		t.Fatalf("decrypt keys.age: %v", err)
	}
	if keys[id] != private {
		t.Errorf("keys[%s] = %q, want the entity private key", id, keys[id])
	}
	if _, err := restore_decrypt_keys(tmp, "wrong passphrase"); err == nil {
		t.Error("decrypt with wrong passphrase should fail")
	}

	// schedule.json carried the durable event; user.json the entity record.
	var events []export_schedule
	if err := json.Unmarshal(files["schedule.json"], &events); err != nil || len(events) != 1 {
		t.Errorf("schedule.json = %v (err %v), want 1 event", events, err)
	}
	var account export_account
	if err := json.Unmarshal(files["user.json"], &account); err != nil {
		t.Fatalf("user.json: %v", err)
	}
	if restore_primary_entity(account) != id {
		t.Errorf("user.json primary entity = %q, want %q", restore_primary_entity(account), id)
	}
}

// TestExportExtractFailureNamed: an export whose copy of user.db cannot be read
// through for the credentials and keys it carries says that is what failed,
// not that the copy could not be rewritten.
func TestExportExtractFailureNamed(t *testing.T) {
	create_test_users_db(t)
	db := db_open("db/users.db")
	db.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null references users(uid) on delete cascade, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	id, private := restore_test_key(t)
	uid := "u-unread"
	db.exec("insert into users (uid, username) values (?, ?)", uid, "unread@example.com")
	db.exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, '', 'person', 'Unread', 'public', '', 0)", id, private, fingerprint(id), uid)
	directory := filepath.Join(data_dir, "users", uid)
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Fatal(err)
	}
	// An accounts table without the data column the credentials are in.
	raw, err := sql.Open("sqlite3", filepath.Join(directory, "user.db"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec("create table accounts (id text not null primary key, secret text not null)"); err != nil {
		t.Fatal(err)
	}
	raw.Close()
	_, err = user_export(uid, "settings", "correct horse battery staple", "")
	if err == nil || !strings.Contains(err.Error(), "take the credentials and keys out of the copy of user.db") || strings.Contains(err.Error(), "rewrite") {
		t.Errorf("THE POINT: the export that could not read the copy through failed as %v", err)
	}
}

// TestTheExportCarriesNoSecretInPlain. The staged copy of user.db, where the
// connected accounts' credentials and the hosted accounts' private keys are
// blanked, was never closed: the blanking stayed in its log, beside a main
// file that still held every one of them in the zip.
func TestTheExportCarriesNoSecretInPlain(t *testing.T) {
	create_test_users_db(t)
	users := db_open("db/users.db")
	users.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null references users(uid) on delete cascade, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	db_open("db/schedule.db").exec("create table schedule (id integer primary key, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null)")
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	id := base58_encode(pub)
	uid := "u-secrets"
	users.exec("insert into users (uid, username) values (?, ?)", uid, "secrets@example.com")
	users.exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, '', 'person', 'Secrets', 'public', '', 0)",
		id, base58_encode(priv), fingerprint(id), uid)

	// One credential short, one past a page, so overflow pages are freed too.
	credential := "credential-4f1c9e"
	long := strings.Repeat("long-credential-8a2d7b ", 400)
	key := "private-key-c63e0a"
	u := &User{UID: uid, Username: "secrets@example.com", Role: "user", Preferences: map[string]string{}}
	live := db_user(u, "user")
	keys_table(live)
	live.exec("insert into accounts (id, type, data, created) values ('a1', 'ntfy', ?, 1), ('a2', 'url', ?, 1)", `{"token":"`+credential+`"}`, long)
	live.exec("insert into keys (account, kind, algorithm, public, private, created) values ('f1', 'signing', 'ed25519', 'public', ?, 1)", key)
	live.close()

	passphrase := "correct horse battery staple"
	rel, err := user_export(uid, "settings", passphrase, "")
	if err != nil {
		t.Fatalf("user_export: %v", err)
	}
	zr, err := zip.OpenReader(filepath.Join(data_dir, "users", uid, "settings", "files", rel))
	if err != nil {
		t.Fatalf("open zip: %v", err)
	}
	defer zr.Close()
	var secrets []byte
	for _, f := range zr.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatalf("open %s: %v", f.Name, err)
		}
		content, _ := io.ReadAll(rc)
		rc.Close()
		for _, secret := range []string{credential, "long-credential-8a2d7b", key} {
			if bytes.Contains(content, []byte(secret)) {
				t.Errorf("THE POINT: %s carries %q in plain", f.Name, secret)
			}
		}
		if strings.HasSuffix(f.Name, "-wal") || strings.HasSuffix(f.Name, "-shm") {
			t.Errorf("the bundle carries the copy's %s", f.Name)
		}
		if strings.HasSuffix(f.Name, "/secrets.age") {
			secrets = content
		}
	}

	// They travel in secrets.age, under the passphrase.
	path := filepath.Join(t.TempDir(), "secrets.age")
	if err := os.WriteFile(path, secrets, 0o600); err != nil {
		t.Fatalf("write secrets.age: %v", err)
	}
	decrypted, err := restore_decrypt_secrets(path, passphrase)
	if err != nil {
		t.Fatalf("decrypt secrets.age: %v", err)
	}
	found := map[string]string{}
	for _, account := range decrypted.Accounts {
		found[account.Id] = account.Data
	}
	if !strings.Contains(found["a1"], credential) || found["a2"] != long {
		t.Errorf("secrets.age carries accounts %v", found)
	}
	if len(decrypted.Keys) != 1 || decrypted.Keys[0].Private != key {
		t.Errorf("secrets.age carries keys %+v", decrypted.Keys)
	}

	// Nothing of the staged copy is left open.
	databases_lock.Lock()
	defer databases_lock.Unlock()
	for key := range databases {
		if strings.Contains(key, string(filepath.Separator)+"staging"+string(filepath.Separator)) {
			t.Errorf("the staged copy is still open: %s", key)
		}
	}
}

// export_test_thread is a signed-in caller of an internal app, which passes
// the permission check without a grant.
func export_test_thread(uid string) *sl.Thread {
	thread := &sl.Thread{Name: "test"}
	thread.SetLocal("user", &User{UID: uid, Username: uid + "@example.com"})
	thread.SetLocal("app", &App{id: "settings", internal: &AppVersion{Version: "1.0"}})
	return thread
}

// export_test_build puts build in place of the real one for the test, and
// forgets every job when it ends.
func export_test_build(t *testing.T, build func(uid, app, passphrase, host string) (string, error)) {
	t.Helper()
	previous := export_build
	export_build = build
	t.Cleanup(func() {
		export_build = previous
		export_jobs_lock.Lock()
		export_jobs = map[string]*export_job{}
		export_jobs_lock.Unlock()
	})
}

// export_test_bundle writes a bundle as the build leaves one, answering the
// path the build returns. It runs on the build's goroutine, so it reports
// with Errorf.
func export_test_bundle(t *testing.T, uid, name string) string {
	t.Helper()
	directory := export_directory(uid, "settings")
	if err := os.MkdirAll(directory, 0o700); err != nil {
		t.Errorf("make %s: %v", directory, err)
	}
	if err := os.WriteFile(filepath.Join(directory, name), []byte("zip"), 0o600); err != nil {
		t.Errorf("write %s: %v", name, err)
	}
	return "mochi-export/" + name
}

// export_test_call calls one of mochi.user.export's functions as an app does.
func export_test_call(t *testing.T, thread *sl.Thread, function string, args sl.Tuple, kwargs ...sl.Tuple) (map[string]any, error) {
	t.Helper()
	builtin, err := (&user_export_module{}).Attr(function)
	if err != nil || builtin == nil {
		t.Fatalf("mochi.user.export has no %s", function)
	}
	value, err := sl.Call(thread, builtin, args, kwargs)
	if err != nil {
		return nil, err
	}
	status, _ := sl_decode(value).(map[string]any)
	return status, nil
}

func export_test_start(t *testing.T, thread *sl.Thread, kwargs ...sl.Tuple) map[string]any {
	t.Helper()
	status, err := export_test_call(t, thread, "start", sl.Tuple{sl.String("correct horse battery staple")}, kwargs...)
	if err != nil {
		t.Fatalf("start: %v", err)
	}
	return status
}

func export_test_status(t *testing.T, thread *sl.Thread) map[string]any {
	t.Helper()
	status, err := export_test_call(t, thread, "status", nil)
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	return status
}

// export_test_job is the user's job, for a test to wait on.
func export_test_job(t *testing.T, uid string) *export_job {
	t.Helper()
	export_jobs_lock.Lock()
	defer export_jobs_lock.Unlock()
	job := export_jobs[uid]
	if job == nil {
		t.Fatalf("no export job for %s", uid)
	}
	return job
}

func export_test_wait(t *testing.T, job *export_job) {
	t.Helper()
	select {
	case <-job.done:
	case <-time.After(10 * time.Second):
		t.Fatal("the export never finished")
	}
}

// export_test_gate puts in a build that waits for the returned channel to
// close and then leaves the named bundle, so a test can hold the job before it
// ends.
func export_test_gate(t *testing.T, name string) chan struct{} {
	t.Helper()
	release := make(chan struct{})
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		<-release
		return export_test_bundle(t, uid, name), nil
	})
	return release
}

// export_test_release lets the user's gated build go and waits for it to end.
func export_test_release(t *testing.T, uid string, release chan struct{}) {
	t.Helper()
	job := export_test_job(t, uid)
	close(release)
	export_test_wait(t, job)
}

func export_test_schedule(t *testing.T) {
	t.Helper()
	db_open("db/schedule.db").exec("create table if not exists schedule (id integer primary key, user text not null, app text not null, due int not null, event text not null, data text not null, interval int not null, created int not null)")
}

// TestExportStartAnswersBeforeTheBuildEnds. The export was built inside the
// action, so a sizeable account outran every client's patience and the action's
// own time limit; start answers at once and the status follows the build.
func TestExportStartAnswersBeforeTheBuildEnds(t *testing.T) {
	test_data_directory(t)
	release := make(chan struct{})
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		<-release
		return export_test_bundle(t, uid, "mochi-export-20261122-000000-abc-000001.zip"), nil
	})
	thread := export_test_thread("u-start")

	answered := make(chan map[string]any, 1)
	go func() {
		status, _ := export_test_call(t, thread, "start", sl.Tuple{sl.String("correct horse battery staple")})
		answered <- status
	}()
	var status map[string]any
	select {
	case status = <-answered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("THE POINT: start waited for the build")
	}
	if status["state"] != "building" {
		t.Errorf("start answered %v, want building", status)
	}
	if got := export_test_status(t, thread); got["state"] != "building" {
		t.Errorf("status during the build = %v, want building", got)
	}

	job := export_test_job(t, "u-start")
	close(release)
	export_test_wait(t, job)
	got := export_test_status(t, thread)
	if got["state"] != "ready" || got["file"] != "mochi-export-20261122-000000-abc-000001.zip" {
		t.Errorf("status after the build = %v, want ready with the bundle", got)
	}

	// The download consumes the bundle, and the status goes with it.
	os.Remove(filepath.Join(export_directory("u-start", "settings"), "mochi-export-20261122-000000-abc-000001.zip"))
	if got := export_test_status(t, thread); got["state"] != "none" {
		t.Errorf("status once the bundle is gone = %v, want none", got)
	}
}

// TestExportStartRefusedWhileBuilding: a second start while one builds is
// refused, so two builds never share the user's staging directory, and the
// bundle is never sealed with a passphrase other than the one its caller gave.
// Joined to the running build, the second caller's passphrase and event were
// dropped while it was told the export was under way. The refusal reaches the
// user as a conflict in their language, not a server fault.
func TestExportStartRefusedWhileBuilding(t *testing.T) {
	test_data_directory(t)
	load_core_labels()
	export_test_schedule(t)
	release := make(chan struct{})
	var builds atomic.Int32
	var sealed atomic.Value
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		builds.Add(1)
		sealed.Store(passphrase)
		<-release
		return export_test_bundle(t, uid, "mochi-export-20261122-000000-abc-000002.zip"), nil
	})
	thread := export_test_thread("u-refused")

	export_test_start(t, thread, sl.Tuple{sl.String("event"), sl.String("first_done")})
	job := export_test_job(t, "u-refused")
	status, err := export_test_call(t, thread, "start", sl.Tuple{sl.String("another passphrase entirely")}, sl.Tuple{sl.String("event"), sl.String("second_done")})
	if !refused(err, "errors.export_building", "") {
		t.Errorf("THE POINT: a second start during a build answered %v, %v, want the export_building refusal", status, err)
	}
	export_jobs_lock.Lock()
	current, event := export_jobs["u-refused"], job.event
	export_jobs_lock.Unlock()
	if current != job || event != "first_done" {
		t.Errorf("the refused start changed the running job: event %q", event)
	}

	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/settings/-/user/account/export", nil)
	web_action_error(c, "settings", "en", fmt.Errorf("settings action failed: %w", err))
	var body map[string]any
	json.Unmarshal(recorder.Body.Bytes(), &body)
	if recorder.Code != http.StatusConflict || body["error"] != "export_building" || body["message"] != core_labels["en"]["errors.export_building"] || body["message"] == "" {
		t.Errorf("THE POINT: the action answers %d %v, want 409 with the reason in the user's language", recorder.Code, body)
	}

	close(release)
	export_test_wait(t, job)
	if n := builds.Load(); n != 1 {
		t.Errorf("%d builds ran, want 1", n)
	}
	if got := sealed.Load(); got != "correct horse battery staple" {
		t.Errorf("the bundle was sealed with %q, want the first caller's passphrase", got)
	}

	// Once it has finished, a start builds again with its own passphrase.
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		sealed.Store(passphrase)
		return export_test_bundle(t, uid, "mochi-export-20261122-000000-abc-000012.zip"), nil
	})
	if _, err := export_test_call(t, thread, "start", sl.Tuple{sl.String("another passphrase entirely")}, sl.Tuple{sl.String("wait"), sl.MakeInt(10)}); err != nil {
		t.Fatalf("the start after the build: %v", err)
	}
	if got := sealed.Load(); got != "another passphrase entirely" {
		t.Errorf("CONTROL: the start after the build sealed with %q, want its own passphrase", got)
	}
}

// TestExportFailureIsReported: a build that fails says why, until the next
// start, and the app's handler is told.
func TestExportFailureIsReported(t *testing.T) {
	test_data_directory(t)
	export_test_schedule(t)
	fail := true
	release := make(chan struct{})
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		if fail {
			return "", fmt.Errorf("the disk is full")
		}
		<-release
		return export_test_bundle(t, uid, "mochi-export-20261122-000000-abc-000003.zip"), nil
	})
	thread := export_test_thread("u-fail")

	export_test_start(t, thread, sl.Tuple{sl.String("event"), sl.String("export_done")})
	export_test_wait(t, export_test_job(t, "u-fail"))
	got := export_test_status(t, thread)
	if got["state"] != "failed" || got["error"] != "the disk is full" {
		t.Errorf("status after a failed build = %v, want failed with its reason", got)
	}

	rows, _ := db_open("db/schedule.db").rows("select event, data from schedule where user='u-fail' and app='settings'")
	if len(rows) != 1 {
		t.Fatalf("THE POINT: %d schedule rows queued for the failure, want 1", len(rows))
	}
	var data map[string]any
	json.Unmarshal([]byte(rows[0]["data"].(string)), &data)
	if rows[0]["event"] != "export_done" || data["state"] != "failed" || data["error"] != "the disk is full" || data["file"] != "" {
		t.Errorf("the failure's row = %v %v", rows[0]["event"], data)
	}

	// The next start clears the failure.
	fail = false
	if status := export_test_start(t, thread); status["state"] != "building" {
		t.Errorf("a start after a failure answered %v, want building", status)
	}
	job := export_test_job(t, "u-fail")
	close(release)
	export_test_wait(t, job)
}

// TestExportReadyQueuesTheEvent: the app names a handler, and the finished
// build queues it for the user at once, with the bundle's name.
func TestExportReadyQueuesTheEvent(t *testing.T) {
	test_data_directory(t)
	export_test_schedule(t)
	release := export_test_gate(t, "mochi-export-20261122-000000-abc-000004.zip")
	thread := export_test_thread("u-event")

	before := now()
	export_test_start(t, thread, sl.Tuple{sl.String("event"), sl.String("export_done")})
	export_test_release(t, "u-event", release)

	rows, _ := db_open("db/schedule.db").rows("select app, event, data, due, interval from schedule where user='u-event'")
	if len(rows) != 1 {
		t.Fatalf("THE POINT: %d schedule rows queued, want 1", len(rows))
	}
	row := rows[0]
	var data map[string]any
	json.Unmarshal([]byte(row["data"].(string)), &data)
	if row["app"] != "settings" || row["event"] != "export_done" || row["interval"] != int64(0) {
		t.Errorf("the row = %v", row)
	}
	if due, _ := row["due"].(int64); due < before || due > now() {
		t.Errorf("the row is due at %v, want now", row["due"])
	}
	if data["state"] != "ready" || data["file"] != "mochi-export-20261122-000000-abc-000004.zip" || data["error"] != "" {
		t.Errorf("the row's data = %v", data)
	}

	// No event named, no row.
	release = export_test_gate(t, "mochi-export-20261122-000000-abc-000010.zip")
	export_test_start(t, export_test_thread("u-quiet"))
	export_test_release(t, "u-quiet", release)
	if rows, _ := db_open("db/schedule.db").rows("select id from schedule where user='u-quiet'"); len(rows) != 0 {
		t.Errorf("%d rows queued for a start that named no event", len(rows))
	}
}

// TestExportStartWaitsForAFastBuild: with wait, a small account's bundle is
// ready in the answer to start itself. The real build.
func TestExportStartWaitsForAFastBuild(t *testing.T) {
	create_test_users_db(t)
	export_test_build(t, user_export)
	db := db_open("db/users.db")
	db.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null references users(uid) on delete cascade, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	export_test_schedule(t)
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("keygen: %v", err)
	}
	id := base58_encode(pub)
	uid := "u-fast"
	db.exec("insert into users (uid, username) values (?, ?)", uid, "fast@example.com")
	db.exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, '', 'person', 'Fast', 'public', '', 0)",
		id, base58_encode(priv), fingerprint(id), uid)

	status := export_test_start(t, export_test_thread(uid), sl.Tuple{sl.String("wait"), sl.MakeInt(30)})
	file, _ := status["file"].(string)
	if status["state"] != "ready" || !export_bundle_named(file) {
		t.Fatalf("THE POINT: start with wait answered %v, want ready with the bundle", status)
	}
	if reader, err := zip.OpenReader(filepath.Join(export_directory(uid, "settings"), file)); err != nil {
		t.Errorf("the bundle %s does not open: %v", file, err)
	} else {
		reader.Close()
	}
	if entries, _ := os.ReadDir(export_directory(uid, "settings")); len(entries) != 1 {
		t.Errorf("the download directory holds %d entries, want the bundle alone", len(entries))
	}
}

// TestExportAnsweredAtOnceQueuesNoEvent: a build that ends while start still
// waits is answered by start itself, so no notice follows a bundle the user is
// already downloading.
func TestExportAnsweredAtOnceQueuesNoEvent(t *testing.T) {
	test_data_directory(t)
	export_test_schedule(t)
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		return export_test_bundle(t, uid, "mochi-export-20261122-000000-abc-000011.zip"), nil
	})
	status := export_test_start(t, export_test_thread("u-waited"),
		sl.Tuple{sl.String("event"), sl.String("export_done")}, sl.Tuple{sl.String("wait"), sl.MakeInt(10)})
	if status["state"] != "ready" {
		t.Fatalf("start answered %v, want ready", status)
	}
	if rows, _ := db_open("db/schedule.db").rows("select id from schedule where user='u-waited'"); len(rows) != 0 {
		t.Errorf("THE POINT: %d notices queued for a build start answered itself", len(rows))
	}
}

// TestExportGivingUpAsTheBuildEndsAnswersOnce: a start that stops waiting just
// as its build ends either answers the outcome or is sent the notice, never
// both. It used to stop waiting and read the job in two steps, and a build
// ending between them queued the notice of an outcome the start had answered.
func TestExportGivingUpAsTheBuildEndsAnswersOnce(t *testing.T) {
	test_data_directory(t)
	export_test_schedule(t)
	release := export_test_gate(t, "mochi-export-20261122-000000-abc-000012.zip")
	// The build ends as the start stops waiting: it is let go, and given time
	// to get as far as it can, before the start reads the job.
	var job *export_job
	export_unwaited = func() {
		export_unwaited = func() {}
		job = export_jobs["u-edge"]
		close(release)
		time.Sleep(200 * time.Millisecond)
	}
	t.Cleanup(func() { export_unwaited = func() {} })

	status := export_test_start(t, export_test_thread("u-edge"),
		sl.Tuple{sl.String("event"), sl.String("export_done")}, sl.Tuple{sl.String("wait"), sl.MakeInt(1)})
	if job == nil {
		t.Fatal("the start never stopped waiting for its build")
	}
	export_test_wait(t, job)
	rows, _ := db_open("db/schedule.db").rows("select id from schedule where user='u-edge'")
	if building := status["state"] == "building"; building != (len(rows) == 1) || len(rows) > 1 {
		t.Fatalf("THE POINT: start answered %v and %d notices were queued; want building and one notice, or the outcome and none", status, len(rows))
	}
	if status["state"] != "building" {
		t.Errorf("start answered %v, want building: the build cannot end while the start reads the job", status)
	}
}

// TestExportDirectCallRefusedWhileBuilding: the plain call an older app makes
// shares the one build at a time.
func TestExportDirectCallRefusedWhileBuilding(t *testing.T) {
	test_data_directory(t)
	load_core_labels()
	release := make(chan struct{})
	var builds atomic.Int32
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		builds.Add(1)
		<-release
		return export_test_bundle(t, uid, "mochi-export-20261122-000000-abc-000005.zip"), nil
	})
	thread := export_test_thread("u-direct")

	export_test_start(t, thread)
	job := export_test_job(t, "u-direct")
	answered := make(chan error, 1)
	go func() {
		_, err := (&user_export_module{}).CallInternal(thread, sl.Tuple{sl.String("correct horse battery staple")}, nil)
		answered <- err
	}()
	var err error
	select {
	case err = <-answered:
	case <-time.After(5 * time.Second):
		close(release)
		<-answered
		t.Fatal("THE POINT: the direct call during a build started a second one")
	}
	close(release)
	export_test_wait(t, job)
	if !refused(err, "errors.export_building", "") || !strings.Contains(err.Error(), "already being built") {
		t.Errorf("THE POINT: the direct call during a build answered %v, want a refusal", err)
	}
	if err != nil && !strings.Contains(err.Error(), "mochi.user.export()") {
		t.Errorf("the refusal %q does not name the function", err)
	}
	if n := builds.Load(); n != 1 {
		t.Errorf("%d builds ran, want 1", n)
	}

	// Once it has finished, the direct call builds and answers the path.
	value, err := (&user_export_module{}).CallInternal(thread, sl.Tuple{sl.String("correct horse battery staple")}, nil)
	if err != nil || value != sl.String("mochi-export/mochi-export-20261122-000000-abc-000005.zip") {
		t.Errorf("the direct call after the build answered %v, %v", value, err)
	}
}

// TestExportPanicIsAFailure: a panic in a background build is a failed export,
// not the server, and frees the user for the next one; a direct build that
// panics frees them too.
func TestExportPanicIsAFailure(t *testing.T) {
	test_data_directory(t)
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		panic("broken tree")
	})
	thread := export_test_thread("u-panic")

	export_test_start(t, thread)
	export_test_wait(t, export_test_job(t, "u-panic"))
	got := export_test_status(t, thread)
	if reason, _ := got["error"].(string); got["state"] != "failed" || !strings.Contains(reason, "broken tree") {
		t.Errorf("status after a panic = %v, want failed", got)
	}

	job, claimed := export_claim("u-direct-panic", "settings", "")
	if !claimed {
		t.Fatal("claim refused")
	}
	func() {
		defer func() { _ = recover() }()
		export_direct(job, &export_caller{user: &User{UID: "u-direct-panic"}, app: "settings"}, "correct horse battery staple")
	}()
	if _, claimed := export_claim("u-direct-panic", "settings", ""); !claimed {
		t.Error("THE POINT: a direct build that panicked left the user's export claimed")
	}
}

// TestExportStatusReadsTheFiles: ready is the newest whole bundle on disk, so
// it outlasts a restart; a half-written one is never ready, and a finished
// build removes the bundles it replaces.
func TestExportStatusReadsTheFiles(t *testing.T) {
	test_data_directory(t)
	thread := export_test_thread("u-files")
	if got := export_test_status(t, thread); got["state"] != "none" {
		t.Errorf("status with nothing built = %v, want none", got)
	}

	export_test_bundle(t, "u-files", "mochi-export-20261122-000000-abc-000006.zip.partial")
	if got := export_test_status(t, thread); got["state"] != "none" {
		t.Errorf("THE POINT: a half-written bundle reads as %v", got)
	}

	export_test_bundle(t, "u-files", "mochi-export-20261121-000000-abc-000007.zip")
	older := time.Now().Add(-time.Hour)
	os.Chtimes(filepath.Join(export_directory("u-files", "settings"), "mochi-export-20261121-000000-abc-000007.zip"), older, older)
	export_test_bundle(t, "u-files", "mochi-export-20261122-000000-abc-000008.zip")
	got := export_test_status(t, thread)
	if got["state"] != "ready" || got["file"] != "mochi-export-20261122-000000-abc-000008.zip" {
		t.Errorf("status with two bundles = %v, want the newer", got)
	}

	release := export_test_gate(t, "mochi-export-20261122-000000-abc-000009.zip")
	export_test_start(t, thread)
	export_test_release(t, "u-files", release)
	for _, name := range []string{"mochi-export-20261121-000000-abc-000007.zip", "mochi-export-20261122-000000-abc-000008.zip"} {
		if file_exists(filepath.Join(export_directory("u-files", "settings"), name)) {
			t.Errorf("the replaced bundle %s is still there", name)
		}
	}
	if got := export_test_status(t, thread); got["file"] != "mochi-export-20261122-000000-abc-000009.zip" {
		t.Errorf("status after a new build = %v", got)
	}
}

// TestDatabaseDirectory: the one rule the snapshot, the backup, the export and
// the restore share for where databases live.
func TestDatabaseDirectory(t *testing.T) {
	for path, want := range map[string]bool{
		"db":                         true,
		"users/u1":                   true,
		"users/u1/feeds":             true,
		"users/u1/feeds/db":          true,
		"users/u1/feeds/files":       false,
		"users/u1/feeds/files/db":    false,
		"users/u1/feeds/files/x/y":   false,
		"users/u1/repositories/r1":   false,
		"users/u1/feeds/db/deeper":   false,
		"users":                      false,
		"apps/feeds/1.0":             false,
		"tmp":                        false,
		".":                          false,
		"users/u1/feeds/../../../db": true,
		// An app's directory is named for the app, and an app may be named
		// files: its databases are databases like any other app's.
		"users/u1/files":       true,
		"users/u1/files/db":    true,
		"users/u1/files/files": false,
	} {
		if got := database_directory(path); got != want {
			t.Errorf("database_directory(%q) = %v, want %v", path, got, want)
		}
	}
	for path, want := range map[string]bool{".": true, "chat": true, "chat/db": true, "chat/files": false, "chat/files/db": false, "chat/other": false, "files": true, "files/db": true, "files/files": false, "..": false, "../u2": false, "../../db": false, "/db": false, "chat/../../u2/chat": false} {
		if got := database_user_directory(path); got != want {
			t.Errorf("database_user_directory(%q) = %v, want %v", path, got, want)
		}
	}
}

// TestExportCopiesFilesTreesVerbatim. Every *.db in an app's tree was taken
// for a database: one attachment that was not SQLite failed the whole export,
// and attachments named like sidecars or snapshots were left out of it.
func TestExportCopiesFilesTreesVerbatim(t *testing.T) {
	test_data_directory(t)
	app := filepath.Join(data_dir, "users", "u-tree", "chat")
	live := filepath.Join(app, "db", "chat.db")
	if err := os.MkdirAll(filepath.Dir(live), 0o700); err != nil {
		t.Fatal(err)
	}
	database, err := sql.Open("sqlite3", "file:"+live)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec("create table t (a); insert into t values (1)"); err != nil {
		t.Fatal(err)
	}
	database.Close()
	attachments := map[string]string{
		"files/Thumbs.db":         "not SQLite",
		"files/1_dump.db.backup":  "a user's dump",
		"files/2_capture-wal":     "a user's capture",
		"files/3_notes.db.snap":   "a user's notes",
		"files/sub/4_archive.db":  "nested",
		"files/thumbnails/t1.jpg": "cache",
	}
	for name, content := range attachments {
		path := filepath.Join(app, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(live+"-wal", []byte("a log"), 0o600); err != nil {
		t.Fatal(err)
	}

	target := filepath.Join(t.TempDir(), "chat")
	if err := export_copy_subtree(app, target); err != nil {
		t.Fatalf("THE POINT: a user's Thumbs.db failed the export: %v", err)
	}
	for name, content := range attachments {
		got, err := os.ReadFile(filepath.Join(target, filepath.FromSlash(name)))
		if name == "files/thumbnails/t1.jpg" {
			if err == nil {
				t.Error("CONTROL: generated thumbnails went into the export")
			}
			continue
		}
		if err != nil || string(got) != content {
			t.Errorf("THE POINT: the user's %s is %q in the export (%v), want it as it is", name, got, err)
		}
	}
	if file_exists(filepath.Join(target, "db", "chat.db-wal")) {
		t.Error("CONTROL: the live database's log went into the export")
	}
	if !snapshot_integrity_ok(filepath.Join(target, "db", "chat.db")) {
		t.Error("CONTROL: the app's database was not copied as a database")
	}
}

// TestTheExportCarriesNoPushSecretInPlain. networks.db went into the bundle as
// it was, Web Push keys, pusher keys and gateways and push registration
// options in the clear beside the user.db whose credentials secrets.age keeps.
func TestTheExportCarriesNoPushSecretInPlain(t *testing.T) {
	test_data_directory(t)
	db_create()
	users := db_open("db/users.db")
	uid := "u-push"
	users.exec("insert into users (uid, username) values (?, ?)", uid, "push@example.com")
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	id := base58_encode(public)
	users.exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, '', 'person', 'Push', 'private', '', 0)", id, base58_encode(private), fingerprint(id), uid)
	secrets := []string{"auth-secret-51f0", "key-secret-9c2e", "pushkey-secret-a17", "pushkey-secret-b28", "gateway-secret-3b9", "gateway-secret-4c0", "options-secret-77d"}
	networks := db_user(&User{UID: uid}, "networks")
	networks.exec("insert into subscriptions (token, account, endpoint, auth, key, created) values ('t1', 'a1', 'https://push.example/1', ?, ?, 1)", secrets[0], secrets[1])
	// Two pushers of one app for one account: the key is part of the row's key.
	networks.exec("insert into pushers (user, app, key, kind, body, created) values ('@push:example.com', 'app.example', ?, 'http', ?, 1), ('@push:example.com', 'app.example', ?, 'http', ?, 1)",
		secrets[2], `{"url":"https://gateway.example/`+secrets[4]+`"}`, secrets[3], `{"url":"https://gateway.example/`+secrets[5]+`"}`)
	networks.exec("insert into pushes (account, service, node, options, created) values ('x1', 'push.example', 'node1', ?, 1)", secrets[6])
	networks.close()

	passphrase := "correct horse battery staple"
	rel, err := user_export(uid, "settings", passphrase, "")
	if err != nil {
		t.Fatalf("user_export: %v", err)
	}
	zip_path := filepath.Join(data_dir, "users", uid, "settings", "files", filepath.FromSlash(rel))
	reader, err := zip.OpenReader(zip_path)
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range reader.File {
		rc, err := f.Open()
		if err != nil {
			t.Fatal(err)
		}
		content, _ := io.ReadAll(rc)
		rc.Close()
		for _, secret := range secrets {
			if bytes.Contains(content, []byte(secret)) {
				t.Errorf("THE POINT: %s carries %q in plain", f.Name, secret)
			}
		}
	}
	reader.Close()

	// A restore puts them back on the rows.
	destination := "u-pull"
	users.exec("insert into users (uid, username) values (?, ?)", destination, "pull@example.com")
	other, other_private, _ := ed25519.GenerateKey(rand.Reader)
	other_id := base58_encode(other)
	users.exec("insert into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, '', 'person', 'Pull', 'private', '', 0)", other_id, base58_encode(other_private), fingerprint(other_id), destination)
	bundle, err := restore_unzip(zip_path, filepath.Join(data_dir, "users", destination, "restore", "staging"), file_maximum_storage)
	if err != nil {
		t.Fatal(err)
	}
	decrypted, err := restore_decrypt_secrets(filepath.Join(bundle, "secrets.age"), passphrase)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(bundle, "networks.db"), filepath.Join(data_dir, "users", destination, "networks.db")); err != nil {
		t.Fatal(err)
	}
	restore_auth(destination, export_account{}, decrypted)
	restored := db_user(user_by_uid(destination), "networks")
	defer restored.close()
	if row, _ := restored.row("select auth, key from subscriptions where token='t1'"); row == nil || as_string(row["auth"]) != secrets[0] || as_string(row["key"]) != secrets[1] {
		t.Errorf("the subscription's keys were not restored: %v", row)
	}
	pushers, _ := restored.rows("select key, body from pushers where user='@push:example.com' and app='app.example' order by key")
	if len(pushers) != 2 || as_string(pushers[0]["key"]) != secrets[2] || !strings.Contains(as_string(pushers[0]["body"]), secrets[4]) || as_string(pushers[1]["key"]) != secrets[3] || !strings.Contains(as_string(pushers[1]["body"]), secrets[5]) {
		t.Errorf("the pushers were not restored: %v", pushers)
	}
	if row, _ := restored.row("select options from pushes where account='x1' and service='push.example' and node='node1'"); row == nil || as_string(row["options"]) != secrets[6] {
		t.Errorf("the push registration's options were not restored: %v", row)
	}
}

// TestExportBundlesLastADay. The download deleted the bundle as soon as it had
// served it, whether a HEAD, a range or a dropped connection; it now stays,
// for a day from when it was built.
func TestExportBundlesLastADay(t *testing.T) {
	test_data_directory(t)
	thread := export_test_thread("u-lifetime")
	directory := export_directory("u-lifetime", "settings")
	age := func(name string, seconds int64) {
		export_test_bundle(t, "u-lifetime", name)
		moment := time.Unix(now()-seconds, 0)
		if err := os.Chtimes(filepath.Join(directory, name), moment, moment); err != nil {
			t.Fatal(err)
		}
	}
	age("mochi-export-20261121-000000-abc-000001.zip", export_lifetime+3600)
	if got := export_test_status(t, thread); got["state"] != "none" {
		t.Errorf("THE POINT: a bundle past its day is offered: %v", got)
	}
	age("mochi-export-20261122-000000-abc-000002.zip", 2*3600)
	if got := export_test_status(t, thread); got["file"] != "mochi-export-20261122-000000-abc-000002.zip" {
		t.Errorf("CONTROL: a bundle two hours old is not offered: %v", got)
	}

	export_cleanup_orphans("u-lifetime", "settings")
	if file_exists(filepath.Join(directory, "mochi-export-20261121-000000-abc-000001.zip")) {
		t.Error("the next export left a bundle past its day")
	}
	if !file_exists(filepath.Join(directory, "mochi-export-20261122-000000-abc-000002.zip")) {
		t.Error("THE POINT: the next export removed a bundle still within its day")
	}
}

// TestExportStartWithoutAPassphrase: refused before anything is claimed.
func TestExportStartWithoutAPassphrase(t *testing.T) {
	test_data_directory(t)
	export_test_build(t, func(uid, app, passphrase, host string) (string, error) {
		t.Error("a build ran without a passphrase")
		return "", nil
	})
	if _, err := export_test_call(t, export_test_thread("u-empty"), "start", sl.Tuple{sl.String("")}); err == nil {
		t.Error("start with an empty passphrase was accepted")
	}
	if got := export_test_status(t, export_test_thread("u-empty")); got["state"] != "none" {
		t.Errorf("status = %v, want none", got)
	}
}
