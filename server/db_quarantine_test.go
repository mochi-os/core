// Mochi server: corrupt-DB resilience - a corrupt user DB must not crash the
// multi-user process.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDbErrorIsCorruption(t *testing.T) {
	for _, m := range []string{
		"database disk image is malformed",
		"file is not a database",
		"database corruption detected",
	} {
		if !db_error_is_corruption(errors.New(m)) {
			t.Errorf("%q should be treated as corruption", m)
		}
	}
	for _, m := range []string{
		"no such table: t",
		"database is locked",
		"UNIQUE constraint failed: t.id",
		"near \"x\": syntax error",
	} {
		if db_error_is_corruption(errors.New(m)) {
			t.Errorf("%q must NOT be treated as corruption", m)
		}
	}
	if db_error_is_corruption(nil) {
		t.Error("nil is not corruption")
	}
}

func TestDbQuarantineLifecycle(t *testing.T) {
	path := "test/quarantine-lifecycle.db"
	defer db_integrity_state.Delete(path)

	if db_quarantined(path) {
		t.Fatal("path should not start quarantined")
	}
	db_quarantine(path, "test", errors.New("database disk image is malformed"))
	if !db_quarantined(path) {
		t.Error("db_quarantine should flag the path corrupt")
	}
	// Re-quarantine is idempotent (state stays corrupt).
	db_quarantine(path, "test", errors.New("database disk image is malformed"))
	if !db_quarantined(path) {
		t.Error("path should stay quarantined after a second flag")
	}
	db_purge_prefix("test")
	if db_quarantined(path) {
		t.Error("purging the file's directory should lift the flag (a fresh copy is swapped in)")
	}
}

// TestPurgeForgetsTheReplacedFiles: a restore replaces a user's files under
// the same paths while the server runs, purging their handles first. What was
// recorded of the old files - a quarantine, WAL strikes, a reported upgrade
// failure - went on applying to the new ones until a restart, so a restored
// user.db kept skipping every background write. Another user's records stay.
func TestPurgeForgetsTheReplacedFiles(t *testing.T) {
	test_data_directory(t)
	restored := filepath.Join(data_dir, "users", "restored", "user.db")
	other := filepath.Join(data_dir, "users", "restoredother", "user.db")
	relative := filepath.Join("users", "restored", "chat", "app.db")
	t.Cleanup(func() {
		for _, key := range []string{restored, other, relative} {
			db_integrity_state.Delete(key)
			db_wal_strikes.Delete(key)
			db_upgrade_warned.Delete(key)
		}
	})
	db_quarantine(restored, "test", errors.New("database disk image is malformed"))
	db_quarantine(other, "test", errors.New("database disk image is malformed"))
	db_wal_strikes.Store(restored, 2)
	db_upgrade_warned.Store(relative, true)

	db_purge_prefix(filepath.Join("users", "restored"))

	if db_quarantined(restored) {
		t.Error("THE POINT: the restored user's database is still quarantined, so its background writes are skipped")
	}
	if _, ok := db_wal_strikes.Load(restored); ok {
		t.Error("the replaced file's WAL strikes were kept")
	}
	if _, ok := db_upgrade_warned.Load(relative); ok {
		t.Error("the replaced file's reported upgrade failure was kept, so a failure of the new file is never reported")
	}
	if !db_quarantined(other) {
		t.Error("another user's quarantine, whose name shares the prefix's text, was lifted")
	}
}

// exec_bg never panics: a non-corruption error logs without quarantining, a
// clean write succeeds, and a quarantined DB is skipped entirely.
func TestExecBgSkipsAndDoesNotOverQuarantine(t *testing.T) {
	db := create_test_db(t)
	defer db_integrity_state.Delete(db.path)
	db.exec("create table t (id integer primary key)")

	// A non-corruption error (no such table) must NOT quarantine.
	db.exec_bg("bad write", "insert into nonexistent (x) values (1)")
	if db_quarantined(db.path) {
		t.Error("a non-corruption error must not quarantine the DB")
	}

	// A clean write through exec_bg works.
	db.exec_bg("good write", "insert into t (id) values (1)")
	if n := db.integer("select count(*) from t"); n != 1 {
		t.Errorf("exec_bg clean write: count=%d, want 1", n)
	}

	// Once quarantined, exec_bg is a no-op.
	db_integrity_state.Store(db.path, "corrupt")
	db.exec_bg("skipped write", "insert into t (id) values (2)")
	db_integrity_state.Delete(db.path)
	if n := db.integer("select count(*) from t"); n != 1 {
		t.Errorf("exec_bg wrote to a quarantined DB: count=%d, want 1", n)
	}
}

// TestExecBgOnANilDatabase pins the other half of exec_bg's never-panics
// contract. The queue calls it from background goroutines where a handle can be
// nil, and a panic there takes the process down rather than one user's write.
func TestExecBgOnANilDatabase(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("exec_bg panicked on a nil database: %v", r)
		}
	}()
	var db *DB
	db.exec_bg("nil handle", "insert into t (id) values (1)")
}

// TestExecBgReturnsNothing keeps the discarded tri-state from returning.
//
// exec_bg used to answer ExecWrote / ExecRetryable / ExecSkipped so a
// replicated apply could decide whether to retry. Replication went in July
// 2026 and all 27 remaining call sites - every one in queue.go - discarded it,
// which is why removing the return compiled untouched.
//
// A restored return would not fail the build, since Go lets a caller ignore a
// result: it would come back silently and be discarded exactly as before.
// Hence a source-shape gate rather than reliance on the compiler.
func TestExecBgReturnsNothing(t *testing.T) {
	source, err := os.ReadFile("db.go")
	if err != nil {
		t.Fatalf("reading db.go: %v", err)
	}
	if !strings.Contains(string(source), "func (db *DB) exec_bg(context, query string, values ...any) {") {
		t.Error("exec_bg no longer returns nothing; a result no caller reads is residue, and the one that existed outlived its only consumer by six weeks")
	}

	files, _ := filepath.Glob("*.go")
	for _, name := range files {
		if name == "db_quarantine_test.go" {
			continue // this comment is the one legitimate mention
		}
		body, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("reading %s: %v", name, err)
		}
		for _, dead := range []string{"ExecResult", "ExecWrote", "ExecRetryable", "ExecSkipped"} {
			if strings.Contains(string(body), dead) {
				t.Errorf("%s references %s", name, dead)
			}
		}
	}
}
