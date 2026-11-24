// Mochi server: snapshot routine tests.
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

//go:build linux

package main

import (
	"archive/tar"
	"compress/gzip"
	"database/sql"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	_ "github.com/ncruces/go-sqlite3/driver"
)

// The marker a locked Windows data directory keeps is the server's own, made
// again at every start, so a backup leaves it out; a file of that name deeper
// in the tree is data like any other.
func TestBackupLeavesOutTheMarker(t *testing.T) {
	tmp := test_bare_directory(t)
	for name, content := range map[string]string{
		directories_marker: "",
		"static.txt":       "static",
		filepath.Join("users", "u1", directories_marker): "nested",
	} {
		path := filepath.Join(tmp, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.MkdirAll(run_dir(), 0o750); err != nil {
		t.Fatal(err)
	}
	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	admin_backup(context)
	archive, err := gzip.NewReader(recorder.Body)
	if err != nil {
		t.Fatalf("the backup is not gzip (%d): %v", recorder.Code, err)
	}
	reader := tar.NewReader(archive)
	var names []string
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		names = append(names, filepath.ToSlash(header.Name))
	}
	if slices.Contains(names, directories_marker) {
		t.Errorf("the backup carries the data directory's marker: %q", names)
	}
	for _, want := range []string{"static.txt", "users/u1/" + directories_marker} {
		if !slices.Contains(names, want) {
			t.Errorf("the backup leaves out %s: %q", want, names)
		}
	}
}

// make_test_db creates a sqlite db at path with one table and three rows.
func make_test_db(t *testing.T, path string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0750); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`create table t (k text primary key, v text)`); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct{ k, v string }{{"a", "1"}, {"b", "2"}, {"c", "3"}} {
		if _, err := db.Exec(`insert into t values (?, ?)`, row.k, row.v); err != nil {
			t.Fatal(err)
		}
	}
}

// read_test_db returns the row count of table t.
func read_test_db(t *testing.T, path string) int {
	t.Helper()
	db, err := sql.Open("sqlite3", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var n int
	if err := db.QueryRow(`select count(*) from t`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSnapshotInPlaceProducesBackupFiles(t *testing.T) {
	tmp := test_bare_directory(t)

	if err := os.MkdirAll(filepath.Join(tmp, "run"), 0750); err != nil {
		t.Fatal(err)
	}

	// Two live DBs in different sub-paths.
	make_test_db(t, filepath.Join(tmp, "db", "users.db"))
	make_test_db(t, filepath.Join(tmp, "users", "alice", "feeds", "db", "feed.db"))

	out := snapshot_in_place()

	if out.Dbs != 2 {
		t.Errorf("Dbs: got %d, want 2 (errors: %v)", out.Dbs, out.Errors)
	}
	if len(out.Errors) != 0 {
		t.Errorf("unexpected errors: %v", out.Errors)
	}

	// Both .backup files should exist with the same row count.
	for _, backup := range []string{
		filepath.Join(tmp, "db", "users.db.backup"),
		filepath.Join(tmp, "users", "alice", "feeds", "db", "feed.db.backup"),
	} {
		if _, err := os.Stat(backup); err != nil {
			t.Errorf("expected backup at %s: %v", backup, err)
			continue
		}
		if got := read_test_db(t, backup); got != 3 {
			t.Errorf("backup %s: got %d rows, want 3", backup, got)
		}
	}

	// No leftover .backup.tmp files.
	_ = filepath.WalkDir(tmp, func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".backup.tmp") {
			t.Errorf("leftover temp file: %s", p)
		}
		return nil
	})
}
func TestSnapshotReapsStaleBackup(t *testing.T) {
	tmp := test_bare_directory(t)

	if err := os.MkdirAll(filepath.Join(tmp, "run"), 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(tmp, "db"), 0750); err != nil {
		t.Fatal(err)
	}

	// Stale .backup with no live sibling.
	stale := filepath.Join(tmp, "db", "deleted_app.db.backup")
	if err := os.WriteFile(stale, []byte("stale"), 0644); err != nil {
		t.Fatal(err)
	}

	// One real DB so the snapshot routine has something to do.
	make_test_db(t, filepath.Join(tmp, "db", "users.db"))

	out := snapshot_in_place()

	if out.Reaped != 1 {
		t.Errorf("Reaped: got %d, want 1", out.Reaped)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Errorf("stale backup should have been removed: %v", err)
	}
}

// The compat path: a legacy `.db.snap` whose live `.db` was deleted should
// still be reaped.
func TestSnapshotReapsStaleLegacySnap(t *testing.T) {
	tmp := test_bare_directory(t)

	if err := os.MkdirAll(filepath.Join(tmp, "run"), 0750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(tmp, "db"), 0750); err != nil {
		t.Fatal(err)
	}

	stale := filepath.Join(tmp, "db", "deleted_app.db.snap")
	if err := os.WriteFile(stale, []byte("stale"), 0644); err != nil {
		t.Fatal(err)
	}

	make_test_db(t, filepath.Join(tmp, "db", "users.db"))

	out := snapshot_in_place()

	if out.Reaped != 1 {
		t.Errorf("Reaped: got %d, want 1", out.Reaped)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Errorf("stale legacy snap should have been removed: %v", err)
	}
}

// TestSnapshotRemovesLegacySnapAfterWrite covers the case where a live
// `.db` has a `.db.snap` sibling from before the rename. After the new
// snapshot writes `.db.backup`, the legacy sibling must be dropped so the
// tar export does not ship two copies of the same DB.
func TestSnapshotRemovesLegacySnapAfterWrite(t *testing.T) {
	tmp := test_bare_directory(t)

	if err := os.MkdirAll(filepath.Join(tmp, "run"), 0750); err != nil {
		t.Fatal(err)
	}

	make_test_db(t, filepath.Join(tmp, "db", "users.db"))
	legacy := filepath.Join(tmp, "db", "users.db.snap")
	if err := os.WriteFile(legacy, []byte("legacy"), 0644); err != nil {
		t.Fatal(err)
	}

	out := snapshot_in_place()

	if out.Dbs != 1 {
		t.Errorf("Dbs: got %d, want 1 (errors: %v)", out.Dbs, out.Errors)
	}
	if _, err := os.Stat(filepath.Join(tmp, "db", "users.db.backup")); err != nil {
		t.Errorf("expected new .backup sibling: %v", err)
	}
	if _, err := os.Stat(legacy); !os.IsNotExist(err) {
		t.Errorf("legacy .snap sibling should have been removed: %v", err)
	}
}
func TestSnapshotSkipsRunAndCache(t *testing.T) {
	tmp := test_bare_directory(t)

	if err := os.MkdirAll(filepath.Join(tmp, "run"), 0750); err != nil {
		t.Fatal(err)
	}

	// A *.db file in an ephemeral top-level directory is not snapshotted: run
	// and cache, and tmp and logs, which hold self-install downloads and the
	// Windows service log and used to end up in every backup.
	for _, ephemeral := range []string{"run", "cache", "tmp", "logs"} {
		make_test_db(t, filepath.Join(tmp, ephemeral, "should_be_ignored.db"))
	}
	make_test_db(t, filepath.Join(tmp, "db", "users.db"))
	// The same names deeper in the tree are ordinary directories.
	make_test_db(t, filepath.Join(tmp, "users", "u1", "tmp", "kept.db"))

	out := snapshot_in_place()

	if out.Dbs != 2 {
		t.Errorf("expected 2 DBs to be snapshotted (excluding run/, cache/, tmp/, logs/), got %d", out.Dbs)
	}
	for _, ephemeral := range []string{"run", "cache", "tmp", "logs"} {
		if _, err := os.Stat(filepath.Join(tmp, ephemeral, "should_be_ignored.db.backup")); err == nil {
			t.Errorf("%s/ DB should not have been snapshotted", ephemeral)
		}
	}
	if !snapshot_skip(tmp, filepath.Join(tmp, "logs")) || snapshot_skip(tmp, filepath.Join(tmp, "users", "u1", "tmp")) {
		t.Errorf("snapshot_skip does not match the top-level ephemeral directories exactly")
	}
}

// snapshot_test_files writes the given files under the data directory.
func snapshot_test_files(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o640); err != nil {
			t.Fatal(err)
		}
	}
}

// TestSnapshotLeavesUsersFilesAlone. The reaper took every *.db.backup with no
// *.db beside it for an orphaned snapshot, attachments included, and the
// snapshot took every *.db for a database.
func TestSnapshotLeavesUsersFilesAlone(t *testing.T) {
	tmp := test_bare_directory(t)
	if err := os.MkdirAll(filepath.Join(tmp, "run"), 0750); err != nil {
		t.Fatal(err)
	}
	make_test_db(t, filepath.Join(tmp, "db", "users.db"))
	make_test_db(t, filepath.Join(tmp, "users", "u1", "feeds", "db", "feeds.db"))
	snapshot_test_files(t, tmp, map[string]string{
		"users/u1/feeds/files/1_site.db.backup": "a user's dump",
		"users/u1/feeds/files/2_old.db.snap":    "a user's notes",
		"users/u1/feeds/files/Thumbs.db":        "not SQLite",
		"apps/feeds/1.0/shipped.db":             "not SQLite",
	})

	out := snapshot_in_place()

	for _, name := range []string{"users/u1/feeds/files/1_site.db.backup", "users/u1/feeds/files/2_old.db.snap"} {
		if !file_exists(filepath.Join(tmp, filepath.FromSlash(name))) {
			t.Errorf("THE POINT: the snapshot deleted the user's %s", name)
		}
	}
	if file_exists(filepath.Join(tmp, "users", "u1", "feeds", "files", "Thumbs.db.backup")) || len(out.Errors) > 0 {
		t.Errorf("THE POINT: a user's Thumbs.db was taken for a database: %v", out.Errors)
	}
	if out.Dbs != 2 || out.Reaped != 0 {
		t.Errorf("CONTROL: %d databases snapshotted and %d reaped, want 2 and 0", out.Dbs, out.Reaped)
	}
}

// TestBackupArchivesUsersFilesVerbatim. The archive left out every *.db that
// had no snapshot, and wrote every *.backup or *.snap without its suffix,
// attachments included: Thumbs.db was missing from it and notes.backup
// arrived as notes.
func TestBackupArchivesUsersFilesVerbatim(t *testing.T) {
	tmp := test_bare_directory(t)
	if err := os.MkdirAll(run_dir(), 0o750); err != nil {
		t.Fatal(err)
	}
	make_test_db(t, filepath.Join(tmp, "db", "users.db"))
	files := map[string]string{
		"users/u1/feeds/files/Thumbs.db":        "not SQLite",
		"users/u1/feeds/files/notes.backup":     "a user's notes",
		"users/u1/feeds/files/1_site.db.backup": "a user's dump",
		"users/u1/feeds/files/2_old.snap":       "a user's snap",
		// Where databases live, only a database's snapshot loses its suffix.
		"users/u1/feeds/notes.backup": "an app's own file",
	}
	snapshot_test_files(t, tmp, files)

	recorder := httptest.NewRecorder()
	context, _ := gin.CreateTestContext(recorder)
	admin_backup(context)
	archive, err := gzip.NewReader(recorder.Body)
	if err != nil {
		t.Fatalf("the backup is not gzip (%d): %v", recorder.Code, err)
	}
	reader := tar.NewReader(archive)
	archived := map[string]string{}
	for {
		header, err := reader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		content, _ := io.ReadAll(reader)
		archived[filepath.ToSlash(header.Name)] = string(content)
	}
	for name, content := range files {
		if archived[name] != content {
			t.Errorf("THE POINT: the user's %s is %q in the archive, want it as it is", name, archived[name])
		}
	}
	for _, renamed := range []string{"users/u1/feeds/files/notes", "users/u1/feeds/files/1_site.db", "users/u1/feeds/files/2_old", "users/u1/feeds/notes"} {
		if _, found := archived[renamed]; found {
			t.Errorf("the archive renamed a user's file to %s", renamed)
		}
	}
	if _, found := archived["db/users.db"]; !found {
		t.Errorf("CONTROL: the archive has no snapshot of db/users.db: %v", archived)
	}
	if _, found := archived["db/users.db.backup"]; found {
		t.Error("CONTROL: the archive carries the snapshot under its snapshot name")
	}
}
