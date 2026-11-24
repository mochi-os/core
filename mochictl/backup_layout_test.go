// mochictl: backups and restores leave users' files as they are.
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

//go:build !windows

package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// backup_layout writes each file of a data directory under root.
func backup_layout(t *testing.T, root string, files map[string]string) {
	t.Helper()
	for name, content := range files {
		path := filepath.Join(root, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// TestRsyncRulesKeepUsersFiles runs rsync with the printed rules over a data
// directory. The live databases, their sidecars and snapshot temps stay behind
// where databases live, and the runtime directory with them; a user's files
// are copied whatever they are called. The unanchored rules dropped every
// attachment named *.db and every folder a user named run.
func TestRsyncRulesKeepUsersFiles(t *testing.T) {
	rsync, err := exec.LookPath("rsync")
	if err != nil {
		t.Skip("rsync is not installed")
	}
	want := map[string]bool{
		"db/users.db":                          false,
		"db/users.db-wal":                      false,
		"db/users.db.backup.tmp":               false,
		"db/users.db.backup":                   true,
		"run/admin.sock":                       false,
		"users/u1/user.db":                     false,
		"users/u1/user.db-shm":                 false,
		"users/u1/user.db.backup":              true,
		"users/u1/feeds/app.db":                false,
		"users/u1/feeds/app.db.backup":         true,
		"users/u1/feeds/db/feeds.db":           false,
		"users/u1/feeds/db/feeds.db-journal":   false,
		"users/u1/feeds/db/feeds.db.snap.tmp":  false,
		"users/u1/feeds/db/feeds.db.backup":    true,
		"users/u1/files/app.db":                false,
		"users/u1/files/db/files.db":           false,
		"users/u1/files/db/files.db.backup":    true,
		"users/u1/feeds/files/notes.db":        true,
		"users/u1/feeds/files/notes.db-wal":    true,
		"users/u1/feeds/files/x.db.backup.tmp": true,
		"users/u1/feeds/files/db/x.db":         true,
		"users/u1/feeds/files/run/plan.txt":    true,
		"users/u1/files/files/photo.db":        true,
		"users/u1/files/files/a/b/c.db":        true,
	}
	source := filepath.Join(t.TempDir(), "data")
	files := map[string]string{}
	for name := range want {
		files[name] = name
	}
	backup_layout(t, source, files)
	rules := filepath.Join(t.TempDir(), "rules")
	if err := os.WriteFile(rules, []byte(strings.Join(rsync_filter_rules(), "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "backup")
	if output, err := exec.Command(rsync, "-a", "--filter=. "+rules, source+"/", destination+"/").CombinedOutput(); err != nil {
		t.Fatalf("rsync: %v: %s", err, output)
	}

	for name, kept := range want {
		_, err := os.Stat(filepath.Join(destination, filepath.FromSlash(name)))
		if got := err == nil; got != kept {
			t.Errorf("%s copied = %v, want %v", name, got, kept)
		}
	}
}

// TestRestoreLeavesUsersFilesAlone: a snapshot is renamed over its database
// only where databases live. A user's file named like a snapshot is the
// user's, and renaming it overwrote whatever file of theirs it named.
func TestRestoreLeavesUsersFilesAlone(t *testing.T) {
	restore_isolate(t)
	root := t.TempDir()
	backup_layout(t, root, map[string]string{
		"db/users.db.backup":                   "users snapshot",
		"users/u1/files/db/files.db.backup":    "files app snapshot",
		"users/u1/feeds/files/notes.db":        "the user's notes",
		"users/u1/feeds/files/notes.db.backup": "the user's own copy",
		"users/u1/feeds/files/old.db.snap":     "another file of the user's",
	})

	if err := cmd_restore([]string{root}); err != nil {
		t.Fatalf("restore: %v", err)
	}

	for name, content := range map[string]string{
		"db/users.db":                          "users snapshot",
		"users/u1/files/db/files.db":           "files app snapshot",
		"users/u1/feeds/files/notes.db":        "the user's notes",
		"users/u1/feeds/files/notes.db.backup": "the user's own copy",
		"users/u1/feeds/files/old.db.snap":     "another file of the user's",
	} {
		data, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(name)))
		if err != nil || string(data) != content {
			t.Errorf("%s = %q (%v), want %q", name, data, err, content)
		}
	}
	if _, err := os.Stat(filepath.Join(root, "users", "u1", "feeds", "files", "old.db")); err == nil {
		t.Error("the user's old.db.snap was renamed to old.db")
	}
}
