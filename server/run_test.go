// Mochi server: the runtime-state directory and the path to it.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// TestRunDirectoryRestoresTheParentTraverseBit. The package post-install
// closes the data directory to 0700, and nothing reopened it, so a member of
// the mochi group could never reach the admin socket under run/. Creating
// run/ now restores the parent's group traverse bit, and touches nothing else
// about its mode.
func TestRunDirectoryRestoresTheParentTraverseBit(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX modes")
	}
	t.Setenv("RUNTIME_DIRECTORY", "")
	original := data_dir
	defer func() { data_dir = original }()

	for _, before := range []os.FileMode{0700, 0710, 0750, 0755} {
		data_dir = filepath.Join(t.TempDir(), "data")
		if err := os.Mkdir(data_dir, before); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(data_dir, before); err != nil { // Mkdir applies the umask
			t.Fatal(err)
		}
		if err := run_dir_create(); err != nil {
			t.Fatalf("run_dir_create from %04o: %v", before, err)
		}
		information, err := os.Stat(data_dir)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := information.Mode().Perm(), before|0010; got != want {
			t.Errorf("data directory created at %04o is %04o after run_dir_create, want %04o", before, got, want)
		}
		information, err = os.Stat(run_dir())
		if err != nil {
			t.Fatal(err)
		}
		if got := information.Mode().Perm(); got != 0751 {
			t.Errorf("run directory is %04o, want 0751", got)
		}
	}
}

// TestRunDirectoryClosesWhatAWorldServerWasLeft: packages before this one
// opened the data directory to every account, 0711, so a world server under
// its own account could reach its socket and certificates under run/, which
// are in the world directory now. A start takes others' traverse bit off where
// it is all they have, whatever the group's, and says so; a directory its
// operator let other accounts list or write to is left, and so is one
// carrying setgid, which is named.
func TestRunDirectoryClosesWhatAWorldServerWasLeft(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX modes")
	}
	t.Setenv("RUNTIME_DIRECTORY", "")
	for _, c := range []struct {
		before os.FileMode
		want   os.FileMode
		said   string
	}{
		{0711, 0710, "Closed the data directory"},
		{0701, 0710, "Closed the data directory"},
		{0751, 0750, "Closed the data directory"},
		{0755, 0755, ""},
		{0713, 0713, ""},
		{0711 | os.ModeSetgid, 0711 | os.ModeSetgid, "carries setuid or setgid"},
	} {
		test_bare_directory(t)
		if err := os.Chmod(data_dir, c.before); err != nil {
			t.Fatal(err)
		}
		captured := capture_log(t)
		if err := run_dir_create(); err != nil {
			t.Fatal(err)
		}
		information, err := os.Stat(data_dir)
		if err != nil {
			t.Fatal(err)
		}
		if got := information.Mode() &^ os.ModeDir; got != c.want {
			t.Errorf("a data directory at %v is %v after a start, want %v", c.before, got, c.want)
		}
		said := captured.String()
		if c.said == "" && strings.Contains(strings.ToLower(said), "data directory") {
			t.Errorf("from %v the log says %q, want nothing of the data directory", c.before, said)
		}
		if c.said != "" && !strings.Contains(said, c.said) {
			t.Errorf("from %v the log says %q, want %q", c.before, said, c.said)
		}
	}
}
