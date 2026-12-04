// Mochi server: chown_recursive runs as root over a tree the unprivileged
// server can write, so it must act on links rather than their targets.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build linux

package main

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// A dangling symlink is the probe: os.Chown follows the link and fails ENOENT
// (which is not a permission error, so it propagates), while os.Lchown acts on
// the link itself and skipping non-regular entries never touches it at all.
// Planting one therefore separates "follows the target" from "does not" without
// needing root.
func TestChownRecursiveDoesNotFollowSymlinks(t *testing.T) {
	dir := t.TempDir()

	if err := os.WriteFile(filepath.Join(dir, "regular"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "sub"), 0o700); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, "planted")
	if err := os.Symlink(filepath.Join(dir, "absent"), link); err != nil {
		t.Fatal(err)
	}

	// Positive control: the tree really does contain a link the walk reaches,
	// so a pass below is the skip working rather than an empty walk.
	information, err := os.Lstat(link)
	if err != nil {
		t.Fatalf("planted link not readable: %v", err)
	}
	if information.Mode()&os.ModeSymlink == 0 {
		t.Fatal("planted entry is not a symlink")
	}

	if err := chown_recursive(dir, os.Getuid(), os.Getgid()); err != nil {
		t.Fatalf("chown_recursive followed the symlink: %v", err)
	}

	// The link is left as a link, not replaced or resolved.
	after, err := os.Lstat(link)
	if err != nil {
		t.Fatalf("link gone after chown: %v", err)
	}
	if after.Mode()&os.ModeSymlink == 0 {
		t.Fatal("link is no longer a symlink")
	}
	if _, err := os.Stat(filepath.Join(dir, "absent")); !os.IsNotExist(err) {
		t.Fatal("the walk created the symlink's target")
	}
}

// A regular file with a second name is skipped: the other name may be a file
// of root's outside the tree, which a hard link the server planted would
// otherwise hand it. Moving a file to another of the caller's own groups needs
// no root, so a group is the probe: the single-named file takes it, and the
// file outside the tree keeps its own.
func TestChownRecursiveSkipsHardLinks(t *testing.T) {
	groups, err := os.Getgroups()
	if err != nil {
		t.Fatal(err)
	}
	other := -1
	for _, group := range groups {
		if group != os.Getgid() {
			other = group
			break
		}
	}
	if other < 0 {
		t.Skip("the caller belongs to no second group")
	}
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "outside")
	single := filepath.Join(dir, "single")
	for _, path := range []string{outside, single} {
		if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Link(outside, filepath.Join(dir, "named")); err != nil {
		t.Fatal(err)
	}
	group := func(path string) int {
		information, err := os.Lstat(path)
		if err != nil {
			t.Fatal(err)
		}
		return int(information.Sys().(*syscall.Stat_t).Gid)
	}
	before := group(outside)
	if before == other {
		t.Skip("the files are already in the probe group")
	}
	if err := chown_recursive(dir, os.Getuid(), other); err != nil {
		t.Fatal(err)
	}
	if group(single) != other {
		t.Fatalf("the single-named file was not given group %d", other)
	}
	if group(outside) != before {
		t.Fatalf("the file outside the tree was given group %d through its second name", other)
	}
}

// The skip must not cost the walk its actual job: regular files and directories
// are still visited.
func TestChownRecursiveStillWalksRegularEntries(t *testing.T) {
	dir := t.TempDir()
	nested := filepath.Join(dir, "a", "b")
	if err := os.MkdirAll(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(nested, "file"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := chown_recursive(dir, os.Getuid(), os.Getgid()); err != nil {
		t.Fatalf("chown_recursive failed on a plain tree: %v", err)
	}
}

// The drop cannot run without root, so the sequence is pinned at source
// level: supplementary groups are cleared, and before the gid changes, or the
// process keeps whatever groups root started with.
func TestPrivilegeDropClearsSupplementaryGroups(t *testing.T) {
	source, err := os.ReadFile("directories_linux.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func directories_ensure(")
	groups := strings.Index(body, "syscall.Setgroups([]int{gid})")
	gid := strings.Index(body, "syscall.Setgid(gid)")
	uid := strings.Index(body, "syscall.Setuid(uid)")
	if groups < 0 {
		t.Fatal("directories_ensure never calls Setgroups: root's supplementary groups survive the drop")
	}
	if !(groups < gid && gid < uid) {
		t.Errorf("drop order is Setgroups@%d Setgid@%d Setuid@%d; want groups, gid, uid", groups, gid, uid)
	}
}
