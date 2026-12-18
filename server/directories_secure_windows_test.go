// Mochi server: the Windows directory checks' handle-relative primitives, the
// walk and a first lock's replacement, run against a temporary tree. Wine
// runs these with Windows's calls but without its access control, so what
// needs real access control lists is skipped there.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build windows

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// directories_test_wine reports whether the tests run under wine, which keeps
// no access control lists of its own: every file is its user's, with entries
// of its own for SYSTEM, that user and Everyone, and a DACL set is not kept.
func directories_test_wine() bool {
	return windows.NewLazySystemDLL("ntdll.dll").NewProc("wine_get_version").Find() == nil
}

// directories_test_target reads the lock's DACL for account through the parse
// directories_secure uses.
func directories_test_target(t *testing.T, account string) []directories_rule {
	t.Helper()
	return directories_test_parse(t, directories_descriptor(account))
}

// directories_test_parse reads the DACL of descriptor, an SDDL string, through
// directories_rules.
func directories_test_parse(t *testing.T, descriptor string) []directories_rule {
	t.Helper()
	_, _, rules, err := directories_parse(descriptor)
	if err != nil {
		t.Fatalf("%s: %v", descriptor, err)
	}
	return rules
}

// directories_test_route makes link a junction to target, an absolute
// directory: a mount point, which any account may make.
func directories_test_route(target, link string) error {
	if err := os.Mkdir(link, 0o755); err != nil {
		return err
	}
	substitute := utf16_units(`\??\` + target)
	shown := utf16_units(target)
	names := make([]byte, 0, 2*(len(substitute)+len(shown)+2))
	for _, unit := range append(append(append(substitute, 0), shown...), 0) {
		names = binary.LittleEndian.AppendUint16(names, unit)
	}
	buffer := binary.LittleEndian.AppendUint32(nil, windows.IO_REPARSE_TAG_MOUNT_POINT)
	buffer = binary.LittleEndian.AppendUint16(buffer, uint16(8+len(names)))
	buffer = binary.LittleEndian.AppendUint16(buffer, 0)
	buffer = binary.LittleEndian.AppendUint16(buffer, 0)                           // where the substitute name starts
	buffer = binary.LittleEndian.AppendUint16(buffer, uint16(2*len(substitute)))   // its length
	buffer = binary.LittleEndian.AppendUint16(buffer, uint16(2*len(substitute)+2)) // where the name shown starts
	buffer = binary.LittleEndian.AppendUint16(buffer, uint16(2*len(shown)))        // its length
	buffer = append(buffer, names...)
	name, err := windows.UTF16PtrFromString(link)
	if err != nil {
		return err
	}
	handle, err := windows.CreateFile(name, windows.GENERIC_WRITE, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		os.Remove(link)
		return err
	}
	var returned uint32
	err = windows.DeviceIoControl(handle, windows.FSCTL_SET_REPARSE_POINT, &buffer[0], uint32(len(buffer)), nil, 0, &returned, nil)
	windows.CloseHandle(handle)
	if err != nil {
		os.Remove(link)
		return err
	}
	return nil
}

// utf16_units is text as UTF-16, without a terminator.
func utf16_units(text string) []uint16 {
	units, _ := windows.UTF16FromString(text)
	return units[:len(units)-1]
}

// directories_test_open opens path, a directory, as itself by its \\?\ name,
// to list and read, closed when the test ends. Wine keeps a directory's
// listing with the handle and gives it again when the listing is restarted,
// where Windows lists the directory afresh, so a test lists through a handle
// of its own each time.
func directories_test_open(t *testing.T, path string) windows.Handle {
	t.Helper()
	long, err := directories_long(path)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := directories_open(long, directories_reading|windows.FILE_LIST_DIRECTORY)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	t.Cleanup(func() { windows.CloseHandle(handle) })
	return handle
}

// directories_test_identity is the volume's identifier of the file at path:
// another for another object, whatever its name.
func directories_test_identity(t *testing.T, path string) uint64 {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := windows.CreateFile(name, windows.FILE_READ_ATTRIBUTES, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer windows.CloseHandle(handle)
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &information); err != nil {
		t.Fatal(err)
	}
	return uint64(information.FileIndexHigh)<<32 | uint64(information.FileIndexLow)
}

// directories_test_trust is what the walk and replacement tests trust, which
// test how they open, make, copy and delete, not the rules: what the server
// trusts, this process's own account, which owns its temporary directory,
// administrator or not, and under wine Everyone, which wine gives every file
// an entry of its own for, as no Windows volume does.
func directories_test_trust(t *testing.T) *directories_trust {
	t.Helper()
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	accounts = append(accounts, directories_test_user(t))
	if directories_test_wine() {
		accounts = append(accounts, directories_test_everyone)
	}
	return directories_trusting(accounts)
}

// directories_test_user is the SID of the account this process runs as.
func directories_test_user(t *testing.T) string {
	t.Helper()
	user, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		t.Fatal(err)
	}
	return user.User.Sid.String()
}

// directories_test_temporary is a temporary directory for the test, named as
// Windows names it finally: a short (8.3) name in the temporary directory's
// path, as some accounts' is, spelled out.
func directories_test_temporary(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

// directories_test_names is what dir holds, by name, sorted.
func directories_test_names(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

// directories_test_file fails t unless path holds content.
func directories_test_file(t *testing.T, path, content string) {
	t.Helper()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != content {
		t.Errorf("%s holds %q (%v), want %q", path, got, err, content)
	}
}

// What directories_rules reads of a DACL Windows parsed is what the rules are
// written against: the lock's DACL is directories_test_expected's, each entry's
// type, flags, rights and SID read where the type puts them, and the first
// lock is told from a re-lock on the DACLs Windows really lays down.
func TestDirectoriesRulesReadTheDescriptor(t *testing.T) {
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	if got, want := directories_test_target(t, account), directories_test_expected(account); !slices.Equal(got, want) {
		t.Errorf("the lock's DACL reads as %+v, want %+v", got, want)
	}
	for _, c := range []struct {
		descriptor string
		want       []directories_rule
	}{
		{"D:(D;;FA;;;WD)(A;OICIIO;0x1301bf;;;AU)(A;ID;FA;;;BU)", []directories_rule{
			{kind: 1, mask: directories_test_full, identity: directories_test_everyone},
			{kind: 0, flags: 0x0B, mask: directories_test_modify, identity: directories_test_signed},
			{kind: 0, flags: 0x10, mask: directories_test_full, identity: directories_test_users},
		}},
		{"D:P(A;;GA;;;CG)(A;;0x116;;;BU)", []directories_rule{
			{kind: 0, mask: 0x10000000, identity: "S-1-3-1"},
			{kind: 0, mask: directories_test_create, identity: directories_test_users},
		}},
	} {
		if got := directories_test_parse(t, c.descriptor); !slices.Equal(got, c.want) {
			t.Errorf("%s reads as %+v, want %+v", c.descriptor, got, c.want)
		}
	}
	locked := directories_fixture(ini_directory, directories_test_system, directories_test_target(t, account)...)
	locked.protected = true
	if directories_first(locked) || directories_marked(locked) != 0 {
		t.Errorf("the lock's own DACL is taken for a first lock, or an unfinished one")
	}
	// The unfinished lock reads as a deny to the NULL SID, on the directory
	// alone, ahead of the lock's own entries: of everything for a first lock,
	// of DELETE for a re-lock.
	pending := directories_fixture(ini_directory, directories_test_system, directories_test_parse(t, directories_unfinished(directories_initial, account))...)
	pending.protected = true
	if want := append([]directories_rule{{kind: 1, mask: directories_test_full, identity: "S-1-0-0"}}, directories_test_expected(account)...); !slices.Equal(pending.rules, want) {
		t.Errorf("the unfinished lock reads as %+v, want %+v", pending.rules, want)
	}
	if directories_locked(pending, directories_test_target(t, account)) || !directories_first(pending) || directories_marked(pending) != directories_initial {
		t.Errorf("the unfinished lock is taken for the lock, or not for a first lock")
	}
	renewing := directories_fixture(ini_directory, directories_test_system, directories_test_parse(t, directories_unfinished(directories_renewal, account))...)
	renewing.protected = true
	if want := append([]directories_rule{{kind: 1, mask: 0x00010000, identity: "S-1-0-0"}}, directories_test_expected(account)...); !slices.Equal(renewing.rules, want) {
		t.Errorf("the unfinished re-lock reads as %+v, want %+v", renewing.rules, want)
	}
	if directories_locked(renewing, directories_test_target(t, account)) || directories_first(renewing) || directories_marked(renewing) != directories_renewal {
		t.Errorf("the unfinished re-lock is taken for the lock, or for a first lock")
	}
	// %ProgramData%'s DACL, as Windows lays it on a directory made in it:
	// inherited, not protected.
	parsed, err := windows.SecurityDescriptorFromString("D:AI(A;OICIID;FA;;;SY)(A;OICIID;FA;;;BA)(A;OICIIOID;GA;;;CO)(A;OICIID;0x1200a9;;;BU)(A;CIID;0x116;;;BU)")
	if err != nil {
		t.Fatal(err)
	}
	control, _, err := parsed.Control()
	if err != nil {
		t.Fatal(err)
	}
	program := directories_fixture(ini_directory, directories_test_system, directories_test_parse(t, parsed.String())...)
	program.protected = control&windows.SE_DACL_PROTECTED != 0
	if !directories_first(program) {
		t.Errorf("a directory with %%ProgramData%%'s DACL is not taken for a first lock")
	}
	former := directories_fixture(ini_directory, directories_test_system, directories_test_target(t, "S-1-5-21-1004336348-1177238915-682003330-1002")...)
	former.protected = true
	if directories_first(former) {
		t.Errorf("a lock naming an account no longer configured is taken for a first lock")
	}
}

// FILE_RENAME_INFORMATION is laid out as Windows lays it out: on a 64-bit
// build the flags at 0, the root directory at 8, the name's length at 16 and
// the name from 20.
func TestDirectoriesRenamingIsLaidOutAsWindowsLaysItOut(t *testing.T) {
	if unsafe.Sizeof(uintptr(0)) != 8 {
		t.Skip("a 32-bit build lays it out otherwise")
	}
	var renaming directories_renaming
	if unsafe.Offsetof(renaming.flags) != 0 || unsafe.Offsetof(renaming.root) != 8 || unsafe.Offsetof(renaming.length) != 16 || unsafe.Offsetof(renaming.name) != 20 {
		t.Errorf("FILE_RENAME_INFORMATION is laid out at %d, %d, %d, %d; want 0, 8, 16, 20", unsafe.Offsetof(renaming.flags), unsafe.Offsetof(renaming.root), unsafe.Offsetof(renaming.length), unsafe.Offsetof(renaming.name))
	}
	var basic directories_basic
	if unsafe.Sizeof(basic) != 40 || unsafe.Offsetof(basic.attributes) != 32 {
		t.Errorf("FILE_BASIC_INFO is %d bytes with its attributes at %d; want 40 and 32", unsafe.Sizeof(basic), unsafe.Offsetof(basic.attributes))
	}
}

// Everything below a root is opened, made, renamed, listed and deleted
// through the handle of the directory it is in: one entry, by its own name,
// never a path, a missing one fs.ErrNotExist, one made twice fs.ErrExist, and
// a rename never replacing what is there.
func TestDirectoriesRelativePrimitives(t *testing.T) {
	dir := t.TempDir()
	top := directories_test_open(t, dir)
	sub, made, err := directories_make(top, "sub", directories_reading|windows.FILE_LIST_DIRECTORY, directories_sharing, nil)
	if err != nil || !made {
		t.Fatalf("make sub: made %v, %v", made, err)
	}
	defer windows.CloseHandle(sub)
	again, made, err := directories_make(top, "sub", directories_reading, directories_sharing, nil)
	if err != nil || made {
		t.Errorf("make sub again: made %v, %v; want it opened as found", made, err)
	} else {
		windows.CloseHandle(again)
	}
	for _, name := range []string{"", ".", "..", `sub\file`, "sub/file"} {
		if handle, err := directories_relative(top, name, directories_reading, windows.FILE_OPEN, 0); err == nil {
			windows.CloseHandle(handle)
			t.Errorf("%q is opened relative to its directory", name)
		}
	}
	if _, err := directories_relative(top, "missing", directories_reading, windows.FILE_OPEN, 0); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing entry: %v, want fs.ErrNotExist", err)
	}
	file, err := directories_relative(top, "file", windows.GENERIC_WRITE|windows.DELETE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		t.Fatalf("create file: %v", err)
	}
	if _, err := directories_relative(top, "file", directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE); !errors.Is(err, fs.ErrExist) {
		t.Errorf("creating file again: %v, want fs.ErrExist", err)
	}
	var written uint32
	if err := windows.WriteFile(file, []byte("content"), &written, nil); err != nil {
		t.Fatal(err)
	}
	listed, err := directories_list(top, dir)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]uint32{}
	for _, entry := range listed {
		found[entry.name] = entry.attributes
	}
	if len(found) != 2 || found["sub"]&windows.FILE_ATTRIBUTE_DIRECTORY == 0 || found["file"]&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		t.Errorf("the listing is %+v, want sub, a directory, and file", listed)
	}
	if entries, err := directories_list(sub, filepath.Join(dir, "sub")); err != nil || len(entries) != 0 {
		t.Errorf("the empty directory lists %+v (%v)", entries, err)
	}
	// Renamed into sub through sub's handle, whatever sub is called now. Wine
	// takes the directory a handle names by the path it was opened by, so
	// there it keeps its name.
	called := "sub"
	if !directories_test_wine() {
		called = "elsewhere"
		if err := os.Rename(filepath.Join(dir, "sub"), filepath.Join(dir, called)); err != nil {
			t.Fatal(err)
		}
	}
	err = directories_rename(file, sub, "moved")
	// Closed before the file is read by name: Go opens without sharing
	// deletion, which this handle holds.
	windows.CloseHandle(file)
	if err != nil {
		t.Fatalf("rename into the directory's handle: %v", err)
	}
	directories_test_file(t, filepath.Join(dir, called, "moved"), "content")
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{called}) {
		t.Errorf("after the rename %s holds %q", dir, names)
	}
	blocker, err := directories_relative(top, "blocker", windows.DELETE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		t.Fatal(err)
	}
	if err := directories_rename(blocker, sub, "moved"); !errors.Is(err, fs.ErrExist) {
		t.Errorf("a rename onto an entry there: %v, want fs.ErrExist", err)
	}
	if err := directories_rename(blocker, top, `..\escaped`); err == nil {
		t.Errorf("a rename to a path is taken")
	}
	windows.CloseHandle(blocker)
	directories_test_file(t, filepath.Join(dir, called, "moved"), "content")
	// Deleted by its handle, its name gone at once, read-only or not.
	if err := os.Chmod(filepath.Join(dir, called, "moved"), 0o444); err != nil {
		t.Fatal(err)
	}
	moved, err := directories_relative(sub, "moved", windows.DELETE|directories_reading, windows.FILE_OPEN, 0)
	if err != nil {
		t.Fatal(err)
	}
	err = directories_remove(moved)
	windows.CloseHandle(moved)
	if err != nil {
		t.Errorf("delete a read-only file by its handle: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, called, "moved")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the deleted file is still there: %v", err)
	}
	keep := filepath.Join(dir, directories_marker)
	trust := directories_test_trust(t)
	if remade, err := directories_keep(directories_test_open(t, dir), dir, trust); err != nil || remade {
		t.Fatalf("the marker made where there was none: remade %v, %v", remade, err)
	}
	first := directories_test_identity(t, keep)
	if err := os.WriteFile(keep, []byte("kept"), 0o644); err != nil {
		t.Fatal(err)
	}
	if remade, err := directories_keep(directories_test_open(t, dir), dir, trust); err != nil || remade || directories_test_identity(t, keep) != first {
		t.Errorf("the marker kept: remade %v, %v", remade, err)
	}
	directories_test_file(t, keep, "kept")
}

// The walk opens each directory through the one above it, makes a missing one
// through the one above when asked, and returns a handle to the directory
// itself, which stays it whatever is renamed above it.
func TestDirectoriesWalkOpensEachLevelThroughTheOneAbove(t *testing.T) {
	dir := directories_test_temporary(t)
	trust := directories_test_trust(t)
	path := filepath.Join(dir, "one", "two", "three")
	if _, _, err := directories_walk(path, "", false, 0, trust); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a missing directory without create: %v, want fs.ErrNotExist", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "one")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the walk without create made a directory: %v", err)
	}
	handle, object, err := directories_walk(path, "data", true, windows.FILE_LIST_DIRECTORY, trust)
	if err != nil {
		if directories_test_wine() || !strings.Contains(err.Error(), " lets ") && !strings.Contains(err.Error(), " is owned by ") {
			t.Fatalf("walk to %s: %v", path, err)
		}
		t.Skipf("this computer's access control lists refuse the way to its temporary directory: %v", err)
	}
	defer windows.CloseHandle(handle)
	if !object.directory() || object.reparse() {
		t.Errorf("the walk returned attributes 0x%x, want a directory", object.attributes)
	}
	if information, err := os.Stat(path); err != nil || !information.IsDir() {
		t.Errorf("the walk did not make %s: %v", path, err)
	}
	if err := os.WriteFile(filepath.Join(path, "entry"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(dir, "one"), filepath.Join(dir, "renamed")); err != nil {
		t.Fatal(err)
	}
	// Wine names a handle by the path it was opened by.
	final, err := directories_final(handle)
	if !directories_test_wine() && (err != nil || !strings.EqualFold(final, `\\?\`+filepath.Join(dir, "renamed", "two", "three"))) {
		t.Errorf("the handle names %s (%v), want the directory under its new name", final, err)
	}
	listed, err := directories_list(handle, path)
	if err != nil || len(listed) != 1 || listed[0].name != "entry" {
		t.Errorf("the walk's handle lists %+v (%v)", listed, err)
	}
	if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	_, _, err = directories_walk(filepath.Join(dir, "file", "below"), "data", true, 0, trust)
	if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "file")+" is not a directory; set data in the [directories] section") {
		t.Errorf("a file on the way: %v, want it refused", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "file", "below")); err == nil {
		t.Errorf("the walk made a directory below a file")
	}
	// The way from a volume's real root: the temporary directory's root names
	// itself, and nothing is restarted.
	long, _, _, err := directories_volume(dir)
	if err != nil {
		t.Fatal(err)
	}
	root, err := directories_open(long, directories_reading)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(root)
	if final, err := directories_final(root); err != nil || directories_beneath(long, final, nil) != "" {
		t.Errorf("the root %s names itself %s (%v)", long, final, err)
	}
}

// A first lock carries every entry of the old directory into the new one as a
// new object: what a handle opened before it reads, and what it writes, is the
// old object's, never what the server reads or writes later. Contents, times
// and attributes are kept, and the old directory is left empty.
func TestDirectoriesCarryGivesEveryEntryANewObject(t *testing.T) {
	dir := t.TempDir()
	fresh := t.TempDir()
	settings := filepath.Join(dir, "db", "settings.db")
	files := map[string]string{
		settings: "settings",
		filepath.Join(dir, "db", "nested", "deep.txt"): "deep",
		filepath.Join(dir, "top.txt"):                  "top",
		filepath.Join(dir, "readonly.txt"):             "readonly",
	}
	for path, content := range files {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Mkdir(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2021, 3, 4, 5, 6, 7, 0, time.UTC)
	if err := os.Chtimes(settings, old, old); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "readonly.txt"), 0o444); err != nil {
		t.Fatal(err)
	}
	// Opened before the lock, sharing everything, as SQLite opens a database.
	name, _ := windows.UTF16PtrFromString(settings)
	held, err := windows.CreateFile(name, windows.GENERIC_READ|windows.GENERIC_WRITE, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(held)
	identities := map[string]uint64{}
	for path := range files {
		identities[path] = directories_test_identity(t, path)
	}
	trust := directories_test_trust(t)
	if err := directories_emptied(directories_test_open(t, dir), dir, directories_test_open(t, fresh), fresh, trust); err != nil {
		t.Fatalf("carry: %v", err)
	}
	if names := directories_test_names(t, dir); len(names) != 0 {
		t.Errorf("after the carry the old directory holds %q", names)
	}
	if names := directories_test_names(t, fresh); !slices.Equal(names, []string{"db", "empty", "readonly.txt", "top.txt"}) {
		t.Errorf("after the carry the new directory holds %q", names)
	}
	if names := directories_test_names(t, filepath.Join(fresh, "empty")); len(names) != 0 {
		t.Errorf("the empty directory holds %q", names)
	}
	carried := func(path string) string {
		relative, err := filepath.Rel(dir, path)
		if err != nil {
			t.Fatal(err)
		}
		return filepath.Join(fresh, relative)
	}
	for path, content := range files {
		directories_test_file(t, carried(path), content)
		if directories_test_identity(t, carried(path)) == identities[path] {
			t.Errorf("%s is the object %s was before the lock", carried(path), path)
		}
	}
	if information, err := os.Stat(carried(settings)); err != nil || !information.ModTime().Equal(old) {
		t.Errorf("the copy's time is %v (%v), want %v", information.ModTime(), err, old)
	}
	if information, err := os.Stat(filepath.Join(fresh, "readonly.txt")); err != nil || information.Mode().Perm()&0o200 != 0 {
		t.Errorf("the copy of a read-only file is not read-only: %v (%v)", information.Mode(), err)
	}
	// What the handle from before writes reaches only the old object.
	var count uint32
	if err := windows.WriteFile(held, []byte("planted"), &count, nil); err != nil {
		t.Fatal(err)
	}
	directories_test_file(t, carried(settings), "settings")
	if _, err := windows.Seek(held, 0, 0); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 32)
	if err := windows.ReadFile(held, buffer, &count, nil); err != nil || string(buffer[:count]) != "planteds" {
		t.Errorf("the handle from before reads %q (%v), want what it wrote over the old object's", buffer[:count], err)
	}
	if err := directories_tree(directories_test_open(t, fresh), fresh, nil, trust); err != nil {
		t.Errorf("the carried tree is refused: %v", err)
	}
}

// directories_test_tree makes each of files, paths below dir, holding its
// content.
func directories_test_tree(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for path, content := range files {
		path = filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// A carry interrupted part way, as a crash or a stop leaves it, is finished
// by the next: a file found in both is copied again, since the copy is not
// known to be whole, what was carried already is kept, and what is left is
// carried. A counterpart of the wrong kind is refused, nothing lost.
func TestDirectoriesCarryFinishesAnInterruptedCarry(t *testing.T) {
	dir, fresh := t.TempDir(), t.TempDir()
	directories_test_tree(t, dir, map[string]string{
		filepath.Join("db", "a.txt"):   "a",
		filepath.Join("db", "b.txt"):   "b, whole",
		"top.txt":                      "top, whole",
		filepath.Join("logs", "x.log"): "log",
	})
	directories_test_tree(t, fresh, map[string]string{
		filepath.Join("db", "b.txt"): "b, p",
		filepath.Join("db", "c.txt"): "c",
		"top.txt":                    "to",
		directories_marker:           "",
	})
	trust := directories_test_trust(t)
	if err := directories_emptied(directories_test_open(t, dir), dir, directories_test_open(t, fresh), fresh, trust); err != nil {
		t.Fatalf("carry: %v", err)
	}
	for path, content := range map[string]string{
		filepath.Join("db", "a.txt"):   "a",
		filepath.Join("db", "b.txt"):   "b, whole",
		filepath.Join("db", "c.txt"):   "c",
		"top.txt":                      "top, whole",
		filepath.Join("logs", "x.log"): "log",
	} {
		directories_test_file(t, filepath.Join(fresh, path), content)
	}
	if names := directories_test_names(t, dir); len(names) != 0 {
		t.Errorf("after the carry the old directory holds %q", names)
	}
	// A directory whose name is a file's in the new one, and a file whose name
	// is a directory's, and a directory named as the marker.
	directories_test_tree(t, dir, map[string]string{filepath.Join("folder", "inside.txt"): "x"})
	directories_test_tree(t, fresh, map[string]string{"folder": "x"})
	err := directories_emptied(directories_test_open(t, dir), dir, directories_test_open(t, fresh), fresh, trust)
	if err == nil || !strings.Contains(err.Error(), filepath.Join(fresh, "folder")+" is not a directory") {
		t.Errorf("a counterpart of the wrong kind: %v, want it refused", err)
	}
	directories_test_file(t, filepath.Join(dir, "folder", "inside.txt"), "x")
	if err := os.Remove(filepath.Join(fresh, "folder")); err != nil {
		t.Fatal(err)
	}
	directories_test_tree(t, dir, map[string]string{filepath.Join(".KEEP", "inside.txt"): "kept"})
	err = directories_emptied(directories_test_open(t, dir), dir, directories_test_open(t, fresh), fresh, trust)
	if err == nil || !strings.Contains(err.Error(), " is not a directory") {
		t.Errorf("a directory named as the marker: %v, want it refused, not passed over", err)
	}
	directories_test_file(t, filepath.Join(dir, ".KEEP", "inside.txt"), "kept")
}

// Nothing is carried that the rules refuse: what another account owns is
// directories_test_refuge is the directory a refusal made beside dir to move
// what is not the server's into, the one there named so.
func directories_test_refuge(t *testing.T, dir string) string {
	t.Helper()
	var found []string
	for _, name := range directories_test_names(t, filepath.Dir(dir)) {
		if strings.HasPrefix(strings.ToLower(name), strings.ToLower(filepath.Base(dir))+directories_removal) {
			found = append(found, filepath.Join(filepath.Dir(dir), name))
		}
	}
	if len(found) != 1 {
		t.Fatalf("beside %s are %q, want one directory to move into", dir, found)
	}
	if information, err := os.Lstat(found[0]); err != nil || !information.IsDir() {
		t.Fatalf("%s is not a directory: %v", found[0], err)
	}
	return found[0]
}

// never given the server's ownership by a copy, and stays where it was found.
func TestDirectoriesCarryRefusesWhatItDoesNotTrust(t *testing.T) {
	dir, fresh := t.TempDir(), t.TempDir()
	planted := filepath.Join(dir, "db", "planted.db")
	directories_test_tree(t, dir, map[string]string{filepath.Join("db", "planted.db"): "planted"})
	top := directories_test_open(t, dir)
	if object, err := directories_read(top, "db", directories_trusting(nil)); err != nil {
		t.Fatal(err)
	} else if directories_trusted(object.owner, nil) {
		t.Skipf("what this process makes is owned by %s, an owner the server trusts", object.owner)
	}
	// Trusting no account, the way to the directory beside it that it would
	// be moved into is refused too, so nothing is moved, and no move is
	// named: the refusal says where none can be made.
	trust := directories_trusting(nil)
	trust.kept = dir
	err := directories_emptied(top, dir, directories_test_open(t, fresh), fresh, trust)
	if err == nil || !strings.HasPrefix(err.Error(), filepath.Join(dir, "db")+" is owned by ") || !strings.Contains(err.Error(), ", so it is not the server's, and no directory to move it into can be made in "+filepath.Dir(dir)) || strings.Contains(err.Error(), "setowner") || strings.Contains(err.Error(), `"`) {
		t.Fatalf("an entry this process's account owns, trusting no account: %v, want it refused, naming no command", err)
	}
	directories_test_file(t, planted, "planted")
	if _, err := os.Lstat(filepath.Join(fresh, "db", "planted.db")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("what was refused was copied: %v", err)
	}
}

// What is not the server's in a directory it keeps the server moves out
// itself, through the directory's handle, each into a directory of its own it
// makes in one beside the directory, so names alike never meet, and names
// them all in one refusal, with who made each, and no command: names another
// account chose, which PowerShell would run or take for wildcards, stay out
// of anything an operator pastes. The next start finds nothing to move.
func TestDirectoriesDisposeMovesWhatIsNotTheServers(t *testing.T) {
	dir := filepath.Join(directories_test_temporary(t), "data")
	names := []string{`$(iex(gc -raw ('C'+[char]58)))`, `[d]b`, `it's`, `a+b`}
	files := map[string]string{"kept.txt": "kept", filepath.Join("db", "settings.db"): "settings"}
	for _, name := range names {
		files[filepath.Join(name, "inside.txt")] = name
	}
	directories_test_tree(t, dir, files)
	// A file, beside the directories, which is copied back as it is.
	loose := `$(a)[b]'c'+d.db`
	directories_test_tree(t, dir, map[string]string{loose: loose})
	names = append(names, loose)
	trust := directories_test_trust(t)
	t.Cleanup(trust.release)
	trust.kept = dir
	top := directories_test_open(t, dir)
	for _, name := range names {
		path := filepath.Join(dir, name)
		refused := directories_stranger(path, `is owned by HOST\mallory (S-1-5-21-1-2-3-1001), `+directories_owners, `HOST\mallory (S-1-5-21-1-2-3-1001)`, true)
		if err := directories_dispose(top, name, path, refused, trust); err != nil {
			t.Fatalf("move %s out: %v", path, err)
		}
	}
	// Anything else is left as it was.
	other := errors.New("something else")
	if err := directories_dispose(top, "kept.txt", filepath.Join(dir, "kept.txt"), other, trust); err != other {
		t.Errorf("a refusal of another kind is %v, want it as it was", err)
	}
	// So is the server's own folder, given an entry for another account, as
	// Explorer's "Continue" gives an administrator's own account: refused
	// where it is, with what it holds.
	db := filepath.Join(dir, "db")
	granted := directories_fixture(ini_directory, directories_test_system, directories_allowing("S-1-5-21-1-2-3-1002", directories_test_full, 0x03))
	explicit := directories_explicit(db, granted, trust.accounts)
	if err := directories_dispose(top, "db", db, explicit, trust); explicit == nil || err != explicit {
		t.Errorf("the server's own folder given another account's entry: %v, want %v as it was", err, explicit)
	}
	directories_test_file(t, filepath.Join(db, "settings.db"), "settings")
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{"db", "kept.txt"}) {
		t.Errorf("after the moves %s holds %q", dir, names)
	}
	holding := directories_test_refuge(t, dir)
	// Each place is held, until its move is named, sharing no deletion: an
	// open asking DELETE, as another start's recall makes, is refused, and
	// allowed once the start is done with it.
	if len(trust.places) == 0 {
		t.Fatalf("no place is held for the moves")
	}
	shelter := directories_test_open(t, holding)
	if probe, err := directories_relative(shelter, filepath.Base(trust.moved[0].place), directories_reading|windows.DELETE, windows.FILE_OPEN, 0); err == nil || !directories_held(err) {
		if err == nil {
			windows.CloseHandle(probe)
		}
		t.Errorf("a place not yet named opens for deletion by another start: %v", err)
	}
	if len(trust.moved) != len(names) {
		t.Fatalf("%d moves recorded, want %d", len(trust.moved), len(names))
	}
	places := map[string]bool{}
	for index, move := range trust.moved {
		if filepath.Dir(move.place) != holding || places[move.place] {
			t.Errorf("%s was moved into %s, want a directory of its own in %s", move.path, move.place, holding)
		}
		places[move.place] = true
		// Each is copied in its place, the copy recorded, and what was moved
		// left as it is.
		if move.checked != filepath.Join(move.place, names[index]+"-checked") || move.held || move.partial {
			t.Errorf("THE POINT: %s was copied to %q (held %v, partial %v), want a whole copy beside it", move.path, move.checked, move.held, move.partial)
		}
		if names[index] == loose {
			directories_test_file(t, filepath.Join(move.place, loose), loose)
			directories_test_file(t, move.checked, loose)
		} else {
			directories_test_file(t, filepath.Join(move.place, names[index], "inside.txt"), names[index])
			directories_test_file(t, filepath.Join(move.checked, "inside.txt"), names[index])
		}
		if !move.restore || move.top || move.directory != (names[index] != loose) {
			t.Errorf("%s was recorded as restore %v, directory %v, top %v", move.path, move.restore, move.directory, move.top)
		}
	}
	// The only commands named delete the places the server made, by their
	// own names, or copy back the server's copy in one of them to where what
	// was moved was.
	report := directories_reported(trust.moved, nil).Error()
	quoted := strings.Split(report, `"`)
	for index := 1; index < len(quoted); index += 2 {
		named := filepath.Dir(quoted[index]) == holding || strings.HasPrefix(quoted[index], holding+`\`)
		for _, move := range trust.moved {
			named = named || quoted[index] == move.path
		}
		if !named {
			t.Errorf("the report of what was moved out quotes %q", quoted[index])
		}
	}
	if !strings.Contains(report, "moved "+filepath.Join(dir, names[0])+" into "+trust.moved[0].place+", made by HOST\\mallory") || !strings.Contains(report, `delete each with: cmd /c rmdir /s /q "`+trust.moved[0].place+`", then`) || strings.Contains(report, "anew") {
		t.Errorf("the report of what was moved out is %s", report)
	}
	for _, move := range trust.moved {
		if !strings.Contains(report, "; for "+move.path+", ") || !strings.Contains(report, move.checked) {
			t.Errorf("THE POINT: the report of what was moved out does not name %s's copy: %s", move.path, report)
		}
	}
	trust.release()
	probe, err := directories_relative(shelter, filepath.Base(trust.moved[0].place), directories_reading|windows.DELETE, windows.FILE_OPEN, 0)
	if err != nil {
		t.Errorf("a place the start is done with does not open for deletion: %v", err)
	} else {
		windows.CloseHandle(probe)
	}
}

// A directory a setting names by mistake, another account's own, is one the
// server may move out only when it holds nothing, or nothing but names only
// Mochi writes there: a working directory holding logs, tmp and apps of its
// own is not (the review's probe).
func TestDirectoriesMovableNeverTakesAWorkDirectory(t *testing.T) {
	root := directories_test_temporary(t)
	work := filepath.Join(root, "work")
	directories_test_tree(t, work, map[string]string{filepath.Join("logs", "build.log"): "build", filepath.Join("tmp", "notes.txt"): "notes", filepath.Join("apps", "tool.exe"): "tool"})
	top := directories_test_open(t, work)
	for _, key := range []string{"data", "cache"} {
		if directories_movable(top, work, key) {
			t.Errorf("%s, holding logs, tmp and apps of its own, may be moved out as the %s directory", work, key)
		}
	}
	empty := filepath.Join(root, "empty")
	if err := os.Mkdir(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	if !directories_movable(directories_test_open(t, empty), empty, "cache") {
		t.Errorf("%s, holding nothing, may not be moved out", empty)
	}
	mochi := filepath.Join(root, "mochi")
	directories_test_tree(t, mochi, map[string]string{directories_marker: "", "audit.log": "audit", filepath.Join("p2p", "key"): "key"})
	top = directories_test_open(t, mochi)
	if !directories_movable(top, mochi, "data") {
		t.Errorf("%s, holding only what Mochi alone writes in a data directory, may not be moved out", mochi)
	}
	if directories_movable(top, mochi, "cache") {
		t.Errorf("%s, holding what Mochi writes only in a data directory, may be moved out as the cache", mochi)
	}
}

// A file the server's checks trust the owner of that has other names is never
// carried into a lock as the server's: a planter who can write such a file
// anywhere on the volume may link it into a data directory never locked,
// under a name the server reads (the review's probe), and a standard user may
// link the server's own database where Windows does not stop it. The first
// lock refuses it where it is, saying what to do in words, carries and moves
// nothing, and leaves the directory as it was; the server's own database is
// never moved out either.
func TestDirectoriesLockRefusesAFileWithOtherNames(t *testing.T) {
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name, within string
	}{
		{"a planted link", filepath.Join("apps", "app", "labels", "xx.conf")},
		{"the server's database, linked", filepath.Join("db", "users.db")},
	} {
		root := directories_test_temporary(t)
		dir := filepath.Join(root, "data")
		directories_test_tree(t, dir, map[string]string{filepath.Join("apps", "app", "labels", "en.conf"): "en"})
		outside := filepath.Join(root, "outside")
		if err := os.WriteFile(outside, []byte("outside"), 0o644); err != nil {
			t.Fatal(err)
		}
		linked := filepath.Join(dir, c.within)
		if err := os.MkdirAll(filepath.Dir(linked), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(outside, linked); err != nil {
			t.Skipf("a hard link cannot be made here: %v", err)
		}
		before := directories_test_identity(t, dir)
		trust := directories_test_trust(t)
		_, err := directories_lock(dir, directories_replace, accounts, trust)
		if err == nil || err.Error() != linked+" has other names (hard links), which share what is in it wherever they are, and another account may have linked it in; delete it, from an elevated cmd prompt or in Explorer, never PowerShell, which runs what a name holds, unless it is a file Mochi made, in which case replace it with a copy of itself made in its directory, which has one name, then start Mochi" || len(trust.moved) != 0 {
			t.Errorf("%s: the first lock: %v (moves %+v), want it refused", c.name, err, trust.moved)
		}
		// Nothing was carried: the directory was not replaced, and the new
		// directory the first lock made beside it holds no copy of the link.
		if directories_test_identity(t, dir) != before {
			t.Errorf("%s: the refused lock replaced %s", c.name, dir)
		}
		for _, name := range directories_test_names(t, root) {
			if strings.HasPrefix(name, "data"+directories_successor) {
				if _, err := os.Lstat(filepath.Join(root, name, c.within)); !errors.Is(err, fs.ErrNotExist) {
					t.Errorf("%s: the refused lock carried %s into %s: %v", c.name, c.within, name, err)
				}
			}
		}
	}
}

// The data or cache directory itself, moved out, is recorded as a directory
// and as the one the server keeps: the refusal says the next start makes a
// new one, and to copy only its files back into that, once it is stopped.
func TestDirectoriesEvictMovesOutTheDirectoryItself(t *testing.T) {
	parent := directories_test_temporary(t)
	dir := filepath.Join(parent, "data")
	directories_test_tree(t, dir, map[string]string{filepath.Join("db", "settings.db"): "settings"})
	trust := directories_test_trust(t)
	t.Cleanup(trust.release)
	trust.kept = dir
	top, err := directories_relative(directories_test_open(t, parent), "data", windows.DELETE|windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)
	if err != nil {
		t.Fatalf("open %s: %v", dir, err)
	}
	alien := &directories_alien{path: dir, reason: `is owned by HOST\mallory (S-1-5-21-1-2-3-1001), ` + directories_owners, made: `HOST\mallory (S-1-5-21-1-2-3-1001)`, restore: true}
	err = directories_evict(top, "data", alien, trust)
	windows.CloseHandle(top)
	if !errors.Is(err, directories_evicted) {
		t.Fatalf("move %s out: %v, want it moved", dir, err)
	}
	if len(trust.moved) != 1 || !trust.moved[0].top || !trust.moved[0].directory || filepath.Dir(trust.moved[0].place) != directories_test_refuge(t, dir) {
		t.Fatalf("the move of the data directory was recorded as %+v", trust.moved)
	}
	directories_test_file(t, filepath.Join(trust.moved[0].place, "data", "db", "settings.db"), "settings")
	// Its files are copied in its place, and the copy is what the refusal
	// names to copy them back from.
	checked := filepath.Join(trust.moved[0].place, "data-checked")
	if trust.moved[0].checked != checked || trust.moved[0].partial {
		t.Errorf("THE POINT: the data directory moved out was copied to %q (partial %v), want %s whole", trust.moved[0].checked, trust.moved[0].partial, checked)
	}
	directories_test_file(t, filepath.Join(checked, "db", "settings.db"), "settings")
	if report := directories_reported(trust.moved, nil).Error(); !strings.HasSuffix(report, `; delete it with: cmd /c rmdir /s /q "`+trust.moved[0].place+`"; or if it is yours, start Mochi, which makes a new directory, stop it, and copy into the new directory from an elevated command prompt only the files you recognise (such as the files of its db directory) from "`+checked+`", the copy the server made of what it held, never that directory itself, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("THE POINT: the report of the data directory moved out is %s", report)
	}
}

// directories_test_dacl gives dir the DACL descriptor, an SDDL string, by name.
func directories_test_dacl(t *testing.T, dir, descriptor string) {
	t.Helper()
	_, dacl, _, err := directories_parse(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil); err != nil {
		t.Fatal(err)
	}
}

// directories_test_locked fails t unless dir carries the lock's own DACL.
func directories_test_locked(t *testing.T, dir string) {
	t.Helper()
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	_, _, target, err := directories_parse(directories_descriptor(accounts...))
	if err != nil {
		t.Fatal(err)
	}
	long, err := directories_long(dir)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := directories_open(long, directories_reading)
	if err != nil {
		t.Fatal(err)
	}
	defer windows.CloseHandle(handle)
	object, err := directories_examine(handle, directories_trusting(accounts))
	if err != nil {
		t.Fatal(err)
	}
	if !directories_locked(object, target) {
		t.Errorf("%s carries %+v, not the lock's DACL", dir, object.rules)
	}
}

// directories_test_siblings is what the directory holding dir holds that a
// first lock names after it: the new and old directories it leaves.
func directories_test_siblings(t *testing.T, dir string) []string {
	t.Helper()
	var found []string
	for _, name := range directories_test_names(t, filepath.Dir(dir)) {
		if strings.HasPrefix(strings.ToLower(name), strings.ToLower(filepath.Base(dir))+"~") {
			found = append(found, name)
		}
	}
	return found
}

// The first lock of a directory never locked, whose DACL still takes entries
// from its parent's, puts a new directory, made locked, in its place, carries
// what it holds into it as new objects, makes the marker and ends with the
// lock's own DACL; a later start finds it locked and replaces nothing; one
// that finds the old directory's mark and the new directory beside it, as a
// crash leaves them, finishes the carry; and a re-lock of a protected DACL
// that is not the lock's, an earlier release's, changes only the DACL. The
// cache's first lock clears it instead. This needs Windows's own access
// control lists.
func TestDirectoriesSecureReplacesOnAFirstLock(t *testing.T) {
	if directories_test_wine() {
		t.Skip("wine keeps no DACL a lock sets, so a first lock cannot be told from a later one")
	}
	dir := directories_test_temporary(t)
	settings := filepath.Join(dir, "db", "settings.db")
	if err := os.MkdirAll(filepath.Dir(settings), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(settings, []byte("settings"), 0o644); err != nil {
		t.Fatal(err)
	}
	user := directories_test_user(t)
	if object, err := directories_read(directories_test_open(t, filepath.Dir(dir)), filepath.Base(dir), directories_test_trust(t)); err != nil {
		t.Fatal(err)
	} else if object.protected {
		t.Skipf("this computer's temporary directory has a protected DACL, so %s is not as a directory never locked is", dir)
	}
	before, top := directories_test_identity(t, settings), directories_test_identity(t, dir)
	protected, err := directories_secure(dir, directories_replace)
	if err != nil && (strings.Contains(err.Error(), " lets ") || strings.Contains(err.Error(), " is owned by ")) && !strings.HasPrefix(err.Error(), dir) {
		t.Skipf("this computer's access control lists refuse the way to its temporary directory: %v", err)
	}
	if err != nil || !protected {
		t.Fatalf("the first lock: %v, %v", protected, err)
	}
	directories_test_file(t, settings, "settings")
	after := directories_test_identity(t, settings)
	if after == before || directories_test_identity(t, dir) == top {
		t.Errorf("the first lock kept %s's object, or the directory's", settings)
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{directories_marker, "db"}) {
		t.Errorf("after the first lock %s holds %q", dir, names)
	}
	if siblings := directories_test_siblings(t, dir); len(siblings) != 0 {
		t.Errorf("the first lock left %q beside %s", siblings, dir)
	}
	directories_test_locked(t, dir)
	if _, err := directories_secure(dir, directories_replace); err != nil {
		t.Fatalf("the next start: %v", err)
	}
	if directories_test_identity(t, settings) != after {
		t.Errorf("a start after the first lock replaced %s again", settings)
	}
	// A marker with another name, found by an ordinary start, is made again,
	// and the directory, judged again, passes.
	marker, elsewhere := filepath.Join(dir, directories_marker), filepath.Join(directories_test_temporary(t), "elsewhere")
	if err := os.WriteFile(elsewhere, []byte("elsewhere"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(marker); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(elsewhere, marker); err != nil {
		t.Fatal(err)
	}
	if _, err := directories_secure(dir, directories_replace); err != nil {
		t.Fatalf("the start that found a marker with another name: %v", err)
	}
	if directories_test_identity(t, marker) == directories_test_identity(t, elsewhere) || directories_test_identity(t, settings) != after {
		t.Errorf("an ordinary start kept a marker with another name, or replaced %s", settings)
	}
	directories_test_file(t, elsewhere, "elsewhere")
	// A crash left the new directory in place with its own mark: its lock is
	// finished, and nothing in it carried again.
	directories_test_dacl(t, dir, directories_unfinished(directories_initial, user))
	if _, err := directories_secure(dir, directories_replace); err != nil {
		t.Fatalf("the start after a new directory put in place: %v", err)
	}
	if directories_test_identity(t, settings) != after {
		t.Errorf("a start that found a new directory in place carried %s again", settings)
	}
	directories_test_locked(t, dir)
	// A crash left the old directory marked, the new one beside it holding a
	// copy not known to be whole: the carry is finished into the new one.
	successor := dir + directories_successor + "0123456789abcdef"
	if err := os.MkdirAll(filepath.Join(successor, "db"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(successor, "db", "settings.db"), []byte("sett"), 0o644); err != nil {
		t.Fatal(err)
	}
	directories_test_dacl(t, successor, directories_unfinished(directories_initial, user))
	directories_test_dacl(t, dir, directories_unfinished(directories_discarding, user))
	if _, err := directories_secure(dir, directories_replace); err != nil {
		t.Fatalf("the start after an interrupted carry: %v", err)
	}
	directories_test_file(t, settings, "settings")
	if siblings := directories_test_siblings(t, dir); len(siblings) != 0 {
		t.Errorf("the finished carry left %q beside %s", siblings, dir)
	}
	directories_test_locked(t, dir)
	// A crash left the old directory renamed aside with the mark of one
	// emptied, and the new one not yet in its place: the new one is put there
	// and the old deleted. A directory renamed aside still carrying the mark
	// of one being emptied, as only another account could have renamed it, is
	// left as it is.
	old := dir + directories_aside + "0123456789abcdef"
	if err := os.Rename(dir, old); err != nil {
		t.Fatal(err)
	}
	directories_test_dacl(t, old, directories_unfinished(directories_discarded, user))
	successor = dir + directories_successor + "fedcba9876543210"
	directories_test_tree(t, successor, map[string]string{filepath.Join("db", "settings.db"): "settings"})
	directories_test_dacl(t, successor, directories_unfinished(directories_initial, user))
	holding := dir + directories_aside + "aaaaaaaaaaaaaaaa"
	directories_test_tree(t, holding, map[string]string{"kept.txt": "kept"})
	directories_test_dacl(t, holding, directories_unfinished(directories_discarding, user))
	if _, err := directories_secure(dir, directories_replace); err != nil {
		t.Fatalf("the start after the old directory was renamed aside: %v", err)
	}
	directories_test_file(t, settings, "settings")
	directories_test_file(t, filepath.Join(holding, "kept.txt"), "kept")
	if siblings := directories_test_siblings(t, dir); !slices.Equal(siblings, []string{filepath.Base(holding)}) {
		t.Errorf("the start after the old directory was renamed aside left %q beside %s, want the one still being emptied alone", siblings, dir)
	}
	if err := os.RemoveAll(holding); err != nil {
		t.Fatal(err)
	}
	directories_test_locked(t, dir)
	// An earlier release's lock, SYSTEM's and the Administrators group's
	// alone, protected, with an entry letting this account read: the lock's
	// own DACL goes on, and nothing is replaced.
	directories_test_dacl(t, dir, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;0x1200a9;;;"+user+")")
	again := directories_test_identity(t, settings)
	if _, err := directories_secure(dir, directories_replace); err != nil {
		t.Fatalf("the re-lock: %v", err)
	}
	if directories_test_identity(t, settings) != again {
		t.Errorf("a re-lock replaced %s", settings)
	}
	directories_test_locked(t, dir)
	// A re-lock a crash left unfinished is finished as a re-lock.
	directories_test_dacl(t, dir, directories_unfinished(directories_renewal, user))
	if _, err := directories_secure(dir, directories_replace); err != nil {
		t.Fatalf("the start after an unfinished re-lock: %v", err)
	}
	if directories_test_identity(t, settings) != again {
		t.Errorf("a start that found a re-lock unfinished replaced %s", settings)
	}
	directories_test_locked(t, dir)

	// The cache's first lock puts a new directory in its place and deletes
	// what it held.
	cache := filepath.Join(directories_test_temporary(t), "cache")
	if err := os.MkdirAll(filepath.Join(cache, "apps", "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cache, "apps", "nested", "fetched"), []byte("fetched"), 0o444); err != nil {
		t.Fatal(err)
	}
	if _, err := directories_secure(cache, directories_clear); err != nil {
		t.Fatalf("the cache's first lock: %v", err)
	}
	if names := directories_test_names(t, cache); !slices.Equal(names, []string{directories_marker}) {
		t.Errorf("after the cache's first lock it holds %q", names)
	}
	if siblings := directories_test_siblings(t, cache); len(siblings) != 0 {
		t.Errorf("the cache's first lock left %q beside it", siblings)
	}
	directories_test_locked(t, cache)

	// A directory within the data directory is left as it is: what the
	// running server holds open there is not replaced.
	within := filepath.Join(dir, "tmp")
	if err := os.Mkdir(within, 0o755); err != nil {
		t.Fatal(err)
	}
	installer := filepath.Join(within, "mochi-server.msi")
	if err := os.WriteFile(installer, []byte("installer"), 0o644); err != nil {
		t.Fatal(err)
	}
	held, err := os.Open(installer)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	kept := directories_test_identity(t, installer)
	if _, err := directories_secure(within, directories_within); err != nil {
		t.Fatalf("the lock of a directory within the data directory: %v", err)
	}
	if directories_test_identity(t, installer) != kept {
		t.Errorf("the lock of a directory within the data directory replaced %s", installer)
	}
	directories_test_locked(t, within)
}

// directories_test_unprotected gives dir the DACL descriptor, an SDDL string,
// by name, taking entries from its parent's too.
func directories_test_unprotected(t *testing.T, dir, descriptor string) {
	t.Helper()
	_, dacl, _, err := directories_parse(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.UNPROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil); err != nil {
		t.Fatal(err)
	}
}

// A protected DACL with full control for an account the server does not
// trust, as Explorer's "Continue" leaves for an administrator's own account,
// is refused, naming the command that removes the entry, and nothing beneath
// copied: a handle that account opened keeps those rights through the lock.
// The same entry in a DACL that still takes entries from its parent's, a
// directory never locked, is not refused: that directory is replaced by a new
// one, which no such handle reaches. One granting that account only read is
// re-locked in place. This needs Windows's own access control lists.
func TestDirectoriesSecureRefusesWhatAnAdministratorOpened(t *testing.T) {
	if directories_test_wine() {
		t.Skip("wine keeps no DACL a test sets, so no DACL can grant another account anything")
	}
	stranger := "S-1-5-21-1004336348-1177238915-682003330-1002"
	user := directories_test_user(t)
	for _, c := range []struct {
		protected bool
		rights    string
	}{{true, "FA"}, {false, "FA"}, {true, "0x1200a9"}} {
		dir := filepath.Join(directories_test_temporary(t), "data")
		settings := filepath.Join(dir, "db", "settings.db")
		if err := os.MkdirAll(filepath.Dir(settings), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(settings, []byte("settings"), 0o644); err != nil {
			t.Fatal(err)
		}
		entries := "(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;" + c.rights + ";;;" + user + ")(A;OICI;" + c.rights + ";;;" + stranger + ")"
		if c.protected {
			directories_test_dacl(t, dir, "D:PAI"+entries)
		} else {
			directories_test_unprotected(t, dir, "D:AI"+entries)
		}
		before := directories_test_identity(t, settings)
		_, err := directories_secure(dir, directories_replace)
		if err != nil && (strings.Contains(err.Error(), " lets ") || strings.Contains(err.Error(), " is owned by ")) && !strings.HasPrefix(err.Error(), dir+" ") {
			t.Skipf("this computer's access control lists refuse the way to its temporary directory: %v", err)
		}
		if c.rights == "FA" && !c.protected {
			if err != nil {
				t.Fatalf("the first lock of a directory never locked that another account may move: %v", err)
			}
			if directories_test_identity(t, settings) == before {
				t.Errorf("the first lock kept %s's object", settings)
			}
			directories_test_file(t, settings, "settings")
			directories_test_locked(t, dir)
			continue
		}
		if c.rights == "FA" {
			// An elevated run trusts not this account's own entry, which comes
			// first, and is refused for it too.
			if err == nil || !strings.HasPrefix(err.Error(), dir+" lets ") || !strings.Contains(err.Error(), " delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER)") || !strings.Contains(err.Error(), `icacls "`+dir+`" /remove:g *`+stranger) {
				t.Errorf("a locked directory that another account may move: %v, want it refused, naming the command that removes the entry", err)
			}
			if directories_test_identity(t, settings) != before {
				t.Errorf("the refused lock replaced %s", settings)
			}
			continue
		}
		if err != nil {
			t.Fatalf("the re-lock of a DACL letting another account read: %v", err)
		}
		if directories_test_identity(t, settings) != before {
			t.Errorf("the re-lock replaced %s", settings)
		}
		directories_test_file(t, settings, "settings")
		directories_test_locked(t, dir)
	}
}

// Two handles to one directory share its identifier, and a handle to another
// directory does not, as the walk made again after a lock compares them.
func TestDirectoriesIdentifyTellsObjectsApart(t *testing.T) {
	dir := t.TempDir()
	other := filepath.Join(dir, "other")
	if err := os.Mkdir(other, 0o755); err != nil {
		t.Fatal(err)
	}
	first, err := directories_identify(directories_test_open(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	second, err := directories_identify(directories_test_open(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	elsewhere, err := directories_identify(directories_test_open(t, other))
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Errorf("two handles to %s read %+v and %+v", dir, first, second)
	}
	if first == elsewhere {
		t.Errorf("%s and %s read as one object: %+v", dir, other, first)
	}
	if first == (directories_identifier{}) {
		t.Errorf("%s reads as no object", dir)
	}
	// The walk to a directory reaches the object the walk made again reaches.
	trust := directories_test_trust(t)
	handle, _, err := directories_walk(dir, "", false, 0, trust)
	if err != nil {
		if directories_test_wine() || !strings.Contains(err.Error(), " lets ") && !strings.Contains(err.Error(), " is owned by ") {
			t.Fatalf("walk to %s: %v", dir, err)
		}
		t.Skipf("this computer's access control lists refuse the way to its temporary directory: %v", err)
	}
	defer windows.CloseHandle(handle)
	if err := directories_same(handle, dir, "", trust); err != nil {
		t.Errorf("the walk made again reaches another object: %v", err)
	}
	if err := directories_same(directories_test_open(t, other), dir, "", trust); err == nil || err.Error() != directories_moved(dir).Error() {
		t.Errorf("a handle to another directory: %v, want it refused as moved", err)
	}
}

// A file moved in beneath a directory whose DACL is protected keeps the
// entries it brought, marked inherited, which no lock above replaces: the
// tree a lock judges refuses it when they let another account change it. This
// needs Windows's own access control lists.
func TestDirectoriesTreeRefusesAMovedFileOthersMayChange(t *testing.T) {
	if directories_test_wine() {
		t.Skip("wine keeps no DACL a test sets, so a file cannot carry another account's entries")
	}
	root := directories_test_temporary(t)
	user := directories_test_user(t)
	elsewhere := filepath.Join(root, "elsewhere")
	locked := filepath.Join(root, "locked")
	below := filepath.Join(locked, "below")
	for _, dir := range []string{elsewhere, locked, below} {
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	directories_test_dacl(t, elsewhere, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")(A;OICI;0x1301bf;;;AU)")
	directories_test_dacl(t, below, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")")
	if err := os.WriteFile(filepath.Join(elsewhere, "moved.txt"), []byte("moved"), 0o644); err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	if err := directories_tree(directories_test_open(t, locked), locked, nil, trust); err != nil {
		t.Fatalf("the tree before the move is refused: %v", err)
	}
	if err := os.Rename(filepath.Join(elsewhere, "moved.txt"), filepath.Join(below, "moved.txt")); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(below, "moved.txt")
	err := directories_tree(directories_test_open(t, locked), locked, nil, trust)
	if err == nil || !strings.HasPrefix(err.Error(), moved+" lets ") || !strings.Contains(err.Error(), "(S-1-5-11) write to it (FILE_WRITE_DATA)") || !strings.Contains(err.Error(), "check what the copy holds") || strings.Contains(err.Error(), "/reset") {
		t.Errorf("a file moved in that Authenticated Users may change: %v, want it refused", err)
	}
	// Moved in beneath a directory never locked, it is the server's, owned as
	// it is, and the first lock carries it into a new file, which takes the
	// lock's DACL, never moving it out for what its own grants.
	if err := os.Rename(moved, filepath.Join(locked, "moved.txt")); err != nil {
		t.Fatal(err)
	}
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := directories_lock(locked, directories_replace, accounts, trust); err != nil || len(trust.moved) != 0 {
		t.Fatalf("a moved file others may change, beneath a directory never locked: %v (moves %+v), want it carried", err, trust.moved)
	}
	directories_test_file(t, filepath.Join(locked, "moved.txt"), "moved")
	if err := directories_tree(directories_test_open(t, locked), locked, nil, trust); err != nil {
		t.Errorf("the tree after the first lock carried the file: %v", err)
	}
}

// directories_test_deletable opens path, a directory, as itself by its \\?\
// name, to list, read and delete it, closed when the test ends.
func directories_test_deletable(t *testing.T, path string) windows.Handle {
	t.Helper()
	long, err := directories_long(path)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := directories_open(long, directories_reading|windows.FILE_LIST_DIRECTORY|windows.DELETE)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	t.Cleanup(func() { windows.CloseHandle(handle) })
	return handle
}

// The old directory a first lock replaced is deleted through handles, with
// everything in it: files, read-only ones included, directories at any depth
// after what is in them, and the marker.
func TestDirectoriesPurgeDeletesTheOldDirectory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "old")
	directories_test_tree(t, dir, map[string]string{
		filepath.Join("apps", "one", "deep", "file.txt"): "deep",
		filepath.Join("apps", "two.txt"):                 "two",
		"top.txt":                                        "top",
		"readonly.txt":                                   "readonly",
		directories_marker:                               "",
	})
	if err := os.Mkdir(filepath.Join(dir, "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(filepath.Join(dir, "readonly.txt"), 0o444); err != nil {
		t.Fatal(err)
	}
	// Each directory below is sealed with the lock's DACL before it is listed.
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	sealed, _, _, err := directories_parse(directories_descriptor(accounts...))
	if err != nil {
		t.Fatal(err)
	}
	handle := directories_test_deletable(t, dir)
	if err := directories_purge(handle, dir, sealed, directories_test_trust(t)); err != nil {
		t.Fatalf("purge: %v", err)
	}
	windows.CloseHandle(handle)
	if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the old directory is still there: %v", err)
	}
}

// A marker planted in another case, which Windows opens as the marker, is not
// kept: it is deleted and the marker made again under its own name. A marker
// with other names is made again, its other name kept, and a directory where
// the marker goes is refused, kept. Each says it was made again.
func TestDirectoriesKeepJudgesTheMarkerItFinds(t *testing.T) {
	dir := t.TempDir()
	trust := directories_test_trust(t)
	for path, content := range map[string]string{".KEEP": "planted", "file.txt": "file"} {
		if err := os.WriteFile(filepath.Join(dir, path), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	remade, err := directories_keep(directories_test_open(t, dir), dir, trust)
	if err != nil || !remade {
		t.Fatalf("keep beside a marker spelt otherwise: remade %v, %v", remade, err)
	}
	// Wine may give a new file the number of one just deleted, so the marker is
	// told from the one planted by what it holds.
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{directories_marker, "file.txt"}) {
		t.Errorf("after keep %s holds %q, want the marker under its own name", dir, names)
	} else {
		directories_test_file(t, filepath.Join(dir, directories_marker), "")
	}

	linked := t.TempDir()
	elsewhere := filepath.Join(t.TempDir(), "elsewhere")
	if err := os.WriteFile(elsewhere, []byte("elsewhere"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(elsewhere, filepath.Join(linked, directories_marker)); err != nil {
		t.Skipf("a hard link cannot be made here: %v", err)
	}
	before := directories_test_identity(t, elsewhere)
	if remade, err := directories_keep(directories_test_open(t, linked), linked, trust); err != nil || !remade {
		t.Fatalf("keep a marker with another name: remade %v, %v", remade, err)
	}
	if directories_test_identity(t, filepath.Join(linked, directories_marker)) == before {
		t.Errorf("a marker with another name is kept")
	}
	directories_test_file(t, elsewhere, "elsewhere")
	directories_test_file(t, filepath.Join(linked, directories_marker), "")

	// A directory where the marker goes is moved out whole, as it is, and the
	// marker made.
	crowded := filepath.Join(directories_test_temporary(t), "data")
	t.Cleanup(trust.release) // the place moved into is held, sharing no deletion, until then
	directories_test_tree(t, crowded, map[string]string{filepath.Join(directories_marker, "inside"): "inside"})
	trust.kept = crowded
	if remade, err := directories_keep(directories_test_open(t, crowded), crowded, trust); err != nil || !remade {
		t.Fatalf("a directory where the marker goes: remade %v, %v, want it moved out", remade, err)
	}
	directories_test_file(t, filepath.Join(crowded, directories_marker), "")
	if len(trust.moved) != 1 || trust.moved[0].path != filepath.Join(crowded, directories_marker) {
		t.Fatalf("the moves recorded are %+v", trust.moved)
	}
	directories_test_file(t, filepath.Join(trust.moved[0].place, directories_marker, "inside"), "inside")
}

// A junction on an empty directory, which a handle from before the lock could
// have set, is deleted as itself and an empty directory made in its place;
// one that holds entries of its own, or any other reparse point, is refused
// and kept.
func TestDirectoriesCarryDeletesOnlyAnEmptyJunction(t *testing.T) {
	dir, fresh := directories_test_temporary(t), directories_test_temporary(t)
	target := filepath.Join(directories_test_temporary(t), "target")
	directories_test_tree(t, target, map[string]string{"kept.txt": "kept"})
	if err := os.Mkdir(filepath.Join(dir, "db"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := directories_test_route(target, filepath.Join(dir, "db", "linked")); err != nil {
		t.Skipf("a junction cannot be made here: %v", err)
	}
	if err := directories_emptied(directories_test_open(t, dir), dir, directories_test_open(t, fresh), fresh, directories_test_trust(t)); err != nil {
		t.Fatalf("carry: %v", err)
	}
	information, err := os.Lstat(filepath.Join(fresh, "db", "linked"))
	if err != nil || !information.IsDir() || information.Mode()&os.ModeIrregular != 0 || information.Mode()&os.ModeSymlink != 0 {
		t.Errorf("the junction was not replaced by an empty directory: %v (%v)", information, err)
	}
	if names := directories_test_names(t, filepath.Join(fresh, "db", "linked")); len(names) != 0 {
		t.Errorf("the junction's replacement holds %q", names)
	}
	directories_test_file(t, filepath.Join(target, "kept.txt"), "kept")
}

// A first lock of a directory never locked puts a new directory in its place:
// the directory and everything in it are new objects, what it held carried,
// the marker there, and nothing left beside it; the cache's is cleared. Wine
// keeps no DACL a lock sets, so there every start is a first lock, which this
// relies on, but no start can find what an interrupted one left by its marks.
func TestDirectoriesLockReplacesTheDirectory(t *testing.T) {
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	dir := filepath.Join(directories_test_temporary(t), "data")
	directories_test_tree(t, dir, map[string]string{filepath.Join("db", "settings.db"): "settings", "top.txt": "top"})
	settings := filepath.Join(dir, "db", "settings.db")
	before, top := directories_test_identity(t, settings), directories_test_identity(t, dir)
	if !directories_test_wine() {
		if object, err := directories_read(directories_test_open(t, filepath.Dir(dir)), "data", trust); err != nil || object.protected {
			t.Skipf("%s is not as a directory never locked is: %v", dir, err)
		}
	}
	protected, err := directories_lock(dir, directories_replace, accounts, trust)
	if err != nil || !protected {
		t.Fatalf("the first lock: %v, %v", protected, err)
	}
	directories_test_file(t, settings, "settings")
	directories_test_file(t, filepath.Join(dir, "top.txt"), "top")
	if directories_test_identity(t, settings) == before || directories_test_identity(t, dir) == top {
		t.Errorf("the first lock kept the directory's object or %s's", settings)
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{directories_marker, "db", "top.txt"}) {
		t.Errorf("after the first lock %s holds %q", dir, names)
	}
	if siblings := directories_test_siblings(t, dir); len(siblings) != 0 {
		t.Errorf("the first lock left %q beside %s", siblings, dir)
	}
	cache := filepath.Join(directories_test_temporary(t), "cache")
	directories_test_tree(t, cache, map[string]string{filepath.Join("apps", "fetched"): "fetched"})
	if _, err := directories_lock(cache, directories_clear, accounts, trust); err != nil {
		t.Fatalf("the cache's first lock: %v", err)
	}
	if names := directories_test_names(t, cache); !slices.Equal(names, []string{directories_marker}) {
		t.Errorf("after the cache's first lock it holds %q", names)
	}
	if siblings := directories_test_siblings(t, cache); len(siblings) != 0 {
		t.Errorf("the cache's first lock left %q beside it", siblings)
	}
	// A missing directory is made, with the marker in it, and the lock's DACL
	// from the start.
	missing := filepath.Join(directories_test_temporary(t), "missing")
	if _, err := directories_lock(missing, directories_replace, accounts, trust); err != nil {
		t.Fatalf("the lock of a missing directory: %v", err)
	}
	if names := directories_test_names(t, missing); !slices.Equal(names, []string{directories_marker}) {
		t.Errorf("the directory made holds %q", names)
	}
	if !directories_test_wine() {
		directories_test_locked(t, missing)
		directories_test_locked(t, dir)
		directories_test_locked(t, cache)
	}
}

// A process that holds the directory open without sharing its deletion, as a
// second server locking it at once does once it has claimed it, stops a first
// lock before anything is made or carried: the refusal says it is held, and
// the directory is as it was, nothing beside it.
func TestDirectoriesLockRefusesADirectoryHeldOpen(t *testing.T) {
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	dir := filepath.Join(directories_test_temporary(t), "data")
	directories_test_tree(t, dir, map[string]string{"top.txt": "top"})
	if !directories_test_wine() {
		if object, err := directories_read(directories_test_open(t, filepath.Dir(dir)), "data", trust); err != nil || object.protected {
			t.Skipf("%s is not as a directory never locked is: %v", dir, err)
		}
	}
	before := directories_test_identity(t, filepath.Join(dir, "top.txt"))
	parent := directories_test_open(t, filepath.Dir(dir))
	identifier, err := directories_identify(directories_test_open(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	held, err := directories_claim(parent, "data", dir, identifier, directories_securing|windows.DELETE)
	if err != nil {
		t.Fatalf("claim %s: %v", dir, err)
	}
	if _, err := directories_claim(parent, "data", dir, identifier, directories_securing|windows.DELETE); err == nil || !strings.Contains(err.Error(), "is held open by another process") {
		t.Errorf("a second claim: %v, want it refused as held", err)
	}
	_, err = directories_lock(dir, directories_replace, accounts, trust)
	windows.CloseHandle(held)
	if err == nil || !strings.HasPrefix(err.Error(), dir+" is held open by another process (") || !strings.Contains(err.Error(), "which may be another start of Mochi") || strings.Contains(err.Error(), "restart") {
		t.Errorf("a first lock of a directory held open: %v, want it refused as held, perhaps by another start", err)
	}
	if directories_test_identity(t, filepath.Join(dir, "top.txt")) != before {
		t.Errorf("the refused lock replaced what the directory holds")
	}
	if siblings := directories_test_siblings(t, dir); len(siblings) != 0 {
		t.Errorf("the refused lock left %q beside %s", siblings, dir)
	}
}

// A handle another process holds on the directory holding the data directory
// without sharing reading stops no start that does not list it: the walk
// opens it asking nothing such a handle can stop. A first lock, which lists
// it for what an interrupted one left, is refused as held. Wine keeps no DACL
// a lock sets, so there every start is a first lock.
func TestDirectoriesLockPassesAParentHeldOpen(t *testing.T) {
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	parent := directories_test_temporary(t)
	dir := filepath.Join(parent, "data")
	if _, err := directories_lock(dir, directories_replace, accounts, trust); err != nil {
		t.Fatalf("the first lock: %v", err)
	}
	long, err := directories_long(parent)
	if err != nil {
		t.Fatal(err)
	}
	pointer, err := windows.UTF16PtrFromString(long)
	if err != nil {
		t.Fatal(err)
	}
	held, err := windows.CreateFile(pointer, windows.FILE_LIST_DIRECTORY, 0, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatalf("hold %s: %v", parent, err)
	}
	_, err = directories_lock(dir, directories_replace, accounts, trust)
	windows.CloseHandle(held)
	if directories_test_wine() {
		if err == nil || !strings.HasPrefix(err.Error(), parent+" is held open by another process (") || !strings.Contains(err.Error(), "which keeps the server from listing it") {
			t.Errorf("a first lock beside a handle on the directory holding it: %v, want it refused as held", err)
		}
		return
	}
	if err != nil {
		t.Errorf("an ordinary start beside a handle on the directory holding it: %v", err)
	}
}

// A new directory's lock is finished through a handle that shares
// everything: the claim it was given is closed, so another can be had at
// once, and nothing the server holds stops an open asking to delete it.
func TestDirectoriesBeginReleasesTheClaim(t *testing.T) {
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	dir := filepath.Join(directories_test_temporary(t), "data")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	parent := directories_test_open(t, filepath.Dir(dir))
	identifier, err := directories_identify(directories_test_open(t, dir))
	if err != nil {
		t.Fatal(err)
	}
	claimed, err := directories_claim(parent, "data", dir, identifier, directories_securing|windows.DELETE)
	if err != nil {
		t.Fatal(err)
	}
	descriptor, dacl, target, err := directories_parse(directories_descriptor(accounts...))
	if err != nil {
		t.Fatal(err)
	}
	handle, err := directories_begin(claimed, dir, "data", descriptor, dacl, target, trust)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer windows.CloseHandle(handle)
	if again, err := directories_claim(parent, "data", dir, identifier, directories_securing|windows.DELETE); err != nil {
		t.Errorf("a claim once the lock was finished: %v, want the first released", err)
	} else {
		windows.CloseHandle(again)
	}
}

// The directory what is not the server's is moved into is made beside the
// data or cache directory, and found again by a later start by its owner and
// its exact DACL; one another account made at a name of that kind is not it,
// nor is the server's own once Explorer's "Continue" gave an account an
// entry in it.
func TestDirectoriesShelterIsMadeOnceAndKeptExact(t *testing.T) {
	dir := filepath.Join(directories_test_temporary(t), "data")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	lookalike := dir + directories_removal + "aaaaaaaaaaaaaaaa"
	if err := os.Mkdir(lookalike, 0o755); err != nil {
		t.Fatal(err)
	}
	shelter := func() string {
		t.Helper()
		trust := directories_test_trust(t)
		trust.kept = dir
		handle, held, err := trust.shelter()
		if err != nil {
			t.Fatalf("shelter: %v", err)
		}
		windows.CloseHandle(handle)
		return held
	}
	held := shelter()
	if held == lookalike || filepath.Dir(held) != filepath.Dir(dir) || !strings.HasPrefix(filepath.Base(held), "data"+directories_removal) {
		t.Errorf("the directory to move into is %s, want a new one beside %s", held, dir)
	}
	if information, err := os.Lstat(held); err != nil || !information.IsDir() {
		t.Fatalf("%s was not made: %v", held, err)
	}
	if directories_test_wine() {
		return // wine keeps no DACL it is given, so what finds it again is lost
	}
	user := directories_test_user(t)
	directories_test_exact(t, held, directories_unfinished(directories_keeping, user))
	if again := shelter(); again != held {
		t.Errorf("a later start's refusal moves into %s, want %s", again, held)
	}
	directories_test_dacl(t, held, directories_unfinished(directories_keeping, user)+"(A;OICI;FA;;;S-1-5-21-1004336348-1177238915-682003330-1002)")
	if again := shelter(); again == held {
		t.Errorf("a later start's refusal moves into %s, which gives another account an entry", held)
	}
}

// directories_test_exact refuses the test unless what is at path carries the
// DACL descriptor, an SDDL string, exactly, protected.
func directories_test_exact(t *testing.T, path, descriptor string) {
	t.Helper()
	_, _, target, err := directories_parse(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	object, err := directories_read(directories_test_open(t, filepath.Dir(path)), filepath.Base(path), directories_test_trust(t))
	if err != nil {
		t.Fatal(err)
	}
	if !directories_locked(object, target) {
		t.Errorf("%s carries %+v, want %s", path, object.rules, descriptor)
	}
}

// An interrupted first lock that was carrying what the directory held into
// a new one, as the old directory's mark on it says, or as an old directory
// renamed aside says when the directory is gone, and left no new directory
// the server takes for its own, is refused naming what looks like one, and
// no other is made. This needs Windows's own access control lists.
func TestDirectoriesLockRefusesAStrandedReplacement(t *testing.T) {
	if directories_test_wine() {
		t.Skip("wine keeps no DACL a test sets, so no directory carries a mark")
	}
	user := directories_test_user(t)
	dir := filepath.Join(directories_test_temporary(t), "data")
	directories_test_tree(t, dir, map[string]string{"top.txt": "top"})
	planted := dir + directories_successor + "0123456789abcdef"
	directories_test_tree(t, planted, map[string]string{"carried.txt": "carried"})
	for _, mark := range []uint32{directories_discarding, directories_discarded} {
		directories_test_dacl(t, dir, directories_unfinished(mark, user))
		_, err := directories_secure(dir, directories_replace)
		if err == nil || !strings.Contains(err.Error(), "but the server does not take "+planted+", made by ") {
			t.Errorf("marked 0x%08x with a new directory the server does not take: %v, want it refused", mark, err)
		}
		if siblings := directories_test_siblings(t, dir); !slices.Equal(siblings, []string{filepath.Base(planted)}) {
			t.Errorf("marked 0x%08x, the refused lock left %q beside %s", mark, siblings, dir)
		}
		directories_test_file(t, filepath.Join(dir, "top.txt"), "top")
	}
	// Gone, with an old directory renamed aside: nothing is made in its place.
	old := dir + directories_aside + "fedcba9876543210"
	if err := os.Rename(dir, old); err != nil {
		t.Fatal(err)
	}
	directories_test_dacl(t, old, directories_unfinished(directories_discarded, user))
	if _, err := directories_secure(dir, directories_replace); err == nil || !strings.Contains(err.Error(), "but the server does not take "+planted+", made by ") {
		t.Errorf("an old directory renamed aside and a new one the server does not take: %v, want it refused", err)
	}
	if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the refused lock made %s: %v", dir, err)
	}
	directories_test_file(t, filepath.Join(old, "top.txt"), "top")
	// The cache carries nothing, so its interrupted first lock is begun again.
	cache := filepath.Join(directories_test_temporary(t), "cache")
	directories_test_tree(t, cache, map[string]string{"fetched": "fetched"})
	directories_test_dacl(t, cache, directories_unfinished(directories_discarding, user))
	if _, err := directories_secure(cache, directories_clear); err != nil {
		t.Errorf("the cache's interrupted first lock with no new directory: %v", err)
	}
	if names := directories_test_names(t, cache); !slices.Equal(names, []string{directories_marker}) {
		t.Errorf("after the cache's first lock it holds %q", names)
	}
}

// The data directory gone, renamed aside, with its contents in a new
// directory beside it, neither of which this start takes for the server's
// (under wine because it keeps no DACL; on Windows when another account
// began the replacement): the start is refused naming the new directory and
// who made it, and makes no empty data directory in its place, which would
// leave what was carried behind.
func TestDirectoriesLockRefusesAnUnrecognisedReplacement(t *testing.T) {
	dir := filepath.Join(directories_test_temporary(t), "data")
	old := dir + directories_aside + "fedcba9876543210"
	successor := dir + directories_successor + "0123456789abcdef"
	directories_test_tree(t, old, map[string]string{"left.txt": "left"})
	directories_test_tree(t, successor, map[string]string{"carried.txt": "carried", directories_marker: ""})
	if !directories_test_wine() {
		directories_test_unprotected(t, successor, "D:AI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)")
	}
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	_, err = directories_lock(dir, directories_replace, accounts, directories_test_trust(t))
	if err == nil || !strings.HasPrefix(err.Error(), dir+" was being replaced by a new directory beside it, which holds what was carried out of it, but the server does not take "+successor+", made by ") {
		t.Errorf("a replacement whose new directory is not the server's: %v, want it refused", err)
	}
	if _, err := os.Lstat(dir); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("the refused start made %s: %v", dir, err)
	}
	directories_test_file(t, filepath.Join(successor, "carried.txt"), "carried")
	directories_test_file(t, filepath.Join(old, "left.txt"), "left")
}

// The server's own configuration with other names (a hard link), which a
// user may make to it, is refused where it is, never moved out, which would
// have the next start run on the default only until the operator copies it
// back: another account that could link it, delete it or write to it is not
// kept out by keeping it. The server moves it itself, through the handle of
// the directory holding it, into a place of its own in the holding directory
// beside it, whoever may make files there, and says to check it there and
// copy it back from cmd, a new object of one name, deleting and renaming
// nothing at its path, where that account could have put a junction.
func TestIniRefusesTheServersConfigurationWithOtherNames(t *testing.T) {
	dir := directories_test_temporary(t)
	directories_test_tree(t, dir, map[string]string{"original.conf": "[web]\n"})
	original := filepath.Join(dir, "original.conf")
	path := filepath.Join(dir, "mochi.conf")
	if err := os.Link(original, path); err != nil {
		t.Skipf("a hard link cannot be made here: %v", err)
	}
	trust := directories_test_trust(t)
	err := ini_judged(path, false, "", trust)
	var report *directories_report
	if err == nil || !errors.As(err, &report) || len(trust.moved) != 1 || !strings.HasPrefix(err.Error(), "the server moved out what is not its own: moved "+path+" into "+directories_test_refuge(t, path)+`\`) || !strings.Contains(err.Error(), "since it has other names (hard links), which share what is in it wherever they are;") {
		t.Fatalf("the server's own configuration with other names: %v, want it moved out", err)
	}
	// What was moved may still be open to the account that could write to
	// it: the operator checks and copies back a copy the server made of it in
	// its place, a new object, never what was moved.
	moved := filepath.Join(trust.moved[0].place, "mochi.conf")
	checked := moved + "-checked"
	if !strings.HasSuffix(err.Error(), `; check "`+checked+`", then from an elevated cmd prompt: copy "`+checked+`" "`+path+`"; then start Mochi`) || strings.Contains(err.Error(), "rmdir") || strings.Contains(err.Error(), "del ") || strings.Contains(err.Error(), "ren ") {
		t.Errorf("the server's own configuration moved out: %v, want its copy copied back, nothing deleted", err)
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s is still there: %v", path, err)
	}
	directories_test_file(t, moved, "[web]\n")
	directories_test_file(t, checked, "[web]\n")
	if directories_test_identity(t, checked) == directories_test_identity(t, original) {
		t.Errorf("%s is the object moved, not a copy", checked)
	}
	directories_test_file(t, original, "[web]\n")
}

// A directory put at mochi.conf's name before the server moved it, as a
// junction would be, is no file to copy back: the server makes no copy, and
// the refusal names no copy, since cmd's copy given a directory copies what
// is in it.
func TestIniFrozenCopiesOnlyAFile(t *testing.T) {
	place := directories_test_temporary(t)
	directories_test_tree(t, place, map[string]string{filepath.Join("mochi.conf", "inside"): "inside", "plain.conf": "[web]\n"})
	handle := directories_test_open(t, place)
	if got, held := ini_frozen(handle, place, "mochi.conf", directories_test_trust(t)); got != "" || held {
		t.Errorf("a directory at mochi.conf is copied to %s (held %v)", got, held)
	}
	if _, err := os.Lstat(filepath.Join(place, "mochi.conf-checked")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a copy of a directory was made: %v", err)
	}
	if got, held := ini_frozen(handle, place, "plain.conf", directories_test_trust(t)); got != filepath.Join(place, "plain.conf-checked") || held {
		t.Errorf("a file is copied to %q (held %v)", got, held)
	}
	directories_test_file(t, filepath.Join(place, "plain.conf-checked"), "[web]\n")
}

// A file another process holds open for writing as the server copies it is
// not copied, since that process could change it during the copy, and is told
// as held, for the refusal to say so.
func TestIniFrozenRefusesAFileHeldOpenForWriting(t *testing.T) {
	place := directories_test_temporary(t)
	directories_test_tree(t, place, map[string]string{"held.conf": "[web]\n"})
	writer, err := os.OpenFile(filepath.Join(place, "held.conf"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	handle := directories_test_open(t, place)
	if got, held := ini_frozen(handle, place, "held.conf", directories_test_trust(t)); got != "" || !held {
		t.Errorf("THE POINT: a file held open for writing was copied to %q (held %v), want no copy, told as held", got, held)
	}
	if _, err := os.Lstat(filepath.Join(place, "held.conf-checked")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a copy of a file held open for writing was made: %v", err)
	}
	writer.Close()
	if got, held := ini_frozen(handle, place, "held.conf", directories_test_trust(t)); got != filepath.Join(place, "held.conf-checked") || held {
		t.Errorf("CONTROL: once let go, the file was copied to %q (held %v)", got, held)
	}
}

// A directory moved out is copied in its place, its regular files and the
// directories in them, however deep, into a directory beside it, which
// takes the place's permissions; a file another process holds open for
// writing is left out, and the copy said to lack it. A file moved out alone
// is copied beside it.
func TestDirectoriesFreezeCopiesADirectory(t *testing.T) {
	place := directories_test_temporary(t)
	directories_test_tree(t, place, map[string]string{
		filepath.Join("db", "settings.db"):       "settings",
		filepath.Join("db", "inner", "users.db"): "users",
		filepath.Join("db", "held.db"):           "held",
		"lone.txt":                               "lone",
	})
	writer, err := os.OpenFile(filepath.Join(place, "db", "held.db"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	handle := directories_test_open(t, place)
	trust := directories_test_trust(t)
	copied, held, partial := directories_freeze(handle, place, "db", true, trust)
	if copied != filepath.Join(place, "db-checked") || held || !partial {
		t.Errorf("THE POINT: a directory with a file held open for writing was copied to %q, held %v, partial %v; want db-checked, lacking the held file", copied, held, partial)
	}
	directories_test_file(t, filepath.Join(place, "db-checked", "settings.db"), "settings")
	directories_test_file(t, filepath.Join(place, "db-checked", "inner", "users.db"), "users")
	if _, err := os.Lstat(filepath.Join(place, "db-checked", "held.db")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("THE POINT: a file held open for writing was copied: %v", err)
	}
	if directories_test_identity(t, filepath.Join(place, "db-checked", "settings.db")) == directories_test_identity(t, filepath.Join(place, "db", "settings.db")) {
		t.Error("the copy is the object moved, not a copy")
	}
	if got, held, partial := directories_freeze(handle, place, "lone.txt", false, trust); got != filepath.Join(place, "lone.txt-checked") || held || partial {
		t.Errorf("CONTROL: a file was copied to %q (held %v, partial %v)", got, held, partial)
	}
	directories_test_file(t, filepath.Join(place, "lone.txt-checked"), "lone")
}

// The copies one start makes of what it moves out take at most
// directories_frozen_maximum bytes between them: a file past what is left is
// moved but not copied, a directory's copy said to lack it, while what fits
// is still copied, and each file reached is counted.
func TestDirectoriesFreezeKeepsWithinItsMaximum(t *testing.T) {
	place := directories_test_temporary(t)
	large := strings.Repeat("a", 3*directories_frozen_entry)
	directories_test_tree(t, place, map[string]string{
		filepath.Join("db", "small.db"): "ab",
		filepath.Join("db", "large.db"): large,
		"lone.txt":                      large,
	})
	handle := directories_test_open(t, place)
	trust := directories_test_trust(t)
	trust.frozen = directories_frozen_maximum - 2*directories_frozen_entry - 100
	copied, held, partial := directories_freeze(handle, place, "db", true, trust)
	if copied != filepath.Join(place, "db-checked") || held || !partial {
		t.Errorf("THE POINT: a directory holding a file past what is left was copied to %q, held %v, partial %v; want db-checked, lacking the large file", copied, held, partial)
	}
	directories_test_file(t, filepath.Join(place, "db-checked", "small.db"), "ab")
	if _, err := os.Lstat(filepath.Join(place, "db-checked", "large.db")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("THE POINT: a file past what is left of the maximum was copied: %v", err)
	}
	if trust.frozen != directories_frozen_maximum-100 {
		t.Errorf("the copies counted %d bytes, want an entry for each file reached, %d", trust.frozen-(directories_frozen_maximum-2*directories_frozen_entry-100), 2*directories_frozen_entry)
	}
	if got, held, partial := directories_freeze(handle, place, "lone.txt", false, trust); got != "" || held || partial {
		t.Errorf("THE POINT: a file past what is left was copied to %q (held %v, partial %v)", got, held, partial)
	}
	if _, err := os.Lstat(filepath.Join(place, "lone.txt-checked")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a copy past the maximum was made: %v", err)
	}
}

// What a copy does is bounded with what it writes: each entry is charged
// before it is opened, whether or not it is copied in the end, and the walk
// ends once what is left covers no further entry, so a planted directory of
// many files, each too large to copy, is not opened file by file to the end.
func TestDirectoriesFreezeStopsWhereItsMaximumEnds(t *testing.T) {
	place := directories_test_temporary(t)
	large := strings.Repeat("a", 3*directories_frozen_entry)
	files := map[string]string{filepath.Join("other", "empty"): ""}
	for i := range 20 {
		files[filepath.Join("wide", fmt.Sprintf("%02d", i))] = large
	}
	directories_test_tree(t, place, files)
	handle := directories_test_open(t, place)
	trust := directories_test_trust(t)
	trust.frozen = directories_frozen_maximum - 2*directories_frozen_entry - 100
	step := directories_step
	t.Cleanup(func() { directories_step = step })
	reached := 0
	directories_step = func() error {
		reached++
		return nil
	}
	copied, held, partial := directories_freeze(handle, place, "wide", true, trust)
	directories_step = step
	if copied != filepath.Join(place, "wide-checked") || held || !partial {
		t.Errorf("CONTROL: twenty files too large to copy: copied to %q, held %v, partial %v; want wide-checked, partial", copied, held, partial)
	}
	if reached > 3 {
		t.Errorf("THE POINT: the copy reached %d of twenty entries with room left for two", reached)
	}
	if listed, err := os.ReadDir(filepath.Join(place, "wide-checked")); err != nil || len(listed) != 0 {
		t.Errorf("files too large to copy left %d copies (%v)", len(listed), err)
	}
	if trust.frozen != directories_frozen_maximum-100 {
		t.Errorf("the copies counted %d bytes, want an entry for each of the two files reached, %d", trust.frozen-(directories_frozen_maximum-2*directories_frozen_entry-100), 2*directories_frozen_entry)
	}
	if got, _, _ := directories_freeze(handle, place, "other", true, trust); got != "" {
		t.Errorf("THE POINT: with no entry's room left a copy was begun at %q", got)
	}
}

// Each entry of a copy, an empty file or a directory included, is charged at
// least directories_frozen_entry, so a planted tree of many empty entries is
// bounded as one large file is: past what is left, the rest is not copied.
func TestDirectoriesFreezeChargesEachEntry(t *testing.T) {
	place := directories_test_temporary(t)
	directories_test_tree(t, place, map[string]string{
		filepath.Join("many", "a"):          "",
		filepath.Join("many", "b"):          "",
		filepath.Join("many", "c"):          "",
		filepath.Join("many", "d"):          "",
		filepath.Join("deep", "inner", "e"): "",
	})
	handle := directories_test_open(t, place)
	trust := directories_test_trust(t)
	trust.frozen = directories_frozen_maximum - 2*directories_frozen_entry
	copied, held, partial := directories_freeze(handle, place, "many", true, trust)
	if copied != filepath.Join(place, "many-checked") || held || !partial {
		t.Errorf("THE POINT: four empty files with room for two: copied to %q, held %v, partial %v; want many-checked, partial", copied, held, partial)
	}
	listed, err := os.ReadDir(filepath.Join(place, "many-checked"))
	if err != nil || len(listed) != 2 {
		t.Errorf("THE POINT: four empty files with room for two left %d copies (%v), want 2", len(listed), err)
	}
	trust.frozen = directories_frozen_maximum - directories_frozen_entry
	if copied, _, partial := directories_freeze(handle, place, "deep", true, trust); copied != filepath.Join(place, "deep-checked") || !partial {
		t.Errorf("THE POINT: a directory and a file with room for one: copied to %q, partial %v", copied, partial)
	}
	if information, err := os.Lstat(filepath.Join(place, "deep-checked", "inner")); err != nil || !information.IsDir() {
		t.Errorf("CONTROL: the directory that fit was not copied: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(place, "deep-checked", "inner", "e")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("THE POINT: a file was copied past the room its directory took: %v", err)
	}
}

// A directory's copy goes directories_frozen_depth levels deep and no
// deeper, each level holding handles open as the copy goes through it: a
// directory past that is not opened, and the copy said to lack it, while
// one at that depth is copied with what it holds.
func TestDirectoriesFreezeStopsAtItsDepth(t *testing.T) {
	place := directories_test_temporary(t)
	level := func(n int) string {
		return strings.TrimSuffix(strings.Repeat("a"+string(filepath.Separator), n), string(filepath.Separator))
	}
	directories_test_tree(t, place, map[string]string{
		filepath.Join("whole", level(directories_frozen_depth), "last"):  "last",
		filepath.Join("deep", level(directories_frozen_depth), "last"):   "last",
		filepath.Join("deep", level(directories_frozen_depth+1), "past"): "past",
	})
	handle := directories_test_open(t, place)
	trust := directories_test_trust(t)
	copied, held, partial := directories_freeze(handle, place, "whole", true, trust)
	if copied != filepath.Join(place, "whole-checked") || held || partial {
		t.Errorf("CONTROL: a tree %d levels deep was copied to %q, held %v, partial %v; want it whole", directories_frozen_depth, copied, held, partial)
	}
	directories_test_file(t, filepath.Join(place, "whole-checked", level(directories_frozen_depth), "last"), "last")
	copied, held, partial = directories_freeze(handle, place, "deep", true, trust)
	if copied != filepath.Join(place, "deep-checked") || held || !partial {
		t.Errorf("THE POINT: a tree deeper than %d levels was copied to %q, held %v, partial %v; want deep-checked, lacking what lies deeper", directories_frozen_depth, copied, held, partial)
	}
	directories_test_file(t, filepath.Join(place, "deep-checked", level(directories_frozen_depth), "last"), "last")
	if _, err := os.Lstat(filepath.Join(place, "deep-checked", level(directories_frozen_depth+1))); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("THE POINT: a directory past the depth was copied: %v", err)
	}
}

// A configuration file that is not the server's, here a directory where it
// goes, is moved out by the server through the handle of the directory
// holding it, into a directory it makes beside it, and the start refused
// naming it, with no command but the one deleting the directory it was moved
// into; a fresh copy replaces the one moved. Only where another account could
// have put it: in a directory only the server's accounts can make a file in,
// it is refused, naming its owner, and left where it is, to be renamed aside
// and written again elevated, never replaced by a configuration named with
// -f.
func TestIniMovesOutWhatIsNotTheServers(t *testing.T) {
	dir := directories_test_temporary(t)
	user := directories_test_user(t)
	path := filepath.Join(dir, "mochi.conf")
	directories_test_tree(t, path, map[string]string{"inside": "inside"})
	settled := func(err error) bool {
		return err != nil && strings.Contains(err.Error(), "is not a regular file, so it is not the server's, and Mochi moves no file another account may keep as its own; rename it aside and write a new one from an elevated command prompt") && strings.Contains(err.Error(), `with: ren "`+path+`" "mochi.conf-replaced-`) && strings.Contains(err.Error(), `", then: copy "`+filepath.Join(dir, "mochi.conf-replaced-")) && strings.HasSuffix(err.Error(), `" "`+path+`", and check what the copy holds, then start Mochi`) && !strings.Contains(err.Error(), "moved out") && !strings.Contains(err.Error(), "sc.exe")
	}
	if directories_test_wine() {
		// Wine keeps no DACL, and the tests trust Everyone there, so no
		// directory lets an account they do not trust make a file.
		if err := ini_judged(path, false, "", directories_test_trust(t)); !settled(err) {
			t.Errorf("a directory at mochi.conf where no other account can make one: %v, want it refused as it is", err)
		}
		directories_test_file(t, filepath.Join(path, "inside"), "inside")
		return
	}
	directories_test_dacl(t, dir, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")(A;;0x2;;;BU)")
	trust := directories_test_trust(t)
	err := ini_judged(path, false, "", trust)
	if err == nil || !strings.HasPrefix(err.Error(), "the server moved out what is not its own: moved "+path+" into "+directories_test_refuge(t, path)+`\`) || !strings.Contains(err.Error(), "since it is not a regular file") || strings.Count(err.Error(), `"`) != 2 {
		t.Fatalf("a directory at mochi.conf: %v, want it moved out beside it", err)
	}
	if !strings.HasSuffix(err.Error(), `; delete it with: cmd /c rmdir /s /q "`+trust.moved[0].place+`"; then start Mochi`) || len(trust.moved) != 1 || !trust.moved[0].directory {
		t.Errorf("a directory at mochi.conf: %v, moved as %+v, want it a directory with no way back", err, trust.moved)
	}
	if _, err := os.Lstat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s is still there: %v", path, err)
	}
	directories_test_dacl(t, dir, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")")
	directories_test_tree(t, path, map[string]string{"inside": "inside"})
	if err := ini_judged(path, false, "", directories_test_trust(t)); !settled(err) {
		t.Errorf("a directory at mochi.conf where no other account can make one: %v, want it refused as it is", err)
	}
	directories_test_file(t, filepath.Join(path, "inside"), "inside")
}

// A certificate [files] domains names that is the operator's, with other
// names, is refused where it is, to be replaced by a copy of itself, never
// moved. One that is not the server's goes back as a copy into the data
// directory, locked, under a name free there, never over the path it was
// moved from (directories_serving, in the report tests): that name is the
// first free one the server does not write, and there is none where the data
// directory carries no lock, as under wine.
func TestIniServedRestoresIntoTheDataDirectory(t *testing.T) {
	root := directories_test_temporary(t)
	saved := data_dir
	t.Cleanup(func() { data_dir = saved })
	data_dir = filepath.Join(root, "data")
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	if _, err := directories_lock(data_dir, directories_replace, accounts, trust); err != nil {
		t.Fatalf("lock %s: %v", data_dir, err)
	}
	directories_test_tree(t, data_dir, map[string]string{"example.org.pem": "taken"})
	dir := filepath.Join(root, "certificates")
	directories_test_tree(t, dir, map[string]string{"original.pem": "certificate"})
	path := filepath.Join(dir, "example.org.pem")
	if err := os.Link(filepath.Join(dir, "original.pem"), path); err != nil {
		t.Skipf("a hard link cannot be made here: %v", err)
	}
	setting := "certificate in the [example.org] section of domains.conf"
	served := directories_test_trust(t)
	err = ini_judged(path, false, setting, served)
	var report *directories_report
	if err == nil || errors.As(err, &report) || len(served.moved) != 0 || err.Error() != path+" has other names (hard links), which share what is in it wherever they are; replace it with a copy of itself made in its directory from an elevated command prompt, which has one name, then start Mochi" {
		t.Errorf("the operator's certificate with other names: %v, want it refused in place", err)
	}
	directories_test_file(t, path, "certificate")
	want := filepath.Join(data_dir, "example.org-1.pem")
	if directories_test_wine() {
		want = "" // the data directory carries no lock wine keeps
	}
	if got := ini_destination("example.org.pem", directories_test_trust(t)); got != want {
		t.Errorf("a certificate goes back to %q, want %q", got, want)
	}
	if directories_test_wine() {
		return // wine keeps no DACL, so no certificate can let Users write to it
	}
	// The operator's certificate that Users may write to is moved out, never
	// kept with its permissions reset, and goes back from the copy the
	// server made of it there, into the data directory under a free name.
	open := filepath.Join(dir, "open.pem")
	directories_test_tree(t, dir, map[string]string{"open.pem": "open"})
	directories_test_dacl(t, open, "D:PAI(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;"+directories_test_user(t)+")(A;;0x12019f;;;BU)")
	moved := directories_test_trust(t)
	err = ini_judged(open, false, setting, moved)
	if err == nil || !errors.As(err, &report) || len(moved.moved) != 1 || strings.Contains(err.Error(), "/reset") {
		t.Fatalf("the operator's certificate Users may write to: %v, want it moved out", err)
	}
	checked := filepath.Join(moved.moved[0].place, "open.pem-checked")
	if !strings.Contains(err.Error(), `copy "`+checked+`" "`+filepath.Join(data_dir, "open.pem")+`", and point `+setting+` at that copy`) {
		t.Errorf("the refusal of the operator's certificate moved out is %v, want its copy copied into the data directory", err)
	}
	directories_test_file(t, checked, "open")
}

// A first lock's rename, stopped because another process holds the directory
// holding it open without sharing writing, says that directory is held, not
// the one renamed. Wine does not stop a rename for that.
func TestDirectoriesLockSaysTheParentIsHeld(t *testing.T) {
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	parent := directories_test_temporary(t)
	dir := filepath.Join(parent, "data")
	directories_test_tree(t, dir, map[string]string{"top.txt": "top"})
	long, err := directories_long(parent)
	if err != nil {
		t.Fatal(err)
	}
	pointer, err := windows.UTF16PtrFromString(long)
	if err != nil {
		t.Fatal(err)
	}
	held, err := windows.CreateFile(pointer, windows.FILE_LIST_DIRECTORY, windows.FILE_SHARE_READ|windows.FILE_SHARE_DELETE, nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		t.Fatalf("hold %s: %v", parent, err)
	}
	_, err = directories_lock(dir, directories_replace, accounts, directories_test_trust(t))
	windows.CloseHandle(held)
	if err == nil {
		t.Skip("this file system renames in a directory another process holds without sharing writing")
	}
	if !strings.HasPrefix(err.Error(), parent+" is held open by another process (") || !strings.Contains(err.Error(), "which keeps the server from renaming what it holds") {
		t.Errorf("a first lock beside a handle on the directory holding it: %v, want that directory said to be held", err)
	}
}

// A directory the server keeps that does not let the account it runs as open
// it is refused saying how to run the server, never with its removal, and is
// left as it is. This needs Windows's own access control lists.
func TestDirectoriesLockNeverRemovesWhatItIsDenied(t *testing.T) {
	if directories_test_wine() {
		t.Skip("wine keeps no DACL a test sets, so nothing can be denied the server")
	}
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(directories_test_temporary(t), "data")
	directories_test_tree(t, dir, map[string]string{"top.txt": "top"})
	directories_test_dacl(t, dir, "D:P(A;OICI;FA;;;SY)")
	user := directories_test_user(t)
	t.Cleanup(func() {
		directories_test_dacl(t, dir, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")")
	})
	trust := directories_test_trust(t)
	_, err = directories_lock(dir, directories_replace, accounts, trust)
	if err == nil {
		t.Skip("this test runs as SYSTEM, which the directory grants")
	}
	if !strings.HasPrefix(err.Error(), dir+" does not let the account the server runs as open it") || !strings.HasSuffix(err.Error(), "run Mochi as its service, or elevated") || strings.Contains(err.Error(), "rmdir") || strings.Contains(err.Error(), "takeown") {
		t.Errorf("a directory the server is denied: %v, want how to run the server and no removal", err)
	}
	// Run as an account every lock grants, the server is denied only what
	// Mochi did not lock, but what it holds cannot be read to tell it from
	// another account's own directory a setting names by mistake, so away
	// from the server's own default path it is refused as it is, and
	// nothing is moved; only at that path is it moved out (directories_evict,
	// TestDirectoriesEvictMovesOutTheDirectoryItself).
	trust.elevated = true
	_, err = directories_lock(dir, directories_replace, accounts, trust)
	if err == nil || !strings.HasPrefix(err.Error(), dir+" does not let the account the server runs as open it") || !strings.Contains(err.Error(), "Mochi moves no directory that may be another account's own") || len(trust.moved) != 0 || strings.Contains(err.Error(), `"`) {
		t.Fatalf("a directory denied to an account every lock grants, away from the default path: %v (moves %+v), want it refused as it is", err, trust.moved)
	}
	directories_test_dacl(t, dir, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")")
	directories_test_file(t, filepath.Join(dir, "top.txt"), "top")
}

// A folder in the data directory the server's accounts own, given an entry of
// its own for another account, as Explorer's "Continue" gives an
// administrator's own account (here Users), is the server's: a first lock
// carries it into a new folder, which takes the lock's DACL, and a re-lock
// refuses it where it is, naming the command that removes the entry; neither
// moves anything out. This needs Windows's own access control lists.
func TestDirectoriesLockRefusesTheServersOwnFolderInPlace(t *testing.T) {
	if directories_test_wine() {
		t.Skip("wine keeps no DACL a test sets, so no entry can grant another account anything")
	}
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(directories_test_temporary(t), "data")
	directories_test_tree(t, dir, map[string]string{filepath.Join("db", "settings.db"): "settings"})
	db := filepath.Join(dir, "db")
	user := directories_test_user(t)
	explorer := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;" + user + ")(A;OICI;FA;;;BU)"
	directories_test_dacl(t, db, explorer)
	trust := directories_test_trust(t)
	if _, err := directories_lock(dir, directories_replace, accounts, trust); err != nil || len(trust.moved) != 0 {
		t.Fatalf("the first lock of a data directory whose own folder gives Users an entry of its own: %v (moves %+v), want it carried", err, trust.moved)
	}
	directories_test_file(t, filepath.Join(db, "settings.db"), "settings")
	// Given the entry again, and the directory a DACL no lock set, so the
	// next start locks it again in place.
	directories_test_dacl(t, db, explorer)
	directories_test_dacl(t, dir, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")")
	trust = directories_test_trust(t)
	_, err = directories_lock(dir, directories_replace, accounts, trust)
	if err == nil || !strings.HasPrefix(err.Error(), db+" lets ") || !strings.Contains(err.Error(), "through an entry of its own") || !strings.Contains(err.Error(), `icacls "`+db+`" /remove:g *S-1-5-32-545 /l`) || strings.Contains(err.Error(), "moved") || len(trust.moved) != 0 {
		t.Fatalf("the server's own folder giving Users an entry of its own at a re-lock: %v (moves %+v), want it refused in place", err, trust.moved)
	}
	directories_test_file(t, filepath.Join(db, "settings.db"), "settings")
}

// A lock stopped at any step it can stop at, as a service asked to stop
// stops it, ends with directories_stopped and loses nothing: every file is
// in the directory or in the new one beside it, whole. Wine cannot show the
// next start finishing it, which finds the new directory by its mark.
func TestDirectoriesLockStoppedLosesNothing(t *testing.T) {
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	step := directories_step
	t.Cleanup(func() { directories_step = step })
	files := map[string]string{filepath.Join("db", "settings.db"): "settings", filepath.Join("db", "keys", "key"): "key", "top.txt": "top"}
	for stop := 1; stop < 64; stop++ {
		dir := filepath.Join(directories_test_temporary(t), "data")
		directories_test_tree(t, dir, files)
		if !directories_test_wine() {
			if object, err := directories_read(directories_test_open(t, filepath.Dir(dir)), "data", trust); err != nil || object.protected {
				t.Skipf("%s is not as a directory never locked is: %v", dir, err)
			}
		}
		count := 0
		directories_step = func() error {
			if count++; count == stop {
				return directories_stopped
			}
			return nil
		}
		_, err := directories_lock(dir, directories_replace, accounts, trust)
		directories_step = step
		if err == nil && count >= stop || err != nil && !errors.Is(err, directories_stopped) {
			t.Errorf("stopped at step %d of %d: %v, want directories_stopped", stop, count, err)
		}
		places := append([]string{dir}, func() []string {
			var found []string
			for _, name := range directories_test_siblings(t, dir) {
				found = append(found, filepath.Join(filepath.Dir(dir), name))
			}
			return found
		}()...)
		for path, content := range files {
			whole := false
			for _, place := range places {
				if got, err := os.ReadFile(filepath.Join(place, path)); err == nil && string(got) == content {
					whole = true
				}
			}
			if !whole {
				t.Errorf("stopped at step %d, %s is whole in none of %q", stop, path, places)
			}
		}
		if count < stop {
			return // every step passed: nothing was left to stop
		}
	}
	t.Errorf("the lock never ran without stopping")
}

// The walk to a directory the server keeps refuses a volume's root, naming
// the setting to change, before anything below it is opened; the walk to
// mochi.conf's directory does not.
func TestDirectoriesWalkRefusesARoot(t *testing.T) {
	trust := directories_test_trust(t)
	long, plain, _, err := directories_volume(directories_test_temporary(t))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := directories_walk(plain, "data", true, 0, trust); err == nil || err.Error() != directories_rooted(plain, "data").Error() {
		t.Errorf("the walk to %s as the data directory: %v, want it refused as a root", plain, err)
	}
	if _, _, err := directories_walk(long, "cache", true, 0, trust); err == nil || !strings.Contains(err.Error(), "is the root of a volume or a share; set cache in the [directories] section") {
		t.Errorf("the walk to %s as the cache: %v, want it refused as a root", long, err)
	}
	if _, err := directories_lock(plain, directories_replace, nil, trust); err == nil || err.Error() != directories_rooted(plain, "").Error() {
		t.Errorf("a lock of %s: %v, want it refused as a root", plain, err)
	}
	handle, _, err := directories_walk(plain, "", false, 0, trust)
	if err != nil {
		if directories_test_wine() || !strings.Contains(err.Error(), " is owned by ") {
			t.Errorf("the walk to %s for a file in it: %v", plain, err)
		}
		return
	}
	windows.CloseHandle(handle)
}

// The owner this process gives what it makes is read from its token, and is
// the owner of what it makes; after the start-up's adjustment it is one the
// checks trust whenever the token holds the Administrators group as one it may
// make an owner. The checks trust no owner the lock does not name, the
// token's included.
func TestDirectoriesCreatorOwnsWhatTheServerMakes(t *testing.T) {
	var token windows.Token
	if err := windows.OpenProcessToken(windows.CurrentProcess(), windows.TOKEN_QUERY|windows.TOKEN_ADJUST_DEFAULT, &token); err != nil {
		t.Fatal(err)
	}
	defer token.Close()
	before, err := directories_creator(token)
	if err != nil {
		t.Fatal(err)
	}
	if err := directories_reown(token); err != nil {
		if !directories_test_wine() {
			t.Fatalf("set the owner of what this process creates, %s until now: %v", before, err)
		}
		t.Skipf("wine does not set the owner a token gives, %s: %v", before, err)
	}
	creator, err := directories_creator(token)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := windows.StringToSid(creator); err != nil {
		t.Fatalf("the token's owner %q is not a SID: %v", creator, err)
	}
	groups, err := token.GetTokenGroups()
	if err != nil {
		t.Fatal(err)
	}
	var memberships []directories_membership
	for _, group := range groups.AllGroups() {
		memberships = append(memberships, directories_membership{identity: group.Sid.String(), attributes: group.Attributes})
	}
	t.Logf("the token's owner before the start-up's adjustment: %s; after: %s", before, creator)
	if directories_reassign(creator, memberships) {
		t.Errorf("after the start-up's adjustment the token still gives what it creates to %s, which the checks do not trust", creator)
	}
	dir := t.TempDir()
	if _, err := directories_keep(directories_test_open(t, dir), dir, directories_test_trust(t)); err != nil {
		t.Fatal(err)
	}
	object, err := directories_read(directories_test_open(t, dir), directories_marker, directories_test_trust(t))
	if err != nil {
		t.Fatal(err)
	}
	if !directories_test_wine() && object.owner != creator {
		t.Errorf("the marker is owned by %s, not the token's owner %s", object.owner, creator)
	}
	accounts, trust, err := directories_present()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(trust.owners, accounts) || !slices.Equal(trust.accounts, accounts) {
		t.Errorf("the checks trust owners %q and accounts %q, want the accounts the lock names, %q", trust.owners, trust.accounts, accounts)
	}
}

// A key is judged by what is read of it through its own handle: an entry
// letting an account the server does not trust read it is refused, naming the
// account. Wine gives every file an entry of its own letting Everyone read it,
// and keeps no DACL a test sets, so there the refusal names Everyone.
func TestDirectoriesSecretJudgesTheKeyThroughItsHandle(t *testing.T) {
	dir := directories_test_temporary(t)
	key := filepath.Join(dir, "example.key")
	if err := os.WriteFile(key, []byte("key"), 0o600); err != nil {
		t.Fatal(err)
	}
	user := directories_test_user(t)
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_trusting(append(accounts, user))
	read := func() error {
		t.Helper()
		object, err := directories_read(directories_test_open(t, dir), "example.key", trust)
		if err != nil {
			t.Fatal(err)
		}
		return directories_secret(key, object, trust.accounts)
	}
	// Users may read it, as a file in %ProgramData% does.
	directories_test_dacl(t, key, "D:PAI(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;"+user+")(A;;0x1200a9;;;BU)")
	reader := `BUILTIN\Users (S-1-5-32-545)`
	if directories_test_wine() {
		reader = "Everyone (S-1-1-0)"
	}
	err = read()
	if err == nil || err.Error() != key+" holds a private key and lets "+reader+` read it; copy it into the data directory and delete the original, since a file moved there keeps the permissions it has now, or move it there and then reset its permissions from an elevated command prompt with: icacls "<its new path>" /reset /l` {
		t.Errorf("a key another account may read: %v, want a refusal naming %s", err, reader)
	}
	if directories_test_wine() {
		return
	}
	directories_test_dacl(t, key, "D:PAI(A;;FA;;;SY)(A;;FA;;;BA)(A;;FA;;;"+user+")")
	if err := read(); err != nil {
		t.Errorf("a key only trusted accounts may read is refused: %v", err)
	}
}

// The -f path is matched to the installer's by the final name of what it
// opens, and while the file is missing by its directory's final name and its
// own name.
func TestIniSameRecognisesTheInstallersPathBeforeTheFileExists(t *testing.T) {
	directory := directories_test_temporary(t)
	installer := filepath.Join(directory, "Mochi", "mochi.conf")
	if err := os.MkdirAll(filepath.Dir(installer), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Chdir(directory)
	for _, c := range []struct {
		name string
		path string
		same bool
	}{
		{"the installer's path", installer, true},
		{"another case", strings.ToUpper(installer), true},
		{"a relative path", filepath.Join("Mochi", "mochi.conf"), true},
		{"another name there", filepath.Join(directory, "Mochi", "other.conf"), false},
		{"a directory that does not exist", filepath.Join(directory, "Other", "mochi.conf"), false},
		{"the directory itself", filepath.Dir(installer), false},
	} {
		if got := ini_same(c.path, installer); got != c.same {
			t.Errorf("%s, before the file exists: %q same = %v, want %v", c.name, c.path, got, c.same)
		}
	}
	if err := os.WriteFile(installer, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if !ini_same(strings.ToUpper(installer), installer) || ini_same(filepath.Join(directory, "Mochi", "other.conf"), installer) {
		t.Errorf("the existing file is not matched by its final name alone")
	}
}

// directories_test_writable opens dir by its \\?\ name to change its DACL as
// well as to list and read it, closed when the test ends.
func directories_test_writable(t *testing.T, dir string) windows.Handle {
	t.Helper()
	long, err := directories_long(dir)
	if err != nil {
		t.Fatal(err)
	}
	handle, err := directories_open(long, directories_reading|windows.FILE_LIST_DIRECTORY|windows.WRITE_DAC)
	if err != nil {
		t.Fatalf("open %s: %v", dir, err)
	}
	t.Cleanup(func() { windows.CloseHandle(handle) })
	return handle
}

// The lock's last step sets its DACL on the directory through the handle, and
// the directory then carries it; where Windows keeps the DACL, nothing
// beneath is changed by it. Wine keeps no DACL, so there the step falls back
// to the first step's call, which must not fail either.
func TestDirectoriesFinishSetsTheLockOnTheDirectoryAlone(t *testing.T) {
	dir := directories_test_temporary(t)
	if err := os.Mkdir(filepath.Join(dir, "below"), 0o755); err != nil {
		t.Fatal(err)
	}
	accounts, err := directories_accounts()
	if err != nil {
		t.Fatal(err)
	}
	trust := directories_test_trust(t)
	descriptor, dacl, target, err := directories_parse(directories_descriptor(accounts...))
	if err != nil {
		t.Fatal(err)
	}
	_, unfinished, _, err := directories_parse(directories_unfinished(directories_initial, accounts...))
	if err != nil {
		t.Fatal(err)
	}
	handle := directories_test_writable(t, dir)
	if err := directories_set(handle, dir, unfinished); err != nil {
		t.Fatal(err)
	}
	if err := directories_finish(handle, dir, descriptor, dacl, target, trust); err != nil {
		t.Fatalf("finish the lock: %v", err)
	}
	if directories_test_wine() {
		return
	}
	directories_test_locked(t, dir)
}

// The Windows directory, and the directory the installer puts Mochi's program
// in, are refused as directories the server locks, before anything is
// changed; a directory of its own is not.
func TestDirectoriesSystemRefusesWhatWindowsKeeps(t *testing.T) {
	system, err := windows.KnownFolderPath(windows.FOLDERID_Windows, 0)
	if err != nil {
		t.Skipf("the Windows directory cannot be read: %v", err)
	}
	if err := directories_system(directories_test_open(t, system), system, "data"); err == nil || !strings.HasPrefix(err.Error(), system+" is the Windows directory or one in it") {
		t.Errorf("the Windows directory as the data directory: %v, want it refused", err)
	}
	dir := directories_test_temporary(t)
	if err := directories_system(directories_test_open(t, dir), dir, "data"); err != nil {
		t.Errorf("a temporary directory is refused: %v", err)
	}
	programs, err := windows.KnownFolderPath(windows.FOLDERID_ProgramFiles, 0)
	if err != nil {
		t.Skipf("the Program Files directory cannot be read: %v", err)
	}
	bin := filepath.Join(programs, "Mochi", "bin")
	if directories_test_wine() {
		// Wine's Program Files is in its prefix, in the scratch directory.
		if err := os.MkdirAll(bin, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(bin); err != nil {
		t.Skipf("Mochi is not installed here: %v", err)
	}
	if err := directories_system(directories_test_open(t, bin), bin, "cache"); err == nil || !strings.HasPrefix(err.Error(), bin+" is the directory Mochi is installed in or one in it") {
		t.Errorf("Mochi's program directory as the cache: %v, want it refused", err)
	}
}

// A cache that holds the data directory, or is mochi.conf's directory, is
// refused, compared by final names whatever the case it is named in; one
// beside them is not.
func TestDirectoriesOverlapRefusesACacheHoldingTheData(t *testing.T) {
	data, config := data_dir, config_file
	t.Cleanup(func() { data_dir, config_file = data, config })
	root := directories_test_temporary(t)
	cache := filepath.Join(root, "cache")
	for _, dir := range []string{filepath.Join(cache, "data"), filepath.Join(root, "conf"), filepath.Join(root, "other")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	trust := directories_test_trust(t)
	for _, c := range []struct {
		name, data, config, want string
	}{
		{"the data directory in the cache", strings.ToUpper(filepath.Join(cache, "data")), filepath.Join(root, "conf", "mochi.conf"), "the data directory"},
		{"mochi.conf in the cache", filepath.Join(root, "other"), filepath.Join(cache, "mochi.conf"), "the directory mochi.conf is in"},
		{"neither", filepath.Join(root, "other"), filepath.Join(root, "conf", "mochi.conf"), ""},
		{"a data directory that does not exist", filepath.Join(root, "missing"), filepath.Join(root, "conf", "mochi.conf"), ""},
	} {
		data_dir, config_file = c.data, c.config
		err := directories_overlap(directories_test_open(t, cache), cache, trust)
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: refused: %v", c.name, err)
			}
			continue
		}
		if err == nil || !strings.HasPrefix(err.Error(), cache+", the cache directory, is or holds "+c.want) {
			t.Errorf("%s: %v, want a refusal naming %s", c.name, err, c.want)
		}
	}
}

// A lock's failure to delete or open an entry is judged by what is there: one
// the server is denied is not the server's, and is moved out, a junction or
// link as itself; one gone, held by another process, or a running program's,
// is held; a full volume says so.
func TestDirectoriesFailureNamesTheRemedy(t *testing.T) {
	dir := directories_test_temporary(t)
	path := filepath.Join(dir, "planted")
	if err := os.WriteFile(path, []byte("planted"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "folder"), 0o755); err != nil {
		t.Fatal(err)
	}
	top := directories_test_open(t, dir)
	trust := directories_test_trust(t)
	trust.kept = dir // as directories_lock names the directory it is at work in
	denied := windows.ERROR_ACCESS_DENIED
	if alien := directories_test_alien(t, directories_failure(top, "planted", path, "delete", denied, trust), path); alien.reason != "keeps the server out ("+denied.Error()+")" || alien.restore {
		t.Errorf("a file the server is denied is refused as %+v, want it moved out", alien)
	}
	folder := filepath.Join(dir, "folder")
	if alien := directories_test_alien(t, directories_failure(top, "folder", folder, "open", denied, trust), folder); alien.reason != "keeps the server out ("+denied.Error()+")" {
		t.Errorf("a directory the server is denied is refused as %+v, want it moved out", alien)
	}
	// A full volume says so.
	if err := directories_failure(top, "new", filepath.Join(dir, "new"), "create", windows.ERROR_DISK_FULL, trust); err == nil || !strings.HasPrefix(err.Error(), "could not create "+filepath.Join(dir, "new")+", since its volume is full") {
		t.Errorf("a full volume: %v, want it said", err)
	}
	if err := directories_failure(top, "missing", filepath.Join(dir, "missing"), "delete", denied, trust); err == nil || err.Error() != directories_occupied(filepath.Join(dir, "missing"), denied).Error() {
		t.Errorf("an entry gone: %v, want it refused as held", err)
	}
	if err := directories_failure(top, "planted", path, "delete", windows.ERROR_SHARING_VIOLATION, trust); err == nil || err.Error() != directories_occupied(path, windows.ERROR_SHARING_VIOLATION).Error() {
		t.Errorf("a sharing violation: %v, want it refused as held", err)
	}
	for _, status := range []windows.NTStatus{windows.STATUS_DELETE_PENDING, windows.STATUS_CANNOT_DELETE} {
		if err := directories_failure(top, "planted", path, "delete", directories_status{status}, trust); err == nil || !strings.Contains(err.Error(), "another process holds it open") {
			t.Errorf("status 0x%08x: %v, want it refused as held", uint32(status), err)
		}
	}
	// The directory a lock keeps is never removed for a denial: its own open
	// says how to run the server.
	if err := directories_hint(directories_opening(dir, denied)); err == nil || !strings.HasSuffix(err.Error(), "; run it elevated, or as the service") || strings.Contains(err.Error(), "rmdir") {
		t.Errorf("a denied open of the directory itself: %v, want how to run the server", err)
	}
	target := filepath.Join(directories_test_temporary(t), "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := directories_test_route(target, filepath.Join(dir, "linked")); err != nil {
		t.Skipf("a junction cannot be made here: %v", err)
	}
	if alien := directories_test_alien(t, directories_failure(directories_test_open(t, dir), "linked", filepath.Join(dir, "linked"), "delete", windows.ERROR_DIR_NOT_EMPTY, trust), filepath.Join(dir, "linked")); alien.reason != "is a reparse point (a junction or link)" {
		t.Errorf("a junction not empty is refused as %+v, want it moved out as itself", alien)
	}
}
