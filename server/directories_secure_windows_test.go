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
	_, rules, err := directories_parse(descriptor)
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
	creator, err := directories_creator()
	if err != nil {
		t.Fatal(err)
	}
	accounts = append(accounts, directories_test_user(t))
	if directories_test_wine() {
		accounts = append(accounts, directories_test_everyone)
	}
	return directories_trusting(accounts, creator)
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
	if directories_first(locked) || directories_marked(locked) {
		t.Errorf("the lock's own DACL is taken for a first lock, or an unfinished one")
	}
	// The unfinished lock reads as a deny of everything to the NULL SID, on
	// the directory alone, ahead of the lock's own entries.
	pending := directories_fixture(ini_directory, directories_test_system, directories_test_parse(t, directories_unfinished(account))...)
	pending.protected = true
	if want := append([]directories_rule{{kind: 1, mask: directories_test_full, identity: "S-1-0-0"}}, directories_test_expected(account)...); !slices.Equal(pending.rules, want) {
		t.Errorf("the unfinished lock reads as %+v, want %+v", pending.rules, want)
	}
	if directories_locked(pending, directories_test_target(t, account)) || !directories_first(pending) || !directories_marked(pending) {
		t.Errorf("the unfinished lock is taken for the lock, or not for a first lock")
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
	sub, made, err := directories_make(top, "sub", directories_reading|windows.FILE_LIST_DIRECTORY)
	if err != nil || !made {
		t.Fatalf("make sub: made %v, %v", made, err)
	}
	defer windows.CloseHandle(sub)
	again, made, err := directories_make(top, "sub", directories_reading)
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
	if err := directories_keep(top, dir); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keep, []byte("kept"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := directories_keep(top, dir); err != nil {
		t.Errorf("the marker made again: %v", err)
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

// A first lock puts every entry aside and moves each into a new object of its
// own name: what a handle opened before it reads, and what it writes, is the
// old object's, never what the server reads or writes later. Contents, times
// and attributes are kept, and nothing is left aside.
func TestDirectoriesReplacementGivesEveryEntryANewObject(t *testing.T) {
	dir := t.TempDir()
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
	if err := directories_aside(directories_test_open(t, dir), dir); err != nil {
		t.Fatalf("put aside: %v", err)
	}
	want := []string{"db" + directories_suffix, "empty" + directories_suffix, "readonly.txt" + directories_suffix, "top.txt" + directories_suffix}
	if names := directories_test_names(t, dir); !slices.Equal(names, want) {
		t.Errorf("after putting aside %s holds %q, want %q", dir, names, want)
	}
	if err := directories_keep(directories_test_open(t, dir), dir); err != nil {
		t.Fatal(err)
	}
	if err := directories_recover(directories_test_open(t, dir), dir, trust); err != nil {
		t.Fatalf("replace: %v", err)
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{directories_marker, "db", "empty", "readonly.txt", "top.txt"}) {
		t.Errorf("after the replacement %s holds %q", dir, names)
	}
	if names := directories_test_names(t, filepath.Join(dir, "empty")); len(names) != 0 {
		t.Errorf("the empty directory holds %q", names)
	}
	for path, content := range files {
		directories_test_file(t, path, content)
		if directories_test_identity(t, path) == identities[path] {
			t.Errorf("%s is the object it was before the lock", path)
		}
	}
	if information, err := os.Stat(settings); err != nil || !information.ModTime().Equal(old) {
		t.Errorf("the copy's time is %v (%v), want %v", information.ModTime(), err, old)
	}
	if information, err := os.Stat(filepath.Join(dir, "readonly.txt")); err != nil || information.Mode().Perm()&0o200 != 0 {
		t.Errorf("the copy of a read-only file is not read-only: %v (%v)", information.Mode(), err)
	}
	// What the handle from before writes reaches only the old object.
	var count uint32
	if err := windows.WriteFile(held, []byte("planted"), &count, nil); err != nil {
		t.Fatal(err)
	}
	directories_test_file(t, settings, "settings")
	if _, err := windows.Seek(held, 0, 0); err != nil {
		t.Fatal(err)
	}
	buffer := make([]byte, 32)
	if err := windows.ReadFile(held, buffer, &count, nil); err != nil || string(buffer[:count]) != "planteds" {
		t.Errorf("the handle from before reads %q (%v), want what it wrote over the old object's", buffer[:count], err)
	}
	if err := directories_tree(directories_test_open(t, dir), dir, trust); err != nil {
		t.Errorf("the replaced tree is refused: %v", err)
	}
	// Run again on every start, it finds nothing to replace.
	before := directories_test_identity(t, settings)
	if err := directories_recover(directories_test_open(t, dir), dir, trust); err != nil || directories_test_identity(t, settings) != before {
		t.Errorf("a start with nothing put aside replaced something (%v)", err)
	}
}

// A crash during a replacement leaves entries put aside: the next start moves
// each into its own name, made if it is missing, copying again a file whose
// copy was not known to be whole, and keeping what was moved already. An
// entry named only the suffix was not put aside, and a counterpart of the
// wrong kind is refused, nothing moved into it.
func TestDirectoriesRecoverFinishesAnInterruptedReplacement(t *testing.T) {
	dir := t.TempDir()
	for path, content := range map[string]string{
		filepath.Join("db"+directories_suffix, "a.txt"):    "a",
		filepath.Join("db"+directories_suffix, "b.txt"):    "b, whole",
		filepath.Join("db", "b.txt"):                       "b, p",
		filepath.Join("db", "c.txt"):                       "c",
		"top.txt" + directories_suffix:                     "top, whole",
		"top.txt":                                          "to",
		filepath.Join("logs"+directories_suffix, "x.log"):  "log",
		filepath.Join(directories_suffix, "unrelated.txt"): "unrelated",
	} {
		path = filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	trust := directories_test_trust(t)
	if err := directories_recover(directories_test_open(t, dir), dir, trust); err != nil {
		t.Fatalf("recover: %v", err)
	}
	for path, content := range map[string]string{
		filepath.Join("db", "a.txt"):                       "a",
		filepath.Join("db", "b.txt"):                       "b, whole",
		filepath.Join("db", "c.txt"):                       "c",
		"top.txt":                                          "top, whole",
		filepath.Join("logs", "x.log"):                     "log",
		filepath.Join(directories_suffix, "unrelated.txt"): "unrelated",
	} {
		directories_test_file(t, filepath.Join(dir, path), content)
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{"db", "logs", "top.txt", directories_suffix}) {
		t.Errorf("after recovering %s holds %q", dir, names)
	}

	// A directory put aside whose name is now a file's, and a file put aside
	// whose name is now a directory's.
	for _, path := range []string{filepath.Join("folder"+directories_suffix, "inside.txt"), "folder", filepath.Join("file", "inside.txt"), "file" + directories_suffix} {
		path = filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	err := directories_recover(directories_test_open(t, dir), dir, trust)
	if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "file")+" is a directory") && !strings.Contains(err.Error(), filepath.Join(dir, "folder")+" is not a directory") {
		t.Errorf("a counterpart of the wrong kind: %v, want it refused", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "folder"+directories_suffix, "inside.txt")); err != nil {
		t.Errorf("what was put aside was lost: %v", err)
	}
}

// A start that finds the lock unfinished replaces everything again, after
// first finishing the entry the crash interrupted: put aside at once, that
// entry's new name would be the one it was left under, and refused.
func TestDirectoriesRedoFinishesWhatACrashLeftFirst(t *testing.T) {
	dir := directories_test_temporary(t)
	for path, content := range map[string]string{
		filepath.Join("db"+directories_suffix, "a.txt"): "a",
		filepath.Join("db", "b.txt"):                    "b",
		"top.txt":                                       "top",
	} {
		path = filepath.Join(dir, path)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	trust := directories_test_trust(t)
	if err := directories_aside(directories_test_open(t, dir), dir); err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "db")+" and "+filepath.Join(dir, "db"+directories_suffix)+" are both there") {
		t.Errorf("putting aside beside what a crash left: %v, want a refusal", err)
	}
	if err := os.Rename(filepath.Join(dir, "top.txt"+directories_suffix), filepath.Join(dir, "top.txt")); err != nil && !errors.Is(err, fs.ErrNotExist) {
		t.Fatal(err)
	}
	before := directories_test_identity(t, filepath.Join(dir, "top.txt"))
	for _, step := range []func() error{
		func() error { return directories_recover(directories_test_open(t, dir), dir, trust) },
		func() error { return directories_aside(directories_test_open(t, dir), dir) },
		func() error { return directories_recover(directories_test_open(t, dir), dir, trust) },
	} {
		if err := step(); err != nil {
			t.Fatalf("redo: %v", err)
		}
	}
	directories_test_file(t, filepath.Join(dir, "db", "a.txt"), "a")
	directories_test_file(t, filepath.Join(dir, "db", "b.txt"), "b")
	directories_test_file(t, filepath.Join(dir, "top.txt"), "top")
	if directories_test_identity(t, filepath.Join(dir, "top.txt")) == before {
		t.Errorf("an entry the interrupted replacement had not reached kept its object")
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{"db", "top.txt"}) {
		t.Errorf("after the redo %s holds %q", dir, names)
	}
}

// Nothing is moved that the rules refuse: what another account owns is never
// given the server's ownership by a copy, and stays where it was found.
func TestDirectoriesRecoverRefusesWhatItDoesNotTrust(t *testing.T) {
	dir := t.TempDir()
	planted := filepath.Join(dir, "db"+directories_suffix, "planted.db")
	if err := os.MkdirAll(filepath.Dir(planted), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(planted, []byte("planted"), 0o644); err != nil {
		t.Fatal(err)
	}
	top := directories_test_open(t, dir)
	if object, err := directories_read(top, "db"+directories_suffix, directories_trusting(nil, "")); err != nil {
		t.Fatal(err)
	} else if directories_trusted(object.owner, nil) {
		t.Skipf("what this process makes is owned by %s, an owner the server trusts", object.owner)
	}
	err := directories_recover(top, dir, directories_trusting(nil, ""))
	if err == nil || !strings.Contains(err.Error(), filepath.Join(dir, "db"+directories_suffix)+" is owned by ") {
		t.Fatalf("an entry put aside that this process's account owns, trusting no account: %v, want it refused", err)
	}
	directories_test_file(t, planted, "planted")
	if _, err := os.Lstat(filepath.Join(dir, "db", "planted.db")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("what was refused was copied: %v", err)
	}
}

// directories_test_dacl gives dir the DACL descriptor, an SDDL string, by name.
func directories_test_dacl(t *testing.T, dir, descriptor string) {
	t.Helper()
	dacl, _, err := directories_parse(descriptor)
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
	_, target, err := directories_parse(directories_descriptor(accounts...))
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
	object, err := directories_examine(handle, directories_trusting(accounts, ""))
	if err != nil {
		t.Fatal(err)
	}
	if !directories_locked(object, target) {
		t.Errorf("%s carries %+v, not the lock's DACL", dir, object.rules)
	}
}

// The first lock of a directory never locked, whose DACL still takes entries
// from its parent's, replaces what it holds, makes the marker and ends with
// the lock's own DACL; a later start finds it locked and replaces nothing; one
// that finds the unfinished lock a crash left replaces it all again; and a
// re-lock of a protected DACL that is not the lock's, an earlier release's,
// changes only the DACL. The cache's first lock clears it instead. This needs
// Windows's own access control lists.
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
	before := directories_test_identity(t, settings)
	protected, err := directories_secure(dir, directories_replace, nil)
	if err != nil && (strings.Contains(err.Error(), " lets ") || strings.Contains(err.Error(), " is owned by ")) && !strings.HasPrefix(err.Error(), dir) {
		t.Skipf("this computer's access control lists refuse the way to its temporary directory: %v", err)
	}
	if err != nil || !protected {
		t.Fatalf("the first lock: %v, %v", protected, err)
	}
	directories_test_file(t, settings, "settings")
	after := directories_test_identity(t, settings)
	if after == before {
		t.Errorf("the first lock kept %s's object", settings)
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{directories_marker, "db"}) {
		t.Errorf("after the first lock %s holds %q", dir, names)
	}
	directories_test_locked(t, dir)
	if _, err := directories_secure(dir, directories_replace, nil); err != nil {
		t.Fatalf("the next start: %v", err)
	}
	if directories_test_identity(t, settings) != after {
		t.Errorf("a start after the first lock replaced %s again", settings)
	}
	// A crash left the unfinished lock, laid down for whichever accounts that
	// start named.
	directories_test_dacl(t, dir, directories_unfinished(user))
	if _, err := directories_secure(dir, directories_replace, nil); err != nil {
		t.Fatalf("the start after an unfinished lock: %v", err)
	}
	if directories_test_identity(t, settings) == after {
		t.Errorf("a start that found the lock unfinished did not replace %s", settings)
	}
	directories_test_file(t, settings, "settings")
	directories_test_locked(t, dir)
	// An earlier release's lock, SYSTEM's and the Administrators group's
	// alone, protected, with an entry an administrator's Explorer added: the
	// lock's own DACL goes on, and nothing is replaced.
	directories_test_dacl(t, dir, "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;"+user+")")
	again := directories_test_identity(t, settings)
	if _, err := directories_secure(dir, directories_replace, nil); err != nil {
		t.Fatalf("the re-lock: %v", err)
	}
	if directories_test_identity(t, settings) != again {
		t.Errorf("a re-lock replaced %s", settings)
	}
	directories_test_locked(t, dir)

	// The cache's first lock deletes what it holds but the marker.
	cache := filepath.Join(directories_test_temporary(t), "cache")
	if err := os.MkdirAll(filepath.Join(cache, "apps", "nested"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cache, "apps", "nested", "fetched"), []byte("fetched"), 0o444); err != nil {
		t.Fatal(err)
	}
	if _, err := directories_secure(cache, directories_clear, nil); err != nil {
		t.Fatalf("the cache's first lock: %v", err)
	}
	if names := directories_test_names(t, cache); !slices.Equal(names, []string{directories_marker}) {
		t.Errorf("after the cache's first lock it holds %q", names)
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
	if _, err := directories_secure(within, directories_within, nil); err != nil {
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
	dacl, _, err := directories_parse(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	if err := windows.SetNamedSecurityInfo(dir, windows.SE_FILE_OBJECT, windows.DACL_SECURITY_INFORMATION|windows.UNPROTECTED_DACL_SECURITY_INFORMATION, nil, nil, dacl, nil); err != nil {
		t.Fatal(err)
	}
}

// A protected DACL with full control for an account the server does not
// trust, as Explorer's "Continue" leaves for an administrator's own account,
// is re-locked: not refused, nothing beneath copied, the entry gone. The same
// entry in a DACL that still takes entries from its parent's, a directory never
// locked, is refused. This needs Windows's own access control lists.
func TestDirectoriesSecureRelocksWhatAnAdministratorOpened(t *testing.T) {
	if directories_test_wine() {
		t.Skip("wine keeps no DACL a test sets, so no DACL can grant another account anything")
	}
	stranger := "S-1-5-21-1004336348-1177238915-682003330-1002"
	user := directories_test_user(t)
	for _, protected := range []bool{true, false} {
		dir := filepath.Join(directories_test_temporary(t), "data")
		settings := filepath.Join(dir, "db", "settings.db")
		if err := os.MkdirAll(filepath.Dir(settings), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(settings, []byte("settings"), 0o644); err != nil {
			t.Fatal(err)
		}
		entries := "(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;FA;;;" + user + ")(A;OICI;FA;;;" + stranger + ")"
		if protected {
			directories_test_dacl(t, dir, "D:PAI"+entries)
		} else {
			directories_test_unprotected(t, dir, "D:AI"+entries)
		}
		before := directories_test_identity(t, settings)
		_, err := directories_secure(dir, directories_replace, nil)
		if err != nil && (strings.Contains(err.Error(), " lets ") || strings.Contains(err.Error(), " is owned by ")) && !strings.HasPrefix(err.Error(), dir+" ") {
			t.Skipf("this computer's access control lists refuse the way to its temporary directory: %v", err)
		}
		if !protected {
			// An elevated run trusts not this account's own entry, which comes
			// first, and is refused for it instead.
			if err == nil || !strings.HasPrefix(err.Error(), dir+" lets ") || !strings.Contains(err.Error(), " delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER)") {
				t.Errorf("a directory never locked that another account may move: %v, want it refused", err)
			}
			if directories_test_identity(t, settings) != before {
				t.Errorf("the refused lock replaced %s", settings)
			}
			continue
		}
		if err != nil {
			t.Fatalf("the re-lock of a DACL an administrator opened: %v", err)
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
	if err := directories_tree(directories_test_open(t, locked), locked, trust); err != nil {
		t.Fatalf("the tree before the move is refused: %v", err)
	}
	if err := os.Rename(filepath.Join(elsewhere, "moved.txt"), filepath.Join(below, "moved.txt")); err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(below, "moved.txt")
	err := directories_tree(directories_test_open(t, locked), locked, trust)
	if err == nil || !strings.HasPrefix(err.Error(), moved+" lets ") || !strings.Contains(err.Error(), "(S-1-5-11) write to it (FILE_WRITE_DATA)") || !strings.Contains(err.Error(), `icacls "`+moved+`" /reset`) {
		t.Errorf("a file moved in that Authenticated Users may change: %v, want it refused", err)
	}
}

// The cache's first lock deletes everything in it but the marker, through
// handles: files, read-only ones included, directories at any depth after
// what is in them, and an entry named the suffix.
func TestDirectoriesEmptyClearsAllButTheMarker(t *testing.T) {
	dir := t.TempDir()
	for path, content := range map[string]string{
		filepath.Join("apps", "one", "deep", "file.txt"): "deep",
		filepath.Join("apps", "two.txt"):                 "two",
		"top.txt":                                        "top",
		"readonly.txt":                                   "readonly",
		directories_suffix:                               "suffix",
		"db" + directories_suffix:                        "leftover",
		directories_marker:                               "",
	} {
		path = filepath.Join(dir, path)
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
	if err := os.Chmod(filepath.Join(dir, "readonly.txt"), 0o444); err != nil {
		t.Fatal(err)
	}
	if err := directories_empty(directories_test_open(t, dir), dir); err != nil {
		t.Fatalf("clear: %v", err)
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{directories_marker}) {
		t.Errorf("after clearing %s holds %q", dir, names)
	}
	// Run again, as a start after an interrupted clear does, it finds nothing.
	if err := directories_empty(directories_test_open(t, dir), dir); err != nil {
		t.Errorf("clearing what is clear: %v", err)
	}
}

// An entry named the suffix alone was never put aside: a first lock replaces
// it like any other, and gives it back its name. Each step lists through a
// handle of its own, as wine needs (directories_test_open).
func TestDirectoriesReplacementReplacesAnEntryNamedTheSuffix(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, directories_suffix)
	if err := os.WriteFile(path, []byte("named so"), 0o644); err != nil {
		t.Fatal(err)
	}
	before := directories_test_identity(t, path)
	trust := directories_test_trust(t)
	for _, step := range []func() error{
		func() error { return directories_recover(directories_test_open(t, dir), dir, trust) },
		func() error { return directories_aside(directories_test_open(t, dir), dir) },
		func() error { return directories_recover(directories_test_open(t, dir), dir, trust) },
	} {
		if err := step(); err != nil {
			t.Fatalf("replace: %v", err)
		}
	}
	directories_test_file(t, path, "named so")
	if directories_test_identity(t, path) == before {
		t.Errorf("%s is the object it was before the lock", path)
	}
	if names := directories_test_names(t, dir); !slices.Equal(names, []string{directories_suffix}) {
		t.Errorf("after the replacement %s holds %q", dir, names)
	}
}

// A junction on an empty directory, which a handle from before the lock could
// have set, is deleted as itself and an empty directory made in its place;
// one that holds entries of its own, or any other reparse point, is refused
// and kept.
func TestDirectoriesReplacementDeletesOnlyAnEmptyJunction(t *testing.T) {
	dir := directories_test_temporary(t)
	target := filepath.Join(directories_test_temporary(t), "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "kept.txt"), []byte("kept"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, "db"+directories_suffix), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := directories_test_route(target, filepath.Join(dir, "db"+directories_suffix, "linked")); err != nil {
		t.Skipf("a junction cannot be made here: %v", err)
	}
	if err := directories_recover(directories_test_open(t, dir), dir, directories_test_trust(t)); err != nil {
		t.Fatalf("replace: %v", err)
	}
	information, err := os.Lstat(filepath.Join(dir, "db", "linked"))
	if err != nil || !information.IsDir() || information.Mode()&os.ModeIrregular != 0 || information.Mode()&os.ModeSymlink != 0 {
		t.Errorf("the junction was not replaced by an empty directory: %v (%v)", information, err)
	}
	if names := directories_test_names(t, filepath.Join(dir, "db", "linked")); len(names) != 0 {
		t.Errorf("the junction's replacement holds %q", names)
	}
	directories_test_file(t, filepath.Join(target, "kept.txt"), "kept")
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
// the owner of what it makes.
func TestDirectoriesCreatorOwnsWhatTheServerMakes(t *testing.T) {
	creator, err := directories_creator()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := windows.StringToSid(creator); err != nil {
		t.Fatalf("the token's owner %q is not a SID: %v", creator, err)
	}
	dir := t.TempDir()
	if err := directories_keep(directories_test_open(t, dir), dir); err != nil {
		t.Fatal(err)
	}
	object, err := directories_read(directories_test_open(t, dir), directories_marker, directories_test_trust(t))
	if err != nil {
		t.Fatal(err)
	}
	if !directories_test_wine() && object.owner != creator {
		t.Errorf("the marker is owned by %s, not the token's owner %s", object.owner, creator)
	}
	_, trust, err := directories_present()
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(trust.owners, creator) {
		t.Errorf("the checks trust owners %q without the token's owner %s", trust.owners, creator)
	}
	for _, account := range trust.accounts {
		if !slices.Contains(trust.owners, account) {
			t.Errorf("the checks trust %s in an entry but not as an owner", account)
		}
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
	trust := directories_trusting(append(accounts, user), "")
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
	if err == nil || err.Error() != key+" holds a private key and lets "+reader+` read it; copy it into the data directory and delete the original, since a file moved there keeps the permissions it has now, or move it there and then reset its permissions from an elevated command prompt with: icacls "<its new path>" /reset` {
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
