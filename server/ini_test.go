// Mochi server: the Windows configuration file is made from the installer's
// default only when there is none, whole or not at all, so no upgrade replaces
// the operator's and no crash leaves part of one, and neither file is read
// when another account may have planted it or may change it.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

// ini_trusting is ini_check for a file it accepts: a missing file is
// fs.ErrNotExist, and any other is not refused.
func ini_trusting(path string) error {
	_, err := os.Lstat(path)
	return err
}

// ini_open is ini_folder for a directory it accepts.
func ini_open(_ string) error { return nil }

// ini_absent fails t when path exists.
func ini_absent(t *testing.T, path, what string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Errorf("%s: %s was left behind (%v)", what, filepath.Base(path), err)
	}
}

// ini_swept fails t when the directory holding path, mochi.conf, holds a file
// at a name ini_create writes its copy under (ini_temporary).
func ini_swept(t *testing.T, path, what string) {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if ini_temporary(path, entry.Name()) {
			t.Errorf("%s: %s was left behind", what, entry.Name())
		}
	}
}

func TestIniCreateCopiesTheDefaultWhenThereIsNoConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("[web]\nport = 80\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ini_create(path, ini_open, ini_trusting); err != nil {
		t.Fatalf("first start: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "[web]\nport = 80\n" {
		t.Errorf("first start: configuration is %q (%v), want the default", got, err)
	}
	ini_swept(t, path, "first start")
}

// A configuration copied in or restored keeps its old dates, so Windows
// Installer took it for unedited; the server never writes over one, whatever
// its dates, and a newer default changes nothing. The default is not copied,
// so it is not checked: one planted beside a configuration stops nothing.
func TestIniCreateKeepsAnExistingConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("default"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("restored"), 0o644); err != nil {
		t.Fatal(err)
	}
	old := time.Date(2020, 1, 2, 3, 4, 5, 0, time.UTC)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatal(err)
	}
	checked := []string{}
	check := func(path string) error {
		checked = append(checked, path)
		return errors.New("refused")
	}
	if err := ini_create(path, ini_open, check); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "restored" {
		t.Errorf("upgrade: configuration is %q (%v), want the operator's", got, err)
	}
	if len(checked) > 0 {
		t.Errorf("upgrade: checked %q, which is not copied", checked)
	}
}

// Without a default there is nothing to copy, and no empty file is left to
// load as a configuration nobody wrote: checking the path reports it missing.
func TestIniCreateLeavesNothingWithoutADefault(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := ini_create(path, ini_open, ini_trusting); err != nil {
		t.Fatalf("no default: %v", err)
	}
	ini_absent(t, path, "no default")
	ini_swept(t, path, "no default")
}

// Any local account may create mochi.conf.default before the installer writes
// it, so the default is checked before it is copied: a refused one stops the
// server, leaving no configuration behind, and what is copied is what was
// there once the check had passed.
func TestIniCreateChecksTheDefaultBeforeCopyingIt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("planted"), 0o644); err != nil {
		t.Fatal(err)
	}
	refusal := errors.New(path + ".default is owned by HOST\\mallory")
	checked := []string{}
	check := func(name string) error {
		checked = append(checked, name)
		return refusal
	}
	if err := ini_create(path, ini_open, check); !errors.Is(err, refusal) {
		t.Errorf("a refused default: err = %v, want the refusal", err)
	}
	if len(checked) != 1 || checked[0] != path+".default" {
		t.Errorf("checked %q, want the default once", checked)
	}
	ini_absent(t, path, "a refused default")
	ini_swept(t, path, "a refused default")

	// The check runs before the read: what it saw is what is copied.
	check = func(name string) error {
		return os.WriteFile(name, []byte("checked"), 0o644)
	}
	if err := ini_create(path, ini_open, check); err != nil {
		t.Fatalf("an accepted default: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "checked" {
		t.Errorf("the configuration is %q (%v), want the default as it was checked", got, err)
	}
}

// A default the check finds missing is not read even if one appears after,
// since any local account may create it then.
func TestIniCreateReadsNoDefaultTheCheckFoundMissing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("planted"), 0o644); err != nil {
		t.Fatal(err)
	}
	check := func(name string) error {
		return fmt.Errorf("read %s: %w", name, fs.ErrNotExist)
	}
	if err := ini_create(path, ini_open, check); err != nil {
		t.Fatalf("a missing default: %v", err)
	}
	if got, err := os.ReadFile(path); !os.IsNotExist(err) {
		t.Errorf("a default the check found missing was copied: %q (%v)", got, err)
	}
	ini_swept(t, path, "a missing default")
}

// The way to the configuration's directory is judged before anything in it
// is opened by name: a refusal stops the server with nothing created, read,
// checked or removed there.
func TestIniCreateWalksToTheDirectoryFirst(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("default"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".temporary", []byte("stray"), 0o644); err != nil {
		t.Fatal(err)
	}
	refusal := errors.New(`C:\ProgramData lets S-1-5-32-545 delete what is in it (FILE_DELETE_CHILD)`)
	walked := []string{}
	folder := func(name string) error {
		walked = append(walked, name)
		return refusal
	}
	checked := 0
	check := func(name string) error {
		checked++
		return ini_trusting(name)
	}
	if err := ini_create(path, folder, check); !errors.Is(err, refusal) {
		t.Errorf("a refused directory: err = %v, want the refusal", err)
	}
	if len(walked) != 1 || walked[0] != path {
		t.Errorf("walked %q, want the configuration's path once", walked)
	}
	if checked != 0 {
		t.Errorf("a refused directory: the default was checked %d times", checked)
	}
	ini_absent(t, path, "a refused directory")
	if got, err := os.ReadFile(path + ".temporary"); err != nil || string(got) != "stray" {
		t.Errorf("a refused directory: the file there was touched: %q (%v)", got, err)
	}
}

// A start interrupted before the link leaves the temporary file, and one
// interrupted after it leaves it as a second name of the configuration, which
// ini_check would refuse; the next start removes it by its exact name either
// way, and nothing else.
func TestIniCreateRemovesAStrayTemporaryFile(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("default"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".temporary", []byte("[web]\nport"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".temporary-ABCDEFGHIJKLMNOP", []byte("[web]\nport"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".temporary.old", []byte("other"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ini_create(path, ini_open, ini_trusting); err != nil {
		t.Fatalf("after an interrupted start: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "default" {
		t.Errorf("after an interrupted start: configuration is %q (%v), want the default", got, err)
	}
	ini_swept(t, path, "after an interrupted start")
	if _, err := os.Lstat(path + ".temporary.old"); err != nil {
		t.Errorf("a file of another name was removed: %v", err)
	}

	// Interrupted after the link: the configuration is whole, and kept.
	if err := os.Link(path, path+".temporary"); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".default", []byte("newer"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ini_create(path, ini_open, ini_trusting); err != nil {
		t.Fatalf("after a start interrupted after the link: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "default" {
		t.Errorf("after a start interrupted after the link: configuration is %q (%v), want the one made", got, err)
	}
	ini_swept(t, path, "after a start interrupted after the link")
}

// Any local account may make an entry at a name the server could be known to
// write, such as a directory with something in it, which cannot be removed:
// the copy is written under a random name of its own, created exclusively,
// so such an entry stops no first start, and is passed over where it is.
func TestIniCreateIsNotStoppedByAStrayItCannotRemove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("default"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, stray := range []string{path + ".temporary", path + ".temporary-0123456789abcdef"} {
		if err := os.MkdirAll(filepath.Join(stray, "planted"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := ini_create(path, ini_open, ini_trusting); err != nil {
		t.Fatalf("THE POINT: no configuration and a stray that cannot be removed: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "default" {
		t.Errorf("THE POINT: no configuration and a stray that cannot be removed: configuration is %q (%v), want the default", got, err)
	}
	for _, stray := range []string{path + ".temporary", path + ".temporary-0123456789abcdef"} {
		if _, err := os.Stat(filepath.Join(stray, "planted")); err != nil {
			t.Errorf("a stray directory was touched: %v", err)
		}
	}
	if err := os.WriteFile(path, []byte("operator"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ini_create(path, ini_open, ini_trusting); err != nil {
		t.Errorf("a configuration and a stray that cannot be removed: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "operator" {
		t.Errorf("a configuration and a stray that cannot be removed: configuration is %q (%v), want the operator's", got, err)
	}
}

// The names ini_create writes its copy under, which the next start sweeps,
// are its own: the fixed name of earlier versions, or that with sixteen
// letters and digits, whatever their case; never another name beside it.
func TestIniTemporaryNamesOnlyItsOwn(t *testing.T) {
	path := filepath.Join("C:", "ProgramData", "Mochi", "mochi.conf")
	for name, want := range map[string]bool{
		"mochi.conf.temporary":                   true,
		"MOCHI.CONF.TEMPORARY":                   true,
		"mochi.conf.temporary-0123456789abcdef":  true,
		"mochi.conf.temporary-ABCDEFGHIJKLMNOP":  true,
		"mochi.conf.temporary-0123456789abcde":   false,
		"mochi.conf.temporary-0123456789abcdef0": false,
		"mochi.conf.temporary-0123456789abcde!":  false,
		"mochi.conf.temporary.old":               false,
		"mochi.conf":                             false,
		"mochi.conf.default":                     false,
		"other.conf.temporary":                   false,
	} {
		if got := ini_temporary(path, name); got != want {
			t.Errorf("ini_temporary(%q) = %v, want %v", name, got, want)
		}
	}
	if name := filepath.Base(path + ".temporary-" + random_alphanumeric(16)); !ini_temporary(path, name) {
		t.Errorf("ini_temporary does not name what ini_create writes, %q", name)
	}
}

// Pinned at source level: a crash cannot be staged here. The copy is on disk
// before it is put in place, so a crash after that leaves the whole
// configuration, never a name for data not yet written; and it is put in
// place without replacing a file there: moved on Windows, written through,
// and linked then removed elsewhere.
func TestIniCreateSyncsTheCopyBeforeLinkingIt(t *testing.T) {
	source, err := os.ReadFile("ini.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func ini_write(")
	if !strings.Contains(body, "os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)") || !strings.Contains(body, "err = file.Sync()") {
		t.Errorf("ini_write does not create its file exclusively and sync it:\n%s", body)
	}
	body = static_function_source(t, string(source), "func ini_create(")
	named := strings.Index(body, "temporary := path + \".temporary-\" + random_alphanumeric(16)")
	write := strings.Index(body, "if err := ini_write(temporary, source); err != nil {")
	place := strings.Index(body, "err = ini_place(temporary, path)")
	if named < 0 || write < named || place < write || strings.Contains(body, "os.Rename(") || strings.Contains(body, "os.Link(") {
		t.Errorf("ini_create does not put the synced copy, at a random name, in place without replacing a file there: named@%d write@%d place@%d", named, write, place)
	}
	// Strays are swept, and a pending move beside the configuration refuses
	// the start, before a configuration is made from the default; nothing
	// fails the start for a stray it cannot remove.
	swept := strings.Index(body, "ini_strays(path)")
	pending := strings.Index(body, "if err := ini_pending(path); err != nil {\n\t\treturn err\n\t}")
	checked := strings.Index(body, "err := check(path + \".default\")")
	if swept < 0 || pending < swept || checked < pending || strings.Contains(body, "return stray") {
		t.Errorf("ini_create does not sweep, then refuse a pending move, before it reads the default: swept@%d pending@%d checked@%d", swept, pending, checked)
	}
	source, err = os.ReadFile("ini_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body = static_function_source(t, string(source), "func ini_place(")
	if !strings.Contains(body, "windows.MoveFileEx(from, to, windows.MOVEFILE_WRITE_THROUGH)") || strings.Contains(body, "REPLACE_EXISTING") || strings.Contains(body, "os.Link(") {
		t.Errorf("ini_place on Windows does not move the copy into place, written through, without replacing a file there:\n%s", body)
	}
	body = static_function_source(t, directories_test_other(t), "func ini_place(")
	link := strings.Index(body, "if err := os.Link(temporary, path); err != nil {")
	if link < 0 || strings.Index(body, "return os.Remove(temporary)") < link {
		t.Errorf("ini_place off Windows does not link the copy into place, then remove the temporary name:\n%s", body)
	}
	// On Windows a stray is removed only when it is a regular file of one
	// name the server's accounts own, judged and deleted through one handle
	// opened relative to the walked directory; and a move an earlier start
	// made beside mochi.conf but did not name refuses the start, named as
	// ini_judged names it, before a default configuration is made over it.
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body = static_function_source(t, string(source), "func ini_strays(")
	opened := strings.Index(body, "stray, err := directories_relative(handle, entry.name, directories_reading|windows.DELETE, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE)")
	judged := strings.Index(body, "object, err := directories_examine(stray, trust)\n\t\tif err == nil && object.persistent && !object.reparse() && object.attributes&(ini_directory|ini_device) == 0 && object.links == 1 && directories_trusted(object.owner, trust.owners) {\n\t\t\tdirectories_remove(stray)\n\t\t}")
	if !strings.Contains(body, "_, folder, handle, _, err := ini_walk(path, trust)") || opened < 0 || judged < opened || strings.Contains(body, "os.Remove(") {
		t.Errorf("ini_strays on Windows removes what is not the server's own regular file, or by name: opened@%d judged@%d\n%s", opened, judged, body)
	}
	body = static_function_source(t, string(source), "func ini_pending(")
	if !strings.Contains(body, "directories_recall(handle, folder, filepath.Base(absolute), trust)\n\treturn directories_announced(nil, trust)") {
		t.Errorf("THE POINT: ini_pending does not name a pending move beside mochi.conf:\n%s", body)
	}
}

// A configuration that appears while the default is copied, the operator's or
// another account's, is never replaced: it is kept, for ini_check to judge,
// and the copy is removed.
func TestIniCreateKeepsAConfigurationMadeMeanwhile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("default"), 0o644); err != nil {
		t.Fatal(err)
	}
	check := func(name string) error {
		if err := os.WriteFile(path, []byte("meanwhile"), 0o644); err != nil {
			return err
		}
		return ini_trusting(name)
	}
	if err := ini_create(path, ini_open, check); err != nil {
		t.Fatalf("a configuration made meanwhile: %v", err)
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "meanwhile" {
		t.Errorf("a configuration made meanwhile is %q (%v), want it kept", got, err)
	}
	ini_swept(t, path, "a configuration made meanwhile")
}

// The installer's path is recognised however the operator spells it with -f:
// Windows names files without regard to case, and a path may take another
// route to the same file, as an 8.3 short name does; on Windows, through the
// final name of the file's directory before the file exists.
func TestIniInstalledRecognisesTheInstallersPath(t *testing.T) {
	// Named as the system names it finally: a short (8.3) name in the
	// temporary directory's path, as some Windows accounts' is, spelled out.
	directory, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	installer := filepath.Join(directory, "Mochi", "mochi.conf")
	if err := os.MkdirAll(filepath.Dir(installer), 0o755); err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(directory, "other.conf")
	if err := os.WriteFile(other, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	short := filepath.Join(directory, "MOCHI~1")
	// Relative to a directory on the same volume: a temporary directory on
	// another drive than the checkout has no relative path to it.
	t.Chdir(filepath.Join(directory, "Mochi"))
	relative := filepath.Join("..", "Mochi", "mochi.conf")
	separator := string(filepath.Separator)
	for _, c := range []struct {
		name      string
		path      string
		installed bool
	}{
		{"the installer's path", installer, true},
		{"another case", strings.ToUpper(installer), true},
		{"a path to clean", strings.Join([]string{directory, "Mochi", ".", "..", "Mochi", "", "mochi.conf"}, separator), true},
		{"a relative path", relative, true},
		{"another file", other, false},
		{"a route that does not exist", filepath.Join(short, "mochi.conf"), false},
	} {
		if got := ini_installed(c.path, installer); got != c.installed {
			t.Errorf("%s: %q installed = %v, want %v", c.name, c.path, got, c.installed)
		}
	}
	// A junction on Windows, which any account may make, and a symbolic link
	// elsewhere.
	if err := directories_test_route(filepath.Dir(installer), short); err != nil {
		t.Skipf("another route to the file cannot be made here: %v", err)
	}
	if information, err := os.Stat(short); err != nil || !information.IsDir() {
		t.Skipf("another route to the file cannot be followed here: %v", err)
	}
	route := filepath.Join(short, "mochi.conf")
	if runtime.GOOS == "windows" && !ini_installed(route, installer) {
		t.Errorf("another route to the installer's path is not recognised before the file exists")
	}
	if ini_installed(filepath.Join(short, "other.conf"), installer) {
		t.Errorf("another file's name through another route is taken for the installer's")
	}
	if err := os.WriteFile(installer, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if ini_installed(other, installer) {
		t.Errorf("another existing file is taken for the installer's")
	}
	if ini_installed(installer, "") {
		t.Errorf("a platform with no installer's path recognises one")
	}
	if !ini_installed(route, installer) {
		t.Errorf("another route to the installer's file is not recognised")
	}
}

// Any local account may create mochi.conf, or the default, while it is
// missing, so the server reads neither unless SYSTEM, TrustedInstaller, the
// Administrators group, its own account or the Mochi service's account owns
// it, and it is a regular file with one name rather
// than a link to one or anything else. A hard link has the owner of the file
// it names, which a trusted account may own and the account that made the
// link may write to. Nor is one read that another account may write to,
// append to, delete or re-permission, by an entry given or inherited, or
// delete from the directory it is in: Everyone:F inherited from a planted
// directory DACL is refused.
func TestIniRefusal(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	accounts := []string{user, service}
	path := `C:\ProgramData\Mochi\mochi.conf`
	folder := `C:\ProgramData\Mochi`
	// The server's own that another account could delete or write to is
	// moved out by the server (ini_judged) and copied back by the operator, a
	// new object.
	keeping := ", so the server moves it out, to be checked and copied back from an elevated cmd prompt, then start Mochi"
	const (
		normal   = 0x00000080 // FILE_ATTRIBUTE_NORMAL
		archive  = 0x00000020 // FILE_ATTRIBUTE_ARCHIVE
		ordinary = 0x00000001 | 0x00000002 | archive | 0x00002000
	)
	reading := []directories_rule{
		directories_allowing(directories_test_system, directories_test_full, 0x10),
		directories_allowing(directories_test_builtin, directories_test_full, 0x10),
		directories_allowing(directories_test_users, directories_test_execute, 0x10),
	}
	above := directories_fixture(ini_directory, directories_test_system,
		directories_allowing(directories_test_users, directories_test_create, 0x12),
		directories_allowing(directories_test_users, directories_test_execute, 0x13),
	)
	for _, c := range []struct {
		name       string
		attributes uint32
		links      uint32
		owner      string
		account    string
		rules      []directories_rule
		above      directories_object
		want       []string // what the refusal says; nil when accepted
	}{
		{"SYSTEM's", archive, 1, "S-1-5-18", "", reading, above, nil},
		{"Administrators'", normal, 1, "S-1-5-32-544", "", reading, above, nil},
		{"TrustedInstaller's", normal, 1, directories_test_installer, "", reading, above, nil},
		{"the server's own, read-only and hidden", ordinary, 1, user, "", reading, above, nil},
		{"the service's", archive, 1, service, "", nil, above, nil},
		{"another account's", archive, 1, other, `HOST\mallory`, reading, above, []string{path + ` is owned by HOST\mallory (` + other + `), not by SYSTEM, TrustedInstaller, the Administrators group, this server's account or the Mochi service's account, so it is not the server's`}},
		{"an unresolved owner's", archive, 1, other, "", reading, above, []string{path + " is owned by " + other + ","}},
		{"the Users group's", archive, 1, "S-1-5-32-545", "", reading, above, []string{"owned by S-1-5-32-545,"}},
		{"no one's", archive, 1, "", "", reading, above, []string{"owned by no account"}},
		{"a link SYSTEM owns", archive | ini_reparse, 1, "S-1-5-18", "", reading, above, []string{path + " is a reparse point (a junction or link), so it is not the server's"}},
		{"a junction", ini_directory | ini_reparse, 1, "", "", nil, above, []string{path + " is a reparse point"}},
		{"a directory SYSTEM owns", ini_directory, 1, "S-1-5-18", "", reading, above, []string{path + " is not a regular file, so it is not the server's"}},
		{"a device", ini_device, 1, "S-1-5-18", "", reading, above, []string{path + " is not a regular file"}},
		{"a hard link to SYSTEM's file, the server's", archive, 2, "S-1-5-18", "", reading, above, []string{path + " has other names (hard links), which share what is in it wherever they are" + keeping}},
		{"one of many names of the server's file, the server's", archive, 5, user, "", reading, above, []string{path + " has other names (hard links)"}},
		{"a hard link to another account's file", archive, 2, other, `HOST\mallory`, reading, above, []string{path + " has other names (hard links), so it is not the server's"}},
		{"Everyone:F inherited", archive, 1, "S-1-5-18", "", append(reading[:3:3], directories_allowing(directories_test_everyone, directories_test_full, 0x10)), above, []string{path + ` lets S-1-1-0 write to it (FILE_WRITE_DATA), append to it (FILE_APPEND_DATA), delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER), which a program it let open the file keeps` + keeping}},
		{"Users writing by GENERIC_WRITE", archive, 1, "S-1-5-18", "", []directories_rule{directories_allowing(directories_test_users, 0x40000000, 0)}, above, []string{"lets S-1-5-32-545 write to it (FILE_WRITE_DATA), append to it (FILE_APPEND_DATA), which a program it let open the file keeps, so the server moves it out"}},
		{"Users appending", archive, 1, "S-1-5-18", "", []directories_rule{directories_allowing(directories_test_users, 0x4, 0x10)}, above, []string{"lets S-1-5-32-545 append to it"}},
		{"Users deleting", archive, 1, "S-1-5-18", "", []directories_rule{directories_allowing(directories_test_users, 0x00010000, 0)}, above, []string{"lets S-1-5-32-545 delete it (DELETE)"}},
		{"Users re-permissioning", archive, 1, "S-1-5-18", "", []directories_rule{directories_allowing(directories_test_users, 0x00040000, 0)}, above, []string{"change its permissions (WRITE_DAC)"}},
		{"Users taking it", archive, 1, "S-1-5-18", "", []directories_rule{directories_allowing(directories_test_users, 0x00080000, 0)}, above, []string{"take ownership of it (WRITE_OWNER)"}},
		{"a directory Users may delete it from", archive, 1, "S-1-5-18", "", reading, directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_users, 0x40, 0x12)), []string{folder + " lets S-1-5-32-545 delete what is in it (FILE_DELETE_CHILD)"}},
	} {
		object := directories_fixture(c.attributes, c.owner, c.rules...)
		object.links, object.account = c.links, c.account
		err := ini_refusal(path, object, folder, c.above, accounts, accounts, true)
		if c.want == nil {
			if err != nil {
				t.Errorf("%s: refused: %v", c.name, err)
			}
			continue
		}
		if err == nil {
			t.Errorf("%s: accepted, want a refusal", c.name)
			continue
		}
		for _, want := range c.want {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: the refusal %q does not say %q", c.name, err, want)
			}
		}
		// What is not the server's at path is moved out by the server and
		// replaced by a fresh copy, never taken as the server's by a change of
		// owner or permissions (directories_alien). The server's own, the
		// operator's configuration, that another account may change or that
		// has other names, is never kept with its permissions reset, which
		// keeps a handle another account opened to write to it: the server
		// moves it out too (ini_exposed), to be copied back, a new object.
		// The directory holding it is the operator's to fix.
		var alien *directories_alien
		var exposed *ini_exposed
		own := strings.HasPrefix(c.name, "Users ") || strings.HasPrefix(c.name, "Everyone") || strings.HasSuffix(c.name, ", the server's")
		parent := strings.HasPrefix(c.name, "a directory Users")
		if moved := errors.As(err, &alien); moved == (own || parent) || errors.As(err, &exposed) != own || strings.Contains(err.Error(), "setowner") || strings.Contains(err.Error(), "/reset") {
			t.Errorf("%s: the refusal %v is moved out as not the server's %v", c.name, err, moved)
		}
	}
	unlisted := directories_fixture(archive, "S-1-5-18")
	unlisted.null = true
	var alien *directories_alien
	var exposed *ini_exposed
	// On a volume that keeps no access control lists no owner is read, and a
	// copy made there would be judged the same at the next start: the file
	// is refused where it is, naming the volume, never moved out
	// (directories_alien) nor copied back (ini_exposed), which ini_judged
	// alone acts on.
	for _, c := range []struct {
		name    string
		owner   string
		replace bool
	}{{"mochi.conf", "", true}, {"a certificate", "", false}, {"a file SYSTEM owns", "S-1-5-18", false}} {
		listless := directories_fixture(archive, c.owner)
		listless.persistent = false
		err := ini_refusal(path, listless, folder, above, accounts, accounts, c.replace)
		if err == nil || errors.As(err, &alien) || errors.As(err, &exposed) || !strings.Contains(err.Error(), path+" is on a volume that keeps no access control lists") {
			t.Errorf("THE POINT: %s on a volume without access control lists: err = %v, want it refused in place naming the volume", c.name, err)
		}
	}
	if err := ini_refusal(path, unlisted, folder, above, accounts, accounts, true); err == nil || errors.As(err, &alien) || !errors.As(err, &exposed) || err.Error() != path+" has no access control list, so every account has full control of it"+keeping {
		t.Errorf("a NULL DACL on the server's own: err = %v, want it moved out and copied back", err)
	}
	// A file [files] domains names with other names is replaced by a copy of
	// itself; one others may change, or with no list, is moved out as
	// mochi.conf is, never kept with its permissions reset, which keeps a
	// handle another account opened to write to it.
	linked := directories_fixture(archive, "S-1-5-18", reading...)
	linked.links = 2
	if err := ini_refusal(path, linked, folder, above, accounts, accounts, false); err == nil || errors.As(err, &alien) || err.Error() != path+" has other names (hard links), which share what is in it wherever they are; replace it with a copy of itself made in its directory from an elevated command prompt, which has one name, then start Mochi" {
		t.Errorf("a certificate of the server's with other names: %v, want it refused in place", err)
	}
	open := directories_fixture(archive, "S-1-5-18", directories_allowing(directories_test_users, 0x40000000, 0))
	if err := ini_refusal(path, open, folder, above, accounts, accounts, false); err == nil || errors.As(err, &alien) || !errors.As(err, &exposed) || strings.Contains(err.Error(), "/reset") {
		t.Errorf("a certificate of the server's others may change: %v, want it moved out", err)
	}
	if err := ini_refusal(path, unlisted, folder, above, accounts, accounts, false); err == nil || !errors.As(err, &exposed) {
		t.Errorf("a certificate of the server's with no list: %v, want it moved out", err)
	}
}

// mochi.conf at the installer's path that another account owns where no such
// account can make a file is replaced by renaming it aside and copying it
// back elevated, never by a configuration named with -f, which no start
// judges and which an upgrade or repair sets back; a path no command can name
// safely is said in words.
func TestIniReplacingNamesNoOtherConfiguration(t *testing.T) {
	path := `C:\ProgramData\Mochi\mochi.conf`
	aside := "mochi.conf-replaced-0123456789abcdef"
	if got := ini_replacing(path, aside); got != `rename it aside and write a new one from an elevated command prompt, which makes Administrators its owner, never over this one, with: ren "C:\ProgramData\Mochi\mochi.conf" "mochi.conf-replaced-0123456789abcdef", then: copy "C:\ProgramData\Mochi\mochi.conf-replaced-0123456789abcdef" "C:\ProgramData\Mochi\mochi.conf", and check what the copy holds` {
		t.Errorf("the replacement of mochi.conf is %q", got)
	}
	if got := ini_replacing(`C:\Mochi$(x)\mochi.conf`, aside); strings.Contains(got, `"`) || strings.Contains(got, "-f") || !strings.HasPrefix(got, "rename it aside and write a new one") {
		t.Errorf("the replacement of mochi.conf at a path no command can name is %q", got)
	}
	for _, got := range []string{ini_replacing(path, aside), ini_replacing(`C:\Mochi$(x)\mochi.conf`, aside)} {
		if strings.Contains(got, "-f ") || strings.Contains(got, "sc.exe") {
			t.Errorf("the replacement of mochi.conf names another configuration: %q", got)
		}
	}
}

// TestIniSameOpensForItsNameAlone is pinned at source level: on Windows the
// -f path is matched to the installer's by the final name of what it opens,
// before the walk to it, so it is opened with no access, as identification
// only, and never stat'd by name.
func TestIniSameOpensForItsNameAlone(t *testing.T) {
	source, err := os.ReadFile("ini_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func ini_final(")
	for _, wanted := range []string{
		"windows.CreateFile(name, 0,",
		"windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION",
		"windows.GetFinalPathNameByHandle(",
	} {
		if !strings.Contains(body, wanted) {
			t.Errorf("ini_final does not hold %q:\n%s", wanted, body)
		}
	}
	if !strings.Contains(body, "windows.SECURITY_IDENTIFICATION|flags, 0)") {
		t.Errorf("ini_final does not open with the flags it is given:\n%s", body)
	}
	// The file's final name when it is there, a link at its name opened as
	// itself, so the name is never where another account's link leads; its
	// directory's, with the file's own name, only when it is missing.
	same := static_function_source(t, string(source), "func ini_same(")
	file := strings.Index(same, "final, err := ini_final(path, windows.FILE_FLAG_OPEN_REPARSE_POINT)\n\tif err == nil {\n\t\treturn strings.EqualFold(final, expected)\n\t}")
	missing := strings.Index(same, "if !errors.Is(err, fs.ErrNotExist) {\n\t\treturn false\n\t}")
	folder := strings.Index(same, "folder, err := ini_final(filepath.Dir(path), 0)")
	joined := strings.Index(same, "return strings.EqualFold(strings.TrimSuffix(folder, `\\`)+`\\`+filepath.Base(path), expected)")
	if file < 0 || missing < file || folder < missing || joined < folder {
		t.Errorf("ini_same does not compare the file's final name, or its directory's while it is missing: file@%d missing@%d folder@%d joined@%d\n%s", file, missing, folder, joined, same)
	}
	for _, refused := range []string{"os.Stat(", "os.Lstat(", "os.Open("} {
		if strings.Contains(body+same, refused) {
			t.Errorf("ini_same opens by name with %s", refused)
		}
	}
}
