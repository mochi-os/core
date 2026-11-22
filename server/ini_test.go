// Mochi server: the Windows configuration file is made from the installer's
// default only when there is none, so no upgrade replaces the operator's, and
// neither file is read when another account may have planted it.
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

func TestIniCreateCopiesTheDefaultWhenThereIsNoConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "mochi.conf")
	if err := os.WriteFile(path+".default", []byte("[web]\nport = 80\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ini_create(path, ini_trusting); err != nil {
		t.Fatalf("first start: %v", err)
	}
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "[web]\nport = 80\n" {
		t.Errorf("first start: configuration is %q (%v), want the default", got, err)
	}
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
	if err := ini_create(path, check); err != nil {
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
	if err := ini_create(path, ini_trusting); err != nil {
		t.Fatalf("no default: %v", err)
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Errorf("no default: a configuration file was left behind (%v)", err)
	}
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
	if err := ini_create(path, check); !errors.Is(err, refusal) {
		t.Errorf("a refused default: err = %v, want the refusal", err)
	}
	if len(checked) != 1 || checked[0] != path+".default" {
		t.Errorf("checked %q, want the default once", checked)
	}
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Errorf("a refused default left a configuration behind (%v)", err)
	}

	// The check runs before the read: what it saw is what is copied.
	check = func(name string) error {
		return os.WriteFile(name, []byte("checked"), 0o644)
	}
	if err := ini_create(path, check); err != nil {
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
	if err := ini_create(path, check); err != nil {
		t.Fatalf("a missing default: %v", err)
	}
	if got, err := os.ReadFile(path); !os.IsNotExist(err) {
		t.Errorf("a default the check found missing was copied: %q (%v)", got, err)
	}
}

// Any local account may create mochi.conf, or the default, while it is
// missing, so the server reads neither unless SYSTEM, the Administrators
// group, its own account or the Mochi service's account owns it, and it is a
// regular file with one name rather than a link to one or anything else. A
// hard link has the owner of the file it names, which a trusted account may
// own and the account that made the link may write to.
func TestIniRefusal(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	accounts := []string{user, service}
	path := `C:\ProgramData\Mochi\mochi.conf`
	const (
		normal   = 0x00000080 // FILE_ATTRIBUTE_NORMAL
		archive  = 0x00000020 // FILE_ATTRIBUTE_ARCHIVE
		ordinary = 0x00000001 | 0x00000002 | archive | 0x00002000
	)
	for _, c := range []struct {
		name       string
		attributes uint32
		links      uint32
		owner      string
		account    string
		want       []string // what the refusal says; nil when accepted
	}{
		{"SYSTEM's", archive, 1, "S-1-5-18", "", nil},
		{"Administrators'", normal, 1, "S-1-5-32-544", "", nil},
		{"the server's own, read-only and hidden", ordinary, 1, user, "", nil},
		{"the service's", archive, 1, service, "", nil},
		{"another account's", archive, 1, other, `HOST\mallory`, []string{path + ` is owned by HOST\mallory (` + other + `), not by SYSTEM, the Administrators group, this server's account or the Mochi service's account; remove it or change its owner`}},
		{"an unresolved owner's", archive, 1, other, "", []string{path + " is owned by " + other + ","}},
		{"the Users group's", archive, 1, "S-1-5-32-545", "", []string{"owned by S-1-5-32-545,"}},
		{"no one's", archive, 1, "", "", []string{"owned by no account"}},
		{"a link SYSTEM owns", archive | ini_reparse, 1, "S-1-5-18", "", []string{path + " is a reparse point (a junction or link); remove it"}},
		{"a junction", ini_directory | ini_reparse, 1, "", "", []string{path + " is a reparse point"}},
		{"a directory SYSTEM owns", ini_directory, 1, "S-1-5-18", "", []string{path + " is not a regular file; remove it"}},
		{"a device", ini_device, 1, "S-1-5-18", "", []string{path + " is not a regular file"}},
		{"a hard link to SYSTEM's file", archive, 2, "S-1-5-18", "", []string{path + " has other names (hard links); remove it and create it again"}},
		{"one of many names of the server's file", archive, 5, user, "", []string{path + " has other names (hard links)"}},
		{"a hard link to another account's file", archive, 2, other, `HOST\mallory`, []string{path + " has other names (hard links)"}},
	} {
		err := ini_refusal(path, c.attributes, c.links, c.owner, c.account, accounts)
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
	}
}
