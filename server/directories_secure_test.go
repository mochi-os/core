// Mochi server: the Windows data directory's DACL keeps the server's own
// account, leaves an owner nothing but READ_CONTROL, and the directory is
// refused when it holds a link or an entry another account owns.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"os"
	"strings"
	"testing"
)

func TestDirectoriesDescriptorKeepsTheServersAccount(t *testing.T) {
	base := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	if got := directories_descriptor("S-1-5-18"); got != base {
		t.Errorf("as LocalSystem the descriptor is %q, want %q", got, base)
	}
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	if got := directories_descriptor(account); got != base+"(A;OICI;FA;;;"+account+")" {
		t.Errorf("as %s the descriptor is %q, which does not give it full control", account, got)
	}
}

// An account that created the directory or an entry in it before the lock
// owns it, and an owner has implicit READ_CONTROL and WRITE_DAC unless an
// OWNER RIGHTS entry says otherwise.
func TestDirectoriesDescriptorLeavesAnOwnerOnlyReadControl(t *testing.T) {
	for _, user := range []string{"S-1-5-18", "S-1-5-21-1004336348-1177238915-682003330-1001"} {
		if got := directories_descriptor(user); !strings.Contains(got, "(A;OICI;RC;;;OW)") {
			t.Errorf("as %s the descriptor is %q, which leaves an owner WRITE_DAC", user, got)
		}
	}
}

func TestDirectoriesTrustedOwners(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	for _, c := range []struct {
		owner, user string
		trusted     bool
	}{
		{"S-1-5-18", user, true},     // SYSTEM
		{"S-1-5-32-544", user, true}, // Administrators
		{user, user, true},           // the server's account
		{other, user, false},
		{"S-1-5-32-545", user, false}, // Users
		{"S-1-1-0", user, false},      // Everyone
		{"S-1-3-4", user, false},      // OWNER RIGHTS
		{"", user, false},
		{"", "", false},
		{other, "", false},
	} {
		if got := directories_trusted(c.owner, c.user); got != c.trusted {
			t.Errorf("owner %q for a server running as %q: trusted = %v, want %v", c.owner, c.user, got, c.trusted)
		}
	}
}

func TestDirectoriesEntryRefusesLinksAndForeignOwners(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	path := `C:\ProgramData\Mochi\data\db`
	if err := directories_entry(path, false, "S-1-5-18", `NT AUTHORITY\SYSTEM`, user); err != nil {
		t.Errorf("SYSTEM's directory is refused: %v", err)
	}
	if err := directories_entry(path, false, user, "", user); err != nil {
		t.Errorf("the server's own directory is refused: %v", err)
	}
	if err := directories_entry(path, true, "S-1-5-18", "", user); err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), "reparse point") {
		t.Errorf("a junction owned by SYSTEM: err = %v, want a refusal naming %s as a reparse point", err, path)
	}
	err := directories_entry(path, false, other, `HOST\mallory`, user)
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), `HOST\mallory (`+other+`)`) {
		t.Errorf("another account's directory: err = %v, want a refusal naming %s and its owner", err, path)
	}
	if err := directories_entry(path, false, other, "", user); err == nil || !strings.Contains(err.Error(), "owned by "+other+",") {
		t.Errorf("an unresolved owner: err = %v, want a refusal naming its SID", err)
	}
	if err := directories_entry(path, false, "", "", user); err == nil || !strings.Contains(err.Error(), "owned by no account") {
		t.Errorf("no owner: err = %v, want a refusal", err)
	}
}

// Pinned at source level: the Windows lock cannot run here. A lock that fails
// or refuses the directory stops the server; only the service locks, and it
// checks the directory both before and after setting the DACL.
func TestDirectoriesSecureStopsTheServerAndRunsOnlyInTheService(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	call := strings.Index(body, "if err := directories_secure(data_dir); err != nil {")
	if call < 0 {
		t.Fatal("main_serve does not check directories_secure's error")
	}
	branch := body[call:]
	branch = branch[:strings.Index(branch, "\n\t}")]
	if !strings.Contains(branch, "return 1") {
		t.Errorf("main_serve runs on after the data directory cannot be secured:\n%s", branch)
	}

	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body = static_function_source(t, string(source), "func directories_secure(")
	service := strings.Index(body, "svc.IsWindowsService()")
	skip := strings.Index(body, "if !service {\n\t\treturn nil\n\t}")
	first := strings.Index(body, "directories_check(dir, user)")
	lock := strings.Index(body, "windows.SetNamedSecurityInfo(")
	last := strings.LastIndex(body, "return directories_check(dir, user)")
	if service < 0 || skip < service || lock < skip {
		t.Errorf("directories_secure does not leave the directory alone outside the service: service@%d skip@%d lock@%d", service, skip, lock)
	}
	if first < 0 || first > lock || last < lock {
		t.Errorf("directories_secure does not check the directory before and after the lock: first@%d lock@%d last@%d", first, lock, last)
	}
	// A junction at the data directory is followed, once, before either check,
	// so both checks and the lock act on the directory it leads to.
	resolve := strings.Index(body, "dir, err = directories_resolve(dir, user)")
	if resolve < 0 || resolve > first {
		t.Errorf("directories_secure does not follow a junction at the data directory before checking it: resolve@%d first@%d", resolve, first)
	}
	body = static_function_source(t, string(source), "func directories_resolve(")
	owner := strings.Index(body, "directories_entry(dir, false, owner,")
	follow := strings.Index(body, "windows.GetFinalPathNameByHandle(")
	if owner < 0 || follow < 0 || owner > follow {
		t.Errorf("directories_resolve does not refuse a link with an untrusted owner before following it: owner@%d follow@%d", owner, follow)
	}
}
