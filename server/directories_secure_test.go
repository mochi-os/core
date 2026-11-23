// Mochi server: the Windows data and cache directories' DACL keeps the
// server's own account and the Mochi service's, leaves an owner nothing but
// READ_CONTROL, and a directory is refused when the way to it can be moved or
// relinked by another account, or it is a link, or holds a link, a hard link
// or an entry another account owns; on the first lock, at any depth.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"
	"testing"
)

// Well-known SIDs and access masks the tests build DACLs from.
const (
	directories_test_system    = "S-1-5-18"
	directories_test_builtin   = "S-1-5-32-544"
	directories_test_installer = "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464"
	directories_test_users     = "S-1-5-32-545"
	directories_test_everyone  = "S-1-1-0"
	directories_test_signed    = "S-1-5-11" // Authenticated Users
	directories_test_full      = 0x001F01FF // FILE_ALL_ACCESS, F
	directories_test_modify    = 0x001301BF // M
	directories_test_execute   = 0x001200A9 // RX
	directories_test_create    = 0x00000116 // WD, AD, WEA, WA: what %ProgramData% gives Users
)

// directories_fixture is an object directories_examine would read on a volume
// that keeps access control lists.
func directories_fixture(attributes uint32, owner string, rules ...directories_rule) directories_object {
	return directories_object{attributes: attributes, links: 1, persistent: true, owner: owner, rules: rules}
}

// directories_allowing is an ACCESS_ALLOWED entry.
func directories_allowing(identity string, mask uint32, flags uint8) directories_rule {
	return directories_rule{kind: 0, flags: flags, mask: mask, identity: identity}
}

func TestDirectoriesDescriptorKeepsTheServersAccount(t *testing.T) {
	base := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	if got := directories_descriptor("S-1-5-18"); got != base {
		t.Errorf("as LocalSystem the descriptor is %q, want %q", got, base)
	}
	if got := directories_descriptor(); got != base {
		t.Errorf("with no account the descriptor is %q, want %q", got, base)
	}
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	if got := directories_descriptor(account); got != base+"(A;OICI;FA;;;"+account+")" {
		t.Errorf("as %s the descriptor is %q, which does not give it full control", account, got)
	}
}

// An administrator's run names its own account and the service's, so neither
// locks the other out; each is named once, and LocalSystem not at all, as SY
// is already there.
func TestDirectoriesDescriptorNamesEveryAccountOnce(t *testing.T) {
	base := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	administrator := "S-1-5-21-1004336348-1177238915-682003330-500"
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	for _, c := range []struct {
		accounts []string
		want     string
	}{
		{[]string{administrator, service}, base + "(A;OICI;FA;;;" + administrator + ")(A;OICI;FA;;;" + service + ")"},
		{[]string{administrator, "S-1-5-18"}, base + "(A;OICI;FA;;;" + administrator + ")"},
		{[]string{"S-1-5-18", "S-1-5-18"}, base},
		{[]string{service, service}, base + "(A;OICI;FA;;;" + service + ")"},
		{[]string{administrator, service, administrator, "", service}, base + "(A;OICI;FA;;;" + administrator + ")(A;OICI;FA;;;" + service + ")"},
	} {
		if got := directories_descriptor(c.accounts...); got != c.want {
			t.Errorf("for %q the descriptor is %q, want %q", c.accounts, got, c.want)
		}
	}
}

// An account that created the directory or an entry in it before the lock
// owns it, and an owner has implicit READ_CONTROL and WRITE_DAC unless an
// OWNER RIGHTS entry says otherwise.
func TestDirectoriesDescriptorLeavesAnOwnerOnlyReadControl(t *testing.T) {
	for _, accounts := range [][]string{{"S-1-5-18"}, {"S-1-5-21-1004336348-1177238915-682003330-1001", "S-1-5-19"}} {
		if got := directories_descriptor(accounts...); !strings.Contains(got, "(A;OICI;RC;;;OW)") {
			t.Errorf("for %q the descriptor is %q, which leaves an owner WRITE_DAC", accounts, got)
		}
	}
}

// The service manager reports a service's account under names that
// LookupAccountName does not all take: LocalSystem, an empty name, the
// NT AUTHORITY service accounts without their space, and .\ for this
// computer.
func TestDirectoriesServiceAccountNames(t *testing.T) {
	for _, c := range []struct {
		start, sid, name string
	}{
		{"", "S-1-5-18", ""},
		{"LocalSystem", "S-1-5-18", ""},
		{"localsystem", "S-1-5-18", ""},
		{`.\LocalSystem`, "S-1-5-18", ""},
		{`NT AUTHORITY\SYSTEM`, "S-1-5-18", ""},
		{`NT AUTHORITY\LocalSystem`, "S-1-5-18", ""},
		{`NT AUTHORITY\LocalService`, "S-1-5-19", ""},
		{`nt authority\LOCAL SERVICE`, "S-1-5-19", ""},
		{`NT AUTHORITY\NetworkService`, "S-1-5-20", ""},
		{`NT AUTHORITY\NETWORK SERVICE`, "S-1-5-20", ""},
		{`NT AUTHORITY\IUSR`, "", `NT AUTHORITY\IUSR`},
		{`NT SERVICE\mochi-server`, "", `NT SERVICE\mochi-server`},
		{`.\mochi`, "", `HOST\mochi`},
		{`EXAMPLE\mochi`, "", `EXAMPLE\mochi`},
		{`EXAMPLE\mochi$`, "", `EXAMPLE\mochi$`},
		{"mochi@example.com", "", "mochi@example.com"},
		{"mochi", "", "mochi"},
	} {
		sid, name := directories_service_account(c.start, "HOST")
		if sid != c.sid || name != c.name {
			t.Errorf("service account %q: sid %q and name %q, want %q and %q", c.start, sid, name, c.sid, c.name)
		}
	}
}

// A refusal names the [directories] setting the directory comes from: the
// data directory, the cache directory, or neither for one inside them.
func TestDirectoriesKeyNamesTheSetting(t *testing.T) {
	data, cache := data_dir, cache_dir
	t.Cleanup(func() { data_dir, cache_dir = data, cache })
	data_dir, cache_dir = `C:\ProgramData\Mochi\data`, `C:\ProgramData\Mochi\cache`
	for _, c := range []struct{ dir, key string }{
		{data_dir, "data"},
		{cache_dir, "cache"},
		{`C:\ProgramData\Mochi\data\tmp`, ""},
		{"", ""},
	} {
		if got := directories_key(c.dir); got != c.key {
			t.Errorf("directories_key(%q) = %q, want %q", c.dir, got, c.key)
		}
	}
}

func TestDirectoriesTrustedOwners(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	accounts := []string{user, service}
	for _, c := range []struct {
		owner    string
		accounts []string
		trusted  bool
	}{
		{"S-1-5-18", accounts, true},                 // SYSTEM
		{"S-1-5-32-544", accounts, true},             // Administrators
		{directories_test_installer, accounts, true}, // TrustedInstaller, which owns C:\
		{directories_test_installer, nil, true},      // whatever the server runs as
		{user, accounts, true},                       // the server's account
		{service, accounts, true},                    // the service's account
		{other, append(accounts[:2:2], other), true}, // a user found in Administrators
		{service, []string{user}, false},
		{other, accounts, false},
		{"S-1-5-32-545", accounts, false}, // Users
		{"S-1-1-0", accounts, false},      // Everyone
		{"S-1-3-4", accounts, false},      // OWNER RIGHTS
		{"S-1-3-0", accounts, false},      // CREATOR OWNER
		{"S-1-3-1", accounts, false},      // CREATOR GROUP
		{"S-1-5-80-956008885", accounts, false},
		{"", accounts, false},
		{"", []string{""}, false},
		{"", nil, false},
		{other, nil, false},
	} {
		if got := directories_trusted(c.owner, c.accounts); got != c.trusted {
			t.Errorf("owner %q for a server naming %q: trusted = %v, want %v", c.owner, c.accounts, got, c.trusted)
		}
	}
}

// OWNER RIGHTS limits the owner, who is judged on its own, and CREATOR OWNER
// and CREATOR GROUP stand in for whoever creates an entry beneath: an entry
// for any of them grants nothing another account could use, though none is
// an owner.
func TestDirectoriesTrusteesIncludeThePlaceholders(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	for _, c := range []struct {
		identity string
		trusted  bool
	}{
		{"S-1-3-4", true},
		{"S-1-3-0", true},
		{"S-1-3-1", true},
		{"S-1-5-18", true},
		{"S-1-5-32-544", true},
		{directories_test_installer, true},
		{user, true},
		{"S-1-3-2", false}, // CREATOR OWNER SERVER
		{directories_test_users, false},
		{directories_test_everyone, false},
		{directories_test_signed, false},
		{"", false},
	} {
		if got := directories_trustee(c.identity, []string{user}); got != c.trusted {
			t.Errorf("an entry for %q: trusted = %v, want %v", c.identity, got, c.trusted)
		}
	}
}

// Generic rights are judged as the file rights Windows maps them to:
// GENERIC_ALL is everything, GENERIC_WRITE writing data and attributes but not
// deleting or changing the DACL or owner, and reading or executing none of the
// rights the checks test.
func TestDirectoriesSpecificMapsGenericRights(t *testing.T) {
	tested := uint32(directories_write | directories_append | directories_children | directories_delete | directories_permissions | directories_ownership)
	for _, c := range []struct {
		name     string
		mask     uint32
		specific uint32
		includes uint32
		excludes uint32
	}{
		{"GENERIC_ALL", 0x10000000, directories_test_full, tested, 0},
		{"GENERIC_WRITE", 0x40000000, 0x00120116, directories_write | directories_append, directories_children | directories_delete | directories_permissions | directories_ownership},
		{"GENERIC_READ", 0x80000000, 0x00120089, 0, tested},
		{"GENERIC_EXECUTE", 0x20000000, 0x001200A0, 0, tested},
		{"GENERIC_READ and GENERIC_EXECUTE", 0xA0000000, directories_test_execute, 0, tested},
		{"GENERIC_WRITE and DELETE", 0x40010000, 0x00130116, directories_delete, directories_permissions},
		{"WRITE_DAC", 0x00040000, 0x00040000, directories_permissions, directories_delete},
		{"nothing", 0, 0, 0, tested},
	} {
		got := directories_specific(c.mask)
		if got != c.specific || got&c.includes != c.includes || got&c.excludes != 0 {
			t.Errorf("%s (0x%08x) maps to 0x%08x, want 0x%08x", c.name, c.mask, got, c.specific)
		}
	}
}

// The SID of an entry sits after its mask, or, in the object types, after
// their flags and the GUIDs those say are present; an entry too short for the
// SID it claims, or a compound one, which holds two, has none to read.
func TestDirectoriesLayoutFindsTheSID(t *testing.T) {
	system := []byte{1, 1, 0, 0, 0, 0, 0, 5, 18, 0, 0, 0} // S-1-5-18
	entry := func(kind, flags uint8, mask uint32, middle []byte, sid []byte) []byte {
		raw := []byte{kind, flags, 0, 0, 0, 0, 0, 0}
		binary.LittleEndian.PutUint32(raw[4:], mask)
		raw = append(append(raw, middle...), sid...)
		binary.LittleEndian.PutUint16(raw[2:], uint16(len(raw)))
		return raw
	}
	object := func(present uint32) []byte {
		middle := binary.LittleEndian.AppendUint32(nil, present)
		if present&1 != 0 {
			middle = append(middle, make([]byte, 16)...)
		}
		if present&2 != 0 {
			middle = append(middle, make([]byte, 16)...)
		}
		return middle
	}
	for _, c := range []struct {
		name  string
		raw   []byte
		kind  uint8
		flags uint8
		mask  uint32
		start int
	}{
		{"allowed", entry(0, 0x13, directories_test_full, nil, system), 0, 0x13, directories_test_full, 8},
		{"denied", entry(1, 0, 0x00010000, nil, system), 1, 0, 0x00010000, 8},
		{"callback", entry(9, 0, 2, nil, system), 9, 0, 2, 8},
		{"object without GUIDs", entry(5, 0, 2, object(0), system), 5, 0, 2, 12},
		{"object with its type", entry(5, 0, 2, object(1), system), 5, 0, 2, 28},
		{"object with the inherited type", entry(11, 0, 2, object(2), system), 11, 0, 2, 28},
		{"object with both", entry(6, 0, 2, object(3), system), 6, 0, 2, 44},
		{"compound", entry(4, 0, 2, []byte{1, 0, 0, 0}, append(append([]byte{}, system...), system...)), 4, 0, 2, -1},
		{"a SID cut short", entry(0, 0, 2, nil, system[:10]), 0, 0, 2, -1},
		{"a SID claiming more sub-authorities", entry(0, 0, 2, nil, append([]byte{1, 2}, system[2:]...)), 0, 0, 2, -1},
		{"an object entry cut short", entry(5, 0, 2, []byte{0, 0}, nil), 5, 0, 2, -1},
		{"no mask", []byte{0, 0, 4, 0}, 0, 0, 0, -1},
	} {
		kind, flags, mask, start := directories_layout(c.raw)
		if kind != c.kind || flags != c.flags || mask != c.mask || start != c.start {
			t.Errorf("%s: kind %d flags 0x%02x mask 0x%08x start %d, want %d 0x%02x 0x%08x %d", c.name, kind, flags, mask, start, c.kind, c.flags, c.mask, c.start)
		}
	}
}

// A DACL entry refuses an object when it allows an untrusted account one of
// the rights asked about: an inherit-only entry applies only beneath and a
// deny entry grants nothing, so neither does, and a NULL DACL grants every
// account everything.
func TestDirectoriesRightsRefuseAnUntrustedHolder(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	member := "S-1-5-21-1004336348-1177238915-682003330-1003"
	accounts := []string{user, member}
	path := `C:\ProgramData\Mochi`
	moving := uint32(directories_delete | directories_permissions | directories_ownership)
	mallory := directories_allowing("S-1-5-21-1004336348-1177238915-682003330-1002", directories_test_full, 0)
	mallory.name = `HOST\mallory`
	for _, c := range []struct {
		name   string
		rules  []directories_rule
		null   bool
		wanted uint32
		want   []string // what the refusal says; nil when accepted
	}{
		{"SYSTEM, Administrators and TrustedInstaller", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x03),
			directories_allowing(directories_test_builtin, 0x10000000, 0x13),
			directories_allowing(directories_test_installer, directories_test_full, 0),
		}, false, moving, nil},
		{"the placeholders", []directories_rule{
			directories_allowing("S-1-3-0", 0x10000000, 0),
			directories_allowing("S-1-3-1", directories_test_full, 0),
			directories_allowing("S-1-3-4", directories_test_full, 0),
		}, false, moving | directories_children, nil},
		{"the server's account and a member of Administrators", []directories_rule{
			directories_allowing(user, directories_test_full, 0),
			directories_allowing(member, directories_test_full, 0x10),
		}, false, moving, nil},
		{"Users reading and creating, as %ProgramData% gives them", []directories_rule{
			directories_allowing(directories_test_users, directories_test_execute, 0x13),
			directories_allowing(directories_test_users, directories_test_create, 0x12),
		}, false, moving | directories_children, nil},
		{"an inherit-only entry", []directories_rule{
			directories_allowing(directories_test_signed, directories_test_modify, 0x0B),
		}, false, moving, nil},
		{"a deny entry", []directories_rule{
			{kind: 1, mask: directories_test_full, identity: directories_test_everyone},
			{kind: 6, mask: directories_test_full, identity: directories_test_everyone},
			{kind: 10, mask: directories_test_full, identity: directories_test_everyone},
		}, false, moving, nil},
		{"an entry granting none of the rights", []directories_rule{
			directories_allowing(directories_test_everyone, directories_test_full&^moving, 0),
		}, false, moving, nil},
		{"GENERIC_WRITE asked about moving", []directories_rule{
			directories_allowing(directories_test_everyone, 0x40000000, 0),
		}, false, moving | directories_children, nil},
		{"no entries", nil, false, moving, nil},
		{"GENERIC_WRITE asked about writing", []directories_rule{
			directories_allowing(directories_test_everyone, 0x40000000, 0),
		}, false, directories_write, []string{path + " lets S-1-1-0 write to it (FILE_WRITE_DATA); remove that entry from its permissions or take those rights from it"}},
		{"GENERIC_ALL", []directories_rule{
			directories_allowing(directories_test_users, 0x10000000, 0x10),
		}, false, moving, []string{"lets S-1-5-32-545 delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER);"}},
		{"DELETE", []directories_rule{directories_allowing(directories_test_users, 0x00010000, 0)}, false, moving, []string{"S-1-5-32-545 delete it (DELETE);"}},
		{"WRITE_DAC", []directories_rule{directories_allowing(directories_test_users, 0x00040000, 0)}, false, moving, []string{"change its permissions (WRITE_DAC);"}},
		{"WRITE_OWNER", []directories_rule{directories_allowing(directories_test_users, 0x00080000, 0)}, false, moving, []string{"take ownership of it (WRITE_OWNER);"}},
		{"FILE_DELETE_CHILD", []directories_rule{directories_allowing(directories_test_signed, 0x40, 0x12)}, false, directories_children, []string{"S-1-5-11 delete what is in it (FILE_DELETE_CHILD)"}},
		{"FILE_APPEND_DATA", []directories_rule{directories_allowing(directories_test_users, 0x4, 0)}, false, directories_append, []string{"append to it (FILE_APPEND_DATA)"}},
		{"an inherited entry", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x10),
			directories_allowing(directories_test_everyone, directories_test_full, 0x10),
		}, false, moving, []string{"lets S-1-1-0 delete it"}},
		{"a named account", []directories_rule{mallory}, false, moving, []string{`lets HOST\mallory (S-1-5-21-1004336348-1177238915-682003330-1002) delete it`}},
		{"an object entry", []directories_rule{{kind: 5, mask: 0x00010000, identity: directories_test_users}}, false, moving, []string{"S-1-5-32-545 delete it"}},
		{"a callback entry", []directories_rule{{kind: 9, mask: 0x00010000, identity: directories_test_users}}, false, moving, []string{"S-1-5-32-545 delete it"}},
		{"a callback object entry", []directories_rule{{kind: 11, mask: 0x00010000, identity: directories_test_users}}, false, moving, []string{"S-1-5-32-545 delete it"}},
		{"a compound entry", []directories_rule{{kind: 4, mask: 0x00010000}}, false, moving, []string{"lets an account whose SID cannot be read delete it"}},
		{"an entry whose SID cannot be read", []directories_rule{directories_allowing("", directories_test_full, 0)}, false, moving, []string{"an account whose SID cannot be read"}},
		{"a NULL DACL", nil, true, moving, []string{path + " has no access control list, so every account has full control of it"}},
	} {
		object := directories_fixture(ini_directory, directories_test_system, c.rules...)
		object.null = c.null
		err := directories_rights(path, object, c.wanted, accounts)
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

// The default Windows layout passes the walk from C:\ to the data directory:
// %ProgramData% lets Users read and create, but nobody but SYSTEM, the
// Administrators group and TrustedInstaller may move or relink anything on the
// way.
func TestDirectoriesComponentAcceptsTheDefaultLayout(t *testing.T) {
	root := directories_fixture(ini_directory|0x6, directories_test_installer,
		directories_allowing(directories_test_builtin, directories_test_full, 0x03),
		directories_allowing(directories_test_system, directories_test_full, 0x03),
		directories_allowing(directories_test_users, directories_test_execute, 0x03),
		directories_allowing(directories_test_signed, directories_test_modify, 0x0B),
		directories_allowing(directories_test_signed, 0x4, 0),
	)
	program := directories_fixture(ini_directory|0x2000, directories_test_system,
		directories_allowing(directories_test_system, directories_test_full, 0x03),
		directories_allowing(directories_test_builtin, directories_test_full, 0x03),
		directories_allowing("S-1-3-0", 0x10000000, 0x0B),
		directories_allowing(directories_test_users, directories_test_execute, 0x03),
		directories_allowing(directories_test_users, directories_test_create, 0x02),
	)
	inherited := directories_fixture(ini_directory, directories_test_builtin,
		directories_allowing(directories_test_system, directories_test_full, 0x13),
		directories_allowing(directories_test_builtin, directories_test_full, 0x13),
		directories_allowing("S-1-3-0", 0x10000000, 0x1B),
		directories_allowing(directories_test_users, directories_test_execute, 0x13),
		directories_allowing(directories_test_users, directories_test_create, 0x12),
	)
	steps := []struct {
		path   string
		object directories_object
	}{
		{`C:\`, root},
		{`C:\ProgramData`, program},
		{`C:\ProgramData\Mochi`, inherited},
		{`C:\ProgramData\Mochi\data`, inherited},
	}
	for index, step := range steps {
		parent, above := "", directories_object{}
		if index > 0 {
			parent, above = steps[index-1].path, steps[index-1].object
		}
		if err := directories_component(step.path, "data", step.object, parent, above, nil); err != nil {
			t.Errorf("%s is refused: %v", step.path, err)
		}
	}
	file := directories_fixture(0x20, directories_test_system,
		directories_allowing(directories_test_system, directories_test_full, 0x10),
		directories_allowing(directories_test_builtin, directories_test_full, 0x10),
		directories_allowing(directories_test_users, directories_test_execute, 0x10),
	)
	if err := ini_refusal(`C:\ProgramData\Mochi\mochi.conf`, file, `C:\ProgramData\Mochi`, inherited, nil); err != nil {
		t.Errorf("the installer's mochi.conf is refused: %v", err)
	}
}

// Any account but a trusted one that owns a directory on the way, may delete
// it or change its DACL or owner, or may delete it from its parent, can put a
// junction in its place; one that is a link already, or not a directory,
// leads the server wherever it points. The root's own DACL is not judged, but
// its owner is, and it is the parent of the first directory below it.
func TestDirectoriesComponentRefusesAWayAnotherAccountCanMove(t *testing.T) {
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	directory := func(owner string, rules ...directories_rule) directories_object {
		return directories_fixture(ini_directory, owner, rules...)
	}
	trusted := directory(directories_test_system, directories_allowing(directories_test_system, directories_test_full, 0x03))
	mochi := `C:\ProgramData\Mochi`
	program := `C:\ProgramData`
	for _, c := range []struct {
		name   string
		path   string
		key    string
		object directories_object
		parent string
		above  directories_object
		want   []string // nil when accepted
	}{
		{"a trusted directory", mochi, "data", trusted, program, trusted, nil},
		{"a junction on the way to the data directory", mochi, "data", directories_fixture(ini_directory|ini_reparse, ""), program, trusted, []string{mochi + " is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link"}},
		{"a junction on the way to the cache", mochi, "cache", directories_fixture(ini_directory|ini_reparse, ""), program, trusted, []string{"set cache in the [directories] section"}},
		{"a junction on the way to mochi.conf", mochi, "", directories_fixture(ini_directory|ini_reparse, ""), program, trusted, []string{mochi + " is a reparse point (a junction or link); replace it with the directory it leads to"}},
		{"a file on the way", mochi, "data", directories_fixture(0x20, directories_test_system), program, trusted, []string{mochi + " is not a directory; set data in the [directories] section of mochi.conf to a directory"}},
		{"a file on the way to mochi.conf", mochi, "", directories_fixture(0x20, directories_test_system), program, trusted, []string{"replace it with a directory"}},
		{"another account's directory", mochi, "data", directory(other), program, trusted, []string{mochi + " is owned by " + other + ", not by SYSTEM, TrustedInstaller, the Administrators group or a member of it"}},
		{"no owner", mochi, "data", directory(""), program, trusted, []string{"owned by no account"}},
		{"Users may delete it", mochi, "data", directory(directories_test_system, directories_allowing(directories_test_users, 0x00010000, 0x13)), program, trusted, []string{mochi + " lets S-1-5-32-545 delete it (DELETE)"}},
		{"Everyone may change its DACL", mochi, "data", directory(directories_test_system, directories_allowing(directories_test_everyone, 0x00040000, 0)), program, trusted, []string{"change its permissions (WRITE_DAC)"}},
		{"Everyone may take it", mochi, "data", directory(directories_test_system, directories_allowing(directories_test_everyone, 0x00080000, 0)), program, trusted, []string{"take ownership of it (WRITE_OWNER)"}},
		{"its parent lets Users delete what is in it", mochi, "data", trusted, program, directory(directories_test_system, directories_allowing(directories_test_users, 0x40, 0x03)), []string{program + " lets S-1-5-32-545 delete what is in it (FILE_DELETE_CHILD)"}},
		{"its parent has a NULL DACL", mochi, "data", trusted, program, directories_object{attributes: ini_directory, links: 1, persistent: true, owner: directories_test_system, null: true}, []string{program + " has no access control list"}},
		{"it has a NULL DACL", mochi, "data", directories_object{attributes: ini_directory, links: 1, persistent: true, owner: directories_test_system, null: true}, program, trusted, []string{mochi + " has no access control list"}},
		{"Users may delete what is in it, not it", mochi, "data", directory(directories_test_system, directories_allowing(directories_test_users, 0x40, 0x03)), program, trusted, nil},
		{"its parent lets Users delete it, not what is in it", mochi, "data", trusted, program, directory(directories_test_system, directories_allowing(directories_test_users, 0x00010000, 0x03)), nil},
		{"a volume without access control lists", `E:\mochi`, "data", directories_object{attributes: ini_directory, links: 1}, `E:\`, directories_object{attributes: ini_directory, links: 1}, nil},
		{"a junction on a volume without access control lists", `E:\mochi`, "data", directories_object{attributes: ini_directory | ini_reparse, links: 1}, `E:\`, directories_object{attributes: ini_directory, links: 1}, []string{"reparse point"}},
		{"the root, which Everyone may delete", `C:\`, "data", directory(directories_test_installer, directories_allowing(directories_test_everyone, directories_test_full&^0x40, 0)), "", directories_object{}, nil},
		{"the root, owned by another account", `D:\`, "data", directory(other), "", directories_object{}, []string{`D:\ is owned by ` + other}},
		{"the first directory below a root Everyone may delete in", program, "data", trusted, `C:\`, directory(directories_test_installer, directories_allowing(directories_test_everyone, 0x40, 0)), []string{`C:\ lets S-1-1-0 delete what is in it (FILE_DELETE_CHILD)`}},
	} {
		err := directories_component(c.path, c.key, c.object, c.parent, c.above, nil)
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

func TestDirectoriesEntryRefusesLinksAndForeignOwners(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	accounts := []string{user}
	path := `C:\ProgramData\Mochi\data\db`
	if err := directories_entry(path, directories_fixture(ini_directory, "S-1-5-18"), accounts); err != nil {
		t.Errorf("SYSTEM's directory is refused: %v", err)
	}
	if err := directories_entry(path, directories_fixture(ini_directory, user), accounts); err != nil {
		t.Errorf("the server's own directory is refused: %v", err)
	}
	err := directories_entry(path, directories_fixture(ini_directory|ini_reparse, "S-1-5-18"), accounts)
	if err == nil || !strings.Contains(err.Error(), path+" is a reparse point (a junction or link); remove it") {
		t.Errorf("a junction owned by SYSTEM: err = %v, want a refusal naming %s as a reparse point to remove", err, path)
	}
	foreign := directories_fixture(ini_directory, other)
	foreign.account = `HOST\mallory`
	err = directories_entry(path, foreign, accounts)
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), `HOST\mallory (`+other+`)`) || !strings.Contains(err.Error(), "remove it or make the Administrators group its owner") {
		t.Errorf("another account's directory: err = %v, want a refusal naming %s and its owner", err, path)
	}
	if err := directories_entry(path, directories_fixture(ini_directory, other), accounts); err == nil || !strings.Contains(err.Error(), "owned by "+other+",") {
		t.Errorf("an unresolved owner: err = %v, want a refusal naming its SID", err)
	}
	if err := directories_entry(path, directories_fixture(ini_directory, ""), accounts); err == nil || !strings.Contains(err.Error(), "owned by no account") {
		t.Errorf("no owner: err = %v, want a refusal", err)
	}
}

// A hard link in a directory the server keeps takes the owner of the file it
// names, so it passes the owner check, and carries the server's writes to
// that file wherever its other names are.
func TestDirectoriesEntryRefusesHardLinks(t *testing.T) {
	path := `C:\ProgramData\Mochi\data\db\settings.db`
	linked := directories_fixture(0x20, directories_test_installer)
	linked.links = 2
	if err := directories_entry(path, linked, nil); err == nil || !strings.Contains(err.Error(), path+" has other names (hard links); remove it") {
		t.Errorf("a hard link to TrustedInstaller's file: err = %v, want a refusal naming it", err)
	}
	if err := directories_entry(path, directories_fixture(0x20, directories_test_system), nil); err != nil {
		t.Errorf("a file with one name is refused: %v", err)
	}
	directory := directories_fixture(ini_directory, directories_test_system)
	directory.links = 3
	if err := directories_entry(`C:\ProgramData\Mochi\data\db`, directory, nil); err != nil {
		t.Errorf("a directory is refused for the names its volume counts: %v", err)
	}
}

// The first lock replaces what each DACL below inherits, and nothing in a
// protected one, so any other entry granting an untrusted account anything
// would survive it.
func TestDirectoriesExplicitRefusesWhatTheLockWouldKeep(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	path := `C:\ProgramData\Mochi\data\db\settings.db`
	for _, c := range []struct {
		name      string
		rules     []directories_rule
		protected bool
		null      bool
		want      []string // nil when accepted
	}{
		{"inherited entries", []directories_rule{
			directories_allowing(directories_test_users, directories_test_full, 0x10),
			directories_allowing(directories_test_everyone, directories_test_execute, 0x10),
		}, false, false, nil},
		{"trusted entries of its own", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0),
			directories_allowing(user, directories_test_full, 0x03),
			directories_allowing("S-1-3-0", 0x10000000, 0x0B),
		}, false, false, nil},
		{"a deny entry of its own", []directories_rule{{kind: 1, mask: directories_test_full, identity: directories_test_everyone}}, false, false, nil},
		{"an entry granting nothing", []directories_rule{directories_allowing(directories_test_everyone, 0, 0)}, false, false, nil},
		{"Users reading through an entry of its own", []directories_rule{directories_allowing(directories_test_users, directories_test_execute, 0)}, false, false, []string{path + " lets S-1-5-32-545 use it with rights 0x001200a9 through an entry of its own, which locking the directory would keep; remove that entry from its permissions"}},
		{"Everyone in full", []directories_rule{directories_allowing(directories_test_everyone, 0x10000000, 0)}, false, false, []string{"lets S-1-1-0 write to it (FILE_WRITE_DATA)"}},
		{"an inherit-only entry of its own", []directories_rule{directories_allowing(directories_test_users, directories_test_full, 0x0B)}, false, false, []string{"lets S-1-5-32-545"}},
		{"an entry marked inherited in a protected DACL", []directories_rule{directories_allowing(directories_test_users, directories_test_full, 0x10)}, true, false, []string{"lets S-1-5-32-545"}},
		{"a NULL DACL", nil, false, true, []string{path + " has no access control list"}},
	} {
		object := directories_fixture(0x20, directories_test_system, c.rules...)
		object.protected, object.null = c.protected, c.null
		err := directories_explicit(path, object, []string{user})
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

// The tree is walked when the lock changes the directory's DACL: when it is
// not already exactly the protected one directories_descriptor lays down.
func TestDirectoriesLockedComparesTheWholeDACL(t *testing.T) {
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	target := []directories_rule{
		directories_allowing(directories_test_system, directories_test_full, 0x03),
		directories_allowing(directories_test_builtin, directories_test_full, 0x03),
		directories_allowing("S-1-3-4", 0x00020000, 0x03),
		directories_allowing(account, directories_test_full, 0x03),
	}
	locked := func(rules []directories_rule, protected bool) directories_object {
		object := directories_fixture(ini_directory, directories_test_system, rules...)
		object.protected = protected
		return object
	}
	named := append([]directories_rule{}, target...)
	named[3].name = `HOST\mochi`
	inherited := append([]directories_rule{}, target...)
	inherited[0].flags = 0x13
	masked := append([]directories_rule{}, target...)
	masked[2].mask = directories_test_full
	swapped := []directories_rule{target[1], target[0], target[2], target[3]}
	for _, c := range []struct {
		name   string
		object directories_object
		locked bool
	}{
		{"the locked DACL", locked(target, true), true},
		{"the locked DACL with an account named", locked(named, true), true},
		{"the same entries unprotected", locked(target, false), false},
		{"one entry fewer", locked(target[:3], true), false},
		{"one entry more", locked(append(append([]directories_rule{}, target...), directories_allowing(directories_test_users, directories_test_execute, 0x03)), true), false},
		{"an inherited entry", locked(inherited, true), false},
		{"another mask", locked(masked, true), false},
		{"another order", locked(swapped, true), false},
		{"the %ProgramData% DACL", locked([]directories_rule{directories_allowing(directories_test_users, directories_test_create, 0x12)}, false), false},
		{"a NULL DACL", directories_object{attributes: ini_directory, persistent: true, protected: true, null: true}, false},
	} {
		if got := directories_locked(c.object, target); got != c.locked {
			t.Errorf("%s: locked = %v, want %v", c.name, got, c.locked)
		}
	}
}

// Every path is opened through its \\?\ form, which Windows takes exactly as
// given, so a name ending in a dot or a space is not trimmed onto another
// object, and the walk starts at the volume's root.
func TestDirectoriesVolumeSplitsThePath(t *testing.T) {
	for _, c := range []struct {
		path, long, plain string
		names             []string
	}{
		{`C:\ProgramData\Mochi\data`, `\\?\C:\`, `C:\`, []string{"ProgramData", "Mochi", "data"}},
		{`d:\mochi\`, `\\?\d:\`, `d:\`, []string{"mochi"}},
		{`C:\`, `\\?\C:\`, `C:\`, nil},
		{`C:\data\entry.`, `\\?\C:\`, `C:\`, []string{"data", "entry."}},
		{`C:\data\entry `, `\\?\C:\`, `C:\`, []string{"data", "entry "}},
		{`C:\data\...`, `\\?\C:\`, `C:\`, []string{"data", "..."}},
		{`\\server\share\mochi\data`, `\\?\UNC\server\share\`, `\\server\share\`, []string{"mochi", "data"}},
		{`\\server\share`, `\\?\UNC\server\share\`, `\\server\share\`, nil},
		{`\\?\C:\ProgramData`, `\\?\C:\`, `C:\`, []string{"ProgramData"}},
		{`\\?\UNC\server\share\mochi`, `\\?\UNC\server\share\`, `\\server\share\`, []string{"mochi"}},
		{`\\?\unc\server\share\mochi`, `\\?\UNC\server\share\`, `\\server\share\`, []string{"mochi"}},
		{`\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\mochi`, `\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`, `\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`, []string{"mochi"}},
	} {
		long, plain, names, err := directories_volume(c.path)
		if err != nil || long != c.long || plain != c.plain || strings.Join(names, "|") != strings.Join(c.names, "|") || len(names) != len(c.names) {
			t.Errorf("%s: %q %q %q (%v), want %q %q %q", c.path, long, plain, names, err, c.long, c.plain, c.names)
		}
	}
	for _, path := range []string{"", `data`, `C:data`, `C:`, `\data`, `/var/lib/mochi`, `\\server`, `\\server\`, `\\\share`, `\\.\C:\data`, `\\.\pipe\mochi`, `\\?\pipe\mochi`, `\\?\GLOBALROOT\Device\Harddisk0`, `\\?\UNC\server`, `C:\a\\b`, `C:\a\.\b`, `C:\a\..\b`, `1:\data`} {
		if long, plain, names, err := directories_volume(path); err == nil {
			t.Errorf("%q split into %q %q %q, want an error", path, long, plain, names)
		}
	}
	for path, want := range map[string]string{
		`C:\ProgramData\Mochi\data\entry.`: `\\?\C:\ProgramData\Mochi\data\entry.`,
		`\\server\share\mochi`:             `\\?\UNC\server\share\mochi`,
		`\\?\C:\data`:                      `\\?\C:\data`,
		`C:\`:                              `\\?\C:\`,
	} {
		if got, err := directories_long(path); err != nil || got != want {
			t.Errorf("directories_long(%q) = %q (%v), want %q", path, got, err, want)
		}
	}
	if _, err := directories_long("data"); err == nil {
		t.Errorf("directories_long of a relative path: no error")
	}
}

// Pinned at source level: the Windows lock cannot run here. Every run locks
// the data and cache directories, with the service's account named as well as
// its own; a lock that fails or refuses a directory stops the server and
// reaches the service's operator. The way from the volume's root is judged
// first, a missing directory made only by the walk; the lock is set through
// the handle the walk judged; the top level is judged before and after, and
// the whole tree when the lock changes the DACL.
func TestDirectoriesSecureStopsTheServerAndRunsInEveryMode(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	call := strings.Index(body, "protected, err := directories_secure(data_dir)\n\tif err != nil {")
	if call < 0 {
		t.Fatal("main_serve does not check directories_secure's error")
	}
	branch := body[call:]
	branch = branch[:strings.Index(branch, "\n\t}")]
	if !strings.Contains(branch, "return 1") {
		t.Errorf("main_serve runs on after the data directory cannot be secured:\n%s", branch)
	}
	if !strings.Contains(branch, `main_failure("Unable to secure the data directory: %v", directories_hint(err))`) {
		t.Errorf("a refused data directory does not reach the Windows event log, saying how to run the server when access is denied:\n%s", branch)
	}
	cache := strings.Index(body, "cached, err := directories_secure(cache_dir)\n\tif err != nil {")
	if cache < call {
		t.Fatalf("main_serve does not secure the cache directory after the data directory: data@%d cache@%d", call, cache)
	}
	branch = body[cache:]
	branch = branch[:strings.Index(branch, "\n\t}")]
	if !strings.Contains(branch, "return 1") || !strings.Contains(branch, `main_failure("Unable to secure the cache directory: %v", directories_hint(err))`) {
		t.Errorf("a refused cache directory does not stop the server and reach the Windows event log:\n%s", branch)
	}
	// The service's log file is in the data directory, so it is opened only
	// once the directory is checked and locked, and before anything else
	// writes there.
	redirect := strings.Index(body, "windows_service_redirect_logs()")
	if redirect < cache || strings.LastIndex(body, "windows_service_redirect_logs()") != redirect {
		t.Errorf("the service log is redirected before the directories are secured, or more than once: cache@%d redirect@%d", cache, redirect)
	}
	if run := strings.Index(body, "run_dir_create()"); run < redirect {
		t.Errorf("the service log is redirected after the data directory is written to: redirect@%d run@%d", redirect, run)
	}
	if warning := strings.Index(body, "if !protected {"); warning < redirect {
		t.Errorf("a data directory that cannot be protected is not warned of in the service log: redirect@%d warning@%d", redirect, warning)
	}
	if warning := strings.Index(body, "if !cached {"); warning < redirect {
		t.Errorf("a cache directory that cannot be protected is not warned of in the service log: redirect@%d warning@%d", redirect, warning)
	}
	failure := static_function_source(t, string(source), "func main_failure(")
	if !strings.Contains(failure, "windows_service_event(") {
		t.Errorf("main_failure does not write to the Windows event log:\n%s", failure)
	}

	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	if strings.Contains(text, "IsWindowsService") {
		t.Errorf("directories_secure leaves the directory alone outside the service")
	}
	for _, refused := range []string{"os.Lstat(", "os.MkdirAll(", "GetNamedSecurityInfo(", "SetNamedSecurityInfo(", "directories_resolve", "GetFinalPathNameByHandle"} {
		if strings.Contains(text, refused) {
			t.Errorf("the directory checks read, make, lock or follow by name with %s", refused)
		}
	}
	body = static_function_source(t, text, "func directories_secure(")
	service := strings.Index(body, "accounts, err := directories_accounts()")
	walk := strings.Index(body, "handle, object, err := directories_walk(absolute, key, true, windows.WRITE_DAC, trust)")
	unprotected := strings.Index(body, "if !object.persistent {\n\t\treturn false, nil\n\t}")
	tree := strings.Index(body, "if !directories_locked(object, target) {\n\t\tcontents = directories_tree\n\t}")
	first := strings.Index(body, "if err := contents(absolute, trust); err != nil {")
	lock := strings.Index(body, "windows.SetSecurityInfo(\n\t\thandle,")
	examine := strings.Index(body, "locked, err := directories_examine(handle, trust)")
	again := strings.Index(body, "directories_component(absolute, key, locked, \"\", directories_object{}, trust.accounts)")
	last := strings.LastIndex(body, "if err := contents(absolute, trust); err != nil {")
	if service < 0 || service > walk || !strings.Contains(body, "directories_descriptor(accounts...)") {
		t.Errorf("directories_secure does not name the service's account in the DACL: service@%d walk@%d", service, walk)
	}
	if walk < 0 || unprotected < walk || tree < unprotected || first < tree || lock < first {
		t.Errorf("directories_secure does not walk to the directory, leave a volume without access control lists unlocked, and check what is in it, the whole tree on the first lock, before the lock: walk@%d unprotected@%d tree@%d first@%d lock@%d", walk, unprotected, tree, first, lock)
	}
	if !strings.Contains(body, "contents := directories_check\n") {
		t.Errorf("directories_secure does not check the top level when the DACL is already the locked one")
	}
	if lock < 0 || examine < lock || again < examine || last < again || last == first {
		t.Errorf("directories_secure does not judge the directory and what is in it again after the lock: lock@%d examine@%d again@%d last@%d", lock, examine, again, last)
	}
	accounts := static_function_source(t, text, "func directories_accounts(")
	user := strings.Index(accounts, "windows.GetCurrentProcessToken().GetTokenUser()")
	if user < 0 || strings.Index(accounts, "directories_service()") < user {
		t.Errorf("directories_accounts does not name the server's account and the service's:\n%s", accounts)
	}
	// From the volume's root down, each directory opened as itself and judged
	// with its parent before the next is opened, a missing one made only below
	// one that passed, and the lock's access asked only of the last.
	body = static_function_source(t, text, "func directories_walk(")
	for _, want := range []string{
		"long, plain, names, err := directories_volume(path)",
		"for index := 0; index <= len(names); index++ {",
		"if index == len(names) {\n\t\t\trights |= access\n\t\t}",
		"handle, err := directories_open(long+below, rights)",
		"if create && index > 0 && errors.Is(err, fs.ErrNotExist) {\n\t\t\terr = directories_make(long + below)",
		"object, err = directories_examine(handle, trust)",
		"if err := directories_component(current, key, object, parent, above, trust.accounts); err != nil {",
		"parent = current",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_walk does not judge the way down: %q missing", want)
		}
	}
	// A planted entry is read by its exact name, at the top level each start
	// and at every depth on the first lock, a reparse point refused, never
	// followed.
	for _, name := range []string{"func directories_check(", "func directories_tree("} {
		body = static_function_source(t, text, name)
		listing := strings.Index(body, "long, err := directories_long(dir)")
		read := strings.Index(body, "entries, err := os.ReadDir(long)")
		entry := strings.Index(body, "if err := directories_entry(path, object, trust.accounts); err != nil {")
		if listing < 0 || read < listing || entry < read || !strings.Contains(body, "object, err := directories_read(path, trust)") {
			t.Errorf("%s does not read each entry as itself by its exact name:\n%s", name, body)
		}
	}
	body = static_function_source(t, text, "func directories_tree(")
	explicit := strings.Index(body, "if err := directories_explicit(path, object, trust.accounts); err != nil {")
	descend := strings.Index(body, "if object.directory() {\n\t\t\tif err := directories_tree(path, trust); err != nil {")
	entry := strings.Index(body, "if err := directories_entry(path, object, trust.accounts); err != nil {")
	if explicit < entry || descend < explicit {
		t.Errorf("directories_tree does not refuse a link, a planted owner and entries of its own before descending: entry@%d explicit@%d descend@%d", entry, explicit, descend)
	}
	body = static_function_source(t, text, "func directories_read(")
	if !strings.Contains(body, "long, err := directories_long(path)") || !strings.Contains(body, "directories_open(long, windows.READ_CONTROL|windows.FILE_READ_ATTRIBUTES)") {
		t.Errorf("directories_read does not open the \\\\?\\ form of the path:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_open(")
	if !strings.Contains(body, "windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION") {
		t.Errorf("directories_open follows a link, or lets a pipe act as the server:\n%s", body)
	}
	// One handle for the attributes, the volume, the owner and the DACL: an
	// owner read by name follows a link put in place since the attributes were
	// read.
	body = static_function_source(t, text, "func directories_examine(")
	for _, want := range []string{
		"windows.GetFileInformationByHandle(handle,",
		"object.attributes = information.FileAttributes",
		"object.links = information.NumberOfLinks",
		"windows.GetVolumeInformationByHandle(handle,",
		"windows.FILE_PERSISTENT_ACLS",
		"windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)",
		"object.protected = control&windows.SE_DACL_PROTECTED != 0",
		"case errors.Is(err, windows.ERROR_OBJECT_NOT_FOUND), err == nil && dacl == nil:\n\t\tobject.null = true",
		"object.rules, err = directories_rules(dacl)",
		"trust.learn(&object)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_examine does not read through its one handle: %q missing", want)
		}
	}
	body = static_function_source(t, text, "func directories_rules(")
	if !strings.Contains(body, "windows.GetAce(dacl, index, &entry)") || !strings.Contains(body, "directories_layout(raw)") {
		t.Errorf("directories_rules does not read each entry through directories_layout:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_configured(")
	open := strings.Index(body, "windows.OpenSCManager(nil, nil, windows.SC_MANAGER_CONNECT)")
	query := strings.Index(body, "windows.OpenService(manager, name, windows.SERVICE_QUERY_CONFIG)")
	parse := strings.Index(body, "directories_service_account(windows.UTF16PtrToString(config.ServiceStartName),")
	lookup := strings.Index(body, "windows.LookupSID(")
	if open < 0 || query < open || parse < query || lookup < parse {
		t.Errorf("directories_configured does not read the service's account from the service manager: open@%d query@%d parse@%d lookup@%d", open, query, parse, lookup)
	}
}

// Pinned at source level: the service manager cannot be asked here. A
// failure to connect to it, open the service, read its configuration or
// resolve its account is warned of, once a start, since the DACL then names
// the running account alone; a service that is not installed is not.
func TestDirectoriesServiceWarnsWhenItCannotReadTheAccount(t *testing.T) {
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body := static_function_source(t, text, "func directories_service(")
	once := strings.Index(body, "directories_service_once.Do(func() {")
	read := strings.Index(body, "identity, err := directories_configured()")
	warning := strings.Index(body, "if err != nil {\n\t\t\twarn(")
	if once < 0 || read < once || warning < read {
		t.Errorf("directories_service does not warn, once, when the service's account cannot be read:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_configured(")
	missing := strings.Index(body, "if errors.Is(err, windows.ERROR_SERVICE_DOES_NOT_EXIST) {\n\t\treturn \"\", nil\n\t}")
	if missing < 0 {
		t.Errorf("directories_configured warns of a service that is not installed:\n%s", body)
	}
	for _, want := range []string{
		`return "", fmt.Errorf("connect to the service manager: %w", err)`,
		`return "", fmt.Errorf("open the service: %w", err)`,
		`return "", fmt.Errorf("read the service's configuration: %w", err)`,
		`return "", fmt.Errorf("look up %s: %w", account, err)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_configured passes over a failure: %q missing", want)
		}
	}
}

// Pinned at source level: the local Administrators group cannot be read here.
// An owner, or an account a DACL entry names, that is a user in the
// Administrators group, directly or through a group, is trusted; only an
// untrusted SID is looked up, a domain lookup being slow, and each only once.
func TestDirectoriesTrustAdministratorsMembers(t *testing.T) {
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body := static_function_source(t, text, "func (trust *directories_trust) learn(")
	if !strings.Contains(body, "if object.owner != \"\" && !directories_trusted(object.owner, trust.accounts) {") || !strings.Contains(body, "if rule.identity != \"\" && !directories_trustee(rule.identity, trust.accounts) {") {
		t.Errorf("learn looks up trusted accounts:\n%s", body)
	}
	body = static_function_source(t, text, "func (trust *directories_trust) lookup(")
	cached := strings.Index(body, "if name, found := trust.names[identity]; found {")
	member := strings.Index(body, "if kind == windows.SidTypeUser && directories_member(name) {\n\t\t\t\ttrust.accounts = append(trust.accounts, identity)")
	if cached < 0 || member < cached {
		t.Errorf("lookup does not trust a user in the Administrators group, looking each SID up once:\n%s", body)
	}
	if !strings.Contains(text, `directories_library.NewProc("NetUserGetLocalGroups")`) || !strings.Contains(text, `windows.NewLazySystemDLL("netapi32.dll")`) {
		t.Errorf("directories_member does not ask NetUserGetLocalGroups")
	}
	body = static_function_source(t, text, "func directories_member(")
	for _, want := range []string{
		"level    = 0 ",
		"indirect = 1 ",
		"maximum  = 0xFFFFFFFF",
		"directories_groups.Call(0, uintptr(unsafe.Pointer(user)), level, indirect,",
		"defer windows.NetApiBufferFree(buffer)",
		"if status != 0 || buffer == nil {\n\t\treturn false\n\t}",
		`identity.String() == "S-1-5-32-544"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_member does not read the user's groups, indirect ones included: %q missing", want)
		}
	}
}

// Pinned at source level: the Windows service cannot run here. The installer
// ships mochi.conf.default, and the server makes mochi.conf from it before
// reading it, only at the installer's path, however spelled. Any local account
// may create either while it is missing, so the way to their directory is
// judged before anything in it is opened (ini_create, tested by its
// callbacks), the default before it is copied and the configuration before it
// is read, whether it was just made or was there already, and a refusal stops
// the server and reaches the Windows event log.
func TestServerCreatesTheWindowsConfigurationBeforeReadingIt(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	guard := strings.Index(body, `if runtime.GOOS == "windows" && ini_installed(config_file, default_config) {`)
	create := strings.Index(body, "if err := ini_create(config_file, ini_folder, ini_check); err != nil {\n\t\t\tmain_failure(\"Unable to create configuration file %s: %v\", config_file, err)\n\t\t\treturn 1\n\t\t}")
	check := strings.Index(body, "if err := ini_check(config_file); err != nil {\n\t\t\tmain_failure(\"Unable to read configuration file: %v\", err)\n\t\t\treturn 1\n\t\t}\n\t}")
	load := strings.Index(body, "ini_load(config_file)")
	if guard < 0 || create < guard || check < create || load < check {
		t.Errorf("main_serve does not check and create the Windows configuration at the installer's path, stopping on a refusal, before reading it: guard@%d create@%d check@%d load@%d", guard, create, check, load)
	}

	// The configuration and the default are read as themselves, through the
	// one handle the data directory's entries are, once the way to their
	// directory has passed, and judged by the accounts its DACL names. A
	// missing file is an error, not a pass: the path could be filled between
	// the check and the read.
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body = static_function_source(t, text, "func ini_check(")
	accounts := strings.Index(body, "accounts, err := directories_accounts()")
	walk := strings.Index(body, "absolute, folder, above, err := ini_walk(path, trust)\n\tif err != nil {\n\t\treturn err\n\t}")
	read := strings.Index(body, "object, err := directories_read(absolute, trust)\n\tif err != nil {\n\t\treturn fmt.Errorf(")
	refusal := strings.Index(body, "return ini_refusal(path, object, folder, above, trust.accounts)")
	if accounts < 0 || walk < accounts || read < walk || refusal < read {
		t.Errorf("ini_check does not judge the way to the file and the file as itself by the accounts the data directory names: accounts@%d walk@%d read@%d refusal@%d\n%s", accounts, walk, read, refusal, body)
	}
	if strings.Contains(body, "ErrNotExist") {
		t.Errorf("ini_check passes a missing file:\n%s", body)
	}
	if body := static_function_source(t, text, "func ini_folder("); !strings.Contains(body, "ini_walk(path, directories_trusting(accounts))") {
		t.Errorf("ini_folder does not walk to the configuration's directory:\n%s", body)
	}
	body = static_function_source(t, text, "func ini_walk(")
	if !strings.Contains(body, "folder := filepath.Dir(absolute)") || !strings.Contains(body, `directories_walk(folder, "", false, 0, trust)`) {
		t.Errorf("ini_walk does not walk to the configuration's directory without making it:\n%s", body)
	}
	source, err = os.ReadFile("directories_secure_other.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"func ini_folder(_ string) error { return nil }", "func ini_check(_ string) error { return nil }"} {
		if !strings.Contains(string(source), want) {
			t.Errorf("%s refuses something off Windows", want)
		}
	}
}

// A run neither elevated nor as the service cannot read or lock a data
// directory the service has locked, and stopped with a bare "Access is
// denied"; that refusal now says how to run it, and no other does.
func TestDirectoriesDenialSaysHowToRun(t *testing.T) {
	denied := errors.New("Access is denied.")
	other := errors.New("The process cannot access the file because it is being used by another process.")
	path := `C:\ProgramData\Mochi\data`
	hint := "; run it elevated, or as the service"
	for _, c := range []struct {
		name string
		err  error
		want string
	}{
		{"the check before the lock", fmt.Errorf("read %s: %w", path, denied), "read " + path + ": Access is denied" + hint},
		{"the lock", fmt.Errorf("set the DACL of %s: %w", path, denied), "set the DACL of " + path + ": Access is denied" + hint},
		{"creating it", fmt.Errorf("read %s: %w", path, &fs.PathError{Op: "mkdir", Path: path, Err: denied}), "read " + path + ": mkdir " + path + ": Access is denied" + hint},
		{"an entry in it", fmt.Errorf("read %s: %w", path+`\db`, denied), "read " + path + `\db: Access is denied` + hint},
		{"another failure", fmt.Errorf("read %s: %w", path, other), "read " + path + ": " + other.Error()},
		{"a refusal", errors.New(path + " is owned by S-1-5-32-545, not by SYSTEM"), path + " is owned by S-1-5-32-545, not by SYSTEM"},
	} {
		got := directories_denial(c.err, denied)
		if got == nil || got.Error() != c.want {
			t.Errorf("%s: %v, want %q", c.name, got, c.want)
		}
	}
	if got := directories_denial(nil, denied); got != nil {
		t.Errorf("no failure: %v, want nil", got)
	}

	// Pinned at source level: Windows's access denied is the denial.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func directories_hint("); !strings.Contains(body, "return directories_denial(err, windows.ERROR_ACCESS_DENIED)") {
		t.Errorf("directories_hint does not look for Windows's access denied:\n%s", body)
	}
}
