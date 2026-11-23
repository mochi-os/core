// Mochi server: the Windows data and cache directories' DACL keeps the
// server's own account and the Mochi service's, leaves an owner nothing but
// READ_CONTROL, and a directory is refused when the way to it can be moved or
// relinked by another account, or it is a link, or holds a link, a hard link
// or an entry another account owns; on the first lock, at any depth, and what
// it holds is then replaced by new objects.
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
	"unicode/utf16"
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

// The owners the server trusts are the well-known ones and its own and the
// service's accounts; a user in the Administrators group is none of them.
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
// stands in for whoever creates an entry beneath: an entry for either grants
// nothing another account could use, though neither is an owner. CREATOR
// GROUP's entry passes to the creator's primary group, which other accounts
// may be in.
func TestDirectoriesTrusteesIncludeThePlaceholders(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	for _, c := range []struct {
		identity string
		trusted  bool
	}{
		{"S-1-3-4", true},
		{"S-1-3-0", true},
		{"S-1-3-1", false},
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
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	accounts := []string{user, service}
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
			directories_allowing("S-1-3-4", directories_test_full, 0),
		}, false, moving | directories_children, nil},
		{"the server's and the service's accounts", []directories_rule{
			directories_allowing(user, directories_test_full, 0),
			directories_allowing(service, directories_test_full, 0x10),
		}, false, moving, nil},
		{"CREATOR GROUP", []directories_rule{directories_allowing("S-1-3-1", directories_test_full, 0)}, false, moving, []string{"lets S-1-3-1 delete it (DELETE)"}},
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
		{"another account's directory", mochi, "data", directory(other), program, trusted, []string{mochi + " is owned by " + other + ", not by SYSTEM, TrustedInstaller, the Administrators group, this server's account", `icacls "` + mochi + `" /setowner *S-1-5-32-544`}},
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
	if err == nil || !strings.Contains(err.Error(), path) || !strings.Contains(err.Error(), `HOST\mallory (`+other+`)`) || !strings.Contains(err.Error(), `remove it, or make the Administrators group its owner from an elevated command prompt with: icacls "`+path+`" /setowner *S-1-5-32-544`) {
		t.Errorf("another account's directory: err = %v, want a refusal naming %s, its owner and the command that makes Administrators its owner", err, path)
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

// directories_test_expected is what directories_rules reads of the DACL
// directories_descriptor(account) lays down; on Windows the tests read it
// through the real parse (directories_test_target) and check that it is this.
func directories_test_expected(account string) []directories_rule {
	return []directories_rule{
		directories_allowing(directories_test_system, directories_test_full, 0x03),
		directories_allowing(directories_test_builtin, directories_test_full, 0x03),
		directories_allowing("S-1-3-4", 0x00020000, 0x03),
		directories_allowing(account, directories_test_full, 0x03),
	}
}

// The tree is walked when the lock changes the directory's DACL: when it is
// not already exactly the protected one directories_descriptor lays down.
func TestDirectoriesLockedComparesTheWholeDACL(t *testing.T) {
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	target := directories_test_target(t, account)
	if len(target) != 4 {
		t.Fatalf("the lock's DACL has %d entries, want 4: %+v", len(target), target)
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

// A lock is a first lock, which replaces everything beneath, when the DACL
// read just before it grants an account the server does not trust any access
// at all, given or inherited, even one that applies only beneath: such an
// account may hold a handle the lock cannot take back. Changing only which
// trusted accounts are named is not.
func TestDirectoriesExposedFindsAnyUntrustedGrant(t *testing.T) {
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	service := "S-1-5-80-1913148863-3492339771-4165695881-2087618961-4109116736"
	former := "S-1-5-21-1004336348-1177238915-682003330-1005"
	accounts := []string{account, service}
	for _, c := range []struct {
		name    string
		rules   []directories_rule
		null    bool
		exposed bool
	}{
		{"the lock", directories_test_expected(account), false, false},
		{"an earlier lock that named no account", directories_test_expected(directories_test_system)[:3], false, false},
		{"an earlier lock that named the service only", directories_test_expected(service), false, false},
		{"the placeholders", []directories_rule{directories_allowing("S-1-3-0", 0x10000000, 0x0B), directories_allowing("S-1-3-4", 0x00020000, 0)}, false, false},
		{"a deny entry", []directories_rule{{kind: 1, mask: directories_test_full, identity: directories_test_everyone}}, false, false},
		{"an entry granting nothing", []directories_rule{directories_allowing(directories_test_users, 0, 0x13)}, false, false},
		{"no entries", nil, false, false},
		{"%ProgramData%'s, inherited", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x13),
			directories_allowing(directories_test_users, directories_test_execute, 0x13),
		}, false, true},
		{"Users reading through an entry of its own", []directories_rule{directories_allowing(directories_test_users, directories_test_execute, 0)}, false, true},
		{"Users, beneath only", []directories_rule{directories_allowing(directories_test_users, directories_test_execute, 0x0B)}, false, true},
		{"CREATOR GROUP", []directories_rule{directories_allowing("S-1-3-1", 0x10000000, 0x0B)}, false, true},
		{"an account no longer configured", directories_test_expected(former), false, true},
		{"a callback entry", []directories_rule{{kind: 9, mask: 2, identity: directories_test_signed}}, false, true},
		{"an entry whose SID cannot be read", []directories_rule{directories_allowing("", directories_test_full, 0)}, false, true},
		{"a NULL DACL", nil, true, true},
	} {
		object := directories_fixture(ini_directory, directories_test_system, c.rules...)
		object.null = c.null
		if got := directories_exposed(object, accounts); got != c.exposed {
			t.Errorf("%s: exposed = %v, want %v", c.name, got, c.exposed)
		}
	}
}

// A private key is refused when any account the server does not trust may
// read it: through an entry inherited as well as given, %ProgramData%'s for
// Users among them, generic rights counted as what they map to; a deny entry
// and an inherit-only one grant nothing. A key with no DACL, or on a volume
// that keeps none, is readable by every account.
func TestDirectoriesSecretRefusesAKeyOthersMayRead(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	path := `C:\certs\example.key`
	remedy := "; keep it in the data directory, or remove the other accounts' read access"
	mallory := directories_allowing("S-1-5-21-1004336348-1177238915-682003330-1002", directories_test_execute, 0x10)
	mallory.name = `HOST\mallory`
	for _, c := range []struct {
		name       string
		rules      []directories_rule
		null       bool
		persistent bool
		want       string // the refusal; empty when accepted
	}{
		{"the data directory's lock, inherited", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x10),
			directories_allowing(directories_test_builtin, directories_test_full, 0x10),
			directories_allowing("S-1-3-4", 0x00020000, 0x10),
			directories_allowing(user, directories_test_full, 0x10),
		}, false, true, ""},
		{"TrustedInstaller reading", []directories_rule{directories_allowing(directories_test_installer, 0x80000000, 0)}, false, true, ""},
		{"Users reading attributes and permissions only", []directories_rule{directories_allowing(directories_test_users, 0x00020080, 0x10)}, false, true, ""},
		{"Users denied", []directories_rule{{kind: 1, mask: directories_test_full, identity: directories_test_users}}, false, true, ""},
		{"Users reading beneath only", []directories_rule{directories_allowing(directories_test_users, directories_test_execute, 0x0B)}, false, true, ""},
		{"no entries", nil, false, true, ""},
		{"%ProgramData%'s Users entry, inherited", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x10),
			directories_allowing(directories_test_users, directories_test_execute, 0x10),
		}, false, true, path + " holds a private key and lets S-1-5-32-545 read it" + remedy},
		{"Everyone by GENERIC_READ", []directories_rule{directories_allowing(directories_test_everyone, 0x80000000, 0)}, false, true, "lets S-1-1-0 read it"},
		{"Authenticated Users by GENERIC_ALL", []directories_rule{directories_allowing(directories_test_signed, 0x10000000, 0)}, false, true, "lets S-1-5-11 read it"},
		{"FILE_READ_DATA alone", []directories_rule{directories_allowing(directories_test_users, 0x1, 0)}, false, true, "lets S-1-5-32-545 read it"},
		{"CREATOR GROUP", []directories_rule{directories_allowing("S-1-3-1", directories_test_execute, 0)}, false, true, "lets S-1-3-1 read it"},
		{"a named account", []directories_rule{mallory}, false, true, `lets HOST\mallory (S-1-5-21-1004336348-1177238915-682003330-1002) read it`},
		{"a callback entry", []directories_rule{{kind: 9, mask: 0x1, identity: directories_test_users}}, false, true, "lets S-1-5-32-545 read it"},
		{"an entry whose SID cannot be read", []directories_rule{directories_allowing("", directories_test_execute, 0)}, false, true, "lets an account whose SID cannot be read read it"},
		{"a NULL DACL", nil, true, true, path + " holds a private key and every account may read it" + remedy},
		{"a volume without access control lists", nil, false, false, path + " holds a private key and every account may read it" + remedy},
	} {
		object := directories_fixture(0x20, directories_test_system, c.rules...)
		object.null, object.persistent = c.null, c.persistent
		err := directories_secret(path, object, []string{user})
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: refused: %v", c.name, err)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want a refusal saying %q", c.name, err, c.want)
		}
	}
}

// A first lock sets the lock's DACL with SYSTEM's own entry for the directory
// alone added until its replacement is done, and a start that finds that DACL
// replaces again; the lock's own DACL, or one naming other trusted accounts,
// is not a first lock.
func TestDirectoriesFirstFindsAnUnfinishedLock(t *testing.T) {
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	if got, want := directories_unfinished(account), directories_descriptor(account)+"(A;;FA;;;SY)"; got != want {
		t.Errorf("the unfinished lock is %q, want %q", got, want)
	}
	extra := directories_allowing(directories_test_system, directories_test_full, 0)
	accounts := []string{account}
	for _, c := range []struct {
		name      string
		rules     []directories_rule
		protected bool
		first     bool
	}{
		{"the lock", directories_test_expected(account), true, false},
		{"an earlier lock naming no account", directories_test_expected(directories_test_system)[:3], true, false},
		{"an unfinished lock", append(directories_test_expected(account), extra), true, true},
		{"an unfinished lock another start laid down for other accounts", append(directories_test_expected(directories_test_system)[:3:3], extra), true, true},
		{"an unfinished lock with its entries in another order", append([]directories_rule{extra}, directories_test_expected(account)...), true, true},
		{"the lock with SYSTEM given its full control again, inherited beneath", append(directories_test_expected(account), directories_allowing(directories_test_system, directories_test_full, 0x03)), true, false},
		{"the lock with SYSTEM given less", append(directories_test_expected(account), directories_allowing(directories_test_system, directories_test_execute, 0)), true, false},
		{"the lock with SYSTEM denied", append(directories_test_expected(account), directories_rule{kind: 1, mask: directories_test_full, identity: directories_test_system}), true, false},
		{"%ProgramData%'s", []directories_rule{directories_allowing(directories_test_users, directories_test_execute, 0x13)}, false, true},
	} {
		object := directories_fixture(ini_directory, directories_test_system, c.rules...)
		object.protected = c.protected
		if got := directories_first(object, accounts); got != c.first {
			t.Errorf("%s: first = %v, want %v", c.name, got, c.first)
		}
	}
}

// The account the server runs as is named, and trusted, only when the DACL's
// own entries do not cover it: not SYSTEM, nor an elevated administrator,
// whose token holds the Administrators group enabled. A lock naming an
// administrator's own SID would give it DELETE, WRITE_DAC and WRITE_OWNER,
// which the service's next start refuses. The service's account is named
// whoever runs the server, so a service run as an account that is not an
// administrator keeps its data.
func TestDirectoriesNamingLeavesOutWhatTheDACLCovers(t *testing.T) {
	administrator := "S-1-5-21-1004336348-1177238915-682003330-500"
	service := "S-1-5-21-1004336348-1177238915-682003330-1010"
	users := directories_membership{identity: directories_test_users, attributes: 0x07}
	elevated := directories_membership{identity: directories_test_builtin, attributes: 0x0F}  // mandatory, enabled by default, enabled, owner
	filtered := directories_membership{identity: directories_test_builtin, attributes: 0x10}  // deny only: not elevated
	both := directories_membership{identity: directories_test_builtin, attributes: 0x14}      // enabled, yet deny only
	defaulted := directories_membership{identity: directories_test_builtin, attributes: 0x02} // enabled by default, not enabled
	other := directories_membership{identity: "S-1-5-32-551", attributes: 0x07}               // Backup Operators
	for _, c := range []struct {
		name    string
		user    string
		groups  []directories_membership
		service string
		want    []string
	}{
		{"LocalSystem", directories_test_system, []directories_membership{elevated}, "", nil},
		{"LocalSystem with the service run as another account", directories_test_system, []directories_membership{elevated}, service, []string{service}},
		{"an elevated administrator", administrator, []directories_membership{users, elevated}, "", nil},
		{"an elevated administrator, the service run as another account", administrator, []directories_membership{users, elevated}, service, []string{service}},
		{"an administrator not elevated", administrator, []directories_membership{users, filtered}, "", []string{administrator}},
		{"a group both enabled and deny only", administrator, []directories_membership{both}, "", []string{administrator}},
		{"a group enabled by default only", administrator, []directories_membership{defaulted}, "", []string{administrator}},
		{"another group enabled", administrator, []directories_membership{other}, "", []string{administrator}},
		{"the service's account, not an administrator", service, []directories_membership{users}, service, []string{service, service}},
		{"no groups read", service, nil, "", []string{service}},
	} {
		got := directories_naming(c.user, c.groups, c.service)
		if strings.Join(got, "|") != strings.Join(c.want, "|") {
			t.Errorf("%s: names %q, want %q", c.name, got, c.want)
		}
	}
	descriptor := directories_descriptor(directories_naming(administrator, []directories_membership{users, elevated}, service)...)
	if strings.Contains(descriptor, administrator) || !strings.Contains(descriptor, "(A;OICI;FA;;;"+service+")") {
		t.Errorf("an elevated administrator's lock is %q, which names its own SID or leaves out the service's account", descriptor)
	}
	descriptor = directories_descriptor(directories_naming(service, []directories_membership{users}, service)...)
	if strings.Count(descriptor, service) != 1 {
		t.Errorf("the service's own run locks with %q, which does not name its account once", descriptor)
	}
	// What the lock names is what a check trusts: an elevated administrator's
	// own SID owning or able to replace the directory is refused.
	accounts := directories_naming(administrator, []directories_membership{elevated}, service)
	if directories_trusted(administrator, accounts) || !directories_trusted(service, accounts) {
		t.Errorf("an elevated administrator's run trusts %q", accounts)
	}
}

// A refusal of an owner says how to make the Administrators group the owner
// instead, by the group's SID, which no locale renames; a user in the group
// is refused like any other account.
func TestDirectoriesOwnerRefusesAnAdministratorsMember(t *testing.T) {
	member := "S-1-5-21-1004336348-1177238915-682003330-500"
	path := `C:\ProgramData\Mochi\data`
	err := directories_owner(path, member, `HOST\Administrator`, []string{directories_test_system})
	if err == nil {
		t.Fatalf("a member of Administrators is trusted as an owner")
	}
	for _, want := range []string{
		path + ` is owned by HOST\Administrator (` + member + `), not by SYSTEM, TrustedInstaller, the Administrators group, this server's account or the Mochi service's account;`,
		`icacls "` + path + `" /setowner *S-1-5-32-544`,
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not say %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "member") {
		t.Errorf("the refusal still offers membership of Administrators: %q", err)
	}
}

// A substituted drive's root, and a mapped drive's, open a directory or a
// share Windows names otherwise: the walk starts again from that name, so the
// directories above are judged rather than passed over as a root. A real root
// is walked as it is, however its name is cased or ended.
func TestDirectoriesBeneathRestartsFromTheRealRoot(t *testing.T) {
	for _, c := range []struct {
		long, final string
		names       []string
		want        string
	}{
		{`\\?\C:\`, `\\?\C:\`, []string{"ProgramData", "Mochi"}, ""},
		{`\\?\c:\`, `\\?\C:\`, []string{"data"}, ""},
		{`\\?\C:\`, `\\?\C:`, nil, ""},
		{`\\?\UNC\server\share\`, `\\?\UNC\SERVER\share`, []string{"mochi"}, ""},
		{`\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`, `\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`, []string{"mochi"}, ""},
		{`\\?\S:\`, `\\?\C:\work\substituted`, []string{"mochi", "data"}, `\\?\C:\work\substituted\mochi\data`},
		{`\\?\S:\`, `\\?\C:\work\substituted\`, nil, `\\?\C:\work\substituted`},
		{`\\?\Z:\`, `\\?\UNC\server\share\`, []string{"mochi"}, `\\?\UNC\server\share\mochi`},
		{`\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`, `\\?\D:\`, []string{"mochi"}, `\\?\D:\mochi`},
	} {
		if got := directories_beneath(c.long, c.final, c.names); got != c.want {
			t.Errorf("%s naming %s, then %q: %q, want %q", c.long, c.final, c.names, got, c.want)
		}
	}
	// What it gives is a path directories_volume splits at the real root.
	long, plain, names, err := directories_volume(directories_beneath(`\\?\S:\`, `\\?\C:\work\substituted`, []string{"data"}))
	if err != nil || long != `\\?\C:\` || plain != `C:\` || strings.Join(names, "|") != "work|substituted|data" {
		t.Errorf("the restarted walk is %q %q %q (%v), want it from C:\\", long, plain, names, err)
	}
}

// What is opened, made or renamed to relative to a directory's handle is one
// entry of that directory, never a path that reaches elsewhere.
func TestDirectoriesSingleRefusesAnythingButAName(t *testing.T) {
	for _, name := range []string{"db", ".keep", "settings.db", "data~replaced", "entry.", "entry ", "...", "a b"} {
		if err := directories_single(name); err != nil {
			t.Errorf("%q is refused: %v", name, err)
		}
	}
	for _, name := range []string{"", ".", "..", `a\b`, "a/b", `\`, "/", `..\x`, `\??\C:\x`} {
		if err := directories_single(name); err == nil {
			t.Errorf("%q is taken as one entry's name", name)
		}
	}
}

// directories_test_listing lays entries out as FILE_FULL_DIR_INFO: 68 bytes
// before each name, the next entry's offset first, rounded up to 8.
func directories_test_listing(entries ...directories_listed) []byte {
	var data []byte
	for index, entry := range entries {
		units := utf16.Encode([]rune(entry.name))
		size := 68 + 2*len(units)
		padded := (size + 7) &^ 7
		raw := make([]byte, padded)
		if index < len(entries)-1 {
			binary.LittleEndian.PutUint32(raw[0:], uint32(padded))
		}
		binary.LittleEndian.PutUint32(raw[56:], entry.attributes)
		binary.LittleEndian.PutUint32(raw[60:], uint32(2*len(units)))
		for position, unit := range units {
			binary.LittleEndian.PutUint16(raw[68+2*position:], unit)
		}
		data = append(data, raw...)
	}
	return append(data, make([]byte, 64)...)
}

// A directory is listed through its handle: each entry's name and attributes,
// . and .. left out, and a listing that runs past its buffer refused rather
// than read beyond it.
func TestDirectoriesListingReadsEachEntry(t *testing.T) {
	entries := []directories_listed{
		{".", ini_directory},
		{"..", ini_directory},
		{"db", ini_directory},
		{"settings.db", 0x20},
		{"entry.", 0x20},
		{"日本", ini_directory | ini_reparse},
	}
	listed, valid := directories_listing(directories_test_listing(entries...))
	if !valid || len(listed) != 4 {
		t.Fatalf("listed %+v (%v), want the four entries", listed, valid)
	}
	for index, want := range entries[2:] {
		if listed[index] != want {
			t.Errorf("entry %d is %+v, want %+v", index, listed[index], want)
		}
	}
	data := directories_test_listing(directories_listed{"one", 0x20}, directories_listed{"two", 0x20})
	for _, c := range []struct {
		name string
		data []byte
	}{
		{"shorter than an entry", data[:60]},
		{"a name running past the buffer", func() []byte {
			cut := append([]byte{}, data...)
			binary.LittleEndian.PutUint32(cut[60:], 4096)
			return cut
		}()},
		{"a name of an odd length", func() []byte {
			odd := append([]byte{}, data...)
			binary.LittleEndian.PutUint32(odd[60:], 5)
			return odd
		}()},
		{"a next entry inside this one", func() []byte {
			inside := append([]byte{}, data...)
			binary.LittleEndian.PutUint32(inside[0:], 8)
			return inside
		}()},
		{"a next entry past the buffer", func() []byte {
			past := append([]byte{}, data...)
			binary.LittleEndian.PutUint32(past[0:], uint32(len(past)))
			return past
		}()},
	} {
		if listed, valid := directories_listing(c.data); valid {
			t.Errorf("%s: listed %+v", c.name, listed)
		}
	}
}

// A copy is given what of a file's attributes can be set on a new file, and
// FILE_ATTRIBUTE_NORMAL when none, which clears what it started with.
func TestDirectoriesSettableKeepsWhatACopyCanBeGiven(t *testing.T) {
	for _, c := range []struct {
		attributes, settable uint32
	}{
		{0x20, 0x20},          // archive
		{0x21, 0x21},          // and read-only
		{0x2027, 0x2027},      // and hidden, system and not content indexed
		{0x80, 0x80},          // normal
		{0, 0x80},             // nothing
		{0x400 | 0x20, 0x20},  // a reparse point's, which a copy is not
		{0x800 | 0x200, 0x80}, // compressed and sparse, which need their own calls
		{0x4000 | 0x1100, 0x1100},
		{0x10, 0x80}, // a directory's
	} {
		if got := directories_settable(c.attributes); got != c.settable {
			t.Errorf("attributes 0x%x: settable 0x%x, want 0x%x", c.attributes, got, c.settable)
		}
	}
}

// What a first lock cannot replace because another process holds it is
// refused, naming it and saying what to do.
func TestDirectoriesOccupiedSaysWhatToDo(t *testing.T) {
	path := `C:\ProgramData\Mochi\data\db\settings.db`
	err := directories_occupied(path, errors.New("The process cannot access the file because it is being used by another process."))
	want := path + " cannot be replaced, since another process holds it open (The process cannot access the file because it is being used by another process.); restart the computer, then start Mochi"
	if err == nil || err.Error() != want {
		t.Errorf("the refusal is %v, want %q", err, want)
	}
	if !strings.HasSuffix(directories_suffix, "replaced") || strings.ContainsAny(directories_suffix, `\/.`) || directories_marker != ".keep" {
		t.Errorf("the suffix %q or the marker %q is not one the server can tell from its own names", directories_suffix, directories_marker)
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
	for _, refused := range []string{"os.Lstat(", "os.Stat(", "os.Open(", "os.ReadDir(", "os.MkdirAll(", "CreateDirectory(", "GetNamedSecurityInfo(", "SetNamedSecurityInfo(", "directories_resolve", "windows.FileRenameInfo,"} {
		if strings.Contains(text, refused) {
			t.Errorf("the directory checks read, make, list, rename or lock by name with %s", refused)
		}
	}
	// Only a root is opened by name; everything else through its directory.
	if count := strings.Count(text, "windows.CreateFile("); count != 1 || !strings.Contains(static_function_source(t, text, "func directories_open("), "windows.CreateFile(") {
		t.Errorf("windows.CreateFile is called %d times, want once, in directories_open", count)
	}
	if count := strings.Count(text, "directories_open("); count != 2 || !strings.Contains(static_function_source(t, text, "func directories_root("), "directories_open(long, rights)") {
		t.Errorf("directories_open is used %d times, want only by directories_root, for a volume's or a share's root", count-1)
	}
	body = static_function_source(t, text, "func directories_secure(")
	service := strings.Index(body, "accounts, err := directories_accounts()")
	walk := strings.Index(body, "handle, object, err := directories_walk(absolute, key, true, windows.WRITE_DAC|windows.FILE_LIST_DIRECTORY, trust)")
	unprotected := strings.Index(body, "if !object.persistent {\n\t\treturn false, nil\n\t}")
	described := strings.Index(body, "dacl, target, err := directories_parse(directories_descriptor(accounts...))")
	pending := strings.Index(body, "unfinished, _, err := directories_parse(directories_unfinished(accounts...))")
	locked := strings.Index(body, "locked := directories_locked(object, target)")
	first := strings.Index(body, "first := directories_first(object, trust.accounts)")
	tree := strings.Index(body, "if !locked {\n\t\tcontents = directories_tree\n\t}")
	before := strings.Index(body, "if err := contents(handle, absolute, trust); err != nil {")
	unfinished := strings.Index(body, "case first:\n\t\terr = directories_set(handle, absolute, unfinished)\n\tcase !locked:\n\t\terr = directories_set(handle, absolute, dacl)\n\t}")
	keep := strings.Index(body, "if err := directories_keep(handle, absolute); err != nil {")
	examine := strings.Index(body, "again, err := directories_examine(handle, trust)")
	judged := strings.Index(body, "directories_component(absolute, key, again, \"\", directories_object{}, trust.accounts)")
	recover := strings.Index(body, "if err := directories_recover(handle, absolute, trust); err != nil {")
	replace := strings.Index(body, "if first {\n\t\tif err := directories_aside(handle, absolute); err != nil {")
	again := strings.LastIndex(body, "if err := directories_recover(handle, absolute, trust); err != nil {")
	lock := strings.LastIndex(body, "if err := directories_set(handle, absolute, dacl); err != nil {")
	after := strings.LastIndex(body, "if err := contents(handle, absolute, trust); err != nil {")
	if service < 0 || service > walk || described < walk {
		t.Errorf("directories_secure does not name the service's account in the DACL: service@%d walk@%d described@%d", service, walk, described)
	}
	if walk < 0 || unprotected < walk || described < unprotected || pending < described || locked < pending || first < locked || tree < first || before < tree || unfinished < before {
		t.Errorf("directories_secure does not walk to the directory, leave a volume without access control lists unlocked, and judge what is in it, the whole tree when the lock changes the DACL, before the lock, unfinished on a first lock: walk@%d unprotected@%d described@%d pending@%d locked@%d first@%d tree@%d before@%d unfinished@%d", walk, unprotected, described, pending, locked, first, tree, before, unfinished)
	}
	if !strings.Contains(body, "contents := directories_check\n") {
		t.Errorf("directories_secure does not check the top level when the DACL is already the locked one")
	}
	// The marker made, the directory judged again and what a crash left put
	// back every start; on a first lock everything then put aside and moved
	// into new objects, and only then the lock's own DACL set; what is in it
	// judged again every start.
	if unfinished < 0 || keep < unfinished || examine < keep || judged < examine || recover < judged || replace < recover || again < replace || lock < again || after < lock || after == before {
		t.Errorf("directories_secure does not make the marker, judge the directory, finish an interrupted replacement, replace everything on a first lock before the lock's own DACL goes on, and judge what is in it again: unfinished@%d keep@%d examine@%d judged@%d recover@%d replace@%d again@%d lock@%d after@%d", unfinished, keep, examine, judged, recover, replace, again, lock, after)
	}
	if replace > keep && keep > 0 && (strings.Contains(body[keep:replace], "if !locked") || strings.Contains(body[keep:replace], "if first")) {
		t.Errorf("directories_secure makes the marker or finishes an interrupted replacement only on some starts:\n%s", body[keep:replace])
	}
	accounts := static_function_source(t, text, "func directories_accounts(")
	user := strings.Index(accounts, "user, err := token.GetTokenUser()")
	groups := strings.Index(accounts, "groups, err := token.GetTokenGroups()")
	named := strings.Index(accounts, "return directories_naming(user.User.Sid.String(), memberships, directories_service()), nil")
	if user < 0 || groups < user || named < groups || !strings.Contains(accounts, "directories_membership{identity: group.Sid.String(), attributes: group.Attributes}") {
		t.Errorf("directories_accounts does not name the server's account by its token's groups, and the service's:\n%s", accounts)
	}
	// The root opened as itself and walked again from the root Windows names
	// when it is not one; each directory below opened through the one above,
	// judged with it before the one above is closed, a missing one made through
	// the one above, which is judged again, and the lock's access asked only
	// of the last.
	body = static_function_source(t, text, "func directories_walk(")
	for _, want := range []string{
		"long, plain, names, err := directories_volume(path)",
		"handle, err := directories_root(long, plain, names, access)",
		"final, err := directories_final(handle)",
		"if beneath := directories_beneath(long, final, names); beneath != \"\" {",
		"if long, plain, names, err = directories_volume(beneath); err != nil {",
		"if directories_beneath(long, final, nil) != \"\" {",
		"if err := directories_component(plain, key, object, \"\", directories_object{}, trust.accounts); err != nil {",
		"for index, name := range names {",
		"if index == len(names)-1 {\n\t\t\trights |= access\n\t\t}",
		"next, err := directories_relative(handle, name, rights, windows.FILE_OPEN, 0)",
		"if create && errors.Is(err, fs.ErrNotExist) {\n\t\t\tnext, made, err = directories_make(handle, name, rights)",
		"if made {\n\t\t\tagain, err := directories_examine(handle, trust)",
		"err = directories_component(current, key, object, parent, above, trust.accounts)",
		"below, err := directories_examine(next, trust)",
		"err = directories_component(child, key, below, current, object, trust.accounts)",
		"parent, above = current, object\n\t\tcurrent, object, handle = child, below, next",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_walk does not judge the way down through handles: %q missing", want)
		}
	}
	judge := strings.Index(body, "err = directories_component(child, key, below, current, object, trust.accounts)")
	if closed := strings.Index(body[judge:], "windows.CloseHandle(handle)"); closed < 0 || strings.Contains(body[judge:judge+closed], "current, object, handle = child") {
		t.Errorf("directories_walk closes a directory's handle before its child has passed")
	}
	// Each entry listed through its directory's handle and read as itself
	// through a handle opened relative to it, at the top level each start and
	// at every depth when the lock changes the DACL, a reparse point refused,
	// never followed.
	body = static_function_source(t, text, "func directories_check(")
	if !strings.Contains(body, "listed, err := directories_list(handle, dir)") || !strings.Contains(body, "object, err := directories_read(handle, entry.name, trust)") || !strings.Contains(body, "if err := directories_entry(path, object, trust.accounts); err != nil {") {
		t.Errorf("directories_check does not read each entry through its directory's handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_tree(")
	if !strings.Contains(body, "listed, err := directories_list(handle, dir)") || !strings.Contains(body, "child, err := directories_relative(handle, entry.name, access, windows.FILE_OPEN, 0)") || !strings.Contains(body, "err = directories_branch(child, path, listable, trust)") {
		t.Errorf("directories_tree does not open each entry through its directory's handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_branch(")
	entry := strings.Index(body, "if err := directories_entry(path, object, trust.accounts); err != nil {")
	explicit := strings.Index(body, "if err := directories_explicit(path, object, trust.accounts); err != nil {")
	descend := strings.Index(body, "return directories_tree(handle, path, trust)")
	if entry < 0 || explicit < entry || descend < explicit {
		t.Errorf("directories_branch does not refuse a link, a planted owner and entries of its own before descending: entry@%d explicit@%d descend@%d", entry, explicit, descend)
	}
	body = static_function_source(t, text, "func directories_read(")
	if !strings.Contains(body, "directories_relative(parent, name, directories_reading, windows.FILE_OPEN, 0)") {
		t.Errorf("directories_read does not open the entry through its directory's handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_open(")
	if !strings.Contains(body, "windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION") {
		t.Errorf("directories_open follows a link, or lets a pipe act as the server:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_relative(")
	for _, want := range []string{
		"if err := directories_single(name); err != nil {",
		"quality := windows.SECURITY_QUALITY_OF_SERVICE{ImpersonationLevel: windows.SecurityIdentification}",
		"attributes := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: unicode, Attributes: windows.OBJ_CASE_INSENSITIVE, SecurityQoS: &quality}",
		"windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, disposition,",
		"options|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_OPEN_FOR_BACKUP_INTENT|windows.FILE_SYNCHRONOUS_IO_NONALERT",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_relative does not open one entry as itself through its directory, as identification only: %q missing", want)
		}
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
// A user in the Administrators group is not trusted as an owner, so nothing
// asks which groups an account is in, and the accounts a check trusts never
// grow; an untrusted SID is looked up only to name it, a domain lookup being
// slow, and each only once.
func TestDirectoriesTrustNoAdministratorsMembers(t *testing.T) {
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	for _, refused := range []string{"netapi32", "NetUserGetLocalGroups", "NetApiBufferFree", "directories_member(", "trust.accounts = append("} {
		if strings.Contains(text, refused) {
			t.Errorf("the checks still ask whether an account is in the Administrators group: %s", refused)
		}
	}
	body := static_function_source(t, text, "func (trust *directories_trust) learn(")
	if !strings.Contains(body, "if object.owner != \"\" && !directories_trusted(object.owner, trust.accounts) {") || !strings.Contains(body, "if rule.identity != \"\" && !directories_trustee(rule.identity, trust.accounts) {") {
		t.Errorf("learn looks up trusted accounts:\n%s", body)
	}
	body = static_function_source(t, text, "func (trust *directories_trust) lookup(")
	cached := strings.Index(body, "if name, found := trust.names[identity]; found {")
	resolve := strings.Index(body, "parsed.LookupAccount(\"\")")
	if cached < 0 || resolve < cached || !strings.Contains(body, "trust.names[identity] = name") {
		t.Errorf("lookup does not name each SID once:\n%s", body)
	}
}

// Pinned at source level: a handle another account opened before a first lock
// cannot be staged here. A first lock puts every entry aside before the lock
// and moves each into a new object after it; an entry's handle is opened
// relative to its directory's, as itself, a reparse point deleted, never
// followed, anything else judged before it is copied or made again, a file
// copied before the old one is deleted, and what is left deleted through its
// own handle.
func TestDirectoriesReplacementWorksThroughHandles(t *testing.T) {
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body := static_function_source(t, text, "func directories_aside(")
	for _, want := range []string{
		"listed, err := directories_list(handle, dir)",
		"if strings.HasSuffix(entry.name, directories_suffix) {\n\t\t\tcontinue\n\t\t}",
		"old, err := directories_relative(handle, entry.name, windows.DELETE|windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)",
		"err = directories_rename(old, handle, entry.name+directories_suffix)",
		"return directories_failure(path, \"rename\", err)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_aside does not put each entry aside through handles: %q missing", want)
		}
	}
	body = static_function_source(t, text, "func directories_recover(")
	if !strings.Contains(body, "original, found := strings.CutSuffix(entry.name, directories_suffix)") || !strings.Contains(body, "directories_move(handle, entry.name, directories_join(dir, entry.name), handle, original, directories_join(dir, original), trust)") {
		t.Errorf("directories_recover does not move each entry put aside back under its own name:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_move(")
	open := strings.Index(body, "old, err := directories_relative(from, name, directories_replacing, windows.FILE_OPEN, 0)")
	examine := strings.Index(body, "object, err := directories_examine(old, trust)")
	reparse := strings.Index(body, "if object.reparse() {\n\t\tif err := directories_remove(old); err != nil {")
	entry := strings.Index(body, "if err := directories_entry(path, object, trust.accounts); err != nil {")
	explicit := strings.Index(body, "if err := directories_explicit(path, object, trust.accounts); err != nil {")
	fresh := strings.Index(body, "fresh, err := directories_fresh(into, again, destination, trust)")
	list := strings.Index(body, "listed, err := directories_list(old, path)")
	recurse := strings.Index(body, "if err := directories_move(old, entry.name, directories_join(path, entry.name), fresh, entry.name, directories_join(destination, entry.name), trust); err != nil {")
	copied := strings.Index(body, "} else if err := directories_copy(old, path, into, again, destination); err != nil {")
	removed := strings.LastIndex(body, "if err := directories_remove(old); err != nil {")
	if open < 0 || examine < open || reparse < examine || entry < reparse || explicit < entry || strings.LastIndex(body, "fresh, err := directories_fresh(into, again, destination, trust)") < explicit || list < fresh || recurse < list || copied < recurse || removed < copied {
		t.Errorf("directories_move does not judge, then make again or copy, then delete: open@%d examine@%d reparse@%d entry@%d explicit@%d fresh@%d list@%d recurse@%d copied@%d removed@%d", open, examine, reparse, entry, explicit, fresh, list, recurse, copied, removed)
	}
	body = static_function_source(t, text, "func directories_copy(")
	create := strings.Index(body, "fresh, err := directories_relative(into, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)")
	stale := strings.Index(body, "if err := directories_stale(into, name, destination); err != nil {")
	read := strings.Index(body, "windows.ReadFile(old, buffer, &read, nil)")
	write := strings.Index(body, "windows.WriteFile(fresh, buffer[written:read], &count, nil)")
	times := strings.Index(body, "windows.SetFileInformationByHandle(fresh, windows.FileBasicInfo,")
	flush := strings.Index(body, "windows.FlushFileBuffers(fresh)")
	if create < 0 || stale < create || read < stale || write < read || times < write || flush < times || !strings.Contains(body, "basic.attributes = directories_settable(basic.attributes)") {
		t.Errorf("directories_copy does not create a new file, replacing an interrupted copy, and copy the data, the times and the attributes before flushing it: create@%d stale@%d read@%d write@%d times@%d flush@%d", create, stale, read, write, times, flush)
	}
	body = static_function_source(t, text, "func directories_rename(")
	if !strings.Contains(body, "renaming.root = parent") || !strings.Contains(body, "windows.NtSetInformationFile(handle, &block, (*byte)(unsafe.Pointer(renaming)), uint32(size), windows.FileRenameInformation)") || strings.Contains(body, "renaming.flags =") {
		t.Errorf("directories_rename does not rename relative to the directory's handle without replacing:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_remove(")
	ex := strings.Index(body, "windows.FILE_DISPOSITION_DELETE | windows.FILE_DISPOSITION_POSIX_SEMANTICS | windows.FILE_DISPOSITION_IGNORE_READONLY_ATTRIBUTE")
	fallback := strings.Index(body, "windows.SetFileInformationByHandle(handle, windows.FileDispositionInfo, &remove, 1)")
	if ex < 0 || fallback < ex || !strings.Contains(body, "windows.FileDispositionInfoEx") || !strings.Contains(body, "errors.Is(err, windows.ERROR_INVALID_PARAMETER)") {
		t.Errorf("directories_remove does not delete by the handle, POSIX semantics first:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_list(")
	if !strings.Contains(body, "windows.GetFileInformationByHandleEx(handle, class, &data[0], uint32(len(data)))") || !strings.Contains(body, "entries, valid := directories_listing(data)") {
		t.Errorf("directories_list does not list through the handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_keep(")
	if !strings.Contains(body, "directories_relative(handle, directories_marker, windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN_IF, 0)") {
		t.Errorf("directories_keep does not make the marker through the directory's handle when it is missing:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_failure(")
	if !strings.Contains(body, "errors.Is(err, windows.ERROR_SHARING_VIOLATION)") || !strings.Contains(body, "return directories_occupied(path, err)") {
		t.Errorf("directories_failure does not refuse what another process holds open:\n%s", body)
	}
}

// Pinned at source level: Windows's mitigation policies cannot be set here.
// The first thing main does is have Windows refuse a junction an account
// other than an administrator made, ignoring a Windows that lacks the policy.
func TestServerEnforcesRedirectionTrustFirst(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main(")
	guard := strings.Index(body, "directories_guard()")
	start := strings.Index(body, "{\n") + 2
	if guard < start || strings.Index(body, "windows_service_run()") < guard || strings.Index(body, "main_serve(nil)") < guard {
		t.Fatalf("main does not set the guard before it runs the service or the server:\n%s", body)
	}
	for _, line := range strings.Split(body[start:guard], "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" && !strings.HasPrefix(trimmed, "//") {
			t.Errorf("main does %q before it sets the guard", trimmed)
		}
	}
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	if !strings.Contains(text, `directories_kernel.NewProc("SetProcessMitigationPolicy")`) || !strings.Contains(text, `windows.NewLazySystemDLL("kernel32.dll")`) {
		t.Errorf("directories_guard does not find SetProcessMitigationPolicy when it runs")
	}
	body = static_function_source(t, text, "func directories_guard(")
	for _, want := range []string{
		"policy  = 16 ",
		"enforce = 1 ",
		"if directories_mitigation.Find() != nil {",
		"directories_mitigation.Call(policy, uintptr(unsafe.Pointer(&flags)), unsafe.Sizeof(flags))",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_guard does not enforce redirection trust: %q missing", want)
		}
	}
	if !strings.Contains(directories_test_other(t), "func directories_guard() {}") {
		t.Errorf("directories_guard does something off Windows")
	}
}

// directories_test_other is directories_secure_other.go.
func directories_test_other(t *testing.T) string {
	t.Helper()
	source, err := os.ReadFile("directories_secure_other.go")
	if err != nil {
		t.Fatal(err)
	}
	return string(source)
}

// Pinned at source level: the Windows checks are no-ops here. A file of
// certificates [files] domains names, and each certificate in it, is judged
// as mochi.conf is before it is read, a missing one read as missing; each key
// as that, and as a file no other account may read.
func TestDomainsCertificatesAreJudgedBeforeTheyAreRead(t *testing.T) {
	source, err := os.ReadFile("domains.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func domains_load_certs(")
	check := strings.Index(body, "err := ini_check(path)\n\tif err == nil {\n\t\t_, err = os.Stat(path)\n\t}")
	missing := strings.Index(body, "if errors.Is(err, fs.ErrNotExist) {\n\t\treturn fmt.Errorf(\"domains.conf not found: %s\", path)\n\t}")
	parse := strings.Index(body, "cfg, err := ini_parse(path)")
	certificate := strings.Index(body, "if err := ini_check(cert_path); err != nil {")
	key := strings.Index(body, "if err := ini_secret(key_path); err != nil {")
	load := strings.Index(body, "tls.LoadX509KeyPair(cert_path, key_path)")
	if check < 0 || missing < check || parse < missing || certificate < parse || key < certificate || load < key {
		t.Errorf("domains_load_certs does not judge domains.conf, its certificates and its keys, as secrets, before reading them: check@%d missing@%d parse@%d certificate@%d key@%d load@%d", check, missing, parse, certificate, key, load)
	}
	if strings.Contains(body, "ini_check(key_path)") {
		t.Errorf("domains_load_certs judges a key as a public file:\n%s", body)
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
	if body := static_function_source(t, text, "func ini_check("); !strings.Contains(body, "return ini_judge(path, false)") {
		t.Errorf("ini_check does not judge the file as a configuration:\n%s", body)
	}
	if body := static_function_source(t, text, "func ini_secret("); !strings.Contains(body, "return ini_judge(path, true)") {
		t.Errorf("ini_secret does not judge the file as a private key:\n%s", body)
	}
	body = static_function_source(t, text, "func ini_judge(")
	accounts := strings.Index(body, "accounts, err := directories_accounts()")
	walk := strings.Index(body, "absolute, folder, handle, above, err := ini_walk(path, trust)\n\tif err != nil {\n\t\treturn err\n\t}\n\tdefer windows.CloseHandle(handle)")
	read := strings.Index(body, "object, err := directories_read(handle, filepath.Base(absolute), trust)\n\tif err != nil {\n\t\treturn fmt.Errorf(")
	secret := strings.Index(body, "if secret {\n\t\tif err := directories_secret(path, object, trust.accounts); err != nil {\n\t\t\treturn err\n\t\t}\n\t}")
	refusal := strings.Index(body, "return ini_refusal(path, object, folder, above, trust.accounts)")
	if accounts < 0 || walk < accounts || read < walk || secret < read || refusal < secret {
		t.Errorf("ini_judge does not judge the way to the file and the file as itself, through the handle its directory was judged by, by the accounts the data directory names, and a key by who may read it: accounts@%d walk@%d read@%d secret@%d refusal@%d\n%s", accounts, walk, read, secret, refusal, body)
	}
	if strings.Contains(body, "ErrNotExist") {
		t.Errorf("ini_judge passes a missing file:\n%s", body)
	}
	if body := static_function_source(t, text, "func ini_folder("); !strings.Contains(body, "ini_walk(path, directories_trusting(accounts))") || !strings.Contains(body, "windows.CloseHandle(handle)") {
		t.Errorf("ini_folder does not walk to the configuration's directory:\n%s", body)
	}
	body = static_function_source(t, text, "func ini_walk(")
	if !strings.Contains(body, "folder := filepath.Dir(absolute)") || !strings.Contains(body, `handle, above, err := directories_walk(folder, "", false, 0, trust)`) || !strings.Contains(body, "return absolute, folder, handle, above, nil") {
		t.Errorf("ini_walk does not walk to the configuration's directory without making it, and keep its handle:\n%s", body)
	}
	source, err = os.ReadFile("directories_secure_other.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"func ini_folder(_ string) error { return nil }", "func ini_check(_ string) error { return nil }", "func ini_secret(_ string) error { return nil }"} {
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
