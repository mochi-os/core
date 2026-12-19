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
	"path/filepath"
	"slices"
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

// Reparse tags the tests read objects with.
const (
	directories_test_symbolic = 0xA000000C // IO_REPARSE_TAG_SYMLINK
	directories_test_cloud    = 0x9000101A // IO_REPARSE_TAG_CLOUD_1: a OneDrive placeholder
	directories_test_deduped  = 0x80000013 // IO_REPARSE_TAG_DEDUP
)

// directories_reparsing is a reparse point directories_examine would read,
// with attributes and tag, owned by owner.
func directories_reparsing(attributes, tag uint32, owner string) directories_object {
	object := directories_fixture(attributes|ini_reparse, owner)
	object.tag = tag
	return object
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
		if err := directories_component(step.path, "data", step.object, parent, above, nil, nil); err != nil {
			t.Errorf("%s is refused: %v", step.path, err)
		}
	}
	file := directories_fixture(0x20, directories_test_system,
		directories_allowing(directories_test_system, directories_test_full, 0x10),
		directories_allowing(directories_test_builtin, directories_test_full, 0x10),
		directories_allowing(directories_test_users, directories_test_execute, 0x10),
	)
	if err := ini_refusal(`C:\ProgramData\Mochi\mochi.conf`, file, `C:\ProgramData\Mochi`, inherited, nil, nil, true); err != nil {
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
	volume := directories_reparsing(ini_directory, directories_mount, "")
	volume.volume = true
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
		{"a volume mounted on the way to the data directory", mochi, "data", volume, program, trusted, []string{mochi + ` is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link; a volume mounted in a folder is named by the \\?\Volume{...}\ path mountvol lists for it`}},
		{"a junction on the way to the data directory", mochi, "data", directories_reparsing(ini_directory, directories_mount, ""), program, trusted, []string{mochi + ` is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link`}},
		{"a junction on the way to the cache", mochi, "cache", directories_reparsing(ini_directory, directories_mount, ""), program, trusted, []string{"set cache in the [directories] section"}},
		{"a symbolic link on the way to the data directory", mochi, "data", directories_reparsing(ini_directory, directories_test_symbolic, ""), program, trusted, []string{mochi + " is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link"}},
		{"a junction on the way to mochi.conf", mochi, "", directories_reparsing(ini_directory, directories_mount, ""), program, trusted, []string{mochi + " is a reparse point (a junction or link); replace it with the directory it leads to"}},
		{"a cloud folder on the way to the data directory", mochi, "data", directories_reparsing(ini_directory, directories_test_cloud, directories_test_system), program, trusted, []string{mochi + ` is a reparse point (tag 0x9000101a) that the server does not follow; set data in the [directories] section of mochi.conf to a directory whose path does not pass through it`}},
		{"a cloud folder on the way to mochi.conf", mochi, "", directories_reparsing(ini_directory, directories_test_cloud, directories_test_system), program, trusted, []string{"; replace it with an ordinary directory holding what it holds"}},
		{"a deduplicated file on the way", mochi, "data", directories_reparsing(0x20, directories_test_deduped, directories_test_system), program, trusted, []string{mochi + " is not a directory; set data in the [directories] section of mochi.conf to a directory"}},
		{"a file on the way", mochi, "data", directories_fixture(0x20, directories_test_system), program, trusted, []string{mochi + " is not a directory; set data in the [directories] section of mochi.conf to a directory"}},
		{"a file on the way to mochi.conf", mochi, "", directories_fixture(0x20, directories_test_system), program, trusted, []string{"replace it with a directory"}},
		// One on the way another account made is replaced, never taken: it
		// is made again elevated, and what the server keeps moved back in.
		{"another account's directory", mochi, "data", directory(other), program, trusted, []string{mochi + " is owned by " + other + ", not by SYSTEM, TrustedInstaller, the Administrators group, this server's account", "; rename it aside from an elevated command prompt and make it again, then move back into it the directories the server keeps there, which keep their own permissions, and write into it anew only the files you recognise, with what they should hold, never copying them from the directory renamed aside, which the account that owns it can still change, then start Mochi again"}},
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
		{"a junction on a volume without access control lists", `E:\mochi`, "data", directories_object{attributes: ini_directory | ini_reparse, tag: directories_mount, links: 1}, `E:\`, directories_object{attributes: ini_directory, links: 1}, []string{"reparse point (a junction or link)"}},
		{"the root, which Everyone may delete", `C:\`, "data", directory(directories_test_installer, directories_allowing(directories_test_everyone, directories_test_full&^0x40, 0)), "", directories_object{}, nil},
		{"the root, owned by another account", `D:\`, "data", directory(other), "", directories_object{}, []string{`D:\ is owned by ` + other}},
		{"the first directory below a root Everyone may delete in", program, "data", trusted, `C:\`, directory(directories_test_installer, directories_allowing(directories_test_everyone, 0x40, 0)), []string{`C:\ lets S-1-1-0 delete what is in it (FILE_DELETE_CHILD)`}},
	} {
		err := directories_component(c.path, c.key, c.object, c.parent, c.above, nil, nil)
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
		// A junction is not a volume, and nothing on the way is stripped of its
		// reparse point.
		if c.object.reparse() && !c.object.volume && strings.Contains(err.Error(), "Volume{") || strings.Contains(err.Error(), "fsutil") {
			t.Errorf("%s: the refusal %q names a volume's path or fsutil", c.name, err)
		}
		// Nothing another account made is offered to be taken as one's own.
		if strings.Contains(err.Error(), "setowner") || strings.Contains(err.Error(), "takeown") {
			t.Errorf("%s: the refusal %q offers to take another account's directory", c.name, err)
		}
	}
}

// directories_test_alien is err as what is not the server's, for path, which
// the server moves out, refusing the test unless it is one.
func directories_test_alien(t *testing.T, err error, path string) *directories_alien {
	t.Helper()
	var alien *directories_alien
	if !errors.As(err, &alien) || alien.path != path {
		t.Fatalf("%v is not a refusal of %s as what is not the server's", err, path)
	}
	return alien
}

// Every entry in a directory the server keeps that is not the server's is
// refused as such, to be moved out by the server itself: a junction or link,
// any other reparse point, a hard link, and one another account owns, which
// alone its maker may copy back. None is offered to be taken as the server's.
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
	for _, c := range []struct {
		name    string
		object  directories_object
		reason  string
		restore bool
	}{
		{"a junction", directories_reparsing(ini_directory, directories_mount, "S-1-5-18"), "is a reparse point (a junction or link)", false},
		{"a link to a file", directories_reparsing(0x20, directories_test_symbolic, "S-1-5-18"), "is a reparse point (a junction or link)", false},
		{"a deduplicated file", directories_reparsing(0x20, directories_test_deduped, "S-1-5-18"), "is a reparse point (tag 0x80000013) that the server does not follow", false},
		{"a cloud folder", directories_reparsing(ini_directory, directories_test_cloud, "S-1-5-18"), "is a reparse point (tag 0x9000101a) that the server does not follow", false},
		{"another account's directory", func() directories_object {
			object := directories_fixture(ini_directory, other)
			object.account = `HOST\mallory`
			return object
		}(), `is owned by HOST\mallory (` + other + `), not by SYSTEM, TrustedInstaller, the Administrators group, this server's account or the Mochi service's account`, true},
		{"an unresolved owner", directories_fixture(ini_directory, other), "is owned by " + other + ", not by SYSTEM", true},
		{"no owner", directories_fixture(ini_directory, ""), "is owned by no account, not by SYSTEM", true},
	} {
		err := directories_entry(path, c.object, accounts)
		alien := directories_test_alien(t, err, path)
		if !strings.HasPrefix(alien.reason, c.reason) || alien.restore != c.restore {
			t.Errorf("%s: refused as %q, restore %v; want %q, restore %v", c.name, alien.reason, alien.restore, c.reason, c.restore)
		}
		if text := err.Error(); strings.Contains(text, `"`) || strings.Contains(text, "setowner") || strings.Contains(text, "takeown") || strings.Contains(text, "fsutil") {
			t.Errorf("%s: the refusal %q names a command", c.name, text)
		}
	}
	// What is on the way to a directory the server keeps, and the directory
	// itself, is never offered to be taken either: one on the way is made
	// again, and the directory itself the server moves out (directories_summit).
	top := `C:\ProgramData\Mochi\data`
	err := directories_owner(top, other, `HOST\mallory`, accounts)
	var usurper *directories_usurper
	if !errors.As(err, &usurper) || usurper.path != top || usurper.made != `HOST\mallory (`+other+`)` || strings.Contains(err.Error(), "setowner") || strings.Contains(err.Error(), "takeown") || !strings.Contains(err.Error(), "rename it aside from an elevated command prompt and make it again") {
		t.Errorf("another account's data directory: err = %v, want it made again, never taken", err)
	}
	// An entry the server cannot read is moved out without the hint: what
	// is in it cannot be told.
	if alien := directories_test_alien(t, directories_barred(path, errors.New("Access is denied.")), path); alien.restore || alien.made != "" || alien.reason != "keeps the server out (Access is denied.)" {
		t.Errorf("an entry the server cannot read: %+v, want no hint to copy it back", alien)
	}
}

// A name another account chose is never put in a command: PowerShell, the
// shell an elevated Windows Terminal opens, runs $( ) in a double-quoted
// argument, and Move-Item and Remove-Item take [ ] as a wildcard. What the
// server moves out is named only as what it was, and what to do is said in
// words.
func TestDirectoriesRefusalsNameNoCommandOnAPlantedName(t *testing.T) {
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	for _, name := range []string{
		`$(iex(gc -raw ('C'+[char]58+[char]92+'Users'+[char]92+'Public'+[char]92+'p.ps1')))`,
		`[d]b`,
		`it's`,
		`a+b`,
	} {
		for _, c := range name {
			if strings.ContainsRune(`<>:"/\|?*`, c) || c < 0x20 {
				t.Fatalf("%q holds %q, which Windows refuses in a name", name, c)
			}
		}
		path := `C:\ProgramData\Mochi\data\` + name
		foreign := directories_fixture(0x20, other)
		writable := directories_fixture(0x20, directories_test_system, directories_allowing(other, directories_test_full, 0))
		refusals := []error{
			directories_entry(path, foreign, nil),
			directories_entry(path, directories_reparsing(0x20, directories_test_symbolic, other), nil),
			directories_entry(path, directories_reparsing(ini_directory, directories_mount, other), nil),
			directories_barred(path, errors.New("Access is denied.")),
			directories_crowded(path, ""),
		}
		// What the server's own entry grants another account is refused in
		// place, naming the command that removes it only when the name cannot
		// make it do more: a name that could stays out of it. A file another
		// account may write to names no command at all: its remedy is a copy,
		// checked, in words.
		for _, c := range []struct {
			err     error
			command bool
		}{{directories_writable(path, writable, nil), false}, {directories_explicit(path, writable, nil), name == "a+b"}} {
			var alien *directories_alien
			if c.err == nil || errors.As(c.err, &alien) {
				t.Errorf("the server's own %q, which another account may change: %v, want it refused in place", name, c.err)
				continue
			}
			if quoted := strings.Contains(c.err.Error(), `"`); quoted != c.command {
				t.Errorf("the refusal of the server's own %q names a command %v: %v", name, quoted, c.err)
			}
		}
		moves := []directories_movement{}
		for _, err := range refusals {
			alien := directories_test_alien(t, err, path)
			if strings.Contains(err.Error(), `"`) {
				t.Errorf("the refusal of %q names a command: %v", name, err)
			}
			moves = append(moves, directories_movement{path: path, reason: alien.reason, made: alien.made, place: `C:\ProgramData\Mochi\data~removed-0123456789abcdef\fedcba9876543210`, restore: alien.restore})
		}
		// The only commands named delete the place the server made, by its
		// own name; what was moved is named outside any.
		report := directories_reported(moves, nil).Error()
		quoted := strings.Split(report, `"`)
		for index := 1; index < len(quoted); index += 2 {
			if quoted[index] != `C:\ProgramData\Mochi\data~removed-0123456789abcdef\fedcba9876543210` {
				t.Errorf("the report of what was moved out of %q quotes %q", name, quoted[index])
			}
		}
		if !strings.Contains(report, "moved "+path+` into C:\ProgramData\Mochi\data~removed-0123456789abcdef\fedcba9876543210, made by `) {
			t.Errorf("the report of what was moved out of %q does not name what it moved: %s", name, report)
		}
	}
}

// A file in a directory the server keeps with other names (hard links)
// shares what is in it wherever those names are. One another account owns is
// not the server's, and is moved out. One the server's accounts own is never
// moved out, which would take the server's own file away, as a standard user
// could by linking its database where Windows does not stop it; nor taken as
// the server's, since a hard link takes the owner of the file it names, and
// another account may have linked in a file it can write to: it is refused
// where it is at every lock, what to do said in words.
func TestDirectoriesEntryRefusesHardLinks(t *testing.T) {
	path := `C:\ProgramData\Mochi\data\db\settings.db`
	linked := directories_fixture(0x20, directories_test_installer)
	linked.links = 2
	err := directories_entry(path, linked, nil)
	var alien *directories_alien
	var named *directories_linked
	if errors.As(err, &alien) || !errors.As(err, &named) || err.Error() != path+" has other names (hard links), which share what is in it wherever they are, and another account may have linked it in; delete it, from an elevated cmd prompt or in Explorer, never PowerShell, which runs what a name holds, unless it is a file Mochi made, in which case replace it with a copy of itself made in its directory, which has one name, then start Mochi" {
		t.Errorf("the server's own file with other names: %v, want it refused in place", err)
	}
	foreign := directories_fixture(0x20, "S-1-5-21-1004336348-1177238915-682003330-1002")
	foreign.links = 2
	if alien := directories_test_alien(t, directories_entry(path, foreign, nil), path); alien.reason != "has other names (hard links)" {
		t.Errorf("a hard link to another account's file: refused as %q", alien.reason)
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
		{"Users reading through an entry of its own", []directories_rule{directories_allowing(directories_test_users, directories_test_execute, 0)}, false, false, []string{path + ` lets S-1-5-32-545 use it with rights 0x001200a9 through an entry of its own, which locking the directory would keep; remove what it grants them from an elevated command prompt with: icacls "` + path + `" /remove:g *S-1-5-32-545 /l, then start Mochi`}},
		{"Everyone in full", []directories_rule{directories_allowing(directories_test_everyone, 0x10000000, 0)}, false, false, []string{"lets S-1-1-0 write to it (FILE_WRITE_DATA)"}},
		{"an inherit-only entry of its own", []directories_rule{directories_allowing(directories_test_users, directories_test_full, 0x0B)}, false, false, []string{"lets S-1-5-32-545"}},
		{"an entry marked inherited in a protected DACL", []directories_rule{directories_allowing(directories_test_users, directories_test_full, 0x10)}, true, false, []string{"lets S-1-5-32-545"}},
		{"Explorer's entry for an administrator, and an unreadable one", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x13),
			{kind: 0, mask: directories_test_full, flags: 0x03, identity: "S-1-5-21-1004336348-1177238915-682003330-1002", name: `HOST\admin`},
			directories_allowing("", 0x00040000, 0),
			{kind: 0, mask: directories_test_execute, flags: 0x03, identity: "S-1-5-21-1004336348-1177238915-682003330-1002", name: `HOST\admin`},
		}, false, false, []string{
			path + ` lets HOST\admin (S-1-5-21-1004336348-1177238915-682003330-1002) write to it (FILE_WRITE_DATA)`,
			`, and lets an account whose SID cannot be read change its permissions (WRITE_DAC), and lets HOST\admin (S-1-5-21-1004336348-1177238915-682003330-1002) use it with rights 0x001200a9 through entries of its own, which locking the directory would keep; remove what it grants them from an elevated command prompt with: icacls "` + path + `" /remove:g *S-1-5-21-1004336348-1177238915-682003330-1002 /l, and remove each entry whose SID cannot be read in its Security properties, then start Mochi`,
		}},
		{"a NULL DACL", nil, false, true, []string{path + " has no access control list, so every account has full control of it; give it one that grants only SYSTEM and the Administrators group full control"}},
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
		// The entry is the server's, as its owner says: it is refused where it
		// is, never moved out with what it holds.
		var alien *directories_alien
		if errors.As(err, &alien) {
			t.Errorf("%s: %v is to be moved out, want it refused in place", c.name, err)
		}
		for _, want := range c.want {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: the refusal %q does not say %q", c.name, err, want)
			}
		}
	}
	// The same folder another account owns is not the server's: its owner is
	// judged first (directories_entry), and it is moved out.
	stranger := "S-1-5-21-1004336348-1177238915-682003330-1002"
	foreign := directories_fixture(ini_directory, stranger, directories_allowing(stranger, directories_test_full, 0x03))
	if alien := directories_test_alien(t, directories_entry(`C:\ProgramData\Mochi\data\db`, foreign, []string{user}), `C:\ProgramData\Mochi\data\db`); !alien.restore || !strings.HasPrefix(alien.reason, "is owned by "+stranger) {
		t.Errorf("a folder another account owns is refused as %+v, want it moved out", alien)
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

// A file in the tree a lock judges is refused when an account the server does
// not trust may write to it, append to it, delete it or change its DACL or
// owner, through an entry inherited as well as given: one moved in beneath a
// directory whose DACL is protected keeps what it brought. What %ProgramData%
// lets Users do to the files made in it, read them, passes.
func TestDirectoriesWritableRefusesAFileOthersMayChange(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	path := `C:\ProgramData\Mochi\data\users\u1\files\moved.txt`
	// The file is the server's, as its owner says, so it is refused where it
	// is: a copy made in the directory gives it the directory's entries, once
	// checked, and never a reset, which keeps the same file and its handles.
	remedy := `; copy it within its directory from an elevated command prompt, which gives the copy the directory's permissions, check what the copy holds, since that account may have written to it, then delete the original and give the copy its name, then start Mochi`
	locked := []directories_rule{
		directories_allowing(directories_test_system, directories_test_full, 0x10),
		directories_allowing(directories_test_builtin, directories_test_full, 0x10),
		directories_allowing("S-1-3-4", 0x00020000, 0x10),
		directories_allowing(user, directories_test_full, 0x10),
	}
	for _, c := range []struct {
		name  string
		rules []directories_rule
		null  bool
		want  string // the refusal; empty when accepted
	}{
		{"the lock's entries, inherited", locked, false, ""},
		{"%ProgramData%'s, inherited", []directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x10),
			directories_allowing(directories_test_builtin, directories_test_full, 0x10),
			directories_allowing(directories_test_users, directories_test_execute, 0x10),
		}, false, ""},
		{"Users denied", []directories_rule{{kind: 1, mask: directories_test_full, identity: directories_test_users}}, false, ""},
		{"Users writing beneath only", []directories_rule{directories_allowing(directories_test_users, directories_test_modify, 0x0B)}, false, ""},
		{"Authenticated Users' Modify, inherited from where it was", append(locked[:2:2], directories_allowing(directories_test_signed, directories_test_modify, 0x10)), false, path + " lets S-1-5-11 write to it (FILE_WRITE_DATA), append to it (FILE_APPEND_DATA), delete it (DELETE)" + remedy},
		{"Users by GENERIC_WRITE", []directories_rule{directories_allowing(directories_test_users, 0x40000000, 0x10)}, false, path + " lets S-1-5-32-545 write to it (FILE_WRITE_DATA), append to it (FILE_APPEND_DATA)" + remedy},
		{"Users changing its permissions", []directories_rule{directories_allowing(directories_test_users, 0x00040000, 0x10)}, false, path + " lets S-1-5-32-545 change its permissions (WRITE_DAC)" + remedy},
		{"Users taking it", []directories_rule{directories_allowing(directories_test_users, 0x00080000, 0x10)}, false, path + " lets S-1-5-32-545 take ownership of it (WRITE_OWNER)" + remedy},
		{"a NULL DACL", nil, true, path + " has no access control list, so every account has full control of it; give it one that grants only SYSTEM and the Administrators group full control"},
	} {
		object := directories_fixture(0x20, directories_test_system, c.rules...)
		object.null = c.null
		err := directories_writable(path, object, []string{user})
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: refused: %v", c.name, err)
			}
			continue
		}
		if err == nil || err.Error() != c.want {
			t.Errorf("%s: %v, want the refusal %q", c.name, err, c.want)
		}
		var alien *directories_alien
		if errors.As(err, &alien) {
			t.Errorf("%s: %v is to be moved out, want it refused in place", c.name, err)
		}
	}
	// Pinned at source level: a file is judged so in the tree at a re-lock, a
	// directory not; at a first lock, sealed set, the file is carried into a
	// new one that takes the lock's DACL, and its own is not judged.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func directories_branch(")
	if !strings.Contains(body, "if !object.directory() {\n\t\tif sealed != nil {\n\t\t\treturn nil\n\t\t}\n\t\treturn directories_writable(path, object, trust.accounts)\n\t}") {
		t.Errorf("directories_branch does not judge who may change a file at a re-lock alone:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_move("); strings.Contains(body, "directories_writable(") || strings.Contains(body, "directories_explicit(") {
		t.Errorf("directories_move refuses, for its permissions, what the server's accounts own, which it carries into a new object:\n%s", body)
	}
}

// A file the server made, owned by the Administrators group, below a data
// directory never locked that gave Everyone Modify, carries that entry
// inherited: it is the server's, and is never refused as what is not (the
// review's probe), so a first lock carries it into a new file that takes the
// lock's DACL, and a re-lock refuses it in place.
func TestDirectoriesWritableNeverMovesTheServersOwnFile(t *testing.T) {
	object := directories_object{owner: "S-1-5-32-544", persistent: true, rules: []directories_rule{
		{kind: 0, flags: 0x10, mask: 0x001F01FF, identity: "S-1-5-18"},
		{kind: 0, flags: 0x10, mask: 0x001F01FF, identity: "S-1-5-32-544"},
		{kind: 0, flags: 0x10, mask: 0x001301BF, identity: "S-1-1-0"},
	}}
	path := `C:\ProgramData\Mochi\data\db\users.db`
	err := directories_writable(path, object, nil)
	var alien *directories_alien
	if err == nil || errors.As(err, &alien) || !strings.Contains(err.Error(), "check what the copy holds") || strings.Contains(err.Error(), "/reset") {
		t.Errorf("the server's own file that Everyone may change: %v, want it refused in place", err)
	}
	if err := directories_entry(path, object, nil); err != nil {
		t.Errorf("the server's own file is refused as not its own: %v", err)
	}
}

// What the server moves out of where it keeps the data or cache directory,
// that directory itself, is only what cannot be another account's own: one
// holding nothing but names the server writes there.
func TestDirectoriesWrittenNamesWhatTheServerKeeps(t *testing.T) {
	for _, c := range []struct {
		key, name string
		written   bool
	}{
		{"data", ".keep", true},
		{"data", "P2P", true},
		{"data", "pictrs", true},
		{"data", "audit.log", true},
		{"data", ".mochi_write_check", true},
		{"cache", ".keep", true},
		{"", ".keep", true},
		{"cache", "p2p", false},
		{"", "p2p", false},
		// Names any directory may hold, though the server writes them too:
		// one holding them may be another account's own (the review's probe).
		{"data", "db", false},
		{"data", "users", false},
		{"data", "apps", false},
		{"data", "tmp", false},
		{"data", "run", false},
		{"data", "logs", false},
		{"data", "certificates", false},
		{"data", "Documents", false},
		{"cache", "apps", false},
		{"cache", "tmp", false},
		{"cache", "certs", false},
	} {
		if written := directories_written(c.key, c.name); written != c.written {
			t.Errorf("%s in the %q directory: written %v, want %v", c.name, c.key, written, c.written)
		}
	}
	alien := &directories_alien{path: `D:\Users\bob\Documents`, reason: `is owned by HOST\bob (S-1-5-21-1-2-3-1001), ` + directories_owners, made: `HOST\bob (S-1-5-21-1-2-3-1001)`, restore: true}
	if err := directories_unmovable(alien, "data"); err.Error() != `D:\Users\bob\Documents is owned by HOST\bob (S-1-5-21-1-2-3-1001), `+directories_owners+`, so it is not the server's, and Mochi moves no directory that may be another account's own; set data in the [directories] section of mochi.conf to a directory of its own, or remove that one, then start Mochi` {
		t.Errorf("the refusal of a directory that may be another account's own is %v", err)
	}
}

// A configured file another account owns is moved out only where another
// account could have put it: the directory it is in lets one make a file
// there, change its DACL or take it. A deny entry ahead of the grant, to the
// same account or to Everyone, takes what it denies away; an inherit-only one
// does not apply to the directory.
func TestDirectoriesPlantableCountsDenyEntries(t *testing.T) {
	users := "S-1-5-32-545"
	accounts := []string{"S-1-5-21-1-2-3-1000"}
	listed := func(rules ...directories_rule) directories_object {
		return directories_object{persistent: true, rules: rules}
	}
	for _, c := range []struct {
		name      string
		object    directories_object
		plantable bool
	}{
		{"only trusted accounts", listed(directories_allowing("S-1-5-18", 0x001F01FF, 0), directories_allowing("S-1-5-21-1-2-3-1000", 0x001F01FF, 0)), false},
		{"Users making files", listed(directories_allowing(users, 0x00000002, 0x02)), true},
		{"Users reading", listed(directories_allowing(users, 0x001200A9, 0x03)), false},
		{"Users making files beneath only", listed(directories_allowing(users, 0x00000002, 0x0A)), false},
		{"Users changing its DACL", listed(directories_allowing(users, 0x00040000, 0)), true},
		{"Users denied making files first", listed(directories_rule{kind: 1, mask: 0x00000002, identity: users}, directories_allowing(users, 0x00000002, 0)), false},
		{"Everyone denied first", listed(directories_rule{kind: 1, mask: 0x001F01FF, identity: "S-1-1-0"}, directories_allowing(users, 0x00000002, 0)), false},
		// Authenticated Users holds every account that can make a file, as
		// Everyone does (the review's probe); a deny for a narrower group is
		// not counted, so the judgement fails toward moving the file.
		{"Authenticated Users denied first", listed(directories_rule{kind: 1, mask: 0x00000002, identity: "S-1-5-11"}, directories_allowing(users, 0x001200A9|0x00000002, 0), directories_allowing("S-1-5-18", 0x001F01FF, 0)), false},
		{"Interactive denied first", listed(directories_rule{kind: 1, mask: 0x00000002, identity: "S-1-5-4"}, directories_allowing(users, 0x00000002, 0)), true},
		{"Users denied first, Authenticated Users granted", listed(directories_rule{kind: 1, mask: 0x00000002, identity: users}, directories_allowing("S-1-5-11", 0x00000002, 0)), true},
		{"Users denied after the grant", listed(directories_allowing(users, 0x00000002, 0), directories_rule{kind: 1, mask: 0x00000002, identity: users}), true},
		{"Users denied only beneath", listed(directories_rule{kind: 1, mask: 0x00000002, flags: 0x0A, identity: users}, directories_allowing(users, 0x00000002, 0)), true},
		{"a NULL DACL", directories_object{persistent: true, null: true}, true},
		{"no lists kept", directories_object{}, true},
	} {
		if plantable := directories_plantable(c.object, accounts); plantable != c.plantable {
			t.Errorf("%s: plantable %v, want %v", c.name, plantable, c.plantable)
		}
	}
	// One that cannot have been planted is refused, naming its owner and
	// what to use instead, and no command.
	alien := &directories_alien{path: `D:\certificates\example.org.pem`, reason: `is owned by HOST\bob (S-1-5-21-1-2-3-1001), ` + directories_owners}
	if err := directories_settled(alien, "copy a file of your own"); err.Error() != `D:\certificates\example.org.pem is owned by HOST\bob (S-1-5-21-1-2-3-1001), `+directories_owners+`, so it is not the server's, and Mochi moves no file another account may keep as its own; copy a file of your own, then start Mochi` {
		t.Errorf("the refusal of a file that may be another account's own is %v", err)
	}
	// A directory on the way to one, owned by another account, is never to
	// be renamed aside, as a profile would be; the file is kept elsewhere.
	usurper := &directories_usurper{path: `C:\Users\bob`, made: `HOST\bob (S-1-5-21-1-2-3-1001)`}
	if err := directories_sheltered(usurper, `C:\Users\bob\certificates\example.org.pem`, "certificate in the [example.org] section of D:\\domains.conf"); strings.Contains(err.Error(), "rename") || err.Error() != `C:\Users\bob is owned by HOST\bob (S-1-5-21-1-2-3-1001), `+directories_owners+`, so that account may change what is in it, C:\Users\bob\certificates\example.org.pem among it; keep the file in a directory only SYSTEM, Administrators and the server's accounts own, and point certificate in the [example.org] section of D:\domains.conf at it, then start Mochi` {
		t.Errorf("the refusal of a profile on the way to a certificate is %v", err)
	}
}

// The owner a token gives what its process creates is not trusted for being
// that: an elevated administrator's own account, under the policy that makes
// what an administrator creates the administrator's, is refused as an owner
// like any other. At start-up such a token is made to give the Administrators
// group that ownership instead, when it holds the group, enabled, as one it
// may make an owner; a token whose owner is trusted already, or that cannot
// give the group, is left as it is.
func TestDirectoriesTrustNoTokenOwner(t *testing.T) {
	creator := "S-1-5-21-1004336348-1177238915-682003330-500"
	path := `C:\ProgramData\Mochi`
	parent := `C:\ProgramData`
	trusted := directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_system, directories_test_full, 0x03))
	owned := directories_fixture(ini_directory, creator, directories_allowing(directories_test_system, directories_test_full, 0x03))
	if err := directories_component(path, "data", owned, parent, trusted, nil, nil); err == nil || !strings.Contains(err.Error(), "is owned by "+creator) {
		t.Errorf("a directory an administrator's own account owns is accepted: %v", err)
	}
	if err := ini_refusal(path+`\mochi.conf`, directories_fixture(0x20, creator, directories_allowing(directories_test_system, directories_test_full, 0x10)), path, trusted, nil, nil, true); err == nil {
		t.Errorf("a configuration an administrator's own account owns is accepted")
	}
	const (
		enabled = 0x00000004 | 0x00000001 | 0x00000002 // enabled, mandatory, enabled by default
		owner   = 0x00000008
		deny    = 0x00000010
	)
	for _, c := range []struct {
		name   string
		owner  string
		groups []directories_membership
		want   bool
	}{
		{"an administrator's own account, the group enabled as an owner", creator, []directories_membership{{"S-1-5-32-544", enabled | owner}}, true},
		{"the Administrators group already", directories_test_builtin, []directories_membership{{"S-1-5-32-544", enabled | owner}}, false},
		{"SYSTEM", directories_test_system, []directories_membership{{"S-1-5-32-544", enabled | owner}}, false},
		{"a user not elevated, the group for denying only", creator, []directories_membership{{"S-1-5-32-544", deny}}, false},
		{"the group enabled, not as an owner", creator, []directories_membership{{"S-1-5-32-544", enabled}}, false},
		{"the group as an owner, not enabled", creator, []directories_membership{{"S-1-5-32-544", owner}}, false},
		{"another group enabled as an owner", creator, []directories_membership{{"S-1-5-32-545", enabled | owner}}, false},
		{"no group", creator, nil, false},
	} {
		if got := directories_reassign(c.owner, c.groups); got != c.want {
			t.Errorf("%s: reassign = %v, want %v", c.name, got, c.want)
		}
	}
	// Pinned at source level: tokens cannot be read here. The owners a check
	// trusts are the accounts the lock names, and nothing read from the
	// token's owner; the start-up reads the token's owner and groups, and sets
	// the group as the owner when directories_reassign says so.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body := static_function_source(t, text, "func directories_creator(")
	if !strings.Contains(body, "windows.GetTokenInformation(token, windows.TokenOwner, &buffer[0], size, &size)") {
		t.Errorf("directories_creator does not read the token's owner:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_present(")
	if !strings.Contains(body, "accounts := directories_naming(user, memberships, directories_service())\n\ttrust := directories_trusting(accounts)") || strings.Contains(body, "directories_creator") {
		t.Errorf("directories_present trusts the token's owner:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_trusting(")
	if !strings.Contains(body, "accounts: slices.Clone(accounts), owners: slices.Clone(accounts)") || strings.Contains(body, "append(") {
		t.Errorf("directories_trusting trusts an owner the accounts do not name:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_assign(")
	if !strings.Contains(body, "windows.OpenProcessToken(windows.CurrentProcess(), windows.TOKEN_QUERY|windows.TOKEN_ADJUST_DEFAULT, &token)") || !strings.Contains(body, "if err := directories_reown(token); err != nil {\n\t\twarn(") {
		t.Errorf("directories_assign does not adjust this process's own token, warning of a failure:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_reown(")
	opened := 0
	read := strings.Index(body, "owner, err := directories_creator(token)")
	groups := strings.Index(body, "groups, err := token.GetTokenGroups()")
	decided := strings.Index(body, "if !directories_reassign(owner, memberships) {\n\t\treturn nil\n\t}")
	set := strings.Index(body, "windows.SetTokenInformation(token, windows.TokenOwner, (*byte)(unsafe.Pointer(&assigned)), uint32(unsafe.Sizeof(assigned)))")
	if read < opened || groups < read || decided < groups || set < decided || !strings.Contains(body, "windows.CreateWellKnownSid(windows.WinBuiltinAdministratorsSid)") {
		t.Errorf("directories_reown does not make the Administrators group the token's owner when directories_reassign says so: read@%d groups@%d decided@%d set@%d", read, groups, decided, set)
	}
	if !strings.Contains(directories_test_other(t), "func directories_assign() {}") {
		t.Errorf("directories_assign does something off Windows")
	}
}

// The directory about to be locked is refused when a protected DACL, one a
// lock or an administrator set, lets another account delete it or change its
// DACL or owner, such as the full control Explorer gives an administrator's
// own account: a handle opened while that entry was there keeps those rights
// through the lock. The refusal names the icacls command that removes each
// such account's entries. An entry granting less is the lock's to replace.
// Anything else is judged as on the way: a DACL that still takes entries from
// its parent's, a NULL one, its owner, its kind, and what its parent lets
// other accounts do; but a junction or link there is removed, never followed,
// and any other reparse point removed, with the computer restarted.
func TestDirectoriesLockingRefusesWhatAHandleWouldKeep(t *testing.T) {
	administrator := "S-1-5-21-1004336348-1177238915-682003330-500"
	path := `C:\ProgramData\Mochi\data`
	parent := `C:\ProgramData\Mochi`
	trusted := directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_system, directories_test_full, 0x03))
	granting := func(protected bool, extra ...directories_rule) directories_object {
		object := directories_fixture(ini_directory, directories_test_system, append([]directories_rule{
			directories_allowing(directories_test_system, directories_test_full, 0x03),
			directories_allowing(directories_test_builtin, directories_test_full, 0x03),
		}, extra...)...)
		object.protected = protected
		return object
	}
	full := directories_allowing(administrator, directories_test_full, 0x03)
	named := full
	named.name = `HOST\admin`
	unlisted := directories_object{attributes: ini_directory, links: 1, persistent: true, owner: directories_test_system, protected: true, null: true}
	foreign := granting(true)
	foreign.owner = administrator
	volume := directories_reparsing(ini_directory, directories_mount, "")
	volume.volume = true
	remove := `icacls "` + path + `" /remove:g *`
	for _, c := range []struct {
		name   string
		object directories_object
		above  directories_object
		want   string // the refusal; empty when accepted
	}{
		{"the lock's own DACL", granting(true), trusted, ""},
		{"a protected DACL letting Users read", granting(true, directories_allowing(directories_test_users, directories_test_execute, 0x03)), trusted, ""},
		{"a protected DACL letting Users write and add", granting(true, directories_allowing(directories_test_users, directories_test_create, 0x03)), trusted, ""},
		{"a protected DACL letting Users only create beneath what they may delete", granting(true, directories_allowing(directories_test_users, directories_test_full, 0x0B)), trusted, ""},
		{"a protected DACL Explorer gave an administrator full control in", granting(true, named), trusted, path + ` lets HOST\admin (` + administrator + `) delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER), which a program that opened it while it did keeps after Mochi locks it; remove what it grants them from an elevated command prompt with: ` + remove + administrator + ` /l, then restart the computer, then start Mochi`},
		{"a protected DACL letting two accounts move it", granting(true, full, directories_allowing(directories_test_users, 0x00010000, 0), directories_allowing(administrator, 0x00040000, 0)), trusted, path + " lets " + administrator + " delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER), and lets S-1-5-32-545 delete it (DELETE), and lets " + administrator + " change its permissions (WRITE_DAC), which a program that opened it while it did keeps after Mochi locks it; remove what it grants them from an elevated command prompt with: " + remove + administrator + " /l, then: " + remove + directories_test_users + " /l, then restart the computer, then start Mochi"},
		{"a protected DACL with an entry whose SID cannot be read", granting(true, directories_allowing("", 0x00080000, 0)), trusted, path + " lets an account whose SID cannot be read take ownership of it (WRITE_OWNER), which a program that opened it while it did keeps after Mochi locks it; remove each entry whose SID cannot be read in the directory's Security properties, then restart the computer, then start Mochi"},
		{"the same DACL, still taking entries from its parent's", granting(false, full), trusted, path + " lets " + administrator + " delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER); remove that entry"},
		{"a NULL DACL", unlisted, trusted, path + " has no access control list"},
		{"a protected DACL, owned by another account", foreign, trusted, path + " is owned by " + administrator},
		{"a protected DACL beneath a directory Users may delete it from", granting(true), directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_users, 0x40, 0x03)), parent + " lets S-1-5-32-545 delete what is in it (FILE_DELETE_CHILD)"},
		// A link at the directory itself is in a directory other accounts make
		// entries in, so whoever made it may replace it: no command is named.
		{"a junction", directories_reparsing(ini_directory, directories_mount, ""), trusted, path + ` is a reparse point (a junction or link), which the account that made it may still replace with another, so no command is named for it; set data in the [directories] section of mochi.conf to a directory of its own, or remove the link itself, not what it leads to, then start Mochi again`},
		{"a symbolic link to a file", directories_reparsing(0x20, directories_test_symbolic, ""), trusted, path + ` is a reparse point (a junction or link), which the account that made it may still replace with another, so no command is named for it; set data in the [directories] section of mochi.conf to a directory of its own, or remove the link itself, not what it leads to, then start Mochi again`},
		{"a volume mounted there", volume, trusted, path + ` is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link; a volume mounted in a folder is named by the \\?\Volume{...}\ path mountvol lists for it`},
		{"a cloud folder", directories_reparsing(ini_directory, directories_test_cloud, directories_test_system), trusted, path + ` is a reparse point (tag 0x9000101a) that the server does not follow; remove the reparse point from an elevated command prompt with: fsutil reparsepoint delete "` + path + `", restart the computer, since a program that opened it before Mochi locked it can set it again, then start Mochi again`},
	} {
		err := directories_locking(path, "data", c.object, parent, c.above, nil, nil)
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: refused: %v", c.name, err)
			}
			continue
		}
		if err == nil || !strings.HasPrefix(err.Error(), c.want) || c.object.link() && (strings.Contains(err.Error(), "del ") || strings.Contains(err.Error(), "rmdir ")) {
			t.Errorf("%s: %v, want a refusal saying %q", c.name, err, c.want)
		}
	}
	// On the way, the same protected DACL is refused, without the command.
	if err := directories_component(path, "data", granting(true, full), parent, trusted, nil, nil); err == nil || strings.Contains(err.Error(), "/remove:g") {
		t.Errorf("a directory on the way that another account may move: %v, want it refused as on the way", err)
	}
	if err := directories_moved(path); err == nil || err.Error() != path+" is no longer the directory that was locked: another account moved it before the lock took that right away; start Mochi again" {
		t.Errorf("the refusal of a moved directory is %v", err)
	}
	// A directory never locked, which a first lock replaces with a new one, is
	// not refused for what its DACL grants, whatever it is, but its owner and
	// what its parent lets others do are judged as ever; one that is locked in
	// place, or not replaced, is judged whole.
	never := granting(false, full)
	discarded := granting(true, append([]directories_rule{{kind: 1, mask: directories_discarding, identity: "S-1-0-0"}}, full)...)
	for _, c := range []struct {
		name     string
		object   directories_object
		above    directories_object
		replaced bool
		want     string // the refusal; empty when accepted
	}{
		{"a directory never locked, replaced", never, trusted, true, ""},
		{"a NULL DACL, replaced", unlisted, trusted, true, ""},
		{"the old directory an interrupted first lock was replacing", discarded, trusted, true, ""},
		{"the old directory an interrupted first lock emptied", granting(true, append([]directories_rule{{kind: 1, mask: directories_discarded, identity: "S-1-0-0"}}, full)...), trusted, true, ""},
		{"a directory never locked, not replaced", never, trusted, false, path + " lets " + administrator},
		{"a protected DACL, replaced", granting(true, full), trusted, true, path + " lets " + administrator + " delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER), which a program"},
		{"a directory never locked, owned by another account, replaced", func() directories_object { object := never; object.owner = administrator; return object }(), trusted, true, path + " is owned by " + administrator},
		{"a directory never locked beneath one Users may delete it from, replaced", never, directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_users, 0x40, 0x03)), true, parent + " lets S-1-5-32-545 delete what is in it (FILE_DELETE_CHILD)"},
		{"a junction, replaced", directories_reparsing(ini_directory, directories_mount, ""), trusted, true, path + ` is a reparse point (a junction or link), which the account that made it may still replace with another, so no command is named for it`},
	} {
		err := directories_topmost(path, "data", c.object, parent, c.above, c.replaced, nil, nil)
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: refused: %v", c.name, err)
			}
			continue
		}
		if err == nil || !strings.HasPrefix(err.Error(), c.want) {
			t.Errorf("%s: %v, want a refusal saying %q", c.name, err, c.want)
		}
	}
	// Pinned at source level: the walk to the directory holding the one to
	// lock judges every level on the way as on the way, and the one to lock
	// is judged once it is opened through that one's handle; once it is
	// locked the walk is made again and must reach the object locked, by
	// volume and file identifier read through each handle.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body := static_function_source(t, text, "func directories_reach(")
	if strings.Contains(body, "directories_locking") || strings.Contains(body, "directories_topmost") {
		t.Errorf("directories_reach judges a directory on the way as the one to lock:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_summit(")
	if !strings.Contains(body, "top, err := directories_relative(way.handle, way.name, directories_securing, windows.FILE_OPEN, 0)") || !strings.Contains(body, "err = directories_topmost(dir, key, object, way.path, way.object, contents != directories_within, trust.accounts, trust.owners)") {
		t.Errorf("directories_summit does not judge the directory to lock through the handle of the one holding it:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_same(")
	walk := strings.Index(body, "found, _, err := directories_walk(dir, key, false, 0, trust)")
	locked := strings.Index(body, "locked, err := directories_identify(handle)")
	reached := strings.Index(body, "reached, err := directories_identify(found)")
	compared := strings.Index(body, "if reached != locked {\n\t\treturn directories_moved(dir)\n\t}")
	if walk < 0 || locked < walk || reached < locked || compared < reached || !strings.Contains(body, "if errors.Is(err, fs.ErrNotExist) {\n\t\treturn directories_moved(dir)\n\t}") {
		t.Errorf("directories_same does not walk again and compare the objects: walk@%d locked@%d reached@%d compared@%d", walk, locked, reached, compared)
	}
	body = static_function_source(t, text, "func directories_identify(")
	if !strings.Contains(body, "windows.GetFileInformationByHandleEx(handle, windows.FileIdInfo,") || !strings.Contains(body, "identifier = directories_identifier{serial: uint64(information.VolumeSerialNumber)}") {
		t.Errorf("directories_identify does not read the volume and file identifiers through the handle:\n%s", body)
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
	// A moved file keeps its entries, so the remedy copies it, or resets the
	// entries of the one moved.
	remedy := `; copy it into the data directory and delete the original, since a file moved there keeps the permissions it has now, or move it there and then reset its permissions from an elevated command prompt with: icacls "<its new path>" /reset`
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

// Every lock that changes the DACL first sets the lock's entries with a deny
// for the NULL SID, on the directory alone, ahead of them, and a start that
// finds that entry, whatever the accounts beside it, knows which lock did not
// finish: a first lock's new directory is marked with a deny of everything, a
// re-lock with a deny of DELETE alone, the old directory a first lock
// replaces with a deny of FILE_GENERIC_WRITE while what it holds is carried
// out, and of FILE_GENERIC_READ once it all is. A directory never locked, one
// with a NULL DACL, and an old directory are replaced; a new directory has its
// lock finished; any other protected DACL is a re-lock, since only an
// administrator or SYSTEM can have set it.
func TestDirectoriesFirstFindsAnUnfinishedLock(t *testing.T) {
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	for mark, rights := range map[uint32]string{directories_initial: "FA", directories_renewal: "SD", directories_discarding: "FW", directories_discarded: "FR"} {
		if got, want := directories_unfinished(mark, account), "D:PAI(D;;"+rights+";;;S-1-0-0)(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)(A;OICI;FA;;;"+account+")"; got != want {
			t.Errorf("the unfinished lock marked 0x%08x is %q, want %q", mark, got, want)
		}
	}
	if got, want := directories_unfinished(directories_initial), "D:PAI(D;;FA;;;S-1-0-0)"+strings.TrimPrefix(directories_descriptor(), "D:PAI"); got != want {
		t.Errorf("the unfinished lock naming no account is %q, want %q", got, want)
	}
	if directories_initial != directories_test_full || directories_renewal != 0x00010000 || directories_discarding != 0x00120116 || directories_discarded != 0x00120089 {
		t.Errorf("the marks are 0x%08x, 0x%08x, 0x%08x and 0x%08x, want FILE_ALL_ACCESS, DELETE, FILE_GENERIC_WRITE and FILE_GENERIC_READ", directories_initial, directories_renewal, directories_discarding, directories_discarded)
	}
	mark := directories_rule{kind: 1, mask: directories_test_full, identity: "S-1-0-0"}
	renewal := directories_rule{kind: 1, mask: 0x00010000, identity: "S-1-0-0"}
	discarding := directories_rule{kind: 1, mask: 0x00120116, identity: "S-1-0-0"}
	discarded := directories_rule{kind: 1, mask: 0x00120089, identity: "S-1-0-0"}
	for _, c := range []struct {
		name      string
		rules     []directories_rule
		protected bool
		first     bool
		unlocked  bool
		marked    uint32
	}{
		{"an unfinished re-lock", append([]directories_rule{renewal}, directories_test_expected(account)...), true, false, false, 0x00010000},
		{"an unfinished re-lock of a DACL no longer protected", append([]directories_rule{renewal}, directories_test_expected(account)...), false, true, true, 0x00010000},
		{"a first lock's new directory", append([]directories_rule{mark}, directories_test_expected(account)...), true, true, false, directories_test_full},
		{"the old directory a first lock replaces", append([]directories_rule{discarding}, directories_test_expected(account)...), true, true, true, 0x00120116},
		{"the old directory a first lock emptied", append([]directories_rule{discarded}, directories_test_expected(account)...), true, true, true, 0x00120089},
		{"a deny of something else to the NULL SID", append([]directories_rule{{kind: 1, mask: 0x00040000, identity: "S-1-0-0"}}, directories_test_expected(account)...), true, false, false, 0x00040000},
	} {
		object := directories_fixture(ini_directory, directories_test_system, c.rules...)
		object.protected = c.protected
		if got := directories_first(object); got != c.first {
			t.Errorf("%s: first = %v, want %v", c.name, got, c.first)
		}
		if got := directories_unlocked(object); got != c.unlocked {
			t.Errorf("%s: unlocked = %v, want %v", c.name, got, c.unlocked)
		}
		if got := directories_marked(object); got != c.marked {
			t.Errorf("%s: marked = 0x%08x, want 0x%08x", c.name, got, c.marked)
		}
	}
	for _, c := range []struct {
		name      string
		rules     []directories_rule
		protected bool
		null      bool
		first     bool
	}{
		{"the lock", directories_test_expected(account), true, false, false},
		{"an earlier lock naming no account", directories_test_expected(directories_test_system)[:3], true, false, false},
		{"the lock naming an account no longer configured", directories_test_expected("S-1-5-21-1004336348-1177238915-682003330-1005"), true, false, false},
		{"the lock with an administrator's own entry added", append(directories_test_expected(directories_test_system)[:3:3], directories_allowing("S-1-5-21-1004336348-1177238915-682003330-500", directories_test_full, 0)), true, false, false},
		{"a protected DACL letting Users read", []directories_rule{directories_allowing(directories_test_system, directories_test_full, 0x03), directories_allowing(directories_test_users, directories_test_execute, 0x03)}, true, false, false},
		{"an unfinished lock", append([]directories_rule{mark}, directories_test_expected(account)...), true, false, true},
		{"an unfinished lock another start laid down for other accounts", append([]directories_rule{mark}, directories_test_expected(directories_test_system)[:3]...), true, false, true},
		{"an unfinished lock with its mark last", append(directories_test_expected(account), mark), true, false, true},
		{"the lock with another account denied", append([]directories_rule{{kind: 1, mask: directories_test_full, identity: directories_test_users}}, directories_test_expected(account)...), true, false, false},
		{"the lock with the NULL SID allowed", append(directories_test_expected(account), directories_allowing("S-1-0-0", directories_test_full, 0)), true, false, false},
		{"%ProgramData%'s", []directories_rule{directories_allowing(directories_test_users, directories_test_execute, 0x13)}, false, false, true},
		{"the lock's entries, unprotected", directories_test_expected(account), false, false, true},
		{"a NULL DACL", nil, true, true, true},
	} {
		object := directories_fixture(ini_directory, directories_test_system, c.rules...)
		object.protected, object.null = c.protected, c.null
		if got := directories_first(object); got != c.first {
			t.Errorf("%s: first = %v, want %v", c.name, got, c.first)
		}
		if got, want := directories_marked(object) != 0, slices.ContainsFunc(c.rules, func(rule directories_rule) bool { return rule == mark }); got != want {
			t.Errorf("%s: marked = %v, want %v", c.name, got, want)
		}
	}
	// The mark is never the lock's own DACL.
	marked := directories_fixture(ini_directory, directories_test_system, append([]directories_rule{mark}, directories_test_expected(account)...)...)
	marked.protected = true
	if directories_locked(marked, directories_test_expected(account)) {
		t.Errorf("an unfinished lock is taken for the lock")
	}
}

// What a first lock does with what is beneath is the caller's to say: only
// the cache is cleared, and only the data directory replaced. The
// self-update's directory, in the data directory, holds the installer about
// to run and what the running server holds open, and is left as it is.
func TestDirectoriesContentsAreTheCallersToSay(t *testing.T) {
	if directories_replace == directories_clear || directories_within == directories_clear || directories_within == directories_replace {
		t.Fatalf("replacing, clearing and leaving are not three")
	}
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	for _, want := range []string{
		"protected, err := directories_secure(data_dir, directories_replace)",
		"cached, err := directories_secure(cache_dir, directories_clear)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("main_serve does not lock with %q", want)
		}
	}
	if strings.Count(body, "directories_clear") != 1 {
		t.Errorf("main_serve clears a directory other than the cache:\n%s", body)
	}
	source, err = os.ReadFile("update.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func update_install_launch("); !strings.Contains(body, "directories_secure(filepath.Dir(path), directories_within)") || strings.Contains(body, "directories_clear") || strings.Contains(body, "directories_replace") {
		t.Errorf("the self-update's directory may be cleared or replaced:\n%s", body)
	}
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	// Only the data directory's contents are carried, and nothing is replaced
	// in a directory within it.
	if body := static_function_source(t, text, "func directories_settle("); !strings.Contains(body, "replaced := contents != directories_within") || strings.Count(body, "directories_replace") != 0 {
		t.Errorf("directories_settle replaces a directory it was not asked to:\n%s", body)
	}
	if body := static_function_source(t, text, "func directories_swap("); !strings.Contains(body, "if err == nil && contents == directories_replace {\n\t\tif err = directories_tree(old, dir, descriptor, trust); err == nil {\n\t\t\terr = directories_emptied(old, dir, successor, fresh, trust)\n\t\t}\n\t}") {
		t.Errorf("directories_swap carries what is not the data directory's:\n%s", body)
	}
	if !strings.Contains(directories_test_other(t), "func directories_secure(_ string, _ directories_contents) (bool, error) {\n\treturn true, nil\n}") {
		t.Errorf("directories_secure does something off Windows")
	}
}

// A lock asks before each step it can stop at whether the service was asked
// to stop, and once it was, stops there with directories_stopped, which the
// server's start takes for a clean exit rather than a failure.
func TestDirectoriesStepStopsWhenTheServiceStops(t *testing.T) {
	t.Cleanup(func() { directories_stopping.Store(false) })
	if err := directories_step(); err != nil {
		t.Errorf("a lock nobody asked to stop stops: %v", err)
	}
	directories_stopping.Store(true)
	if err := directories_step(); !errors.Is(err, directories_stopped) {
		t.Errorf("a lock the service was asked to stop goes on: %v", err)
	}
	// Pinned at source level: the service cannot be stopped here. main_serve
	// returns 0 for a lock that stopped, and the service sets the flag as it
	// is asked to stop.
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	for _, call := range []string{"protected, err := directories_secure(data_dir, directories_replace)", "cached, err := directories_secure(cache_dir, directories_clear)"} {
		index := strings.Index(body, call)
		if index < 0 || !strings.HasPrefix(body[index+len(call):], "\n\tif errors.Is(err, directories_stopped) {\n\t\tinfo(\"%v\", err)\n\t\treturn 0\n\t}\n\tif err != nil {") {
			t.Errorf("main_serve does not end cleanly when the lock after %q stops", call)
		}
	}
	// A stop asked for once the lock is done ends the start before the server
	// listens on any port, logged as information.
	locked := strings.Index(body, "cached, err := directories_secure(cache_dir, directories_clear)")
	checked := strings.Index(body, "if directories_stopping.Load() {\n\t\tinfo(\"The server was asked to stop while it started, so it stops before serving\")\n\t\treturn 0\n\t}\n\tnet_start()")
	if locked < 0 || checked < locked || strings.Index(body, "admin_start()") < checked || strings.Index(body, "go web_start()") < checked {
		t.Errorf("main_serve does not stop before it listens when the service was asked to stop: locked@%d checked@%d", locked, checked)
	}
	// Ctrl+C while the directories are locked stops the lock as a service's
	// stop does, on Windows alone, and once they are locked signals go back
	// to what they were, a taken one stopping the start there; the wait for
	// a shutdown takes them as it always has, after everything has started.
	watching := strings.Index(body, "watched := directories_watch()")
	data := strings.Index(body, "protected, err := directories_secure(data_dir, directories_replace)")
	given := strings.Index(body, "if watched() {\n\t\tinfo(\"The server was asked to stop while it locked its directories, so it stops before serving\")\n\t\treturn 0\n\t}")
	waiting := strings.Index(body, "sig := make(chan os.Signal, 1)\n\tsignal.Notify(sig, append([]os.Signal{os.Interrupt}, extra_signals()...)...)")
	if watching < 0 || data < watching || given < locked || checked < given || waiting < strings.Index(body, "go web_start()") || strings.Count(body, "signal.Notify(") != 1 {
		t.Errorf("main_serve does not watch for a stop only while it locks its directories: watching@%d data@%d given@%d checked@%d waiting@%d", watching, data, given, checked, waiting)
	}
	// Off Windows the watch takes no signal at all.
	source, err = os.ReadFile("directories_secure_other.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func directories_watch("); !strings.Contains(body, "return func() bool { return false }") || strings.Contains(string(source), "signal.") {
		t.Errorf("directories_watch takes signals off Windows:\n%s", body)
	}
	// On Windows the first Ctrl+C stops the lock and gives the signal back, so
	// a second ends the process at once.
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func directories_watch("); !strings.Contains(body, "signal.Notify(interrupts, os.Interrupt)") || !strings.Contains(body, "case <-interrupts:\n\t\t\ttaken = true\n\t\t\tdirectories_stopping.Store(true)\n\t\t\tsignal.Stop(interrupts)") || !strings.Contains(body, "close(ended)\n\t\t<-watched\n\t\tsignal.Stop(interrupts)\n\t\treturn taken") {
		t.Errorf("directories_watch does not stop the lock on one Ctrl+C and leave a second to end the process:\n%s", body)
	}
	source, err = os.ReadFile("service_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func (m *mochi_service) Execute("); !strings.Contains(body, "case svc.Stop, svc.Shutdown:\n\t\t\t\tstatus <- svc.Status{State: svc.StopPending}\n\t\t\t\tdirectories_stopping.Store(true)\n") {
		t.Errorf("the service does not stop a lock at work when it is asked to stop:\n%s", body)
	}
	// Each step a lock can stop at asks first: between the carry's entries,
	// a copy's chunks, the tree's entries, the old directories' and each of
	// their directories' entries, and the swap's phases.
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	for function, count := range map[string]int{
		"func directories_settle(":   1,
		"func directories_survey(":   0,
		"func directories_sweep(":    1,
		"func directories_swap(":     1,
		"func directories_emptied(":  1,
		"func directories_move(":     1,
		"func directories_copy(":     2, // the copy's chunks, and a frozen copy's second reading
		"func directories_purge(":    1,
		"func directories_discard(":  1,
		"func directories_tree(":     1,
		"func directories_relock(":   1,
		"func directories_ordinary(": 0,
	} {
		if got := strings.Count(static_function_source(t, text, function), "directories_step()"); got != count {
			t.Errorf("%s asks whether to stop %d times, want %d", function, got, count)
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
		// Elevated is what every lock grants full control: SYSTEM, or the
		// Administrators group enabled, the account then left unnamed.
		if got, want := directories_elevated(c.user, c.groups), !slices.Contains(c.want, c.user); got != want {
			t.Errorf("%s: elevated = %v, want %v", c.name, got, want)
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

// A user in the Administrators group is refused as an owner like any other
// account, and what it made is made again, never taken.
func TestDirectoriesOwnerRefusesAnAdministratorsMember(t *testing.T) {
	member := "S-1-5-21-1004336348-1177238915-682003330-500"
	path := `C:\ProgramData\Mochi\data`
	err := directories_owner(path, member, `HOST\Administrator`, []string{directories_test_system})
	if err == nil {
		t.Fatalf("a member of Administrators is trusted as an owner")
	}
	for _, want := range []string{
		path + ` is owned by HOST\Administrator (` + member + `), not by SYSTEM, TrustedInstaller, the Administrators group, this server's account or the Mochi service's account;`,
		"rename it aside from an elevated command prompt and make it again",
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

// A volume mounted in a folder alone is named through that folder, a reparse
// point the walk refuses, so opened by its GUID it is walked from its own
// root when its GUID name says that is what is open; a GUID name that is not
// its root, or a drive letter's root that opens elsewhere, starts the walk
// again as before.
func TestDirectoriesRestartTakesAVolumeByItsGUID(t *testing.T) {
	volume := `\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`
	for _, c := range []struct {
		name                  string
		long, final, identity string
		names                 []string
		want                  string
	}{
		{"a volume mounted in a folder alone", volume, `\\?\C:\mount\data\`, volume, []string{"mochi"}, ""},
		{"a volume mounted in a folder, its GUID name unread", volume, `\\?\C:\mount\data\`, "", []string{"mochi"}, `\\?\C:\mount\data\mochi`},
		{"a volume whose GUID name is not its root", volume, `\\?\C:\mount\data\`, volume + `elsewhere`, []string{"mochi"}, `\\?\C:\mount\data\mochi`},
		{"a volume with a drive letter", volume, `\\?\D:\`, volume, []string{"mochi"}, ""},
		{"a volume named by no drive letter", volume, volume, volume, []string{"mochi"}, ""},
		{"a substituted drive", `\\?\S:\`, `\\?\C:\work\substituted`, volume, []string{"mochi"}, `\\?\C:\work\substituted\mochi`},
		{"a drive", `\\?\C:\`, `\\?\C:\`, "", []string{"mochi"}, ""},
	} {
		if got := directories_restart(c.long, c.final, c.identity, c.names); got != c.want {
			t.Errorf("%s: %q, want %q", c.name, got, c.want)
		}
	}
	if !directories_guid(volume) || directories_guid(`\\?\C:\`) || directories_guid(`\\?\UNC\server\share\`) {
		t.Errorf("a volume's GUID name is not told from a drive's or a share's")
	}
	// Pinned at source level: the walk reads the GUID name only for a root
	// named by one.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func directories_reach(")
	guid := strings.Index(body, "if directories_guid(long) {\n\t\t// Unread, a volume mounted in a folder alone is walked to again through\n\t\t// that folder, which the walk refuses.\n\t\tidentity, _ = directories_spelled(handle, directories_identified)\n\t}")
	restart := strings.Index(body, "if beneath := directories_restart(long, final, identity, names); beneath != \"\" {")
	if guid < 0 || restart < guid {
		t.Errorf("directories_walk does not take a volume opened by its GUID as its root: guid@%d restart@%d", guid, restart)
	}
}

// The data or cache directory is never the root of a volume or a share: the
// lock would take every other account's access to the whole volume. The
// refusal names the setting to change.
func TestDirectoriesRootedNamesTheSetting(t *testing.T) {
	for _, c := range []struct {
		path, key, want string
	}{
		{`D:\`, "data", `D:\ is the root of a volume or a share; set data in the [directories] section of mochi.conf to a directory on it`},
		{`\\server\share\`, "cache", `\\server\share\ is the root of a volume or a share; set cache in the [directories] section of mochi.conf to a directory on it`},
		{`\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`, "", `\\?\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\ is the root of a volume or a share; use a directory on it`},
	} {
		if err := directories_rooted(c.path, c.key); err == nil || err.Error() != c.want {
			t.Errorf("%s: %v, want %q", c.path, err, c.want)
		}
	}
	// Pinned at source level: the walk to a directory the server keeps and
	// locks refuses a root, once it is known to be one, before anything below
	// it is opened.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func directories_reach(")
	restart := strings.Index(body, "if beneath := directories_restart(long, final, identity, names); beneath != \"\" {")
	rooted := strings.Index(body, "if (locking || !whole) && len(names) == 0 {\n\t\twindows.CloseHandle(handle)\n\t\treturn directories_way{}, directories_rooted(plain, key)\n\t}")
	examine := strings.Index(body, "object, err := directories_examine(handle, trust)")
	if restart < 0 || rooted < restart || examine < rooted {
		t.Errorf("directories_reach does not refuse a root as a directory to lock: restart@%d rooted@%d examine@%d", restart, rooted, examine)
	}
}

// What an interrupted first lock left beside the directory it replaces is
// found by what marks it as the server's, never by its name alone: a
// directory, not a reparse point, owned by an owner the checks trust, with a
// protected DACL carrying the new directory's mark, or the mark an old one is
// given once everything it held was carried out, never the one it carries
// while it still holds what the server keeps, so a directory renamed so
// before then is not deleted. Any look-alike another account made is left
// alone. The names are random.
func TestDirectoriesLeftoverIsKnownByItsMark(t *testing.T) {
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	marked := func(mask uint32) directories_object {
		object := directories_fixture(ini_directory, directories_test_builtin, append([]directories_rule{{kind: 1, mask: mask, identity: "S-1-0-0"}}, directories_test_expected(directories_test_system)[:3]...)...)
		object.protected = true
		return object
	}
	fresh, old, carrying := marked(directories_initial), marked(directories_discarded), marked(directories_discarding)
	foreign := fresh
	foreign.owner = other
	unprotected := fresh
	unprotected.protected = false
	unlisted := fresh
	unlisted.null = true
	linked := directories_reparsing(ini_directory, directories_mount, directories_test_builtin)
	linked.protected, linked.rules = true, fresh.rules
	file := fresh
	file.attributes = 0x20
	for _, c := range []struct {
		name   string
		object directories_object
		want   int
	}{
		{"data~new-0123456789abcdef", fresh, directories_new},
		{"DATA~NEW-0123456789abcdef", fresh, directories_new},
		{"data~old-0123456789abcdef", old, directories_old},
		{"data~old-0123456789abcdef", carrying, directories_unrelated},
		{"data~new-0123456789abcdef", old, directories_unrelated},
		{"data~old-0123456789abcdef", fresh, directories_unrelated},
		{"data~new-0123456789abcdef", marked(directories_renewal), directories_unrelated},
		{"data~new-0123456789abcdef", foreign, directories_unrelated},
		{"data~new-0123456789abcdef", unprotected, directories_unrelated},
		{"data~new-0123456789abcdef", unlisted, directories_unrelated},
		{"data~new-0123456789abcdef", linked, directories_unrelated},
		{"data~new-0123456789abcdef", file, directories_unrelated},
		{"cache~new-0123456789abcdef", fresh, directories_unrelated},
		{"data", fresh, directories_unrelated},
	} {
		if got := directories_leftover(c.name, "data", c.object, nil); got != c.want {
			t.Errorf("%s, owned by %s, marked 0x%08x: %d, want %d", c.name, c.object.owner, directories_marked(c.object), got, c.want)
		}
	}
	// The directory a refusal moves what is not the server's into is known the
	// same way, by its own mark and the exact DACL it was made with; a
	// look-alike another account made, an administrator named so, or one that
	// Explorer's "Continue" gave an account of its own since, is not.
	keeping := marked(directories_keeping)
	target := slices.Clone(keeping.rules)
	untrusted := keeping
	untrusted.owner = other
	open := keeping
	open.protected = false
	continued := keeping
	continued.rules = append(slices.Clone(keeping.rules), directories_allowing(other, directories_test_full, 0x03))
	for _, c := range []struct {
		name   string
		object directories_object
		want   bool
	}{
		{"data~removed-0123456789abcdef", keeping, true},
		{"DATA~REMOVED-0123456789abcdef", keeping, true},
		{"data~removed-0123456789abcdef", fresh, false},
		{"data~removed-0123456789abcdef", untrusted, false},
		{"data~removed-0123456789abcdef", open, false},
		{"data~removed-0123456789abcdef", continued, false},
		{"data~new-0123456789abcdef", keeping, false},
		{"cache~removed-0123456789abcdef", keeping, false},
	} {
		if got := directories_keeper(c.name, "data", c.object, nil, target); got != c.want {
			t.Errorf("%s, owned by %s, marked 0x%08x: keeper = %v, want %v", c.name, c.object.owner, directories_marked(c.object), got, c.want)
		}
	}
	if got, want := directories_unfinished(directories_keeping), "D:PAI(D;;RC;;;S-1-0-0)"+strings.TrimPrefix(directories_descriptor(), "D:PAI"); got != want {
		t.Errorf("the directory to move into is made with %q, want %q", got, want)
	}
	first, second := directories_unique(), directories_unique()
	if len(first) != 16 || first == second || strings.Trim(first, "0123456789abcdef") != "" {
		t.Errorf("the random names are %q and %q, want sixteen hexadecimal digits each time different", first, second)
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
	if directories_successor != "~new-" || directories_aside != "~old-" || directories_marker != ".keep" {
		t.Errorf("the names %q, %q and %q are not the server's", directories_successor, directories_aside, directories_marker)
	}
}

// An entry a lock cannot open, copy or delete because Windows denies the
// server access is not the server's, which can always read what it made: it
// is moved out whole by the server, never taken ownership of or reset, which
// would act through what its planter put in it, nor kept, and is not held by
// another process. What the server moved is named in one refusal, each with
// the directory it went into, who made it and why, and nothing a command.
func TestDirectoriesBarredSaysWhatToDo(t *testing.T) {
	path := `C:\ProgramData\Mochi\cache\planted`
	alien := directories_test_alien(t, directories_barred(path, errors.New("Access is denied.")), path)
	if alien.reason != "keeps the server out (Access is denied.)" || alien.restore || alien.made != "" {
		t.Errorf("an entry the server cannot read is refused as %+v", alien)
	}
	crowded := `C:\ProgramData\Mochi\data\.keep`
	if alien := directories_test_alien(t, directories_crowded(crowded, `HOST\mallory (S-1-5-21-1-2-3-1001)`), crowded); alien.reason != "is a directory, where the server keeps an empty file of that name" || alien.restore {
		t.Errorf("a directory where the marker goes is refused as %+v", alien)
	}
	// What was moved, each into a directory of its own, is named all at once,
	// with what to do, in words.
	holding := `C:\ProgramData\Mochi\data~removed-0123456789abcdef`
	moves := []directories_movement{
		{path: `C:\ProgramData\Mochi\data\db\planted`, reason: "is owned by HOST\\mallory (S-1-5-21-1-2-3-1001), " + directories_owners, made: `HOST\mallory (S-1-5-21-1-2-3-1001)`, place: holding + `\aaaaaaaaaaaaaaaa`, restore: true},
		{path: `C:\ProgramData\Mochi\data\db\linked`, reason: "is a reparse point (a junction or link)", made: "", place: holding + `\bbbbbbbbbbbbbbbb`},
	}
	// Each is deleted with the directory made for it, by a command naming
	// only that directory, the server's own name, run through cmd /c so a
	// PowerShell prompt runs cmd's rmdir, which removes a link as itself.
	deleting := `cmd /c rmdir /s /q "` + holding + `\aaaaaaaaaaaaaaaa", then cmd /c rmdir /s /q "` + holding + `\bbbbbbbbbbbbbbbb"`
	want := `the server moved out what is not its own: moved C:\ProgramData\Mochi\data\db\planted into ` + holding + `\aaaaaaaaaaaaaaaa, made by HOST\mallory (S-1-5-21-1-2-3-1001), since it is owned by HOST\mallory (S-1-5-21-1-2-3-1001), ` + directories_owners + `; moved C:\ProgramData\Mochi\data\db\linked into ` + holding + `\bbbbbbbbbbbbbbbb, made by an account the server cannot read, since it is a reparse point (a junction or link); delete each with: ` + deleting + `; or if you put one there yourself, write it anew from an elevated command prompt, which makes Administrators its owner, with what it should hold, never copying what was moved, which the account that made it can still change; then start Mochi`
	if err := directories_reported(moves, nil); err.Error() != want {
		t.Errorf("the report of what was moved out is %q, want %q", err, want)
	}
	// What was moved keeps its owner and every handle open to it, so it is
	// never what is copied back: a file is written anew.
	if err := directories_reported(moves[:1], nil); !strings.HasSuffix(err.Error(), `; delete it with: cmd /c rmdir /s /q "`+holding+`\aaaaaaaaaaaaaaaa"; or if you put it there yourself, write it anew from an elevated command prompt, which makes Administrators its owner, with what it should hold, never copying what was moved, which the account that made it can still change; then start Mochi`) || strings.Contains(err.Error(), "copy it back") {
		t.Errorf("the report of one move is %q", err)
	}
	if err := directories_reported(moves[1:], nil); !strings.HasSuffix(err.Error(), `; delete it with: cmd /c rmdir /s /q "`+holding+`\bbbbbbbbbbbbbbbb"; then start Mochi`) {
		t.Errorf("the report of a move with nothing to copy back is %q", err)
	}
	// A place whose name cannot stand in a command, as an operator's path may
	// make it, is deleted as words say.
	odd := directories_movement{path: `C:\Mochi$data\db\planted`, reason: moves[1].reason, place: `C:\Mochi$data~removed-0123456789abcdef\aaaaaaaaaaaaaaaa`}
	if err := directories_reported([]directories_movement{odd}, nil); strings.Contains(err.Error(), "rmdir") || !strings.HasSuffix(err.Error(), "; delete the directory it was moved into, with all it holds, from an elevated command prompt; then start Mochi") {
		t.Errorf("the report of a move into a place no command can name is %q", err)
	}
	// One an earlier start made but stopped before it named is named now,
	// by what it was called and where it went; with no record of the move,
	// what it holds is checked before anything is deleted, since it may be
	// the operator's own, mochi.conf itself, never deleted alone.
	earlier := directories_movement{path: `$(x)`, place: holding + `\eeeeeeeeeeeeeeee`, made: `HOST\mallory (S-1-5-21-1-2-3-1001)`, earlier: true, unrecorded: true}
	if err := directories_reported([]directories_movement{earlier}, nil); err.Error() != `the server moved out what is not its own: an earlier start moved $(x) into `+holding+`\eeeeeeeeeeeeeeee, made by HOST\mallory (S-1-5-21-1-2-3-1001), and stopped before it said so; check what was moved before you delete anything, since no record says where it was moved from or why, and it may be a file or directory of yours, such as mochi.conf, which you then write anew from an elevated command prompt with what it should hold, never copying what was moved, which the account that made it can still change; otherwise delete it with: cmd /c rmdir /s /q "`+holding+`\eeeeeeeeeeeeeeee"; then start Mochi` {
		t.Errorf("THE POINT: the report of a move an earlier start made with no record is %q", err)
	}
	// With the record its place holds, the move is named as the start that
	// made it would have named it, with the same way back: here the server's
	// own mochi.conf, from the copy it made.
	{
		recorded := directories_movement{path: `C:\ProgramData\Mochi\mochi.conf`, reason: "has other names (hard links), which share what is in it wherever they are", made: `BUILTIN\Administrators (S-1-5-32-544)`, place: `C:\ProgramData\Mochi\mochi.conf~removed-0123456789abcdef\aaaaaaaaaaaaaaaa`, restore: true, own: true, copy: `C:\ProgramData\Mochi\mochi.conf`, checked: `C:\ProgramData\Mochi\mochi.conf~removed-0123456789abcdef\aaaaaaaaaaaaaaaa\mochi.conf-checked`}
		back, name, found := directories_noted(directories_noting(recorded, "mochi.conf"), recorded.place)
		if !found || name != "mochi.conf" || !back.earlier || back.unrecorded {
			t.Fatalf("THE POINT: the record of a move did not read back: %v %q %+v", found, name, back)
		}
		back.earlier = false
		if back != recorded {
			t.Errorf("THE POINT: the record of a move read back as %+v, want %+v", back, recorded)
		}
		back.earlier = true
		if err := directories_reported([]directories_movement{back}, nil); err.Error() != `the server moved out what is not its own: an earlier start moved C:\ProgramData\Mochi\mochi.conf into `+recorded.place+`, made by BUILTIN\Administrators (S-1-5-32-544), since it has other names (hard links), which share what is in it wherever they are, and stopped before it said so; check "`+recorded.checked+`", then from an elevated cmd prompt: copy "`+recorded.checked+`" "C:\ProgramData\Mochi\mochi.conf"; then start Mochi` {
			t.Errorf("THE POINT: the report of a recorded move an earlier start made is %q", err)
		}
		for _, data := range []string{"", "{}", `{"name":"x"}`, `{"name":"a\\b","path":"p"}`, `{"name":"x","path":"p"` + strings.Repeat(" ", directories_record_maximum) + "}"} {
			if _, _, found := directories_noted([]byte(data), recorded.place); found {
				t.Errorf("%.40q was read as the record of a move", data)
			}
		}
		if directories_record("mochi.conf") != "~record" || directories_record("~RECORD") != "~record~" {
			t.Errorf("a record is named %q, and %q beside what was moved called ~RECORD", directories_record("mochi.conf"), directories_record("~RECORD"))
		}
	}
	// A file [files] domains names is copied back into the data directory,
	// under a free name there, never over the path it was moved from, and the
	// setting pointed at the copy; with no such name, into a directory only
	// the server's accounts can read.
	// The copy is made from the one the server made in its place, which no
	// other account can change, never from what was moved, which the account
	// that made it may still hold open and change after it is checked.
	served := directories_movement{path: `D:\certificates\example.org.pem`, reason: moves[0].reason, made: moves[0].made, place: `D:\certificates\example.org.pem~removed-0123456789abcdef\ffffffffffffffff`, restore: true, setting: "certificate in the [example.org] section of D:\\domains.conf", copy: `C:\ProgramData\Mochi\data\example.org.pem`, checked: `D:\certificates\example.org.pem~removed-0123456789abcdef\ffffffffffffffff\example.org.pem-checked`}
	if err := directories_reported([]directories_movement{served}, nil); !strings.HasSuffix(err.Error(), `; or if you put it there yourself, check what it holds, then copy it into the data directory from an elevated command prompt with: copy "D:\certificates\example.org.pem~removed-0123456789abcdef\ffffffffffffffff\example.org.pem-checked" "C:\ProgramData\Mochi\data\example.org.pem", and point certificate in the [example.org] section of D:\domains.conf at that copy; then start Mochi`) || strings.Contains(err.Error(), `" "D:\certificates\example.org.pem"`) {
		t.Errorf("the report of a certificate moved out is %q", err)
	}
	served.copy = ""
	if err := directories_reported([]directories_movement{served}, nil); strings.Contains(err.Error(), `copy "`) || !strings.HasSuffix(err.Error(), "; or if you put it there yourself, check what "+served.checked+" holds, then copy it from an elevated command prompt into a directory only SYSTEM, Administrators and the server's accounts can read, and point certificate in the [example.org] section of D:\\domains.conf at that copy; then start Mochi") {
		t.Errorf("the report of a certificate moved out with no data directory to copy it into is %q", err)
	}
	served.copy, served.checked = `C:\ProgramData\Mochi\data\example.org.pem`, ""
	if err := directories_reported([]directories_movement{served}, nil); strings.Contains(err.Error(), `copy "`) || strings.Contains(err.Error(), `\example.org.pem"`) || !strings.HasSuffix(err.Error(), "; or if you put it there yourself, copy the file it should be from an elevated command prompt into a directory only SYSTEM, Administrators and the server's accounts can read, and point certificate in the [example.org] section of D:\\domains.conf at that copy, never copying what was moved, which the account that made it can still change; then start Mochi") {
		t.Errorf("THE POINT: the report of a certificate moved out with no copy of its own names what was moved: %q", err)
	}
	served.copy = ""
	// The server's own mochi.conf, moved out for what another account could
	// do to it, is put back from the copy the server made of it in its place,
	// which no other account can change, as what was moved may still be:
	// that copy is checked and copied back to its path, and nothing at that
	// path is deleted or renamed, where that account could have put a
	// junction.
	checked := `C:\ProgramData\Mochi\mochi.conf~removed-0123456789abcdef\aaaaaaaaaaaaaaaa\mochi.conf-checked`
	own := directories_movement{path: `C:\ProgramData\Mochi\mochi.conf`, reason: "has other names (hard links), which share what is in it wherever they are", made: `BUILTIN\Administrators (S-1-5-32-544)`, place: `C:\ProgramData\Mochi\mochi.conf~removed-0123456789abcdef\aaaaaaaaaaaaaaaa`, restore: true, own: true, copy: `C:\ProgramData\Mochi\mochi.conf`, checked: checked}
	if err := directories_reported([]directories_movement{own}, nil); !strings.HasSuffix(err.Error(), `; check "`+checked+`", then from an elevated cmd prompt: copy "`+checked+`" "C:\ProgramData\Mochi\mochi.conf"; then start Mochi`) || strings.Contains(err.Error(), "rmdir") || strings.Contains(err.Error(), "del ") || strings.Contains(err.Error(), "ren ") || strings.Contains(err.Error(), `\aaaaaaaaaaaaaaaa\mochi.conf"`) {
		t.Errorf("the report of the server's own mochi.conf moved out is %q", err)
	}
	own.copy = `C:\Mochi$(x)\mochi.conf`
	if err := directories_reported([]directories_movement{own}, nil); strings.Contains(err.Error(), `copy "`) || !strings.HasSuffix(err.Error(), `; check `+checked+`, then from an elevated cmd prompt copy it back to C:\Mochi$(x)\mochi.conf; then start Mochi`) {
		t.Errorf("the report of the server's own mochi.conf moved out from a path no command can name is %q", err)
	}
	// With no such copy, what was moved is no file to copy back, or could not
	// be copied: no copy is named, what was moved is never what is copied
	// back, the file is written anew, and never the delete alone, which would
	// have the operator delete their configuration.
	own.copy, own.checked = `C:\ProgramData\Mochi\mochi.conf`, ""
	if err := directories_reported([]directories_movement{own}, nil); strings.Contains(err.Error(), `copy "`) || strings.Contains(err.Error(), "rmdir") || strings.Contains(err.Error(), "copy it back") || !strings.HasSuffix(err.Error(), `; what was at C:\ProgramData\Mochi\mochi.conf is in `+own.place+`; write C:\ProgramData\Mochi\mochi.conf anew from an elevated cmd prompt with what it should hold, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("THE POINT: the report of the server's own mochi.conf moved out with no copy is %q", err)
	}
	// One another process held open for writing, so no copy was made of it,
	// says so.
	own.held = true
	if err := directories_reported([]directories_movement{own}, nil); !strings.HasSuffix(err.Error(), `; what was at C:\ProgramData\Mochi\mochi.conf is in `+own.place+`; another process held it open for writing, so no copy of it could be made: write C:\ProgramData\Mochi\mochi.conf anew from an elevated cmd prompt with what it should hold, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("THE POINT: the report of mochi.conf held open for writing as it was copied is %q", err)
	}
	if moved, _, ok := directories_noted(directories_noting(own, "mochi.conf"), own.place); !ok || !moved.held {
		t.Errorf("the place's record of a move held open lost that it was: %+v", moved)
	}
	own.held = false
	// mochi.conf another account owns is deleted, or put back only if the
	// operator put it there, from the copy the server made of it, never
	// from what was moved.
	planted := own
	planted.own, planted.checked, planted.made = false, checked, `HOST\mallory (S-1-5-21-1-2-3-1001)`
	if err := directories_reported([]directories_movement{planted}, nil); !strings.HasSuffix(err.Error(), `; delete it with: cmd /c rmdir /s /q "`+planted.place+`"; or if you put it there yourself, check "`+checked+`", then from an elevated cmd prompt: copy "`+checked+`" "C:\ProgramData\Mochi\mochi.conf"; then start Mochi`) {
		t.Errorf("THE POINT: the report of mochi.conf another account owns moved out is %q", err)
	}
	// Among several moves, each with a way back of its own keeps it: the
	// copy of mochi.conf to check and copy back, and a certificate's copy
	// into the data directory, from the copy the server made of it.
	own.checked = checked
	served.copy, served.checked = `C:\ProgramData\Mochi\data\example.org.pem`, `D:\certificates\example.org.pem~removed-0123456789abcdef\ffffffffffffffff\example.org.pem-checked`
	several := directories_reported([]directories_movement{earlier, own, served}, nil).Error()
	if !strings.Contains(several, `delete each with: cmd /c rmdir /s /q "`+earlier.place+`"`) || !strings.Contains(several, `; for C:\ProgramData\Mochi\mochi.conf, check "`+checked+`", then from an elevated cmd prompt: copy "`+checked+`" "C:\ProgramData\Mochi\mochi.conf"`) || !strings.HasSuffix(several, `; for D:\certificates\example.org.pem, if you put it there yourself, check what it holds, then copy it into the data directory from an elevated command prompt with: copy "`+served.checked+`" "C:\ProgramData\Mochi\data\example.org.pem", and point certificate in the [example.org] section of D:\domains.conf at that copy; then start Mochi`) || strings.Contains(several, "if you put one there yourself") {
		t.Errorf("the report of several moves, each with a way back of its own, is %q", several)
	}
	// A directory is never copied back, nor the files in it: it is made again
	// elevated and only the files the operator recognises written anew in it,
	// since a directory copied back takes what its new parent passes down,
	// and may carry a junction another account put in it, and what was moved
	// can still be changed by that account. The data or cache directory
	// itself is made again by the next start, which is stopped before files
	// are written into it.
	inner := directories_movement{path: `C:\ProgramData\Mochi\data\db`, reason: "is owned by HOST\\mallory (S-1-5-21-1-2-3-1001), " + directories_owners, made: `HOST\mallory (S-1-5-21-1-2-3-1001)`, place: holding + `\cccccccccccccccc`, restore: true, directory: true}
	if err := directories_reported([]directories_movement{inner}, nil); !strings.HasSuffix(err.Error(), "; or if it is yours, make it again from an elevated command prompt and write into it anew only the files you recognise, with what they should hold, never copying what was moved, which the account that made it can still change; then start Mochi") || strings.Contains(err.Error(), "copy back") {
		t.Errorf("THE POINT: the report of a directory moved out of the data directory is %q", err)
	}
	data := directories_movement{path: `C:\ProgramData\Mochi\data`, reason: inner.reason, made: inner.made, place: holding + `\dddddddddddddddd`, restore: true, directory: true, top: true}
	if err := directories_reported([]directories_movement{data}, nil); !strings.HasSuffix(err.Error(), "; or if it is yours, start Mochi, which makes a new directory, stop it, and write into the new directory anew from an elevated command prompt only the files you recognise, with what they should hold, never copying what was moved, which the account that made it can still change; then start Mochi") || strings.Contains(err.Error(), "copy back") {
		t.Errorf("THE POINT: the report of the data directory moved out is %q", err)
	}
	both := directories_reported([]directories_movement{moves[0], inner, moves[1]}, nil).Error()
	if !strings.HasSuffix(both, `\bbbbbbbbbbbbbbbb"; or if you put one there yourself, write it anew from an elevated command prompt, which makes Administrators its owner, with what it should hold, or for a directory that is yours, make it again from an elevated command prompt and write into it anew only the files you recognise, with what they should hold, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("THE POINT: the report of a file and a directory moved out is %q, want each way back", both)
	}
	if only := directories_reported([]directories_movement{inner, moves[1]}, nil).Error(); !strings.HasSuffix(only, `\bbbbbbbbbbbbbbbb"; or for a directory that is yours, make it again from an elevated command prompt and write into it anew only the files you recognise, with what they should hold, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("the report of a directory and a link moved out is %q, want the directory's way back alone", only)
	}
	// What the server copied in its place, which no other account can
	// change, is what is copied back: a file checked and copied to its path,
	// a directory's files the operator recognises copied into one made again,
	// the data directory's into the one the next start makes; never what was
	// moved, and what a copy lacks written anew.
	frozen := moves[0]
	frozen.checked = holding + `\aaaaaaaaaaaaaaaa\planted-checked`
	if err := directories_reported([]directories_movement{frozen}, nil); !strings.HasSuffix(err.Error(), `; or if you put it there yourself, check "`+frozen.checked+`", the copy the server made of what it held, then copy that back from an elevated command prompt, which makes Administrators its owner, with: copy "`+frozen.checked+`" "C:\ProgramData\Mochi\data\db\planted"; then start Mochi`) || strings.Contains(err.Error(), "write it anew") {
		t.Errorf("THE POINT: the report of a file moved out with a copy of the server's is %q", err)
	}
	unquotable := frozen
	unquotable.path = `C:\ProgramData\Mochi\data\db\$(x)`
	if err := directories_reported([]directories_movement{unquotable}, nil); strings.Contains(err.Error(), `copy "`) || !strings.HasSuffix(err.Error(), `; or if you put it there yourself, check `+frozen.checked+`, the copy the server made of what it held, then copy that back to C:\ProgramData\Mochi\data\db\$(x) from an elevated command prompt, which makes Administrators its owner, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("THE POINT: the report of a file with a copy, at a path no command can name, is %q", err)
	}
	copied := inner
	copied.checked = holding + `\cccccccccccccccc\db-checked`
	if err := directories_reported([]directories_movement{copied}, nil); !strings.HasSuffix(err.Error(), `; or if it is yours, make it again from an elevated command prompt and copy into it only the files you recognise from "`+copied.checked+`", the copy the server made of what it held, never that directory itself, never copying what was moved, which the account that made it can still change; then start Mochi`) || strings.Contains(err.Error(), "write into it anew") {
		t.Errorf("THE POINT: the report of a directory moved out with a copy of the server's is %q", err)
	}
	copied.partial = true
	if err := directories_reported([]directories_movement{copied}, nil); !strings.HasSuffix(err.Error(), `, never copying what was moved, which the account that made it can still change, and write anew from an elevated command prompt, with what they should hold, any files you recognise that the copy lacks, since another process held them open for writing, they could not be copied, they were too large to copy, or they were not regular files; then start Mochi`) {
		t.Errorf("THE POINT: the report of a directory whose copy lacks something it held is %q", err)
	}
	recovered := data
	recovered.checked = holding + `\dddddddddddddddd\data-checked`
	if err := directories_reported([]directories_movement{recovered}, nil); !strings.HasSuffix(err.Error(), `; or if it is yours, start Mochi, which makes a new directory, stop it, and copy into the new directory from an elevated command prompt only the files you recognise (such as the files of its db directory) from "`+recovered.checked+`", the copy the server made of what it held, never that directory itself, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("THE POINT: the report of the data directory moved out with a copy of the server's is %q", err)
	}
	// A file another process held open for writing has no copy, which its
	// way back says, alone and among others.
	held := moves[0]
	held.held = true
	if err := directories_reported([]directories_movement{held}, nil); !strings.HasSuffix(err.Error(), `; or if you put it there yourself, another process held it open for writing, so no copy of it could be made: write it anew from an elevated command prompt, which makes Administrators its owner, with what it should hold, never copying what was moved, which the account that made it can still change; then start Mochi`) {
		t.Errorf("THE POINT: the report of a file held open for writing as it was to be copied is %q", err)
	}
	// Among several, each copied entry names its own copy, and the words
	// for what has none name none.
	several = directories_reported([]directories_movement{frozen, copied, held, inner}, nil).Error()
	if !strings.Contains(several, `; for C:\ProgramData\Mochi\data\db\planted, if you put it there yourself, check "`+frozen.checked+`"`) || !strings.Contains(several, `; for C:\ProgramData\Mochi\data\db, if it is yours, make it again from an elevated command prompt and copy into it only the files you recognise from "`+copied.checked+`"`) || !strings.Contains(several, `; for C:\ProgramData\Mochi\data\db\planted, if you put it there yourself, another process held it open for writing, so no copy of it could be made`) || !strings.Contains(several, "; or for a directory that is yours, make it again from an elevated command prompt and write into it anew only the files you recognise") || strings.Contains(several, "if you put one there yourself") {
		t.Errorf("THE POINT: the report of several moves, some copied, is %q", several)
	}
	// The place's record keeps what the copy lacks.
	if moved, _, ok := directories_noted(directories_noting(copied, "db"), copied.place); !ok || !moved.partial || moved.checked != copied.checked {
		t.Errorf("the place's record of a directory whose copy lacks something lost it: %+v", moved)
	}
	// A link that is a directory is offered no way back, as any link.
	junction := directories_movement{path: moves[1].path, reason: moves[1].reason, place: moves[1].place, directory: true}
	if err := directories_reported([]directories_movement{junction}, nil); !strings.HasSuffix(err.Error(), `\bbbbbbbbbbbbbbbb"; then start Mochi`) {
		t.Errorf("the report of a junction moved out is %q", err)
	}
	// What else refused the start leads, and stays what it is; the report is
	// one errors.As finds, which stops a start wherever it is met.
	var report *directories_report
	if err := directories_reported(moves, directories_stopped); !errors.Is(err, directories_stopped) || !errors.As(err, &report) || !strings.HasPrefix(err.Error(), directories_stopped.Error()+"; the server moved out what is not its own: ") {
		t.Errorf("the report of moves with a stop is %v", err)
	}
	// With nowhere to move it, nothing is moved and no move is named; held,
	// the refusal says so, and a restart is offered; denied, the account the
	// server runs as may not, and running it as its service or elevated is.
	if err := directories_homeless(alien, `C:\ProgramData\Mochi`, errors.New("Sharing violation."), true, false); err.Error() != path+` keeps the server out (Access is denied.), so it is not the server's, and no directory to move it into can be made in C:\ProgramData\Mochi, which another process holds open; restart the computer, then start Mochi` {
		t.Errorf("the refusal with nowhere to move it is %v", err)
	}
	if err := directories_homeless(alien, `C:\ProgramData\Mochi`, errors.New("Access is denied."), false, true); err.Error() != path+` keeps the server out (Access is denied.), so it is not the server's, and no directory to move it into can be made in C:\ProgramData\Mochi (Access is denied.); start Mochi as its service, or elevated, which can move it out` {
		t.Errorf("the refusal with nowhere to move it, denied, is %v", err)
	}
	if err := directories_unmoved(alien, errors.New("Sharing violation."), true, false); !strings.HasSuffix(err.Error(), "and cannot be moved out, since another process holds it open (Sharing violation.); restart the computer, then start Mochi") {
		t.Errorf("the refusal of what cannot be moved is %v", err)
	}
	if err := directories_unmoved(alien, errors.New("Access is denied."), false, true); strings.Contains(err.Error(), "restart") || !strings.HasSuffix(err.Error(), "and cannot be moved out (Access is denied.); start Mochi as its service, or elevated, which can move it out") {
		t.Errorf("the refusal of what the server may not move is %v", err)
	}
	// A directory the server keeps that it is denied, run as an account every
	// lock grants, is no lock of Mochi's, and is moved out whole by the
	// server; to any other account it says how to run the server.
	if reason := directories_denied(errors.New("Access is denied.")); reason != "does not let the account the server runs as open it (Access is denied.), though every lock grants that account full control, so Mochi did not lock it" {
		t.Errorf("a directory denied to an account every lock grants is moved out as %q", reason)
	}
	// The server's own old directory, marked, that cannot be renamed aside
	// holds something another process has open, never what is not its own.
	if err := directories_inhabited(`C:\ProgramData\Mochi\cache`, errors.New("Access is denied.")); err.Error() != `C:\ProgramData\Mochi\cache cannot be renamed aside, since another process holds something in it open (Access is denied.); restart the computer, then start Mochi` {
		t.Errorf("the refusal of the old directory held is %v", err)
	}
	// A full volume met making a directory or a file says so.
	if err := directories_exhausted("create", `C:\ProgramData\Mochi\data~new-0123456789abcdef\db`, errors.New("There is not enough space on the disk.")); err.Error() != `could not create C:\ProgramData\Mochi\data~new-0123456789abcdef\db, since its volume is full (There is not enough space on the disk.); free space on it, then start Mochi again` {
		t.Errorf("the refusal of a full volume is %v", err)
	}
	// A directory the server keeps that is a link names no command: the
	// account that made it may replace it with another by then.
	if err := directories_replaceable(`D:\data`, "data"); err == nil || strings.Contains(err.Error(), `del "`) || strings.Contains(err.Error(), `rmdir "`) || !strings.Contains(err.Error(), "so no command is named for it; set data in the [directories] section of mochi.conf to a directory of its own") {
		t.Errorf("the refusal of a link where a directory the server keeps goes is %v", err)
	}
	// A directory the server must list or rename in, held open by another
	// process, is said to be held, not to be replaced; a claim another start
	// holds says so, without a restart.
	if err := directories_busy(`C:\ProgramData\Mochi`, errors.New("Sharing violation."), "listing it"); err == nil || err.Error() != `C:\ProgramData\Mochi is held open by another process (Sharing violation.), which keeps the server from listing it; close what holds it, or restart the computer, then start Mochi` {
		t.Errorf("the refusal of a directory held open is %v", err)
	}
	if err := directories_contended(`C:\ProgramData\Mochi\data`, errors.New("Sharing violation.")); err == nil || strings.Contains(err.Error(), "restart") || !strings.Contains(err.Error(), "which may be another start of Mochi") {
		t.Errorf("the refusal of a claim another process holds is %v", err)
	}
	// An interrupted first lock whose new directory the server does not take
	// for its own makes no other, naming each one beside it and who made it.
	unclaimed := []directories_claimant{{path: `D:\data~new-0123456789abcdef`, made: `HOST\alice (S-1-5-21-1-2-3-1001)`}, {path: `D:\data~new-fedcba9876543210`}}
	// It never says to start the server as the account that made one, which
	// may be any account, but the way round by hand; and since the server
	// moved nothing, and so made no copy, what another account may have made
	// or changed is never copied back: the files are written anew.
	if err := directories_stranded(`D:\data`, unclaimed, true); err == nil || !strings.Contains(err.Error(), `but the server does not take D:\data~new-0123456789abcdef, made by HOST\alice (S-1-5-21-1-2-3-1001), or D:\data~new-fedcba9876543210, made by an account the server cannot read, for its own, and finishes no replacement another account may have begun; rename D:\data, if it is there, and that new directory aside from an elevated command prompt, to names of your own, start Mochi, which makes a new directory, stop it, and write into the new directory anew from an elevated command prompt only the files you recognise, with what they should hold, never copying them from a directory renamed aside, which the account that made it can still change; then start Mochi`) || strings.Contains(err.Error(), "setowner") || strings.Contains(err.Error(), "as the account") || strings.Contains(err.Error(), "copy back") {
		t.Errorf("THE POINT: the refusal of a replacement with no new directory the server takes is %v", err)
	}
	// With none, the directory still being emptied holds what had not been
	// carried, and is renamed aside, the files the operator recognises written
	// anew; one emptied holds nothing to keep.
	if err := directories_stranded(`D:\data`, nil, true); err == nil || !strings.Contains(err.Error(), `D:\data still holds what had not been carried out of it`) || !strings.HasSuffix(err.Error(), `rename D:\data aside from an elevated command prompt, start Mochi, which makes a new directory, stop it, and write into the new directory anew from an elevated command prompt only the files you recognise, with what they should hold, never copying them from the one renamed aside, which another account may still change; then start Mochi`) || strings.Contains(err.Error(), "backup") || strings.Contains(err.Error(), "copy back") {
		t.Errorf("THE POINT: the refusal of a replacement with no new directory, still being emptied, is %v", err)
	}
	if err := directories_stranded(`D:\data`, nil, false); err == nil || !strings.Contains(err.Error(), "and none is there; restore it from a backup") {
		t.Errorf("the refusal of a replacement with no new directory is %v", err)
	}
	// A volume too full to carry a file into says how much room is needed.
	if err := directories_full(`D:\data\db\large.db`, `D:\data~new-0123456789abcdef\db\large.db`, 3<<30, errors.New("There is not enough space on the disk.")); err == nil || !strings.HasSuffix(err.Error(), "since its volume is full (There is not enough space on the disk.); free at least the size of that file, 3.0 GiB, on it, then start Mochi again") {
		t.Errorf("the refusal of a full volume is %v", err)
	}
	for size, want := range map[int64]string{0: "0 bytes", 1023: "1023 bytes", 1024: "1.0 KiB", 1536 << 20: "1.5 GiB"} {
		if got := directories_size(size); got != want {
			t.Errorf("%d bytes read %q, want %q", size, got, want)
		}
	}
	// The trust names the directory a lock is at work in, the data directory
	// for one within it, and whether the server runs elevated.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func directories_fasten("); !strings.Contains(body, "trust.kept = absolute\n\tif contents == directories_within && data_dir != \"\" {\n\t\tif data, err := filepath.Abs(data_dir); err == nil {\n\t\t\ttrust.kept = data\n\t\t}\n\t}") || strings.Index(body, "trust.kept = absolute") > strings.Index(body, "directories_reach(") {
		t.Errorf("directories_lock does not name the directory it is at work in before it judges anything:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_present("); !strings.Contains(body, "trust.elevated = directories_elevated(user, memberships)") {
		t.Errorf("directories_present does not say whether the server runs elevated:\n%s", body)
	}
	// A directory where the marker goes, and what cannot be deleted for what
	// it is, is moved out, and the marker made again.
	if body := static_function_source(t, string(source), "func directories_keep("); !strings.Contains(body, "if err := directories_dispose(handle, directories_marker, path, directories_crowded(path, directories_proprietor(object.owner, object.account)), trust); err != nil {") || strings.Count(body, "return true, directories_remark(handle, path, trust)") != 3 {
		t.Errorf("directories_keep does not move a directory where the marker goes out:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_unkeep("); !strings.Contains(body, "return directories_expel(handle, name, alien, trust)") || strings.Count(body, "directories_dispose(") != 2 {
		t.Errorf("directories_unkeep does not move out what it cannot delete:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_enumerate("); !strings.Contains(body, "if directories_held(err) {\n\t\treturn nil, directories_busy(path, err, \"listing it\")\n\t}") {
		t.Errorf("directories_enumerate does not say a directory held open is held:\n%s", body)
	}
	// The directory what is not the server's is moved into is found again by
	// its owner and its exact DACL, or made through the handle of the
	// directory holding the data or cache directory, with the lock's DACL and
	// the mark as it is made, under a random name.
	// One start keeps the one it found or made open, and moves everything
	// into it, closing it when the lock is done.
	if body := static_function_source(t, string(source), "func (trust *directories_trust) shelter("); !strings.Contains(body, "if trust.haven != 0 {\n\t\treturn trust.haven, trust.refuge, nil\n\t}") {
		t.Errorf("shelter does not keep the directory it found or made:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_lock("); !strings.Contains(body, "err = directories_announced(err, trust)\n\ttrust.release()") {
		t.Errorf("directories_lock does not close the directory it moved into once it named what it moved:\n%s", body)
	}
	keeper := static_function_source(t, string(source), "func (trust *directories_trust) harbour(")
	marked := strings.Index(keeper, "descriptor, _, target, err := directories_parse(directories_unfinished(directories_keeping, trust.accounts...))")
	reached := strings.Index(keeper, "way, err := directories_reach(trust.kept, \"\", false, false, 0, trust)")
	found := strings.Index(keeper, "!directories_keeper(entry.name, way.name, object, trust.owners, target)")
	claimed := strings.Index(keeper, "directories_claim(way.handle, entry.name, path, identifier, directories_reading)")
	named := strings.Index(keeper, "name := way.name + directories_removal + directories_unique()")
	made := strings.Index(keeper, "made, created, err := directories_make(way.handle, name, directories_reading, directories_sharing, descriptor)")
	if marked < 0 || reached < marked || found < reached || claimed < found || named < claimed || made < named || !strings.Contains(keeper, "if !created {") {
		t.Errorf("shelter does not find or make the directory to move into through handles, locked as it is made: marked@%d reached@%d found@%d claimed@%d named@%d made@%d", marked, reached, found, claimed, named, made)
	}
	// Each move goes into a directory of its own, made locked in it, and is a
	// rename of what was judged, as itself; the move is recorded, and the
	// directory made for it deleted when the move fails.
	expel := static_function_source(t, string(source), "func directories_expel(")
	sheltered := strings.Index(expel, "shelter, holding, err := trust.shelter()")
	// The place is made, and held until it is named, sharing no deletion, so
	// another start's recall cannot take it for an earlier start's.
	placed := strings.Index(expel, "made, created, err := directories_make(shelter, called, directories_reading|windows.DELETE|windows.WRITE_DAC, directories_claiming, descriptor)")
	// What the move is, and its way back, is written in the place before the
	// rename, so a start that stops between the two leaves the next one all
	// it needs to say (directories_recalled); a failed move takes the record
	// out with the place.
	inscribed := strings.Index(expel, "move := directories_movement{path: alien.path, reason: alien.reason, made: alien.made, place: place, restore: alien.restore, directory: directory}\n\trecord := directories_inscribe(made, name, move)")
	renamed := strings.Index(expel, "if err := directories_rename(entry, made, name); err != nil {\n\t\tif record != \"\" {\n\t\t\tdirectories_erase(made, record)\n\t\t}\n\t\tdirectories_remove(made)\n\t\twindows.CloseHandle(made)\n\t\treturn directories_unmoved(alien, err, directories_held(err), directories_forbidden(err))\n\t}")
	kept := strings.Index(expel, "trust.places = append(trust.places, made)")
	recorded := strings.Index(expel, "trust.moved = append(trust.moved, move)")
	if sheltered < 0 || placed < sheltered || inscribed < placed || renamed < inscribed || kept < renamed || recorded < kept || strings.Contains(expel, "defer windows.CloseHandle(made)") {
		t.Errorf("directories_expel does not move each entry into a directory of its own, recorded there first, kept open until it is named: sheltered@%d placed@%d inscribed@%d renamed@%d kept@%d recorded@%d", sheltered, placed, inscribed, renamed, kept, recorded)
	}
	inscribe := static_function_source(t, string(source), "func directories_inscribe(")
	if !strings.Contains(inscribe, "directories_relative(place, record, windows.GENERIC_WRITE|directories_reading, windows.FILE_OVERWRITE_IF, windows.FILE_NON_DIRECTORY_FILE)") || !strings.Contains(inscribe, "data := directories_noting(move, name)") || !strings.Contains(inscribe, "windows.FlushFileBuffers(file)") {
		t.Errorf("directories_inscribe does not write the record through the place's handle:\n%s", inscribe)
	}
	// The place carries the mark of a move not yet named until the refusal
	// naming it is made, which takes the mark off, so a start that stops
	// between the two leaves a place the next start names.
	if !strings.Contains(expel, "descriptor, _, _, err := directories_parse(directories_unfinished(directories_pending, trust.accounts...))") {
		t.Errorf("directories_expel does not mark the place it makes as not yet named:\n%s", expel)
	}
	announced := static_function_source(t, string(source), "func directories_announced(")
	unmarked := strings.Index(announced, "descriptor, _, _, failed := directories_parse(directories_descriptor(trust.accounts...))")
	sealed := strings.Index(announced, "directories_seal(place, \"\", descriptor)")
	reported := strings.Index(announced, "reported := directories_reported(trust.moved, err)")
	if unmarked < 0 || sealed < unmarked || reported < sealed {
		t.Errorf("directories_announced does not take the mark off each place before it names the moves: unmarked@%d sealed@%d reported@%d", unmarked, sealed, reported)
	}
	recall := static_function_source(t, string(source), "func directories_recall(")
	if !strings.Contains(recall, "!directories_keeper(entry.name, stem, object, trust.owners, target)") || !strings.Contains(recall, "directories_recalled(shelter, holding, place.name, trust)") {
		t.Errorf("directories_recall does not look in the server's own directories beside it for places not yet named:\n%s", recall)
	}
	recalled := static_function_source(t, string(source), "func directories_recalled(")
	if !strings.Contains(recalled, "handle, err := directories_create(shelter, name, directories_reading|windows.FILE_LIST_DIRECTORY|windows.DELETE|windows.WRITE_DAC, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE, directories_claiming, nil)") {
		t.Errorf("directories_recalled does not open a place asking DELETE and sharing none, so the start holding it keeps it:\n%s", recalled)
	}
	if !strings.Contains(recalled, "directories_marked(object) != directories_pending") || !strings.Contains(recalled, "!directories_trusted(object.owner, trust.owners)") || !strings.Contains(recalled, "directories_remove(handle)") || !strings.Contains(recalled, "trust.places = append(trust.places, handle)") || !strings.Contains(recalled, "earlier: true, unrecorded: true") {
		t.Errorf("directories_recalled does not name a marked place, or delete an empty one:\n%s", recalled)
	}
	// A place is named from its record when it holds one the server wrote,
	// with the way back the start that made it would have given; without
	// one, as unrecorded, passing over the record and the copy the server
	// made when it picks what was moved.
	recollect := strings.Index(recalled, "if move, name, found := directories_recollected(handle, place, held, trust); found {")
	unrecorded := strings.Index(recalled, "earlier: true, unrecorded: true")
	if recollect < 0 || unrecorded < recollect || !strings.Contains(recalled, `lower != "~record" && lower != "~record~" && !strings.HasSuffix(lower, "-checked")`) {
		t.Errorf("THE POINT: directories_recalled does not read the place's record before naming it unrecorded: recollect@%d unrecorded@%d", recollect, unrecorded)
	}
	recollected := static_function_source(t, string(source), "func directories_recollected(")
	if !strings.Contains(recollected, "object.links == 1 && directories_trusted(object.owner, trust.owners)") || !strings.Contains(recollected, "move, name, ok := directories_noted(data, path)") || !strings.Contains(recollected, "!names[strings.ToLower(name)]") || !strings.Contains(recollected, "!names[strings.ToLower(name+\"-checked\")]") {
		t.Errorf("directories_recollected does not read only the server's own record, naming only what the place holds:\n%s", recollected)
	}
	for _, function := range []string{"func directories_fasten(", "func ini_judged("} {
		if body := static_function_source(t, string(source), function); !strings.Contains(body, "directories_recall(") {
			t.Errorf("%s does not name what an earlier start moved and did not name", function)
		}
	}
	// What it moves is read as a file or a directory, through the handle it
	// moves by, before anything is made for it; what cannot be read is not
	// moved, since the refusal could not say how to put it back.
	read := strings.Index(expel, "if err := windows.GetFileInformationByHandle(entry, &information); err != nil {\n\t\treturn directories_unmoved(alien, err, directories_held(err), directories_forbidden(err))\n\t}")
	kind := strings.Index(expel, "directory := information.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0")
	if read < 0 || kind < read || sheltered < kind {
		t.Errorf("directories_expel does not read what it moves as a file or a directory first: read@%d kind@%d sheltered@%d", read, kind, sheltered)
	}
	// The data or cache directory itself is moved out as such, so the
	// refusal says the next start makes it again.
	if body := static_function_source(t, string(source), "func directories_evict("); !strings.Contains(body, "if err := directories_expel(top, name, alien, trust); err != nil {\n\t\treturn err\n\t}\n\ttrust.moved[len(trust.moved)-1].top = true\n\tdirectories_inscribe(trust.places[len(trust.places)-1], name, trust.moved[len(trust.moved)-1])\n\treturn directories_evicted") {
		t.Errorf("directories_evict does not move the directory out as the one the server keeps:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_dispose("); !strings.Contains(body, "if !errors.As(err, &alien) || !strings.EqualFold(alien.path, path) {\n\t\treturn err\n\t}") || !strings.Contains(body, "return directories_expel(entry, name, alien, trust)") {
		t.Errorf("directories_dispose moves out what it was not given:\n%s", body)
	}
	// The start that moved anything is refused naming it all; the moves are
	// never lost to another refusal.
	if body := static_function_source(t, string(source), "func directories_lock("); !strings.Contains(body, "if errors.Is(err, directories_evicted) && len(trust.moved) > 0 {\n\t\terr = nil\n\t}\n\terr = directories_announced(err, trust)") {
		t.Errorf("directories_lock does not name what it moved:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_announced("); !strings.Contains(body, "if len(trust.moved) == 0 {\n\t\treturn err\n\t}") {
		t.Errorf("directories_announced names moves when there are none:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_claim("); !strings.Contains(body, "return 0, directories_contended(path, err)") {
		t.Errorf("directories_claim does not say another start may hold what it claims:\n%s", body)
	}
	// The directory the server keeps is its operator's to name: a reparse
	// point there that is no link has the command that removes it.
	if err := directories_untagged(path, directories_test_cloud, false); err == nil || err.Error() != path+` is a reparse point (tag 0x9000101a) that the server does not follow; remove the reparse point from an elevated command prompt with: fsutil reparsepoint delete "`+path+`", then start Mochi again` {
		t.Errorf("the refusal of a reparse point is %v", err)
	}
	// Pinned at source level: Windows's refusals cannot be staged here. What is
	// there is read through a handle the lock above grants, a pending delete
	// told from a denial by its status, a reparse point named, by its listing
	// when nothing else can be read, and anything else denied moved out
	// beside the directory the lock is at work in.
	body := static_function_source(t, string(source), "func directories_cause(")
	open := strings.Index(body, "handle, open := directories_relative(parent, name, windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)")
	pending := strings.Index(body, "if errors.Is(open, windows.STATUS_DELETE_PENDING) || errors.Is(open, fs.ErrNotExist) {\n\t\treturn directories_occupied(path, err)\n\t}")
	listing := strings.Index(body, "attributes, listed := directories_attributes(parent, name, path)\n\t\tswitch {\n\t\tcase !listed:\n\t\t\treturn directories_unknown(path, err)")
	linked := strings.Index(body, "case attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0:\n\t\t\treturn directories_stranger(path, \"is a reparse point (a junction or link)\", \"\", false)")
	unread := strings.Index(body, "return directories_barred(path, err)")
	standard := strings.Index(body, "windows.GetFileInformationByHandleEx(handle, windows.FileStandardInfo,")
	surrogate := strings.Index(body, "if tagged.tag&directories_surrogate != 0 {\n\t\t\treturn directories_stranger(path, \"is a reparse point (a junction or link)\", \"\", false)")
	tagged := strings.Index(body, "return directories_stranger(path, fmt.Sprintf(\"is a reparse point (tag 0x%08x) that the server does not follow\", tagged.tag), \"\", false)")
	full := strings.Index(body, "if errors.Is(err, windows.ERROR_DIR_NOT_EMPTY) {\n\t\treturn directories_occupied(path, err)\n\t}")
	barred := strings.LastIndex(body, "return directories_barred(path, err)")
	if open < 0 || pending < open || listing < pending || linked < listing || unread < linked || standard < unread || surrogate < standard || tagged < surrogate || full < tagged || barred < full || strings.Count(body, "directories_occupied") != 3 {
		t.Errorf("directories_cause does not judge what is there before naming a remedy: open@%d pending@%d listing@%d linked@%d unread@%d standard@%d surrogate@%d tagged@%d full@%d barred@%d", open, pending, listing, linked, unread, standard, surrogate, tagged, full, barred)
	}
	// The directory a lock keeps, or one it left beside it, is never removed
	// for a denial: its own open is refused as held, or as it is, which says
	// how to run the server. Denied the directory it keeps, the server tells a
	// junction or link from it by the listing alone, and removes only that.
	for _, function := range []string{"func directories_summit(", "func directories_claim("} {
		if body := static_function_source(t, string(source), function); !strings.Contains(body, "directories_opening(") || strings.Contains(body, "directories_failure(") {
			t.Errorf("%s gives its own open a remedy that removes it:\n%s", function, body)
		}
	}
	if body := static_function_source(t, string(source), "func directories_summit("); !strings.Contains(body, "if errors.Is(err, windows.ERROR_ACCESS_DENIED) {\n\t\treturn 0, directories_object{}, false, directories_refused(way, dir, key, contents, err, trust)\n\t}") {
		t.Errorf("directories_summit does not judge a denied directory by its listing:\n%s", body)
	}
	// Denied the directory it keeps, a server every lock grants moves it out
	// itself, since Mochi did not lock it, but only from the server's own
	// default path, and never what Windows or another program keeps; any
	// other is told how to run, or refused as it is.
	refused := static_function_source(t, string(source), "func directories_refused(")
	unreached := strings.Index(refused, "if attributes, listed := directories_attributes(way.handle, way.name, dir); listed && attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {\n\t\treturn directories_replaceable(dir, key)\n\t}\n\tif !trust.elevated {\n\t\treturn directories_unreached(dir, err)\n\t}")
	spared := strings.Index(refused, "if err := directories_spared(way, 0, dir, key, contents, trust); err != nil {\n\t\treturn err\n\t}")
	slot := strings.Index(refused, "if !directories_default(dir, key) {\n\t\treturn directories_unmovable(alien, key)\n\t}")
	evicted := strings.Index(refused, "return directories_evict(top, way.name, alien, trust)")
	if unreached < 0 || spared < unreached || slot < spared || evicted < slot || !strings.Contains(refused, "alien := &directories_alien{path: dir, reason: directories_denied(err), restore: true}") {
		t.Errorf("directories_refused does not move out only a directory at the server's own path that Mochi did not lock: unreached@%d spared@%d slot@%d evicted@%d", unreached, spared, slot, evicted)
	}
	// One another account made is moved out, claimed as the object judged,
	// but only when it cannot be that account's own.
	if body := static_function_source(t, string(source), "func directories_summit("); !strings.Contains(body, "if errors.As(err, &usurper) && usurper.path == dir {\n\t\terr = directories_displace(way, top, dir, key, contents, usurper, trust)\n\t}") {
		t.Errorf("directories_summit does not move out a directory another account made:\n%s", body)
	}
	displace := static_function_source(t, string(source), "func directories_displace(")
	spared = strings.Index(displace, "if err := directories_spared(way, top, dir, key, contents, trust); err != nil {\n\t\treturn err\n\t}")
	movable := strings.Index(displace, "if !directories_movable(top, dir, key) {\n\t\treturn directories_unmovable(alien, key)\n\t}")
	claim := strings.Index(displace, "claimed, err := directories_claim(way.handle, way.name, dir, identifier, directories_relocating)")
	evicted = strings.Index(displace, "return directories_evict(claimed, way.name, alien, trust)")
	if spared < 0 || movable < spared || claim < movable || evicted < claim {
		t.Errorf("directories_displace does not judge what it would move before it moves the object judged: spared@%d movable@%d claimed@%d evicted@%d", spared, movable, claim, evicted)
	}
	spare := static_function_source(t, string(source), "func directories_spared(")
	if !strings.Contains(spare, "node, err := directories_relative(way.handle, way.name, windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)") || !strings.Contains(spare, "final = directories_join(final, way.name)") || !strings.Contains(spare, "if err := directories_reserved(dir, key, final, directories_known()); err != nil {") || !strings.Contains(spare, "if contents == directories_clear {\n\t\treturn directories_covers(dir, final, trust)\n\t}") {
		t.Errorf("directories_spared does not refuse what Windows or another program keeps by the name Windows gives it:\n%s", spare)
	}
	judged := static_function_source(t, string(source), "func directories_movable(")
	if !strings.Contains(judged, "if directories_default(dir, key) {\n\t\treturn true\n\t}") || !strings.Contains(judged, "listed, err := directories_list(top, dir)\n\tif err != nil {\n\t\treturn false\n\t}") || !strings.Contains(judged, "if !directories_written(key, entry.name) {\n\t\t\treturn false\n\t\t}") {
		t.Errorf("directories_movable moves a directory that may be another account's own:\n%s", judged)
	}
	// Every move asks only for what the directory holding what it moves
	// grants, and so for no synchronous I/O.
	native := static_function_source(t, string(source), "func directories_native(")
	if !strings.Contains(native, "if access != directories_relocating {\n\t\taccess |= windows.SYNCHRONIZE\n\t\toptions |= windows.FILE_SYNCHRONOUS_IO_NONALERT\n\t}") || strings.Count(native, "SYNCHRONIZE") != 1 {
		t.Errorf("directories_native asks to wait on a handle that only moves what it opens:\n%s", native)
	}
	for _, function := range []string{"func directories_dispose(", "func directories_refused(", "func directories_displace(", "func directories_stale(", "func directories_unkeep("} {
		if body := static_function_source(t, string(source), function); !strings.Contains(body, "directories_relocating") || strings.Contains(body, "windows.DELETE|windows.FILE_READ_ATTRIBUTES") {
			t.Errorf("%s does not open what it moves with directories_relocating alone:\n%s", function, body)
		}
	}
	// A directory moved out where the server copies or keeps a file is named
	// with who made it, read through a handle of its own.
	if body := static_function_source(t, string(source), "func directories_stale("); !strings.Contains(body, `&directories_alien{path: destination, reason: "is a directory, where the server copies a file", made: directories_maker(into, name, trust)}`) {
		t.Errorf("directories_stale does not name who made the directory it moves out:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_unkeep("); !strings.Contains(body, "directories_crowded(path, directories_maker(parent, name, trust))") {
		t.Errorf("directories_unkeep does not name who made the directory it moves out:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_maker("); !strings.Contains(body, "object, _, err := directories_inspect(parent, name, trust)") || !strings.Contains(body, "return directories_proprietor(object.owner, object.account)") {
		t.Errorf("directories_maker does not read who made what it names:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_attributes("); !strings.Contains(body, "listed, err := directories_enumerate(parent, filepath.Dir(path))") || !strings.Contains(body, "if strings.EqualFold(entry.name, name) {\n\t\t\treturn entry.attributes, true\n\t\t}") {
		t.Errorf("directories_attributes does not read the entry from its directory's listing:\n%s", body)
	}
	// Denied an entry, or the directory it keeps, the server never names a
	// removal for what it cannot tell is no junction or link.
	path, denied := `C:\ProgramData\Mochi\data`, errors.New("Access is denied.")
	if err := directories_unreached(path, denied); err.Error() != path+" does not let the account the server runs as open it (Access is denied.), so that account is not one its lock grants; run Mochi as its service, or elevated" || errors.Is(err, denied) {
		t.Errorf("the refusal of a directory the server is denied is %v", err)
	}
	if err := directories_unknown(path+`\db`, denied); err.Error() != path+`\db keeps the server out (Access is denied.), and what it is cannot be told, since it is no longer listed where it was; start Mochi again` {
		t.Errorf("the refusal of an entry no longer listed is %v", err)
	}
	// An entry made where the new directory goes, which a rename never
	// replaces, is named with the new directory, which holds what was carried.
	fresh := path + `~new-0123456789abcdef`
	if err := directories_taken(path, fresh); err.Error() != path+` was made by another process as the server put its locked directory, `+fresh+`, in its place; remove it, then start Mochi again` {
		t.Errorf("the refusal of an entry made in the new directory's place is %v", err)
	}
	if body := static_function_source(t, string(source), "func directories_placing("); !strings.Contains(body, "if errors.Is(err, fs.ErrExist) {\n\t\treturn directories_taken(dir, directories_join(way.path, called))\n\t}") {
		t.Errorf("directories_placing does not tell an entry made in the new directory's place:\n%s", body)
	}
	if body := static_function_source(t, string(source), "func directories_opening("); !strings.Contains(body, "if directories_held(err) {\n\t\treturn directories_occupied(path, err)\n\t}\n\treturn fmt.Errorf(\"open %s: %w\", path, err)") {
		t.Errorf("directories_opening does not keep the denial for directories_hint:\n%s", body)
	}
}

// The marker the server keeps is an ordinary file with one name, owned by an
// owner the checks trust, that no other account may change or delete; any
// other is made again. Only the marker's name spelt in another case is taken
// for it.
func TestDirectoriesKeptIsTheServersOwn(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	other := "S-1-5-21-1004336348-1177238915-682003330-1002"
	inherited := []directories_rule{
		directories_allowing(directories_test_system, directories_test_full, 0x10),
		directories_allowing(directories_test_builtin, directories_test_full, 0x10),
		directories_allowing("S-1-3-4", 0x00020000, 0x10),
	}
	marker := directories_fixture(0x20, directories_test_builtin, inherited...)
	linked := marker
	linked.links = 2
	tagged := directories_reparsing(0x20, directories_test_symbolic, directories_test_builtin)
	writable := directories_fixture(0x20, directories_test_builtin, append(inherited[:2:2], directories_allowing(directories_test_users, 0x00010000, 0))...)
	unlisted := marker
	unlisted.null = true
	for _, c := range []struct {
		name   string
		object directories_object
		kept   bool
	}{
		{"the server's marker", marker, true},
		{"one this server's account owns", directories_fixture(0x20, user, inherited...), true},
		{"one another account owns", directories_fixture(0x20, other, inherited...), false},
		{"a hard link", linked, false},
		{"a reparse point", tagged, false},
		{"a directory", directories_fixture(ini_directory, directories_test_builtin, inherited...), false},
		{"one Users may delete", writable, false},
		{"one with a NULL DACL", unlisted, false},
	} {
		if got := directories_kept(c.object, []string{user}, []string{user}); got != c.kept {
			t.Errorf("%s: kept = %v, want %v", c.name, got, c.kept)
		}
	}
	for name, spelt := range map[string]bool{".KEEP": true, ".Keep": true, ".keeP": true, ".keep": false, "keep": false, ".kept": false, ".\u212Aeep": false, ".keep ": false} {
		if got := directories_spelt(name); got != spelt {
			t.Errorf("%q: spelt = %v, want %v", name, got, spelt)
		}
	}
	path := `C:\ProgramData\Mochi\cache\.keep`
	if alien := directories_test_alien(t, directories_crowded(path, ""), path); strings.Contains(alien.Error(), "rmdir") || strings.Contains(alien.Error(), `"`) {
		t.Errorf("the refusal of a directory where the marker goes is %v", alien)
	}
}

// A mount point's reparse data says whether it leads to a volume, as mountvol
// sets it, or to a directory, as a junction does.
func TestDirectoriesMountedTellsAVolumeFromAJunction(t *testing.T) {
	data := func(substitute string) []byte {
		units := utf16.Encode([]rune(substitute))
		shown := utf16.Encode([]rune("shown"))
		buffer := binary.LittleEndian.AppendUint32(nil, directories_mount)
		buffer = binary.LittleEndian.AppendUint16(buffer, uint16(8+2*len(units)+2*len(shown)+4))
		buffer = binary.LittleEndian.AppendUint16(buffer, 0)
		buffer = binary.LittleEndian.AppendUint16(buffer, 0)
		buffer = binary.LittleEndian.AppendUint16(buffer, uint16(2*len(units)))
		buffer = binary.LittleEndian.AppendUint16(buffer, uint16(2*len(units)+2))
		buffer = binary.LittleEndian.AppendUint16(buffer, uint16(2*len(shown)))
		for _, unit := range append(append(append(units, 0), shown...), 0) {
			buffer = binary.LittleEndian.AppendUint16(buffer, unit)
		}
		return buffer
	}
	for _, c := range []struct {
		name   string
		data   []byte
		volume bool
	}{
		{"a volume", data(`\??\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`), true},
		{"a junction", data(`\??\C:\Users\mallory\target`), false},
		{"a junction to a directory named so", data(`\??\C:\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`), false},
		{"a directory on a volume", data(`\??\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\target`), false},
		{"too short", data(`\??\Volume{0b1d8c4e-1f2a-4b3c-9d8e-7f6a5b4c3d2e}\`)[:20], false},
		{"nothing", nil, false},
	} {
		if got := directories_mounted(c.data); got != c.volume {
			t.Errorf("%s: mounted = %v, want %v", c.name, got, c.volume)
		}
	}
}

// A data or cache directory Windows keeps for itself or its users, or Mochi's
// own directory in Program Files, is refused before anything is changed,
// compared by its final name without regard to case, and so is a cache that
// is or holds the data directory or mochi.conf's directory, which its first
// lock would empty.
func TestDirectoriesReservedRefusesWhatIsNotTheServers(t *testing.T) {
	folders := directories_folders{system: `\\?\C:\Windows`, shared: `\\?\C:\ProgramData`, profiles: `\\?\C:\Users`, public: `\\?\C:\Users\Public`, installed: `\\?\C:\Program Files\Mochi`}
	for _, c := range []struct {
		final string
		want  string // what the refusal says; empty when accepted
	}{
		{`\\?\C:\ProgramData\Mochi\data`, ""},
		{`\\?\C:\ProgramData\Mochi`, ""},
		{`\\?\D:\Mochi`, ""},
		{`\\?\C:\Users\alice\Mochi`, ""},
		{`\\?\C:\WindowsApps`, ""},
		{`\\?\C:\Windows`, "the Windows directory or one in it"},
		{`\\?\c:\windows\Temp`, "the Windows directory or one in it"},
		{`\\?\C:\ProgramData`, "%ProgramData%"},
		{`\\?\C:\PROGRAMDATA\`, "%ProgramData%"},
		{`\\?\C:\Users`, "the directory user profiles are made in"},
		{`\\?\C:\Users\Public`, "the Public profile"},
		{`\\?\C:\Users\alice`, "a user's profile"},
		{`\\?\C:\Users\Default`, "a user's profile"},
		{`\\?\C:\Program Files\Mochi`, "the directory Mochi is installed in or one in it"},
		{`\\?\c:\program files\mochi\bin`, "the directory Mochi is installed in or one in it"},
		{`\\?\C:\Program Files\Mochiware`, ""},
		{`\\?\C:\Program Files`, ""},
	} {
		err := directories_reserved(`D:\setting`, "cache", c.final, folders)
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: refused: %v", c.final, err)
			}
			continue
		}
		if want := `D:\setting is ` + c.want + ", which holds what is not the server's; set cache in the [directories] section of mochi.conf to a directory of its own"; err == nil || err.Error() != want {
			t.Errorf("%s: %v, want %q", c.final, err, want)
		}
	}
	if err := directories_reserved(`C:\ProgramData`, "data", `\\?\C:\ProgramData`, directories_folders{}); err != nil {
		t.Errorf("with no folder read, %v", err)
	}
	for _, c := range []struct {
		outer, inner string
		holds        bool
	}{
		{`\\?\C:\ProgramData\Mochi`, `\\?\C:\ProgramData\Mochi`, true},
		{`\\?\C:\ProgramData\Mochi`, `\\?\c:\programdata\mochi\data`, true},
		{`\\?\C:\ProgramData\Mochi\`, `\\?\C:\ProgramData\Mochi\data\`, true},
		{`\\?\C:\ProgramData\Mochi`, `\\?\C:\ProgramData\MochiData`, false},
		{`\\?\C:\ProgramData\Mochi\cache`, `\\?\C:\ProgramData\Mochi`, false},
		{`\\?\C:\ProgramData\Mochi`, `\\?\D:\ProgramData\Mochi`, false},
		{"", `\\?\C:\ProgramData`, false},
	} {
		if got := directories_holds(c.outer, c.inner); got != c.holds {
			t.Errorf("%s holds %s = %v, want %v", c.outer, c.inner, got, c.holds)
		}
	}
	if err := directories_overlapping(`C:\ProgramData\Mochi`, `C:\ProgramData\Mochi\data`, "the data directory"); err == nil || err.Error() != `C:\ProgramData\Mochi, the cache directory, is or holds the data directory, C:\ProgramData\Mochi\data, which Mochi would delete when it first empties the cache; set cache in the [directories] section of mochi.conf to a directory of its own` {
		t.Errorf("the refusal of a cache holding the data directory is %v", err)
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
// the handle the walk judged. An ordinary start judges the top level; any
// other locks first, marked unfinished, then judges the whole tree, replaces
// or clears it on a first lock and judges it again, and only then sets the
// lock's own DACL.
func TestDirectoriesSecureStopsTheServerAndRunsInEveryMode(t *testing.T) {
	source, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func main_serve(")
	call := strings.Index(body, "protected, err := directories_secure(data_dir, directories_replace)\n")
	if call < 0 {
		t.Fatal("main_serve does not check directories_secure's error")
	}
	branch := body[call:]
	branch = branch[strings.Index(branch, "\n\tif err != nil {"):]
	branch = branch[:strings.Index(branch, "\n\t}")]
	if !strings.Contains(branch, "return 1") {
		t.Errorf("main_serve runs on after the data directory cannot be secured:\n%s", branch)
	}
	if !strings.Contains(branch, `main_failure("Unable to secure the data directory: %v", directories_hint(err))`) {
		t.Errorf("a refused data directory does not reach the Windows event log, saying how to run the server when access is denied:\n%s", branch)
	}
	// Nothing reads the settings, or mails a warning, until the data
	// directory has passed; only then may anything open what is in it.
	secured := strings.Index(body, "data_secured.Store(true)")
	cache := strings.Index(body, "cached, err := directories_secure(cache_dir, directories_clear)\n")
	if secured < call || strings.Count(body, "data_secured.Store(") != 1 || cache < secured {
		t.Errorf("main_serve does not open the settings once the data directory has passed and before anything else: data@%d secured@%d cache@%d", call, secured, cache)
	}
	if cache < call {
		t.Fatalf("main_serve does not secure the cache directory after the data directory: data@%d cache@%d", call, cache)
	}
	branch = body[cache:]
	branch = branch[strings.Index(branch, "\n\tif err != nil {"):]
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
	if !strings.Contains(body, "accounts, trust, err := directories_present()") || !strings.Contains(body, "return directories_lock(dir, contents, accounts, trust)") {
		t.Errorf("directories_secure does not lock with the accounts the service's and the server's are:\n%s", body)
	}
	// The way to the directory holding the one to lock judged and kept open,
	// a volume without access control lists left unlocked, the directory
	// judged through that handle, refused when it is one Windows keeps or a
	// cache holding the data or mochi.conf's directory, before anything is
	// changed; then settled and walked to again.
	body = static_function_source(t, text, "func directories_fasten(")
	reach := strings.Index(body, "way, err := directories_reach(absolute, key, true, false, 0, trust)")
	unprotected := strings.Index(body, "if !way.object.persistent {\n\t\treturn false, directories_unlockable(way, absolute, key, trust)\n\t}")
	summit := strings.Index(body, "top, object, found, err := directories_summit(way, absolute, key, contents, trust)")
	system := strings.Index(body, "err = directories_system(top, absolute, key)")
	overlap := strings.Index(body, "if err == nil && contents == directories_clear {\n\t\t\terr = directories_overlap(top, absolute, trust)\n\t\t}")
	settle := strings.Index(body, "top, err = directories_settle(way, top, object, found, absolute, key, contents, accounts, trust)")
	same := strings.Index(body, "return true, directories_same(top, absolute, key, trust)")
	if reach < 0 || unprotected < reach || summit < unprotected || system < summit || overlap < system || settle < overlap || same < settle {
		t.Errorf("directories_lock does not judge the way, the directory and what it must not be before settling it and walking to it again: reach@%d unprotected@%d summit@%d system@%d overlap@%d settle@%d same@%d", reach, unprotected, summit, system, overlap, settle, same)
	}
	// An ordinary start judges the top level and the marker; a missing
	// directory is made locked; a directory never locked is claimed, what an
	// interrupted first lock left found, a new directory made locked with the
	// marker in it, and the two swapped; a new directory put in place finishes
	// its lock; anything else is re-locked in place.
	body = static_function_source(t, text, "func directories_settle(")
	ordinary := strings.Index(body, "if found && directories_locked(object, target) {\n\t\tif err := directories_ordinary(top, dir, key, trust); err != nil {")
	claimed := strings.Index(body, "old, err := directories_claim(way.handle, way.name, dir, identifier, directories_securing|windows.DELETE)")
	surveyed := strings.Index(body, "if remnants, err = directories_survey(way, trust); err != nil {")
	// A first lock that was carrying what the directory held into a new one,
	// by the old directory's mark on it or an old directory renamed aside, and
	// left no new directory the server takes for its own, is refused, and no
	// other is made; a new one put in its place has the old ones deleted only
	// after.
	stranded := strings.Index(body, "if successor == 0 && contents != directories_clear && (found && (mark == directories_discarding || mark == directories_discarded) || !found && len(remnants.discarded)+len(remnants.unclaimed) > 0) {\n\t\treturn fail(directories_stranded(dir, remnants.unclaimed, found && mark == directories_discarding))\n\t}")
	placed := strings.Index(body, "case successor != 0 && !found:\n\t\tif err := directories_rename(successor, way.handle, way.name); err != nil {")
	swept := strings.Index(body, "if err := directories_sweep(way, remnants.discarded, descriptor, trust); err != nil {\n\t\t\twindows.CloseHandle(successor)\n\t\t\treturn 0, err\n\t\t}\n\t\treturn directories_begin(successor, dir, key, descriptor, dacl, target, trust)")
	resumed := strings.Index(body, "case successor != 0 && directories_unlocked(object):")
	if stranded < surveyed || placed < stranded || swept < placed || resumed < swept || strings.Contains(body, "restart the computer") {
		t.Errorf("directories_settle does not refuse a stranded replacement, or deletes old directories before the new one is in place: surveyed@%d stranded@%d placed@%d swept@%d resumed@%d", surveyed, stranded, placed, swept, resumed)
	}
	missing := strings.Index(body, "made, created, err := directories_make(way.handle, way.name, directories_securing, directories_sharing, descriptor)")
	made := strings.Index(body, "made, created, err := directories_make(way.handle, called, directories_securing|windows.DELETE, directories_claiming, initial)")
	kept := strings.Index(body, "if _, err := directories_keep(made, fresh, trust); err != nil {")
	swapped := strings.LastIndex(body, "return directories_swap(way, top, made, called, dir, key, contents, accounts, trust)")
	begun := strings.Index(body, "if directories_marked(object) == directories_initial {\n\t\treturn directories_begin(top, dir, key, descriptor, dacl, target, trust)\n\t}")
	relocked := strings.Index(body, "if err := directories_relock(top, dir, key, accounts, descriptor, dacl, target, trust); err != nil {")
	if ordinary < 0 || claimed < ordinary || surveyed < claimed || placed < surveyed || resumed < placed || missing < resumed || made < missing || kept < made || swapped < kept || begun < swapped || relocked < begun {
		t.Errorf("directories_settle does not settle each kind of directory: ordinary@%d claimed@%d surveyed@%d placed@%d resumed@%d missing@%d made@%d kept@%d swapped@%d begun@%d relocked@%d", ordinary, claimed, surveyed, placed, resumed, missing, made, kept, swapped, begun, relocked)
	}
	// An ordinary start judges the top level, then the marker, and, when the
	// marker was made again, which left the directory empty for a moment, the
	// directory itself again, read through its handle, as the walk judged it.
	body = static_function_source(t, text, "func directories_ordinary(")
	checked := strings.Index(body, "if err := directories_check(top, dir, trust); err != nil {")
	remade := strings.Index(body, "remade, err := directories_keep(top, dir, trust)\n\tif err != nil || !remade {\n\t\treturn err\n\t}")
	examined := strings.Index(body, "again, err := directories_examine(top, trust)")
	rejudged := strings.Index(body, "return directories_locking(dir, key, again, \"\", directories_object{}, trust.accounts, trust.owners)")
	if checked < 0 || remade < checked || examined < remade || rejudged < examined {
		t.Errorf("directories_ordinary does not judge the directory again after its marker is made again: checked@%d remade@%d examined@%d rejudged@%d", checked, remade, examined, rejudged)
	}
	// A re-lock: locked first with a re-lock's mark, the marker made at once,
	// the top judged again, the whole tree judged, and only then the lock's
	// own DACL, set on the directory alone.
	body = static_function_source(t, text, "func directories_relock(")
	parsed := strings.Index(body, "_, unfinished, _, err := directories_parse(directories_unfinished(directories_renewal, accounts...))")
	marked := strings.Index(body, "if err := directories_set(top, dir, unfinished); err != nil {")
	keep := strings.Index(body, "if _, err := directories_keep(top, dir, trust); err != nil {")
	judged := strings.Index(body, "if err := directories_locking(dir, key, again, \"\", directories_object{}, trust.accounts, trust.owners); err != nil {")
	tree := strings.Index(body, "if err := directories_tree(top, dir, nil, trust); err != nil {")
	lock := strings.Index(body, "return directories_finish(top, dir, descriptor, dacl, target, trust)")
	if parsed < 0 || marked < parsed || keep < marked || judged < keep || tree < judged || lock < tree {
		t.Errorf("directories_relock does not lock first, make the marker and judge the top and the tree before the lock's own DACL: parsed@%d marked@%d keep@%d judged@%d tree@%d lock@%d", parsed, marked, keep, judged, tree, lock)
	}
	// A swap: the old directory marked on itself alone, its tree judged by
	// what each file has had since before the lock and each directory sealed,
	// what it holds carried into the new one, the old renamed aside, the new
	// put in its place, the old deleted, and the new one's lock finished.
	body = static_function_source(t, text, "func directories_swap(")
	sealed := strings.Index(body, "err = directories_seal(old, dir, discarding)")
	judging := strings.Index(body, "if err = directories_tree(old, dir, descriptor, trust); err == nil {")
	carried := strings.Index(body, "err = directories_emptied(old, dir, successor, fresh, trust)")
	emptied := strings.Index(body, "err = directories_seal(old, dir, discarded)")
	// The server's own marked old directory refused a rename for something
	// held open in it, never as what is not the server's.
	aside := strings.Index(body, "if err = directories_rename(old, way.handle, aside); errors.Is(err, windows.ERROR_ACCESS_DENIED) {\n\t\t\terr = directories_inhabited(dir, err)\n\t\t}")
	placing := strings.Index(body, "if err = directories_rename(successor, way.handle, way.name); err != nil {")
	purged := strings.Index(body, "err = directories_purge(old, directories_join(way.path, aside), descriptor, trust)")
	finished := strings.Index(body, "return directories_begin(successor, dir, key, descriptor, dacl, target, trust)")
	if sealed < 0 || judging < sealed || carried < judging || emptied < carried || aside < emptied || placing < aside || purged < placing || finished < purged || strings.Contains(body, "directories_set(") || !strings.Contains(body, "directories_unfinished(directories_discarded, accounts...)") {
		t.Errorf("directories_swap does not mark, judge, carry, mark as emptied, swap and delete in turn, never passing a DACL on: sealed@%d judging@%d carried@%d emptied@%d aside@%d placing@%d purged@%d finished@%d", sealed, judging, carried, emptied, aside, placing, purged, finished)
	}
	// A new directory's lock is finished through a handle that shares
	// everything, the claim closed first, so the last step's fallback to
	// SetSecurityInfo, which may open it again, meets no hold of the server's.
	body = static_function_source(t, text, "func directories_begin(")
	reopened := strings.Index(body, "shared, err := directories_again(top, directories_securing, directories_sharing)\n\twindows.CloseHandle(top)")
	keeping := strings.Index(body, "_, err = directories_keep(top, dir, trust)")
	if reopened < 0 || keeping < reopened || !strings.Contains(body, "top = shared") {
		t.Errorf("directories_begin does not finish the lock through a handle sharing everything: reopened@%d keeping@%d", reopened, keeping)
	}
	// What a lock sets on a directory alone is set by SetKernelObjectSecurity,
	// which passes nothing on, protected; the last step falls back to the
	// first step's call only should Windows not keep it.
	body = static_function_source(t, text, "func directories_seal(")
	if !strings.Contains(body, "windows.SetKernelObjectSecurity(handle, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, descriptor)") || strings.Contains(body, "SetSecurityInfo") {
		t.Errorf("directories_seal does not set a DACL on the directory alone:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_finish(")
	kernel := strings.Index(body, "if directories_seal(handle, dir, descriptor) != nil {\n\t\treturn directories_set(handle, dir, dacl)\n\t}")
	readback := strings.Index(body, "if directories_locked(object, target) {\n\t\treturn nil\n\t}")
	fallback := strings.LastIndex(body, "return directories_set(handle, dir, dacl)")
	if kernel < 0 || readback < kernel || fallback < readback || strings.Contains(body, "SetSecurityInfo") || strings.Count(body, "directories_set(") != 2 {
		t.Errorf("directories_finish does not set the lock on the directory alone, falling back only when that fails or does not read back: kernel@%d readback@%d fallback@%d", kernel, readback, fallback)
	}
	if !strings.Contains(text, "windows.SetSecurityInfo(") || strings.Count(text, "windows.SetSecurityInfo(") != 1 || !strings.Contains(static_function_source(t, text, "func directories_set("), "windows.SetSecurityInfo(") {
		t.Errorf("SetSecurityInfo, which propagates, is called other than once, in directories_set")
	}
	if count := strings.Count(text, "directories_set("); count != 4 {
		t.Errorf("directories_set is called %d times, want by directories_relock and directories_finish alone", count-1)
	}
	accounts := static_function_source(t, text, "func directories_token(")
	user := strings.Index(accounts, "user, err := token.GetTokenUser()")
	groups := strings.Index(accounts, "groups, err := token.GetTokenGroups()")
	named := strings.Index(accounts, "return user.User.Sid.String(), memberships, nil")
	if user < 0 || groups < user || named < groups || !strings.Contains(accounts, "directories_membership{identity: group.Sid.String(), attributes: group.Attributes}") || !strings.Contains(static_function_source(t, text, "func directories_accounts("), "return directories_naming(user, memberships, directories_service()), nil") {
		t.Errorf("directories_accounts does not name the server's account by its token's groups, and the service's:\n%s", accounts)
	}
	// The root opened as itself and walked again from the root Windows names
	// when it is not one; each directory below opened through the one above,
	// judged with it before the one above is closed, a missing one made through
	// the one above, which is judged again, and the lock's access asked only
	// of the last.
	body = static_function_source(t, text, "func directories_reach(")
	for _, want := range []string{
		"long, plain, names, err := directories_volume(path)",
		"handle, err := directories_root(long, plain, walked(names), access)",
		"final, err := directories_final(handle)",
		"if beneath := directories_restart(long, final, identity, names); beneath != \"\" {",
		"if long, plain, names, err = directories_volume(beneath); err != nil {",
		"if directories_beneath(long, final, nil) != \"\" {",
		"if !whole {\n\t\tlast, names = names[len(names)-1], names[:len(names)-1]\n\t}",
		"if err := directories_component(plain, key, object, \"\", directories_object{}, trust.accounts, trust.owners); err != nil {",
		"for index, name := range names {",
		"if index == len(names)-1 {\n\t\t\trights |= access\n\t\t}",
		"next, err := directories_relative(handle, name, rights, windows.FILE_OPEN, 0)",
		"if locking && errors.Is(err, fs.ErrNotExist) {\n\t\t\tnext, made, err = directories_make(handle, name, rights, directories_sharing, nil)",
		"if made {\n\t\t\tagain, err := directories_examine(handle, trust)",
		"err = directories_component(current, key, object, parent, above, trust.accounts, trust.owners)",
		"below, err := directories_examine(next, trust)",
		"err = directories_component(child, key, below, current, object, trust.accounts, trust.owners)",
		"parent, above = current, object\n\t\tcurrent, object, handle = child, below, next",
		"return directories_way{handle: handle, path: current, object: object, above: parent, upper: above, name: last}, nil",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_reach does not judge the way down through handles: %q missing", want)
		}
	}
	judge := strings.Index(body, "err = directories_component(child, key, below, current, object, trust.accounts, trust.owners)")
	if closed := strings.Index(body[judge:], "windows.CloseHandle(handle)"); closed < 0 || strings.Contains(body[judge:judge+closed], "current, object, handle = child") {
		t.Errorf("directories_reach closes a directory's handle before its child has passed")
	}
	if body := static_function_source(t, text, "func directories_walk("); !strings.Contains(body, "way, err := directories_reach(path, key, locking, true, access, trust)") {
		t.Errorf("directories_walk does not walk the whole way:\n%s", body)
	}
	// Each entry listed through its directory's handle and read as itself
	// through a handle opened relative to it, at the top level each start and
	// at every depth when the lock changes the DACL, a reparse point refused,
	// never followed.
	body = static_function_source(t, text, "func directories_check(")
	if !strings.Contains(body, "listed, err := directories_list(handle, dir)") || !strings.Contains(body, "object, err := directories_read(handle, entry.name, trust)") || !strings.Contains(body, "refusal := directories_entry(path, object, trust.owners)") || !strings.Contains(body, "if err := directories_dispose(handle, entry.name, path, refusal, trust); err != nil {") {
		t.Errorf("directories_check does not read each entry through its directory's handle, moving out what is not the server's:\n%s", body)
	}
	// Only the marker with other names is passed over, for keep to make
	// again; any other file of the server's with other names is refused.
	if !strings.Contains(body, "if errors.As(refusal, &linked) && strings.EqualFold(entry.name, directories_marker) {\n\t\t\tcontinue\n\t\t}") {
		t.Errorf("directories_check passes over what is not the marker:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_tree(")
	if !strings.Contains(body, "listed, err := directories_list(handle, dir)") || !strings.Contains(body, "child, err := directories_relative(handle, entry.name, access, windows.FILE_OPEN, 0)") || !strings.Contains(body, "err = directories_branch(child, path, listable, sealed, trust)\n\t\t\twindows.CloseHandle(child)\n\t\t}\n\t\tif err := directories_dispose(handle, entry.name, path, err, trust); err != nil {") {
		t.Errorf("directories_tree does not open each entry through its directory's handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_branch(")
	// A file of the server's with other names is refused at every lock, the
	// first included: another account may have linked it in.
	entry := strings.Index(body, "if err := directories_entry(path, object, trust.owners); err != nil {\n\t\treturn err\n\t}")
	if strings.Contains(body, "&linked") {
		t.Errorf("directories_branch passes over a file with other names:\n%s", body)
	}
	explicit := strings.Index(body, "if sealed == nil {\n\t\tif err := directories_explicit(path, object, trust.accounts); err != nil {")
	writable := strings.Index(body, "if !object.directory() {\n\t\tif sealed != nil {\n\t\t\treturn nil\n\t\t}\n\t\treturn directories_writable(path, object, trust.accounts)\n\t}")
	sealing := strings.Index(body, "if sealed != nil {\n\t\tif err := directories_seal(handle, path, sealed); err != nil {")
	descend := strings.Index(body, "return directories_tree(handle, path, sealed, trust)")
	if entry < 0 || explicit < entry || writable < explicit || sealing < writable || descend < sealing {
		t.Errorf("directories_branch does not refuse a link, a planted owner, entries of its own and a file others could change, and seal a directory, before descending: entry@%d explicit@%d writable@%d sealing@%d descend@%d", entry, explicit, writable, sealing, descend)
	}
	body = static_function_source(t, text, "func directories_read(")
	if !strings.Contains(body, "directories_relative(parent, name, directories_reading, windows.FILE_OPEN, 0)") {
		t.Errorf("directories_read does not open the entry through its directory's handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_open(")
	if !strings.Contains(body, "windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION") {
		t.Errorf("directories_open follows a link, or lets a pipe act as the server:\n%s", body)
	}
	if body := static_function_source(t, text, "func directories_relative("); !strings.Contains(body, "return directories_create(parent, name, access, disposition, options, directories_sharing, nil)") {
		t.Errorf("directories_relative does not open as directories_create does, sharing everything:\n%s", body)
	}
	if body := static_function_source(t, text, "func directories_make("); !strings.Contains(body, "directories_create(parent, name, access, windows.FILE_CREATE, windows.FILE_DIRECTORY_FILE, share, descriptor)") {
		t.Errorf("directories_make does not make a directory with the descriptor it is given:\n%s", body)
	}
	if body := static_function_source(t, text, "func directories_claim("); !strings.Contains(body, "directories_create(parent, name, access, windows.FILE_OPEN, 0, directories_claiming, nil)") || !strings.Contains(body, "if found != identifier {") {
		t.Errorf("directories_claim does not open the object judged without sharing its deletion:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_create(")
	if !strings.Contains(body, "if err := directories_single(name); err != nil {\n\t\treturn 0, err\n\t}\n\treturn directories_native(parent, name, access, disposition, options, share, descriptor)") {
		t.Errorf("directories_create does not refuse a name that is not one entry's:\n%s", body)
	}
	// What is opened again through itself is opened with no name, as the
	// directory it is relative to, and only that skips directories_single.
	if body := static_function_source(t, text, "func directories_again("); !strings.Contains(body, "return directories_native(handle, \"\", access, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE, share, nil)") || strings.Count(text, "directories_native(") != 3 {
		t.Errorf("directories_again does not open the directory itself again, or directories_native has other callers:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_native(")
	for _, want := range []string{
		"quality := windows.SECURITY_QUALITY_OF_SERVICE{ImpersonationLevel: windows.SecurityIdentification}",
		"attributes := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: unicode, Attributes: windows.OBJ_CASE_INSENSITIVE, SecurityDescriptor: descriptor, SecurityQoS: &quality}",
		"share, disposition,",
		"options|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_OPEN_FOR_BACKUP_INTENT, 0, 0)",
		"options |= windows.FILE_SYNCHRONOUS_IO_NONALERT",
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

// directories_test_output is what the log writes while during runs: it writes
// through fmt.Print to whatever os.Stdout is at the time.
func directories_test_output(t *testing.T, during func()) string {
	t.Helper()
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	read := make(chan string)
	go func() {
		var out strings.Builder
		buffer := make([]byte, 4096)
		for {
			count, err := reader.Read(buffer)
			out.Write(buffer[:count])
			if err != nil {
				read <- out.String()
				return
			}
		}
	}()
	stdout := os.Stdout
	os.Stdout = writer
	during()
	os.Stdout = stdout
	writer.Close()
	output := <-read
	reader.Close()
	return output
}

// A failure that stops the server before its data directory is secured, with
// [email] admin set, opens nothing in the data directory: it is logged, but
// not mailed, the host is named by the OS, and the settings read as their
// defaults and store nothing. Once it is secured, a settings database that
// cannot be opened reads as the defaults rather than stopping the server.
func TestWarnBeforeTheDataLockOpensNothingThere(t *testing.T) {
	const suppressed = "Email suppressed to reserved/undeliverable address %q"
	data := data_dir
	warn_email_mutex.Lock()
	throttled := warn_email_state
	warn_email_state = map[string]warn_email_record{}
	warn_email_mutex.Unlock()
	log_repeat_mutex.Lock()
	repeated, found := log_repeat_state[suppressed]
	delete(log_repeat_state, suppressed)
	log_repeat_mutex.Unlock()
	t.Cleanup(func() {
		data_dir = data
		data_secured.Store(true)
		warn_email_mutex.Lock()
		warn_email_state = throttled
		warn_email_mutex.Unlock()
		log_repeat_mutex.Lock()
		delete(log_repeat_state, suppressed)
		if found {
			log_repeat_state[suppressed] = repeated
		}
		log_repeat_mutex.Unlock()
	})
	t.Setenv("MOCHI_EMAIL_ADMIN", "admin@mochi.test")
	data_dir = t.TempDir()
	data_secured.Store(false)
	output := directories_test_output(t, func() {
		main_failure("Unable to secure the data directory: %v", errors.New("refused"))
		warn("Unable to read the account the %s service runs as, so only this server's account is given its directories: %v", "mochi-server", errors.New("denied"))
	})
	if !strings.Contains(output, "Unable to secure the data directory: refused\n") || !strings.Contains(output, "Unable to read the account the mochi-server service runs as") {
		t.Errorf("the failures before the lock were not logged:\n%s", output)
	}
	if strings.Contains(output, "Email") {
		t.Errorf("a failure before the lock was mailed:\n%s", output)
	}
	if got := setting_get("hostname", "unset"); got != "unset" {
		t.Errorf("a setting read before the lock is %q, want its default", got)
	}
	setting_set("hostname", "planted")
	host, _ := os.Hostname()
	if got := server_hostname(); got != strings.TrimSpace(host) {
		t.Errorf("the host before the lock is named %q, want the OS's %q", got, host)
	}
	if entries, err := os.ReadDir(data_dir); err != nil || len(entries) != 0 {
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		t.Errorf("before the lock the data directory came to hold %q (%v)", names, err)
	}

	data_secured.Store(true)
	blocked := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	data_dir = filepath.Join(blocked, "data")
	if got := setting_get("hostname", "unset"); got != "unset" {
		t.Errorf("a setting read from a database that cannot be opened is %q, want its default", got)
	}
	setting_set("hostname", "lost")
	if got := server_hostname(); got != strings.TrimSpace(host) {
		t.Errorf("the host with no settings database is named %q, want the OS's %q", got, host)
	}
}

// Pinned at source level: the service manager cannot be run here. The service
// reports itself running, accepting a stop and a shutdown, before main_serve
// starts, and so before the data and cache directories are locked, since the
// service manager refuses a stop to a service still starting; it never
// reports itself starting after that.
func TestWindowsServiceRunsBeforeItLocks(t *testing.T) {
	source, err := os.ReadFile("service_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func (m *mochi_service) Execute(")
	starting := strings.Index(body, "status <- svc.Status{State: svc.StartPending, WaitHint: windows_service_hint}")
	running := strings.Index(body, "status <- svc.Status{State: svc.Running, Accepts: accept}")
	serving := strings.Index(body, "done <- main_serve()")
	if starting < 0 || running < starting || serving < running || strings.Count(body, "svc.StartPending") != 1 || !strings.Contains(body, "const accept = svc.AcceptStop | svc.AcceptShutdown") {
		t.Errorf("the service does not report itself running, accepting a stop, before it starts the server: starting@%d running@%d serving@%d", starting, running, serving)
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
	if !strings.Contains(body, "if object.owner != \"\" && !directories_trusted(object.owner, trust.owners) {") || !strings.Contains(body, "if rule.identity != \"\" && !directories_trustee(rule.identity, trust.accounts) {") {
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
// cannot be staged here. A first lock carries every entry of the old directory
// into a new object in the new one; an entry's handle is opened relative to
// its directory's, as itself, a reparse point deleted, never followed,
// anything else judged before it is copied or made again, a file copied
// before the old one is deleted, and what is left deleted through its own
// handle. What an interrupted first lock left is found only by its mark, and
// opened to be renamed or deleted only once it is known to be the server's.
func TestDirectoriesReplacementWorksThroughHandles(t *testing.T) {
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body := static_function_source(t, text, "func directories_emptied(")
	if !strings.Contains(body, "if err := directories_dispose(old, entry.name, path, directories_move(old, entry.name, path, successor, entry.name, directories_join(fresh, entry.name), trust), trust); err != nil {") || strings.Contains(body, "directories_marker") {
		t.Errorf("directories_emptied does not carry every entry into the new directory:\n%s", body)
	}
	// The directory holding a directory the server keeps is walked to with no
	// access another process's open can stop, on every start; only a survey
	// lists it, through a second handle of its own (directories_enumerate).
	if body := static_function_source(t, text, "func directories_enumerate("); !strings.Contains(body, "listing, err := directories_again(handle, directories_reading|windows.FILE_LIST_DIRECTORY, directories_sharing)") {
		t.Errorf("directories_enumerate does not list through a handle of its own:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_survey(")
	if !strings.Contains(body, "listed, err := directories_enumerate(way.handle, way.path)") || strings.Contains(text, "directories_list(way.handle") {
		t.Errorf("directories_survey does not list the directory holding the directory the server keeps through a handle of its own:\n%s", body)
	}
	// Each look-alike is read alone and only the server's acted on: the new
	// directory claimed, the old ones noted for deletion once the new one is
	// in place, deleted nowhere here, and any other named as a new one
	// noted, so a refusal can name it.
	inspected := strings.Index(body, "object, identifier, err := directories_inspect(way.handle, entry.name, trust)")
	judged := strings.Index(body, "kind = directories_leftover(entry.name, way.name, object, trust.owners)")
	claimed := strings.Index(body, "if remnants.successor, err = directories_claim(way.handle, entry.name, path, identifier, directories_securing|windows.DELETE); err != nil {")
	noted := strings.Index(body, "remnants.discarded = append(remnants.discarded, directories_remnant{name: entry.name, identifier: identifier})")
	unclaimed := strings.Index(body, "case kind == directories_unrelated && successor:\n\t\t\tmade := \"\"\n\t\t\tif err == nil {\n\t\t\t\tmade = directories_proprietor(object.owner, object.account)\n\t\t\t}\n\t\t\tremnants.unclaimed = append(remnants.unclaimed, directories_claimant{path: directories_join(way.path, entry.name), made: made})")
	if inspected < 0 || judged < inspected || claimed < judged || noted < claimed || unclaimed < noted || strings.Contains(body, "directories_purge(") || strings.Contains(body, "directories_remove(") {
		t.Errorf("directories_survey does not read each look-alike alone and act only on the server's: inspected@%d judged@%d claimed@%d noted@%d unclaimed@%d", inspected, judged, claimed, noted, unclaimed)
	}
	// The old directories are deleted claimed again as the objects read, each
	// directory below sealed before it is listed.
	body = static_function_source(t, text, "func directories_sweep(")
	if !strings.Contains(body, "old, err := directories_claim(way.handle, remnant.name, path, remnant.identifier, directories_reading|windows.FILE_LIST_DIRECTORY|windows.DELETE)") || !strings.Contains(body, "err = directories_purge(old, path, sealed, trust)") {
		t.Errorf("directories_sweep does not delete each old directory as the object read:\n%s", body)
	}
	if body := static_function_source(t, text, "func directories_inspect("); !strings.Contains(body, "directories_relative(parent, name, directories_reading, windows.FILE_OPEN, 0)") {
		t.Errorf("directories_inspect asks more than it judges by, which another process's open could refuse:\n%s", body)
	}
	// A reparse point is deleted only when it is a junction or link on an
	// empty directory; any other is refused as directories_entry refuses it,
	// never deleted.
	body = static_function_source(t, text, "func directories_move(")
	open := strings.Index(body, "old, err := directories_relative(from, name, directories_replacing, windows.FILE_OPEN, 0)")
	examine := strings.Index(body, "object, err := directories_examine(old, trust)")
	reparse := strings.Index(body, "if object.reparse() {\n\t\tif !object.link() || !object.directory() {\n\t\t\treturn directories_entry(path, object, trust.owners)\n\t\t}\n\t\tlisted, err := directories_list(old, path)")
	empty := strings.Index(body, "if len(listed) > 0 {\n\t\t\treturn directories_entry(path, object, trust.owners)\n\t\t}\n\t\tif err := directories_remove(old); err != nil {")
	// A file of the server's with other names is never carried: another
	// account may have linked it in.
	entry := strings.Index(body, "if err := directories_entry(path, object, trust.owners); err != nil {\n\t\treturn err\n\t}")
	if strings.Contains(body, "&linked") {
		t.Errorf("directories_move carries a file with other names:\n%s", body)
	}
	fresh := strings.Index(body, "fresh, err := directories_fresh(into, again, destination, trust)")
	list := strings.LastIndex(body, "listed, err := directories_list(old, path)")
	recurse := strings.Index(body, "if err := directories_dispose(old, entry.name, inner, directories_move(old, entry.name, inner, fresh, entry.name, directories_join(destination, entry.name), trust), trust); err != nil {")
	copied := strings.Index(body, "} else if err := directories_copy(old, path, into, again, destination, trust, false); err != nil {")
	removed := strings.LastIndex(body, "if err := directories_remove(old); err != nil {")
	if open < 0 || examine < open || reparse < examine || empty < reparse || entry < empty || strings.LastIndex(body, "fresh, err := directories_fresh(into, again, destination, trust)") < entry || list < fresh || recurse < list || copied < recurse || removed < copied {
		t.Errorf("directories_move does not judge, then make again or copy, then delete: open@%d examine@%d reparse@%d empty@%d entry@%d fresh@%d list@%d recurse@%d copied@%d removed@%d", open, examine, reparse, empty, entry, fresh, list, recurse, copied, removed)
	}
	body = static_function_source(t, text, "func directories_copy(")
	create := strings.Index(body, "fresh, err := directories_relative(into, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)")
	stale := strings.Index(body, "if err := directories_stale(into, name, destination, trust); err != nil {")
	read := strings.Index(body, "windows.ReadFile(old, buffer, &read, nil)")
	write := strings.Index(body, "windows.WriteFile(fresh, buffer[written:read], &count, nil)")
	times := strings.Index(body, "windows.SetFileInformationByHandle(fresh, windows.FileBasicInfo,")
	flush := strings.Index(body, "windows.FlushFileBuffers(fresh)")
	if create < 0 || stale < create || read < stale || write < read || times < write || flush < times || !strings.Contains(body, "basic.attributes = directories_settable(basic.attributes)") {
		t.Errorf("directories_copy does not create a new file, replacing an interrupted copy, and copy the data, the times and the attributes before flushing it: create@%d stale@%d read@%d write@%d times@%d flush@%d", create, stale, read, write, times, flush)
	}
	// What was copied is read again, and a copy of what changed while it was
	// read fails as a sharing violation, held, whatever the volume made of
	// the handle sharing only reading.
	hashed := strings.Index(body, "copied.Write(buffer[:read])")
	again := strings.Index(body, "if check {\n\t\tif _, err := windows.Seek(old, 0, 0); err != nil {")
	compared := strings.Index(body, "if !bytes.Equal(copied.Sum(nil), again.Sum(nil)) {")
	refused := strings.Index(body, "windows.ERROR_SHARING_VIOLATION)")
	if hashed < read || write < hashed || again < write || compared < again || refused < compared || times < refused {
		t.Errorf("THE POINT: directories_copy keeps a copy of a file that changed while it was read: hashed@%d again@%d compared@%d refused@%d times@%d", hashed, again, compared, refused, times)
	}
	// The second reading stops when the server is told to, as the first does.
	if reread := body[max(again, 0):max(compared, 0)]; !strings.Contains(reread, "if err := directories_step(); err != nil {") {
		t.Errorf("THE POINT: directories_copy's second reading of a large file never stops for a stop the server is told of:\n%s", reread)
	}
	body = static_function_source(t, text, "func directories_rename(")
	if !strings.Contains(body, "renaming.root = parent") || !strings.Contains(body, "windows.NtSetInformationFile(handle, &block, (*byte)(unsafe.Pointer(renaming)), uint32(size), windows.FileRenameInformation)") || strings.Contains(body, "renaming.flags =") {
		t.Errorf("directories_rename does not rename relative to the directory's handle without replacing:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_remove(")
	ex := strings.Index(body, "windows.FILE_DISPOSITION_DELETE | windows.FILE_DISPOSITION_POSIX_SEMANTICS | windows.FILE_DISPOSITION_IGNORE_READONLY_ATTRIBUTE")
	fallback := strings.Index(body, "return dispose(windows.FileDispositionInformation, unsafe.Pointer(&remove), 1)")
	if ex < 0 || fallback < ex || !strings.Contains(body, "dispose(windows.FileDispositionInformationEx,") || !strings.Contains(body, "errors.Is(err, windows.ERROR_INVALID_PARAMETER)") || !strings.Contains(body, "windows.NtSetInformationFile(handle, &block, (*byte)(information), uint32(size), class)") || !strings.Contains(body, "return directories_status{status}") {
		t.Errorf("directories_remove does not delete by the handle, POSIX semantics first, keeping the status Windows gives:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_list(")
	batch := static_function_source(t, text, "func directories_batch(")
	if !strings.Contains(body, "entries, more, err := directories_batch(handle, path, first)") || !strings.Contains(batch, "windows.GetFileInformationByHandleEx(handle, class, &data[0], uint32(len(data)))") || !strings.Contains(batch, "entries, valid := directories_listing(data)") {
		t.Errorf("directories_list does not list through the handle:\n%s\n%s", body, batch)
	}
	body = static_function_source(t, text, "func directories_keep(")
	spelt := strings.Index(body, "if directories_spelt(entry.name) {\n\t\t\tif err := directories_unkeep(handle, entry.name, directories_join(dir, entry.name), trust); err != nil {")
	opened := strings.Index(body, "marker, err := directories_relative(handle, directories_marker, directories_reading, windows.FILE_OPEN_IF, 0)")
	assessed := strings.Index(body, "if directories_kept(object, trust.owners, trust.accounts) {\n\t\treturn remade, nil\n\t}\n\tif object.directory() && !object.reparse() {")
	deleted := strings.LastIndex(body, "if err := directories_unkeep(handle, directories_marker, path, trust); err != nil {")
	made := strings.LastIndex(body, "return true, directories_remark(handle, path, trust)")
	remade := made
	if body := static_function_source(t, text, "func directories_remark("); !strings.Contains(body, "marker, err := directories_relative(handle, directories_marker, directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)") {
		t.Errorf("directories_remark does not make the marker through the directory's handle:\n%s", body)
	}
	if spelt < 0 || opened < spelt || assessed < opened || deleted < assessed || made < deleted || remade < made {
		t.Errorf("directories_keep does not make the marker through the directory's handle, judge one found and make again one not its own, saying so: spelt@%d opened@%d assessed@%d deleted@%d made@%d remade@%d", spelt, opened, assessed, deleted, made, remade)
	}
	// What another process's hold on an entry stops is refused as held, in
	// every form Windows reports it, by every step that opens, makes, reads or
	// deletes what is replaced or cleared; access denied and a directory not
	// empty are judged by what is there.
	body = static_function_source(t, text, "func directories_held(")
	for _, want := range []string{
		"windows.ERROR_SHARING_VIOLATION,",
		"windows.ERROR_LOCK_VIOLATION,",
		"windows.ERROR_USER_MAPPED_FILE,",
		"windows.ERROR_DELETE_PENDING,",
		"windows.STATUS_DELETE_PENDING,",
		"windows.STATUS_CANNOT_DELETE,",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_held does not take what another process holds for held: %q missing", want)
		}
	}
	if strings.Contains(body, "ERROR_ACCESS_DENIED") {
		t.Errorf("directories_held takes a denial for a hold:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_failure(")
	for _, want := range []string{
		"if directories_held(err) {\n\t\treturn directories_occupied(path, err)\n\t}",
		"if errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_DIR_NOT_EMPTY) {",
		"return directories_cause(parent, name, path, err, trust)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_failure does not refuse what another process holds: %q missing", want)
		}
	}
	for function, wants := range map[string][]string{
		"func directories_move(":    {`return directories_failure(from, name, path, "open", err, trust)`, `return directories_failure(from, name, path, "delete", err, trust)`},
		"func directories_fresh(":   {`return 0, directories_failure(into, name, path, "create", err, trust)`},
		"func directories_copy(":    {`return directories_failure(into, name, destination, "create", err, trust)`, `return directories_failure(0, "", path, "read", err, trust)`},
		"func directories_stale(":   {`return directories_dispose(into, name, destination, directories_failure(into, name, destination, "open", err, trust), trust)`, `return directories_dispose(into, name, destination, directories_failure(into, name, destination, "delete", err, trust), trust)`},
		"func directories_discard(": {`return directories_failure(parent, entry.name, path, "open", err, trust)`, `return directories_failure(parent, entry.name, path, "delete", err, trust)`},
	} {
		body := static_function_source(t, text, function)
		for _, want := range wants {
			if !strings.Contains(body, want) {
				t.Errorf("%s does not refuse what another process holds: %q missing", function, want)
			}
		}
	}
	// The old directory is deleted, each entry as itself through its
	// directory's handle, a directory emptied first.
	body = static_function_source(t, text, "func directories_purge(")
	if !strings.Contains(body, "if err := directories_dispose(handle, entry.name, inner, directories_discard(handle, entry, inner, sealed, trust), trust); err != nil {") || !strings.Contains(body, "if err := directories_remove(handle); err != nil {") || strings.Contains(body, "directories_marker") || strings.Contains(body, "directories_seal(") {
		t.Errorf("directories_purge does not delete everything and then the directory, keeping its mark:\n%s", body)
	}
	// Each directory below is sealed before it is listed, so nothing more is
	// made in it by name while it is cleared, the cache's old tree included.
	body = static_function_source(t, text, "func directories_discard(")
	open = strings.Index(body, "handle, err := directories_relative(parent, entry.name, access, windows.FILE_OPEN, 0)")
	sealing := strings.Index(body, "if sealed != nil {\n\t\t\tif err := directories_seal(handle, path, sealed); err != nil {")
	listing := strings.Index(body, "listed, err := directories_list(handle, path)")
	children := strings.Index(body, "if err := directories_dispose(handle, child.name, inner, directories_discard(handle, child, inner, sealed, trust), trust); err != nil {")
	removed = strings.Index(body, "if err := directories_remove(handle); err != nil {")
	if open < 0 || sealing < open || listing < sealing || children < listing || removed < children || !strings.Contains(body, "information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0") || !strings.Contains(body, "access |= windows.WRITE_DAC") {
		t.Errorf("directories_discard does not delete through handles, a directory sealed and its entries first, never following a reparse point: open@%d sealing@%d listing@%d children@%d removed@%d", open, sealing, listing, children, removed)
	}
	// A volume too full for a copy is said to be, with the room it needs.
	if body := static_function_source(t, text, "func directories_copy("); !strings.Contains(body, "if errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL) {") || !strings.Contains(body, "return directories_full(path, destination, size, err)") {
		t.Errorf("directories_copy does not refuse a full volume plainly:\n%s", body)
	}
	// A rename the directory holding it stops names that directory.
	if body := static_function_source(t, text, "func directories_renamed("); !strings.Contains(body, "probe, failed := directories_again(way.handle, directories_write|directories_append, directories_sharing)") || !strings.Contains(body, "return directories_busy(way.path, err, \"renaming what it holds\")") {
		t.Errorf("directories_renamed does not tell a held directory from the entry renamed:\n%s", body)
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
	if guard < start || strings.Index(body, "windows_service_run()") < guard || strings.Index(body, "main_serve()") < guard {
		t.Fatalf("main does not set the guard before it runs the service or the server:\n%s", body)
	}
	for _, line := range strings.Split(body[start:guard], "\n") {
		if trimmed := strings.TrimSpace(line); trimmed != "" && !strings.HasPrefix(trimmed, "//") {
			t.Errorf("main does %q before it sets the guard", trimmed)
		}
	}
	// Next, before anything is created, the owner of what the server creates.
	if !strings.Contains(body, "directories_guard()\n\tdirectories_assign()\n") {
		t.Errorf("main does not set the owner of what the server creates straight after the guard:\n%s", body)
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
	check := strings.Index(body, "err := ini_served(path, false, \"domains in the [files] section of mochi.conf\")\n\tif err == nil {\n\t\t_, err = os.Stat(path)\n\t}")
	missing := strings.Index(body, "if errors.Is(err, fs.ErrNotExist) {\n\t\treturn fmt.Errorf(\"domains.conf not found: %s\", path)\n\t}")
	parse := strings.Index(body, "cfg, err := ini_parse(path)")
	certificate := strings.Index(body, "if err := ini_served(cert_path, false, fmt.Sprintf(\"certificate in the [%s] section of %s\", name, path)); err != nil {\n\t\t\treturn fmt.Errorf(\"domain %s: %w\", name, err)")
	key := strings.Index(body, "if err := ini_served(key_path, true, fmt.Sprintf(\"key in the [%s] section of %s\", name, path)); err != nil {\n\t\t\treturn fmt.Errorf(\"domain %s: %w\", name, err)")
	load := strings.Index(body, "tls.LoadX509KeyPair(cert_path, key_path)")
	if check < 0 || missing < check || parse < missing || certificate < parse || key < certificate || load < key {
		t.Errorf("domains_load_certs does not judge domains.conf, its certificates and its keys, as secrets, before reading them: check@%d missing@%d parse@%d certificate@%d key@%d load@%d", check, missing, parse, certificate, key, load)
	}
	if strings.Contains(body, "ini_check(") {
		t.Errorf("domains_load_certs judges a file [files] domains names as mochi.conf:\n%s", body)
	}
	// A move refuses the start; any other failure leaves the domains without
	// their certificates, as before.
	source, err = os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if body := static_function_source(t, string(source), "func main_serve("); !strings.Contains(body, "if err := domains_load_certs(); err != nil {\n\t\tvar report *directories_report\n\t\tif errors.As(err, &report) {\n\t\t\tmain_failure(\"Unable to load domain certificates: %v\", err)\n\t\t\treturn 1\n\t\t}\n\t\twarn(") {
		t.Errorf("main_serve goes on when a file [files] domains names was moved out:\n%s", body)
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
	if body := static_function_source(t, text, "func ini_check("); !strings.Contains(body, `return ini_judge(path, false, "")`) {
		t.Errorf("ini_check does not judge the file as a configuration:\n%s", body)
	}
	if body := static_function_source(t, text, "func ini_served("); !strings.Contains(body, "return ini_judge(path, secret, setting)") {
		t.Errorf("ini_served does not judge the file as one [files] domains names:\n%s", body)
	}
	accounts := strings.Index(static_function_source(t, text, "func ini_judge("), "_, trust, err := directories_present()\n\tif err != nil {\n\t\treturn err\n\t}\n\treturn ini_judged(path, secret, setting, trust)")
	body = static_function_source(t, text, "func ini_judged(")
	accounts = min(accounts, 0)
	walk := strings.Index(body, "absolute, folder, handle, above, err := ini_walk(path, trust)")
	// A directory on the way to a file the operator named that another
	// account owns is refused saying where to keep the file instead.
	sheltered := strings.Index(body, "if err != nil && setting != \"\" && errors.As(err, &usurper) {\n\t\treturn directories_sheltered(usurper, path, setting)\n\t}")
	read := strings.Index(body, "object, err := directories_read(handle, name, trust)\n\tif err != nil {\n\t\treturn fmt.Errorf(")
	// What is not the server's is moved out through the directory's handle,
	// the start refused naming it, only where another account could have put
	// it; elsewhere it is refused, naming its owner, and left as it is.
	planted := strings.Index(body, "if errors.As(refusal, &alien) && !directories_plantable(above, trust.accounts) {\n\t\treturn directories_announced(directories_settled(alien, ini_elsewhere(path, setting, trust)), trust)\n\t}")
	refusal := strings.Index(body, "if err := directories_dispose(handle, name, path, refusal, trust); err != nil {\n\t\treturn directories_announced(err, trust)\n\t}")
	served := strings.Index(body, "case moved > before:\n\t\tini_returned(name, absolute, setting, false, trust)")
	secret := strings.Index(body, "case secret:\n\t\tif err := directories_secret(path, object, trust.accounts); err != nil {")
	if accounts < 0 || walk < accounts || sheltered < walk || read < sheltered || planted < read || refusal < planted || served < refusal || secret < served || !strings.Contains(body, "trust.kept = absolute\n\tdefer trust.release()") {
		t.Errorf("ini_judge does not judge the way to the file and the file as itself, through the handle its directory was judged by, by the accounts the data directory names, and a key by who may read it: accounts@%d walk@%d sheltered@%d read@%d planted@%d refusal@%d served@%d secret@%d\n%s", accounts, walk, sheltered, read, planted, refusal, served, secret, body)
	}
	if strings.Contains(body, "ErrNotExist") {
		t.Errorf("ini_judge passes a missing file:\n%s", body)
	}
	// mochi.conf and its default, the server's own, that another account
	// could delete or write to, are moved out by the server, whatever their
	// directory lets others do, to be copied back to the path they were at.
	if !strings.Contains(body, "refusal := ini_refusal(path, object, folder, above, trust.accounts, trust.owners, setting == \"\")\n\tvar exposed *ini_exposed\n\tif errors.As(refusal, &exposed) {\n\t\tbefore := len(trust.moved)\n\t\terr := directories_dispose(handle, name, path, directories_stranger(path, exposed.reason, directories_proprietor(object.owner, object.account), true), trust)\n\t\tif len(trust.moved) > before {\n\t\t\tini_returned(name, absolute, setting, true, trust)\n\t\t}\n\t\treturn directories_announced(err, trust)\n\t}") {
		t.Errorf("ini_judged does not move mochi.conf out to be copied back from a copy of its own:\n%s", body)
	}
	// Every file it moves, the server's own and another account's alike, is
	// given a copy in its place to check and copy back, never what was moved,
	// which that account may still change: mochi.conf back to its path, a
	// file [files] domains names into the data directory only from that copy;
	// and its place's record is written again with all of it.
	returned := static_function_source(t, text, "func ini_returned(")
	taken := strings.Index(returned, "move.checked, move.held = ini_frozen(place, move.place, name, trust)")
	copied := strings.Index(returned, "move.own, move.setting, move.copy = own, setting, absolute\n\tif setting != \"\" {\n\t\tmove.copy = \"\"\n\t\tif move.checked != \"\" {\n\t\t\tmove.copy = ini_destination(name, trust)\n\t\t}\n\t}")
	rewritten := strings.Index(returned, "directories_inscribe(place, name, *move)")
	if taken < 0 || copied < taken || rewritten < copied {
		t.Errorf("THE POINT: ini_returned does not give each moved file a copy of its own to check and copy back, recorded: frozen@%d copied@%d rewritten@%d\n%s", taken, copied, rewritten, returned)
	}
	// The copy is read through a handle of its own on what was moved, only
	// when that is a regular file, and made in its place; the handle shares
	// reading alone, so no process writes to what was moved while it is
	// copied, and one holding it open for writing is told as held.
	frozen := static_function_source(t, text, "func ini_frozen(")
	if !strings.Contains(frozen, "source, err := directories_create(handle, name, directories_reading|windows.FILE_READ_DATA, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE, windows.FILE_SHARE_READ, nil)") || !strings.Contains(frozen, "return \"\", errors.Is(err, windows.ERROR_SHARING_VIOLATION)") || !strings.Contains(frozen, "if err != nil || object.reparse() || object.directory() || object.attributes&ini_device != 0 {\n\t\treturn \"\", false\n\t}") || !strings.Contains(frozen, "if err := directories_copy(source, directories_join(place, name), handle, frozen, destination, trust, true); err != nil {") {
		t.Errorf("THE POINT: ini_frozen copies what is not a regular file, elsewhere than its place, or while another process may write to it:\n%s", frozen)
	}
	// A copy that failed, or saw what was moved change, is deleted, and a
	// change is told as held.
	failed := frozen[strings.Index(frozen, "if err := directories_copy("):]
	if !strings.Contains(failed, "if partial, err := directories_relative(handle, frozen, directories_relocating, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE); err == nil {\n\t\t\tdirectories_remove(partial)") || !strings.Contains(failed, "return \"\", errors.Is(err, windows.ERROR_SHARING_VIOLATION)") {
		t.Errorf("THE POINT: ini_frozen leaves a copy that failed, or does not tell a change as held:\n%s", frozen)
	}
	// mochi.conf another account may keep as its own is replaced by renaming
	// it aside and copying it back elevated, never by a configuration named
	// with -f, which no start judges.
	if body := static_function_source(t, text, "func ini_elsewhere("); !strings.Contains(body, `return ini_replacing(path, directories_base(path)+"-replaced-"+directories_unique())`) || strings.Contains(body, "sc.exe") || strings.Contains(body, "-f in") {
		t.Errorf("ini_elsewhere names another configuration for mochi.conf:\n%s", body)
	}
	// A moved file [files] domains names goes back into the data directory
	// only when it carries this start's lock, under a name free there that
	// the server does not write, never over the path it was moved from.
	destination := static_function_source(t, text, "func ini_destination(")
	locked := strings.Index(destination, "if !directories_locked(object, target) {\n\t\treturn \"\"\n\t}")
	written := strings.Index(destination, "if directories_written(\"data\", candidate) {\n\t\t\tcontinue\n\t\t}")
	free := strings.Index(destination, "if errors.Is(err, fs.ErrNotExist) {\n\t\t\treturn directories_join(absolute, candidate)\n\t\t}")
	if locked < 0 || written < locked || free < written {
		t.Errorf("ini_destination names a copy where another account could read it or where the server keeps something: locked@%d written@%d free@%d", locked, written, free)
	}
	if body := static_function_source(t, text, "func ini_folder("); !strings.Contains(body, "_, trust, err := directories_present()") || !strings.Contains(body, "ini_walk(path, trust)") || !strings.Contains(body, "windows.CloseHandle(handle)") {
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
	for _, want := range []string{"func ini_folder(_ string) error { return nil }", "func ini_check(_ string) error { return nil }", "func ini_served(_ string, _ bool, _ string) error { return nil }"} {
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

// TestDirectoriesFreezeWhatMayBePutBack: what the server moves out that
// whoever put it there may put back, a file or a directory, the data or cache
// directory itself among them, is copied in its place once it is moved, the
// copy recorded with the move, before the refusal names it; a file is read
// sharing no writing, refused when another process holds it open for
// writing, and a copy cut short is deleted; a directory's links and
// junctions are never followed; and a file the configuration names is left
// to ini_returned, within its bound.
func TestDirectoriesFreezeWhatMayBePutBack(t *testing.T) {
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	expel := static_function_source(t, text, "func directories_expel(")
	moved := strings.Index(expel, "if err := directories_rename(entry, made, name); err != nil {")
	frozen := strings.Index(expel, "if move.restore && !trust.configured {\n\t\tmove.checked, move.held, move.partial = directories_freeze(made, place, name, directory, trust)\n\t\tdirectories_inscribe(made, name, move)\n\t}")
	recorded := strings.Index(expel, "trust.moved = append(trust.moved, move)")
	if moved < 0 || frozen < moved || recorded < frozen {
		t.Errorf("THE POINT: directories_expel does not copy what may be put back once it is moved, recorded, before the move is named: moved@%d frozen@%d recorded@%d\n%s", moved, frozen, recorded, expel)
	}
	file := static_function_source(t, text, "func directories_frozen(")
	if !strings.Contains(file, "source, err := directories_create(parent, name, directories_reading|windows.FILE_READ_DATA, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE, windows.FILE_SHARE_READ|windows.FILE_SHARE_DELETE, nil)") || !strings.Contains(file, "return false, errors.Is(err, windows.ERROR_SHARING_VIOLATION)") || !strings.Contains(file, "if err != nil || object.reparse() || object.directory() || object.attributes&ini_device != 0 {") || !strings.Contains(file, "if err := directories_copy(source, path, into, frozen, destination, trust, true); err != nil {\n\t\tif partial, err := directories_relative(into, frozen, directories_relocating, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE); err == nil {\n\t\t\tdirectories_remove(partial)") {
		t.Errorf("THE POINT: directories_frozen copies a file another process may write to, what is not a regular file, or leaves a copy cut short:\n%s", file)
	}
	if failed := file[strings.Index(file, "if err := directories_copy("):]; !strings.Contains(failed, "return false, errors.Is(err, windows.ERROR_SHARING_VIOLATION)") {
		t.Errorf("THE POINT: directories_frozen does not tell a copy that saw what was moved change as held:\n%s", file)
	}
	bounded := strings.Index(file, "if !directories_frozen_charge(trust, int64(information.FileSizeHigh)<<32|int64(information.FileSizeLow), paid) {\n\t\treturn false, false\n\t}")
	copying := strings.Index(file, "if err := directories_copy(source, path, into, frozen, destination, trust, true); err != nil {")
	if bounded < 0 || copying < bounded {
		t.Errorf("THE POINT: directories_frozen copies a file without holding the start's copies within directories_frozen_maximum:\n%s", file)
	}
	// Each entry is charged before anything of it is opened, the walk ending
	// where the charge does not fit, and the listing is read a batch at a
	// time, never whole.
	tree := static_function_source(t, text, "func directories_frozen_tree(")
	charged := strings.Index(tree, "if directories_step() != nil || !directories_frozen_charge(trust, 0, 0) {\n\t\t\t\treturn true\n\t\t\t}")
	opened := strings.Index(tree, "child, err := directories_relative(source, entry.name, directories_reading, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE)")
	copied := strings.Index(tree, "if done, _ := directories_frozen(source, entry.name, inner, duplicate, entry.name, copied, directories_frozen_entry, trust); !done {")
	if !strings.Contains(tree, "case entry.attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0:\n\t\t\t\tpartial = true") || !strings.Contains(tree, "if err != nil || object.reparse() || !object.directory() {") || charged < 0 || opened < charged || copied < charged || !strings.Contains(tree, "listed, more, err := directories_batch(listing, path, first)") || strings.Contains(tree, "directories_enumerate(") || strings.Contains(tree, "directories_list(") {
		t.Errorf("THE POINT: directories_frozen_tree follows a link or junction, copies on past a stop, opens an entry before it is charged, or holds a listing whole:\n%s", tree)
	}
	freeze := static_function_source(t, text, "func directories_freeze(")
	if !strings.Contains(freeze, `frozen := name + "-checked"`) || !strings.Contains(freeze, "duplicate, made, err := directories_make(handle, frozen, directories_reading, directories_sharing, nil)") || !strings.Contains(freeze, "if !made {\n\t\treturn \"\", false, false\n\t}") {
		t.Errorf("THE POINT: directories_freeze does not make its copy fresh beside what was moved, in the place:\n%s", freeze)
	}
	if left, opened := strings.Index(freeze, "if directories_frozen_maximum-trust.frozen < directories_frozen_entry {\n\t\treturn \"\", false, false\n\t}"), strings.Index(freeze, "directories_frozen(handle, name,"); left < 0 || opened < left {
		t.Errorf("THE POINT: directories_freeze opens what was moved with nothing left of directories_frozen_maximum:\n%s", freeze)
	}
	judged := static_function_source(t, text, "func ini_judged(")
	if !strings.Contains(judged, "trust.configured = true\n\tdefer func() { trust.configured = false }()") {
		t.Errorf("THE POINT: ini_judged lets directories_expel copy a configured file past ini_frozen_maximum:\n%s", judged)
	}
}
