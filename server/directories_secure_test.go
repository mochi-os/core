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
	"sync/atomic"
	"testing"
	"time"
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
	if err := ini_refusal(`C:\ProgramData\Mochi\mochi.conf`, file, `C:\ProgramData\Mochi`, inherited, nil, nil); err != nil {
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
		{"a junction on the way to the data directory", mochi, "data", directories_reparsing(ini_directory, directories_mount, ""), program, trusted, []string{mochi + ` is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link; a volume mounted in a folder is named by the \\?\Volume{...}\ path mountvol lists for it`}},
		{"a junction on the way to the cache", mochi, "cache", directories_reparsing(ini_directory, directories_mount, ""), program, trusted, []string{"set cache in the [directories] section"}},
		{"a symbolic link on the way to the data directory", mochi, "data", directories_reparsing(ini_directory, directories_test_symbolic, ""), program, trusted, []string{mochi + " is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link"}},
		{"a junction on the way to mochi.conf", mochi, "", directories_reparsing(ini_directory, directories_mount, ""), program, trusted, []string{mochi + " is a reparse point (a junction or link); replace it with the directory it leads to"}},
		{"a cloud folder on the way to the data directory", mochi, "data", directories_reparsing(ini_directory, directories_test_cloud, directories_test_system), program, trusted, []string{mochi + ` is a reparse point (tag 0x9000101a) that the server does not follow; remove the reparse point from an elevated command prompt with: fsutil reparsepoint delete "` + mochi + `"`}},
		{"a cloud folder on the way to mochi.conf", mochi, "", directories_reparsing(ini_directory, directories_test_cloud, directories_test_system), program, trusted, []string{"fsutil reparsepoint delete"}},
		{"a deduplicated file on the way", mochi, "data", directories_reparsing(0x20, directories_test_deduped, directories_test_system), program, trusted, []string{mochi + " is not a directory; set data in the [directories] section of mochi.conf to a directory"}},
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
	err := directories_entry(path, directories_reparsing(ini_directory, directories_mount, "S-1-5-18"), accounts)
	if err == nil || !strings.Contains(err.Error(), path+" is a reparse point (a junction or link); remove it") {
		t.Errorf("a junction owned by SYSTEM: err = %v, want a refusal naming %s as a reparse point to remove", err, path)
	}
	// A reparse point that holds data of its own is refused with a remedy that
	// keeps the data: fsutil's removal of the reparse point would not.
	for _, tag := range []uint32{directories_test_deduped, directories_test_cloud, 0x80000017} {
		err = directories_entry(path, directories_reparsing(0x20, tag, "S-1-5-18"), accounts)
		want := fmt.Sprintf("%s is a reparse point (tag 0x%08x) that the server does not follow; replace it with a copy of its contents: copy it elsewhere, delete it, and copy the copy back", path, tag)
		if err == nil || err.Error() != want {
			t.Errorf("a reparse point tagged 0x%08x: err = %v, want %q", tag, err, want)
		}
		if err != nil && (strings.Contains(err.Error(), "fsutil") || strings.Contains(err.Error(), "remove it")) {
			t.Errorf("the refusal of a reparse point tagged 0x%08x offers to discard its data: %v", tag, err)
		}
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

// A file in the tree a lock judges is refused when an account the server does
// not trust may write to it, append to it, delete it or change its DACL or
// owner, through an entry inherited as well as given: one moved in beneath a
// directory whose DACL is protected keeps what it brought. What %ProgramData%
// lets Users do to the files made in it, read them, passes.
func TestDirectoriesWritableRefusesAFileOthersMayChange(t *testing.T) {
	user := "S-1-5-21-1004336348-1177238915-682003330-1001"
	path := `C:\ProgramData\Mochi\data\users\u1\files\moved.txt`
	remedy := `; replace it with a copy of itself, which takes the permissions of the directory it is in, or reset its permissions from an elevated command prompt with: icacls "` + path + `" /reset`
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
		{"a NULL DACL", nil, true, path + " has no access control list"},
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
		if err == nil || !strings.HasPrefix(err.Error(), c.want) {
			t.Errorf("%s: %v, want a refusal saying %q", c.name, err, c.want)
		}
	}
	// Pinned at source level: a file is judged so in the tree, a directory not.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func directories_branch(")
	if !strings.Contains(body, "if !object.directory() {\n\t\treturn directories_writable(path, object, trust.accounts)\n\t}") {
		t.Errorf("directories_branch does not judge who may change a file:\n%s", body)
	}
}

// The owner this server's process gives what it makes is trusted as an
// owner, so its own directories, marker and configuration pass its checks,
// but not as an account a DACL entry may grant to: no lock names it.
func TestDirectoriesCreatorIsTrustedAsAnOwnerOnly(t *testing.T) {
	creator := "S-1-5-21-1004336348-1177238915-682003330-500"
	path := `C:\ProgramData\Mochi`
	parent := `C:\ProgramData`
	trusted := directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_system, directories_test_full, 0x03))
	owned := directories_fixture(ini_directory, creator, directories_allowing(directories_test_system, directories_test_full, 0x03))
	if err := directories_component(path, "data", owned, parent, trusted, nil, []string{creator}); err != nil {
		t.Errorf("a directory the server's process made is refused: %v", err)
	}
	if err := directories_component(path, "data", owned, parent, trusted, nil, nil); err == nil || !strings.Contains(err.Error(), "is owned by "+creator) {
		t.Errorf("an owner not trusted is accepted: %v", err)
	}
	granting := directories_fixture(ini_directory, directories_test_system, directories_allowing(creator, 0x00010000, 0))
	if err := directories_component(path, "data", granting, parent, trusted, nil, []string{creator}); err == nil || !strings.Contains(err.Error(), "lets "+creator+" delete it (DELETE)") {
		t.Errorf("an entry for the owner the server's process gives is trusted: %v", err)
	}
	if err := directories_entry(path+`\data\.keep`, directories_fixture(0x20, creator), []string{creator}); err != nil {
		t.Errorf("the marker the server's process made is refused: %v", err)
	}
	file := directories_fixture(0x20, creator, directories_allowing(directories_test_system, directories_test_full, 0x10))
	if err := ini_refusal(path+`\mochi.conf`, file, path, trusted, nil, []string{creator}); err != nil {
		t.Errorf("the configuration the server's process made is refused: %v", err)
	}
	if err := ini_refusal(path+`\mochi.conf`, file, path, trusted, nil, nil); err == nil {
		t.Errorf("a configuration of an owner not trusted is accepted")
	}
	// Pinned at source level: the token's owner is read once a check is made,
	// and trusted as an owner alone.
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
	if !strings.Contains(body, "accounts, err := directories_accounts()") || !strings.Contains(body, "creator, err := directories_creator()") || !strings.Contains(body, "return accounts, directories_trusting(accounts, creator), nil") {
		t.Errorf("directories_present does not trust the token's owner:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_trusting(")
	if !strings.Contains(body, "owners = append(owners, creator)") || !strings.Contains(body, "accounts: slices.Clone(accounts), owners: owners") {
		t.Errorf("directories_trusting does not keep the owner apart from the accounts:\n%s", body)
	}
}

// The directory about to be locked is not refused for what a protected DACL,
// one a lock or an administrator set, lets other accounts do to it, such as
// the full control Explorer gives an administrator's own account: the lock
// replaces that DACL. Anything else is judged as on the way: a DACL that
// still takes entries from its parent's, a NULL one, its owner, its kind, and
// what its parent lets other accounts do.
func TestDirectoriesLockingPassesWhatTheLockReplaces(t *testing.T) {
	administrator := "S-1-5-21-1004336348-1177238915-682003330-500"
	path := `C:\ProgramData\Mochi\data`
	parent := `C:\ProgramData\Mochi`
	trusted := directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_system, directories_test_full, 0x03))
	granting := func(protected bool) directories_object {
		object := directories_fixture(ini_directory, directories_test_system,
			directories_allowing(directories_test_system, directories_test_full, 0x03),
			directories_allowing(directories_test_builtin, directories_test_full, 0x03),
			directories_allowing(administrator, directories_test_full, 0x03),
		)
		object.protected = protected
		return object
	}
	unlisted := directories_object{attributes: ini_directory, links: 1, persistent: true, owner: directories_test_system, protected: true, null: true}
	foreign := granting(true)
	foreign.owner = administrator
	for _, c := range []struct {
		name   string
		object directories_object
		above  directories_object
		want   string // what the refusal says; empty when accepted
	}{
		{"a protected DACL Explorer gave an administrator full control in", granting(true), trusted, ""},
		{"the same DACL, still taking entries from its parent's", granting(false), trusted, path + " lets " + administrator + " delete it (DELETE), change its permissions (WRITE_DAC), take ownership of it (WRITE_OWNER)"},
		{"a NULL DACL", unlisted, trusted, path + " has no access control list"},
		{"a protected DACL, owned by another account", foreign, trusted, path + " is owned by " + administrator},
		{"a protected DACL beneath a directory Users may delete it from", granting(true), directories_fixture(ini_directory, directories_test_system, directories_allowing(directories_test_users, 0x40, 0x03)), parent + " lets S-1-5-32-545 delete what is in it (FILE_DELETE_CHILD)"},
		{"a junction", directories_reparsing(ini_directory, directories_mount, ""), trusted, path + " is a reparse point (a junction or link)"},
	} {
		err := directories_locking(path, "data", c.object, parent, c.above, nil, nil)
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
	// On the way, the same protected DACL is refused.
	if err := directories_component(path, "data", granting(true), parent, trusted, nil, nil); err == nil {
		t.Errorf("a directory on the way that another account may move is accepted")
	}
	if err := directories_moved(path); err == nil || err.Error() != path+" is no longer the directory that was locked: another account moved it before the lock took that right away; start Mochi again" {
		t.Errorf("the refusal of a moved directory is %v", err)
	}
	// Pinned at source level: only the walk's last directory, on the way to a
	// lock, is judged so, and once it is locked the walk is made again,
	// without that, and must reach the object locked, by volume and file
	// identifier read through each handle.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	body := static_function_source(t, text, "func directories_walk(")
	if strings.Count(body, "directories_locking") != 1 || !strings.Contains(body, "if locking && index == len(names)-1 {\n\t\t\tjudge = directories_locking\n\t\t}") {
		t.Errorf("directories_walk judges a directory other than the last on the way to a lock as directories_locking does:\n%s", body)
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
// finds that entry, whatever the accounts beside it, does the lock's work
// again. A first lock, which replaces or clears what is beneath, is one of a
// DACL that still takes entries from its parent, a NULL one, or one carrying
// that mark; any other protected DACL is a re-lock, whatever it grants, since
// only an administrator or SYSTEM can have set it.
func TestDirectoriesFirstFindsAnUnfinishedLock(t *testing.T) {
	account := "S-1-5-21-1004336348-1177238915-682003330-1001"
	if got, want := directories_unfinished(account), "D:PAI(D;;FA;;;S-1-0-0)(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)(A;OICI;FA;;;"+account+")"; got != want {
		t.Errorf("the unfinished lock is %q, want %q", got, want)
	}
	if got, want := directories_unfinished(), "D:PAI(D;;FA;;;S-1-0-0)"+strings.TrimPrefix(directories_descriptor(), "D:PAI"); got != want {
		t.Errorf("the unfinished lock naming no account is %q, want %q", got, want)
	}
	mark := directories_rule{kind: 1, mask: directories_test_full, identity: "S-1-0-0"}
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
		if got, want := directories_marked(object), slices.ContainsFunc(c.rules, func(rule directories_rule) bool { return rule == mark }); got != want {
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
		"protected, err := directories_secure(data_dir, directories_replace, pending)",
		"cached, err := directories_secure(cache_dir, directories_clear, pending)",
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
	if body := static_function_source(t, string(source), "func update_install_launch("); !strings.Contains(body, "directories_secure(filepath.Dir(path), directories_within, nil)") || strings.Contains(body, "directories_clear") || strings.Contains(body, "directories_replace") {
		t.Errorf("the self-update's directory may be cleared or replaced:\n%s", body)
	}
	source, err = os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body = static_function_source(t, string(source), "func directories_secure(")
	if !strings.Contains(body, "clearing := first && contents == directories_clear\n\treplacing := first && contents == directories_replace") || strings.Contains(body, "directories_within") {
		t.Errorf("directories_secure clears or replaces a directory it was not asked to:\n%s", body)
	}
	if !strings.Contains(directories_test_other(t), "func directories_secure(_ string, _ directories_contents, _ func()) (bool, error) {\n\treturn true, nil\n}") {
		t.Errorf("directories_secure does something off Windows")
	}
}

// A lock still at work reports so every interval until it is stopped, and
// none after; with nothing to report to, nothing runs.
func TestDirectoriesPendingReportsUntilStopped(t *testing.T) {
	interval := directories_interval
	t.Cleanup(func() { directories_interval = interval })
	directories_interval = 10 * time.Millisecond
	var reports atomic.Int32
	stop := directories_pending(func() { reports.Add(1) })
	deadline := time.Now().Add(5 * time.Second)
	for reports.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	stop()
	count := reports.Load()
	if count < 3 {
		t.Fatalf("%d reports in five seconds at an interval of %v", count, directories_interval)
	}
	time.Sleep(50 * time.Millisecond)
	if after := reports.Load(); after != count {
		t.Errorf("%d reports after it was stopped", after-count)
	}
	directories_pending(nil)()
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
	body := static_function_source(t, string(source), "func directories_walk(")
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
	body := static_function_source(t, string(source), "func directories_walk(")
	restart := strings.Index(body, "if beneath := directories_restart(long, final, identity, names); beneath != \"\" {")
	rooted := strings.Index(body, "if locking && len(names) == 0 {\n\t\twindows.CloseHandle(handle)\n\t\treturn 0, directories_object{}, directories_rooted(plain, key)\n\t}")
	examine := strings.Index(body, "object, err := directories_examine(handle, trust)")
	if restart < 0 || rooted < restart || examine < rooted {
		t.Errorf("directories_walk does not refuse a root as a directory to lock: restart@%d rooted@%d examine@%d", restart, rooted, examine)
	}
}

// An entry put aside is named its old name with the suffix; one named the
// suffix alone was never put aside, and is replaced like any other.
func TestDirectoriesLeftoverNeedsAName(t *testing.T) {
	for _, c := range []struct {
		name, original string
		found          bool
	}{
		{"db" + directories_suffix, "db", true},
		{"top.txt" + directories_suffix, "top.txt", true},
		{directories_suffix + directories_suffix, directories_suffix, true},
		{directories_suffix, "", false},
		{"db", "", false},
		{directories_suffix + ".txt", "", false},
	} {
		if original, found := directories_leftover(c.name); found != c.found || found && original != c.original {
			t.Errorf("%q: %q, %v; want %q, %v", c.name, original, found, c.original, c.found)
		}
	}
	// Pinned at source level: putting aside and moving back agree on it.
	source, err := os.ReadFile("directories_secure_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	text := string(source)
	if body := static_function_source(t, text, "func directories_aside("); !strings.Contains(body, "if _, found := directories_leftover(entry.name); found {\n\t\t\tcontinue\n\t\t}") || strings.Contains(body, "strings.HasSuffix(") {
		t.Errorf("directories_aside does not put aside an entry named the suffix alone:\n%s", body)
	}
	if body := static_function_source(t, text, "func directories_recover("); !strings.Contains(body, "original, found := directories_leftover(entry.name)") {
		t.Errorf("directories_recover does not find what was put aside by directories_leftover:\n%s", body)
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
	call := strings.Index(body, "protected, err := directories_secure(data_dir, directories_replace, pending)\n\tif err != nil {")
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
	// Nothing reads the settings, or mails a warning, until the data
	// directory has passed; only then may anything open what is in it.
	secured := strings.Index(body, "data_secured.Store(true)")
	cache := strings.Index(body, "cached, err := directories_secure(cache_dir, directories_clear, pending)\n\tif err != nil {")
	if secured < call || strings.Count(body, "data_secured.Store(") != 1 || cache < secured {
		t.Errorf("main_serve does not open the settings once the data directory has passed and before anything else: data@%d secured@%d cache@%d", call, secured, cache)
	}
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
	service := strings.Index(body, "accounts, trust, err := directories_present()")
	pending := strings.Index(body, "stop := directories_pending(report)\n\tdefer stop()")
	walk := strings.Index(body, "handle, object, err := directories_walk(absolute, key, true, windows.WRITE_DAC|windows.FILE_LIST_DIRECTORY, trust)")
	unprotected := strings.Index(body, "if !object.persistent {\n\t\treturn false, nil\n\t}")
	described := strings.Index(body, "dacl, target, err := directories_parse(directories_descriptor(accounts...))")
	if service < 0 || service > walk || described < walk || pending < service || walk < pending {
		t.Errorf("directories_secure does not name the service's account in the DACL, reporting its progress throughout: service@%d pending@%d walk@%d described@%d", service, pending, walk, described)
	}
	if walk < 0 || unprotected < walk || described < unprotected {
		t.Errorf("directories_secure does not walk to the directory and leave a volume without access control lists unlocked: walk@%d unprotected@%d described@%d", walk, unprotected, described)
	}
	// An ordinary start: the top level judged, the marker made and what an
	// interrupted replacement left finished, nothing else.
	ordinary := strings.Index(body, "if directories_locked(object, target) {\n\t\tif err := directories_check(handle, absolute, trust); err != nil {\n\t\t\treturn false, err\n\t\t}\n\t\tif err := directories_keep(handle, absolute); err != nil {\n\t\t\treturn false, err\n\t\t}\n\t\tif err := directories_recover(handle, absolute, trust); err != nil {\n\t\t\treturn false, err\n\t\t}\n\t\treturn true, nil\n\t}")
	// Any other: locked first, marked unfinished, the walk made again to see
	// it reaches what was locked, the marker made, the top judged again, then
	// the whole tree judged, but before a clear, which follows nothing; a first
	// lock's replacement or clear, the tree judged again, and only then the
	// lock's own DACL.
	parsed := strings.Index(body, "unfinished, _, err := directories_parse(directories_unfinished(accounts...))")
	first := strings.Index(body, "first := directories_first(object)\n\tclearing := first && contents == directories_clear\n\treplacing := first && contents == directories_replace")
	marked := strings.Index(body, "if err := directories_set(handle, absolute, unfinished); err != nil {")
	same := strings.Index(body, "if err := directories_same(handle, absolute, key, trust); err != nil {\n\t\treturn false, err\n\t}\n\tif err := directories_keep(handle, absolute); err != nil {")
	if same < marked {
		t.Errorf("directories_secure does not walk to the directory again once it is locked, before anything else: marked@%d same@%d", marked, same)
	}
	keep := -1
	if marked >= 0 {
		if index := strings.Index(body[marked:], "if err := directories_keep(handle, absolute); err != nil {"); index >= 0 {
			keep = marked + index
		}
	}
	examine := strings.Index(body, "again, err := directories_examine(handle, trust)")
	judged := strings.Index(body, "directories_component(absolute, key, again, \"\", directories_object{}, trust.accounts, trust.owners)")
	before := strings.Index(body, "if !clearing {\n\t\tif err := directories_tree(handle, absolute, trust); err != nil {")
	work := strings.Index(body, "if clearing || replacing {\n\t\tif clearing {\n\t\t\terr = directories_empty(handle, absolute)\n\t\t} else {\n\t\t\terr = directories_replacement(handle, absolute, trust)\n\t\t}")
	after := strings.LastIndex(body, "if err := directories_tree(handle, absolute, trust); err != nil {")
	lock := strings.LastIndex(body, "if err := directories_set(handle, absolute, dacl); err != nil {")
	if ordinary < described || parsed < ordinary || first < parsed || marked < first || keep < marked || examine < keep || judged < examine || before < judged || work < before || after < work || lock < after {
		t.Errorf("directories_secure does not judge only the top level of a directory locked already, and otherwise lock first, judge the tree, replace or clear on a first lock and judge it again before the lock's own DACL: ordinary@%d parsed@%d first@%d marked@%d keep@%d examine@%d judged@%d before@%d work@%d after@%d lock@%d", ordinary, parsed, first, marked, keep, examine, judged, before, work, after, lock)
	}
	if strings.Count(body, "directories_set(") != 2 {
		t.Errorf("directories_secure sets a DACL other than the unfinished lock and the lock:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_replacement(")
	recovered := strings.Index(body, "if err := directories_recover(handle, dir, trust); err != nil {")
	aside := strings.Index(body, "if err := directories_aside(handle, dir); err != nil {")
	moved := strings.LastIndex(body, "return directories_recover(handle, dir, trust)")
	if recovered < 0 || aside < recovered || moved < aside {
		t.Errorf("directories_replacement does not finish an interrupted replacement, then put everything aside and move it: recovered@%d aside@%d moved@%d", recovered, aside, moved)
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
		"if beneath := directories_restart(long, final, identity, names); beneath != \"\" {",
		"if long, plain, names, err = directories_volume(beneath); err != nil {",
		"if directories_beneath(long, final, nil) != \"\" {",
		"if err := directories_component(plain, key, object, \"\", directories_object{}, trust.accounts, trust.owners); err != nil {",
		"for index, name := range names {",
		"if index == len(names)-1 {\n\t\t\trights |= access\n\t\t}",
		"next, err := directories_relative(handle, name, rights, windows.FILE_OPEN, 0)",
		"if locking && errors.Is(err, fs.ErrNotExist) {\n\t\t\tnext, made, err = directories_make(handle, name, rights)",
		"if made {\n\t\t\tagain, err := directories_examine(handle, trust)",
		"err = directories_component(current, key, object, parent, above, trust.accounts, trust.owners)",
		"below, err := directories_examine(next, trust)",
		"judge := directories_component\n\t\tif locking && index == len(names)-1 {\n\t\t\tjudge = directories_locking\n\t\t}",
		"err = judge(child, key, below, current, object, trust.accounts, trust.owners)",
		"parent, above = current, object\n\t\tcurrent, object, handle = child, below, next",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_walk does not judge the way down through handles: %q missing", want)
		}
	}
	judge := strings.Index(body, "err = judge(child, key, below, current, object, trust.accounts, trust.owners)")
	if closed := strings.Index(body[judge:], "windows.CloseHandle(handle)"); closed < 0 || strings.Contains(body[judge:judge+closed], "current, object, handle = child") {
		t.Errorf("directories_walk closes a directory's handle before its child has passed")
	}
	// Each entry listed through its directory's handle and read as itself
	// through a handle opened relative to it, at the top level each start and
	// at every depth when the lock changes the DACL, a reparse point refused,
	// never followed.
	body = static_function_source(t, text, "func directories_check(")
	if !strings.Contains(body, "listed, err := directories_list(handle, dir)") || !strings.Contains(body, "object, err := directories_read(handle, entry.name, trust)") || !strings.Contains(body, "if err := directories_entry(path, object, trust.owners); err != nil {") {
		t.Errorf("directories_check does not read each entry through its directory's handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_tree(")
	if !strings.Contains(body, "listed, err := directories_list(handle, dir)") || !strings.Contains(body, "child, err := directories_relative(handle, entry.name, access, windows.FILE_OPEN, 0)") || !strings.Contains(body, "err = directories_branch(child, path, listable, trust)") {
		t.Errorf("directories_tree does not open each entry through its directory's handle:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_branch(")
	entry := strings.Index(body, "if err := directories_entry(path, object, trust.owners); err != nil {")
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

// Pinned at source level: the service manager cannot be run here. While the
// data and cache directories are locked the service reports its start as
// pending, with a checkpoint that rises each time and a wait hint.
func TestWindowsServiceReportsItsStartWhileItLocks(t *testing.T) {
	source, err := os.ReadFile("service_windows.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func (m *mochi_service) Execute(")
	for _, want := range []string{
		"status <- svc.Status{State: svc.StartPending, WaitHint: windows_service_hint}",
		"pending := func() {\n\t\tcheckpoint++\n\t\tstatus <- svc.Status{State: svc.StartPending, CheckPoint: checkpoint, WaitHint: windows_service_hint}\n\t}",
		"done <- main_serve(ready, pending)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("the service does not report its start while it locks: %q missing", want)
		}
	}
	if !strings.Contains(string(source), "const windows_service_hint = 30 * 1000") || directories_interval*3 > 30*time.Second {
		t.Errorf("the wait hint does not leave room for several reports")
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
		"if _, found := directories_leftover(entry.name); found {\n\t\t\tcontinue\n\t\t}",
		"old, err := directories_relative(handle, entry.name, windows.DELETE|windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)",
		"err = directories_rename(old, handle, entry.name+directories_suffix)",
		"return directories_failure(path, \"rename\", err)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_aside does not put each entry aside through handles: %q missing", want)
		}
	}
	body = static_function_source(t, text, "func directories_recover(")
	if !strings.Contains(body, "original, found := directories_leftover(entry.name)") || !strings.Contains(body, "directories_move(handle, entry.name, directories_join(dir, entry.name), handle, original, directories_join(dir, original), trust)") {
		t.Errorf("directories_recover does not move each entry put aside back under its own name:\n%s", body)
	}
	// A reparse point is deleted only when it is a junction or link on an
	// empty directory; any other is refused as directories_entry refuses it,
	// never deleted.
	body = static_function_source(t, text, "func directories_move(")
	open := strings.Index(body, "old, err := directories_relative(from, name, directories_replacing, windows.FILE_OPEN, 0)")
	examine := strings.Index(body, "object, err := directories_examine(old, trust)")
	reparse := strings.Index(body, "if object.reparse() {\n\t\tif !object.link() || !object.directory() {\n\t\t\treturn directories_entry(path, object, trust.owners)\n\t\t}\n\t\tlisted, err := directories_list(old, path)")
	empty := strings.Index(body, "if len(listed) > 0 {\n\t\t\treturn directories_entry(path, object, trust.owners)\n\t\t}\n\t\tif err := directories_remove(old); err != nil {")
	entry := strings.Index(body, "if err := directories_entry(path, object, trust.owners); err != nil {")
	explicit := strings.Index(body, "if err := directories_explicit(path, object, trust.accounts); err != nil {")
	fresh := strings.Index(body, "fresh, err := directories_fresh(into, again, destination, trust)")
	list := strings.LastIndex(body, "listed, err := directories_list(old, path)")
	recurse := strings.Index(body, "if err := directories_move(old, entry.name, directories_join(path, entry.name), fresh, entry.name, directories_join(destination, entry.name), trust); err != nil {")
	copied := strings.Index(body, "} else if err := directories_copy(old, path, into, again, destination); err != nil {")
	removed := strings.LastIndex(body, "if err := directories_remove(old); err != nil {")
	if open < 0 || examine < open || reparse < examine || empty < reparse || entry < empty || explicit < entry || strings.LastIndex(body, "fresh, err := directories_fresh(into, again, destination, trust)") < explicit || list < fresh || recurse < list || copied < recurse || removed < copied {
		t.Errorf("directories_move does not judge, then make again or copy, then delete: open@%d examine@%d reparse@%d empty@%d entry@%d explicit@%d fresh@%d list@%d recurse@%d copied@%d removed@%d", open, examine, reparse, empty, entry, explicit, fresh, list, recurse, copied, removed)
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
	// What another process's hold on an entry stops is refused as held, in
	// every form Windows reports it, by every step that opens, makes, reads or
	// deletes what is replaced or cleared.
	body = static_function_source(t, text, "func directories_failure(")
	for _, want := range []string{
		"windows.ERROR_SHARING_VIOLATION,",
		"windows.ERROR_LOCK_VIOLATION,",
		"windows.ERROR_USER_MAPPED_FILE,",
		"windows.ERROR_DELETE_PENDING,",
		"windows.ERROR_ACCESS_DENIED,",
		"windows.ERROR_DIR_NOT_EMPTY,",
		"if errors.Is(err, held) {\n\t\t\treturn directories_occupied(path, err)\n\t\t}",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("directories_failure does not refuse what another process holds: %q missing", want)
		}
	}
	for function, wants := range map[string][]string{
		"func directories_aside(":   {`return directories_failure(path, "rename", err)`},
		"func directories_move(":    {`return directories_failure(path, "open", err)`, `return directories_failure(path, "delete", err)`},
		"func directories_fresh(":   {`return 0, directories_failure(path, "create", err)`},
		"func directories_copy(":    {`return directories_failure(destination, "create", err)`, `return directories_failure(path, "read", err)`},
		"func directories_stale(":   {`return directories_failure(destination, "open", err)`, `return directories_failure(destination, "delete", err)`},
		"func directories_discard(": {`return directories_failure(path, "open", err)`, `return directories_failure(path, "delete", err)`},
	} {
		body := static_function_source(t, text, function)
		for _, want := range wants {
			if !strings.Contains(body, want) {
				t.Errorf("%s does not refuse what another process holds: %q missing", function, want)
			}
		}
	}
	// The cache's clear deletes each entry as itself through its directory's
	// handle, a directory emptied first, the marker kept.
	body = static_function_source(t, text, "func directories_empty(")
	if !strings.Contains(body, "if entry.name == directories_marker {\n\t\t\tcontinue\n\t\t}") || !strings.Contains(body, "directories_discard(handle, entry, directories_join(dir, entry.name))") {
		t.Errorf("directories_empty does not delete everything but the marker:\n%s", body)
	}
	body = static_function_source(t, text, "func directories_discard(")
	open = strings.Index(body, "handle, err := directories_relative(parent, entry.name, access, windows.FILE_OPEN, 0)")
	children := strings.Index(body, "if err := directories_discard(handle, child, directories_join(path, child.name)); err != nil {")
	removed = strings.Index(body, "if err := directories_remove(handle); err != nil {")
	if open < 0 || children < open || removed < children || !strings.Contains(body, "information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0") {
		t.Errorf("directories_discard does not delete through handles, a directory's entries first, never following a reparse point: open@%d children@%d removed@%d", open, children, removed)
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
	if guard < start || strings.Index(body, "windows_service_run()") < guard || strings.Index(body, "main_serve(nil, nil)") < guard {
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
	accounts := strings.Index(body, "_, trust, err := directories_present()")
	walk := strings.Index(body, "absolute, folder, handle, above, err := ini_walk(path, trust)\n\tif err != nil {\n\t\treturn err\n\t}\n\tdefer windows.CloseHandle(handle)")
	read := strings.Index(body, "object, err := directories_read(handle, filepath.Base(absolute), trust)\n\tif err != nil {\n\t\treturn fmt.Errorf(")
	secret := strings.Index(body, "if secret {\n\t\tif err := directories_secret(path, object, trust.accounts); err != nil {\n\t\t\treturn err\n\t\t}\n\t}")
	refusal := strings.Index(body, "return ini_refusal(path, object, folder, above, trust.accounts, trust.owners)")
	if accounts < 0 || walk < accounts || read < walk || secret < read || refusal < secret {
		t.Errorf("ini_judge does not judge the way to the file and the file as itself, through the handle its directory was judged by, by the accounts the data directory names, and a key by who may read it: accounts@%d walk@%d read@%d secret@%d refusal@%d\n%s", accounts, walk, read, secret, refusal, body)
	}
	if strings.Contains(body, "ErrNotExist") {
		t.Errorf("ini_judge passes a missing file:\n%s", body)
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
