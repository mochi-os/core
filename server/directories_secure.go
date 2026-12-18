// Mochi server: the Windows data and cache directories' DACL, the accounts it
// trusts, and the rules the way to them, what is in them and mochi.conf are
// refused by, decided here on every platform so their tests run where the
// suite does.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"unicode"
	"unicode/utf16"
)

// directories_descriptor is the protected DACL the Windows data and cache
// directories carry: full control, inherited by every file and directory
// beneath, for SYSTEM, the Administrators group and accounts, the SIDs
// directories_naming gives: the account the server runs as, when neither of
// those entries covers it, and the account the installed Mochi service runs
// as. PAI stops the permissive %ProgramData% entry (BUILTIN\Users: read and
// create) from flowing back in. OW, OWNER RIGHTS, gives an object's owner only
// READ_CONTROL: without it the owner keeps implicit READ_CONTROL and WRITE_DAC
// through the protected DACL, so an account that created the directory or an
// entry in it before the lock could grant itself the rest. The accounts are
// named because a server run as an account that is neither LocalSystem nor an
// elevated administrator would otherwise lock itself out of its own data, and
// because an administrator's run would otherwise lock out a service that runs
// as another account. Each account is named once, and LocalSystem not at all:
// it is SY.
func directories_descriptor(accounts ...string) string {
	return "D:PAI" + directories_entries(accounts)
}

// directories_entries is the entries directories_descriptor lays down, in
// SDDL.
func directories_entries(accounts []string) string {
	entries := "(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	var named []string
	for _, account := range accounts {
		if account == "" || account == "S-1-5-18" || slices.Contains(named, account) {
			continue
		}
		named = append(named, account)
		entries += "(A;OICI;FA;;;" + account + ")"
	}
	return entries
}

// directories_null is the NULL SID, a group no token holds.
const directories_null = "S-1-0-0"

// The rights the deny entry for the NULL SID an unfinished lock carries
// (directories_unfinished) denies, which say which lock it is: the new
// directory a first lock makes, a re-lock, the old directory a first lock
// replaces while what it holds is carried out, and that old directory once
// everything is, about to be renamed aside and deleted; the directory a
// refusal moves what is not the server's into (directories_keeper), which no
// lock ever finishes; and a place in it a move is made into, until the
// refusal naming that move is made (directories_recall).
const (
	directories_initial    = 0x001F01FF // FILE_ALL_ACCESS, FA in SDDL
	directories_renewal    = 0x00010000 // DELETE, SD in SDDL
	directories_discarding = 0x00120116 // FILE_GENERIC_WRITE, FW in SDDL
	directories_discarded  = 0x00120089 // FILE_GENERIC_READ, FR in SDDL
	directories_keeping    = 0x00020000 // READ_CONTROL, RC in SDDL
	directories_pending    = 0x00040000 // WRITE_DAC, WD in SDDL
)

// directories_unfinished is the DACL a lock that changes a directory's DACL
// sets while it works (directories_secure): directories_descriptor's, with one
// entry ahead of them, a deny to the NULL SID on the directory alone of mark's
// rights, directories_initial's, directories_renewal's,
// directories_discarding's or directories_discarded's. No token holds that
// SID, so the entry denies
// nothing; no lock names it, so no other entry can be merged into it; and it
// applies to the directory alone, so nothing beneath inherits it. A start that
// finds it (directories_marked) knows which lock did not finish, whichever
// accounts the interrupted start named, and finishes it: a re-lock that did
// not finish never becomes a first lock. The lock's own DACL is set only once
// that work is done. The deny entry comes first, as Windows orders a DACL.
func directories_unfinished(mark uint32, accounts ...string) string {
	rights := map[uint32]string{directories_initial: "FA", directories_renewal: "SD", directories_discarding: "FW", directories_discarded: "FR", directories_keeping: "RC", directories_pending: "WD"}[mark]
	return "D:PAI(D;;" + rights + ";;;" + directories_null + ")" + directories_entries(accounts)
}

// directories_marked is what the entry directories_unfinished adds to
// object's DACL, a deny entry for the NULL SID, denies: one of the marks, or
// 0 when there is no such entry.
func directories_marked(object directories_object) uint32 {
	for _, rule := range object.rules {
		if !directories_allows(rule.kind) && rule.identity == directories_null {
			return rule.mask
		}
	}
	return 0
}

// directories_unlocked reports whether object, a directory the server keeps
// as read before it is locked, was never locked, so that a first lock replaces
// it with a new directory (directories_swap): its DACL is not protected, so it
// still takes entries from its parent's, and any account those let in, such
// as %ProgramData%'s Users, could hold a handle to it or to anything in it; it
// is NULL, which lets every account in; or it is the old directory an
// interrupted first lock was replacing. Any other DACL was set by a lock or an
// administrator, and only an administrator or SYSTEM can change one a lock has
// protected, so changing it to the lock's is a re-lock, which replaces
// nothing.
func directories_unlocked(object directories_object) bool {
	mark := directories_marked(object)
	return !object.protected || object.null || mark == directories_discarding || mark == directories_discarded
}

// directories_first reports whether locking a directory read as object is a
// first lock: it was never locked (directories_unlocked), or it is the new
// directory a first lock made, which carries that lock's mark. Only that mark
// says so; a re-lock's, or any other, never does.
func directories_first(object directories_object) bool {
	return directories_unlocked(object) || directories_marked(object) == directories_initial
}

// The names a first lock gives, in the directory holding a directory the
// server keeps named name, the new directory it makes to replace it,
// name~new-<random>, and the old one once it is out of the way,
// name~old-<random> (directories_swap): random, since local accounts may make
// entries in the directory holding the data and cache directories, so none
// can take a name first; and found again after an interruption by what marks
// them as the server's (directories_leftover), never by their names alone.
const (
	directories_successor = "~new-"
	directories_aside     = "~old-"
	directories_removal   = "~removed-"
)

// directories_unique is a name no account can guess, for directories_successor
// and directories_aside; a variable, so a test can name them.
var directories_unique = func() string {
	data := make([]byte, 8)
	_, _ = rand.Read(data)
	return hex.EncodeToString(data)
}

// What an entry in the directory holding a directory the server keeps is to an
// interrupted first lock (directories_leftover).
const (
	directories_unrelated = iota // nothing the server made
	directories_new              // the new directory, to go on with
	directories_old              // the old directory, everything the server keeps carried out of it
)

// directories_leftover is what name, an entry in the directory holding one
// named stem that the server keeps, read as object, is to a first lock that
// did not finish: named as the new or the old directory is, without regard to
// case, and known as the server's only by what no other account can give it,
// a directory, not a reparse point, owned by an owner directories_trusted
// accepts among owners, with a protected DACL that is not NULL, carrying a
// first lock's mark for the new one, or, for the old one, the mark it is
// given once everything it held was carried out of it, never the one it
// carries while it still holds what the server keeps. Anything else so named
// another account made, or an administrator renamed, and is left as it is,
// blocking nothing.
func directories_leftover(name, stem string, object directories_object, owners []string) int {
	lowered, prefix := strings.ToLower(name), strings.ToLower(stem)
	ours := object.directory() && !object.reparse() && directories_trusted(object.owner, owners) && object.protected && !object.null
	switch {
	case !ours:
	case strings.HasPrefix(lowered, prefix+directories_successor) && directories_marked(object) == directories_initial:
		return directories_new
	case strings.HasPrefix(lowered, prefix+directories_aside) && directories_marked(object) == directories_discarded:
		return directories_old
	}
	return directories_unrelated
}

// directories_keeper reports whether name, an entry in the directory holding
// one named stem that the server keeps, read as object, is the directory a
// refusal moves what is not the server's into, which an earlier start made
// (directories_expel): named stem~removed-<random>, and known as the
// server's as directories_leftover knows its own, by its owner and its
// protected DACL, which must be exactly target, the one it was made with,
// carrying the mark directories_keeping: an entry another account was given
// since, as Explorer's "Continue" gives one, would let that account make
// entries in it, or change what was moved there before it is copied back.
func directories_keeper(name, stem string, object directories_object, owners []string, target []directories_rule) bool {
	ours := object.directory() && !object.reparse() && directories_trusted(object.owner, owners) && directories_locked(object, target)
	return ours && strings.HasPrefix(strings.ToLower(name), strings.ToLower(stem)+directories_removal) && directories_marked(object) == directories_keeping
}

// directories_contents is what a first lock does with what is already beneath
// the directory it locks.
type directories_contents int

const (
	// directories_replace carries every entry into a new directory, as new
	// objects made under the lock, which takes the directory's place
	// (directories_secure): the data directory, which holds what the server
	// cannot fetch again.
	directories_replace directories_contents = iota
	// directories_clear puts a new directory in its place and deletes every
	// entry with the old one: the cache, whose contents the server fetches or
	// makes again.
	directories_clear
	// directories_within leaves every entry as it is: a directory in the data
	// directory, which this start has locked already, so nothing in it
	// predates a lock. The self-update's directory is one: the installer
	// about to run is in it, and so is what the running server writes there
	// and holds open, which a replacement would stop at.
	directories_within
)

// directories_stopping is set when the Windows service is asked to stop, or
// the computer to shut down, while the server may be locking its directories:
// the service reports itself running before a lock starts, so the service
// manager passes such a request on rather than refusing it, and a lock still
// at work ends at the next step it can stop at (directories_step).
var directories_stopping atomic.Bool

// directories_stopped is what a lock ended by directories_stopping returns:
// every step it stops between is one a later start finishes, so the start
// ends there, cleanly, and the next one goes on with the lock.
var directories_stopped = errors.New("the server was asked to stop while it locked its directories, which its next start finishes")

// directories_step is directories_stopped once directories_stopping is set,
// and nil until then, as each step of a lock asks before it begins; a
// variable, so a test can stop a lock at any of them.
var directories_step = func() error {
	if directories_stopping.Load() {
		return directories_stopped
	}
	return nil
}

// directories_membership is one group a token holds, and its attributes.
type directories_membership struct {
	identity   string
	attributes uint32
}

// The attributes of a token's group directories_naming and
// directories_reassign read.
const (
	directories_owning  = 0x00000008 // SE_GROUP_OWNER: the token may make the group an object's owner
	directories_enabled = 0x00000004 // SE_GROUP_ENABLED
	directories_denying = 0x00000010 // SE_GROUP_USE_FOR_DENY_ONLY
)

// directories_reassign reports whether a token whose default owner of what it
// creates is owner, a SID string, and which holds groups, is to give the
// Administrators group that ownership instead (directories_assign): when owner
// is not a well-known owner directories_trusted accepts, and the token holds
// the group enabled, for use and not only to deny, as one it may make an
// owner. That is an elevated administrator under the policy that makes what
// an administrator creates the administrator's own, whose account the checks
// do not trust as an owner, so the server would refuse what it made itself.
func directories_reassign(owner string, groups []directories_membership) bool {
	if directories_trusted(owner, nil) {
		return false
	}
	for _, group := range groups {
		if group.identity == "S-1-5-32-544" && group.attributes&directories_enabled != 0 && group.attributes&directories_denying == 0 && group.attributes&directories_owning != 0 {
			return true
		}
	}
	return false
}

// directories_naming is the accounts a lock names and a check trusts besides
// the well-known ones: user, the SID of the account the server runs as, holding
// groups, unless it is SYSTEM or groups hold the Administrators group enabled,
// for use and not only to deny, which an elevated administrator's do, since the
// DACL's SY or BA entry gives it full control already; and service, the SID of
// the account the installed Mochi service runs as, when there is one, which
// keeps a service run as another account from being locked out of its own
// data. An administrator named by its own SID would hold DELETE, WRITE_DAC and
// WRITE_OWNER there, which the service's next start, trusting only the
// well-known owners and its own accounts, refuses.
func directories_naming(user string, groups []directories_membership, service string) []string {
	var accounts []string
	if user != "" && !directories_elevated(user, groups) {
		accounts = append(accounts, user)
	}
	if service != "" {
		accounts = append(accounts, service)
	}
	return accounts
}

// directories_elevated reports whether user, holding groups, is SYSTEM or
// holds the Administrators group enabled, for use and not only to deny: an
// account every lock grants full control.
func directories_elevated(user string, groups []directories_membership) bool {
	if user == "S-1-5-18" {
		return true
	}
	for _, group := range groups {
		if group.identity == "S-1-5-32-544" && group.attributes&directories_enabled != 0 && group.attributes&directories_denying == 0 {
			return true
		}
	}
	return false
}

// directories_service_account reads the account a Windows service is set to
// run as, as the service manager reports it, and returns either the SID of an
// account Windows itself defines, which LookupAccountName does not resolve
// under every name the service manager accepts, or the name to resolve. An
// empty name is LocalSystem, as CreateService takes it, and ".\" stands for
// computer, this computer's name.
func directories_service_account(start, computer string) (sid, name string) {
	if start == "" {
		return "S-1-5-18", ""
	}
	domain, account, qualified := strings.Cut(start, `\`)
	if !qualified {
		domain, account = "", start
	}
	if domain == "" || domain == "." || strings.EqualFold(domain, "NT AUTHORITY") {
		switch strings.ToLower(strings.ReplaceAll(account, " ", "")) {
		case "system", "localsystem":
			return "S-1-5-18", ""
		case "localservice":
			return "S-1-5-19", ""
		case "networkservice":
			return "S-1-5-20", ""
		}
	}
	if domain == "." {
		return "", computer + `\` + account
	}
	return "", start
}

// directories_key is the [directories] setting that names dir, for a
// refusal: data, cache, or empty for a directory in one, such as the
// self-update's.
func directories_key(dir string) string {
	switch dir {
	case data_dir:
		return "data"
	case cache_dir:
		return "cache"
	}
	return ""
}

// directories_trusted reports whether owner, a SID string, is SYSTEM,
// TrustedInstaller, the Administrators group, or one of accounts, those
// directories_descriptor names, both as the owners a check accepts
// (directories_owner) and as the accounts a DACL entry may grant to
// (directories_trustee). An object with no owner is not trusted. What the
// server creates is owned by one of them: an elevated administrator's token
// gives the Administrators group that ownership, made so at start-up where a
// policy says otherwise (directories_assign), and any other account is named.
//
// A user in the Administrators group is not trusted as an owner: under User
// Account Control that user's processes that are not elevated carry the same
// user SID, so a program the user merely ran could own and repoint what the
// server reads, and asking whether a domain account is in the group can need
// a domain controller at every start. The refusal names the command that makes
// the group the owner instead (directories_owner).
func directories_trusted(owner string, accounts []string) bool {
	switch owner {
	case "":
		return false
	case "S-1-5-18", "S-1-5-32-544", "S-1-5-80-956008885-3418522649-1831038044-1853292631-2271478464":
		return true
	}
	return slices.Contains(accounts, owner)
}

// directories_trustee reports whether a DACL entry for identity, a SID string,
// may grant what it grants: an account directories_trusted accepts, or OWNER
// RIGHTS, which limits the owner, who is judged on its own, and CREATOR OWNER,
// which stands in for whoever creates an entry beneath and grants nothing on
// the object itself. CREATOR GROUP is not trusted: what it grants passes to
// the primary group of whoever creates an entry beneath, which can be a group
// of other accounts. An entry whose SID cannot be read is not trusted.
func directories_trustee(identity string, accounts []string) bool {
	switch identity {
	case "S-1-3-0", "S-1-3-4":
		return true
	}
	return directories_trusted(identity, accounts)
}

// The access rights the checks test, as Windows defines them for files and
// directories.
const (
	directories_write       = 0x00000002 // FILE_WRITE_DATA; on a directory, FILE_ADD_FILE
	directories_append      = 0x00000004 // FILE_APPEND_DATA; on a directory, FILE_ADD_SUBDIRECTORY
	directories_children    = 0x00000040 // FILE_DELETE_CHILD
	directories_delete      = 0x00010000 // DELETE
	directories_permissions = 0x00040000 // WRITE_DAC
	directories_ownership   = 0x00080000 // WRITE_OWNER
)

// The DACL entry flags the checks read.
const (
	directories_descendants = 0x08 // INHERIT_ONLY_ACE: applies only to what is created beneath
	directories_inherited   = 0x10 // INHERITED_ACE: copied from the parent's DACL
)

// directories_rule is one entry of a DACL, as Windows keeps it.
type directories_rule struct {
	kind     uint8  // its type: ACCESS_ALLOWED_ACE_TYPE is 0, ACCESS_DENIED_ACE_TYPE 1
	flags    uint8  // its inheritance flags
	mask     uint32 // the rights it allows or denies
	identity string // the SID it names; empty when it cannot be read
	name     string // that account's name, for a refusal; empty when trusted or unresolved
}

// directories_object is what is read of one file or directory through one
// handle that does not follow a link there (directories_read on Windows).
type directories_object struct {
	attributes uint32             // its Windows file attributes
	tag        uint32             // its reparse tag, when it is a reparse point
	volume     bool               // a mount point that leads to a volume's root, as only an administrator sets, rather than to a directory, as a junction does
	links      uint32             // its number of names, hard links included
	persistent bool               // on a volume that keeps access control lists
	owner      string             // its owner's SID; empty when it has none, is a reparse point or its volume keeps no owners
	account    string             // the owner's name, for a refusal; empty when trusted or unresolved
	null       bool               // it has no DACL, or a NULL one, which grants every account everything
	protected  bool               // its DACL takes nothing from its parent's
	rules      []directories_rule // its DACL's entries, in order; none read for a reparse point or a volume without access control lists
}

// reparse reports whether object is a reparse point of any kind: link tells a
// junction or link from the rest.
func (object directories_object) reparse() bool {
	return object.attributes&ini_reparse != 0
}

// link reports whether object is a reparse point whose tag Windows marks as a
// name surrogate: one that stands for another name, as a junction, a volume
// mounted in a folder and a symbolic link do. Any other reparse point keeps
// data of its own the server would not see, such as a deduplicated, compressed
// or cloud file.
func (object directories_object) link() bool {
	return object.reparse() && object.tag&directories_surrogate != 0
}

// The reparse tags the checks read, as winnt.h defines them.
const (
	directories_surrogate = 0x20000000 // the name surrogate bit, IsReparseTagNameSurrogate
	directories_mount     = 0xA0000003 // IO_REPARSE_TAG_MOUNT_POINT: a junction, or a volume mounted in a folder
)

// directories_mounted reports whether data, a mount point's reparse data as
// FSCTL_GET_REPARSE_POINT reads it, leads to a volume's root, \??\Volume{...}\,
// as mountvol sets, rather than to a directory, as a junction does; false
// when it is malformed.
func directories_mounted(data []byte) bool {
	// The tag at 0, the length of what follows at 4, then the substitute name's
	// offset and length at 8 and 10, measured from the names at 16.
	if len(data) < 16 {
		return false
	}
	offset, length := int(binary.LittleEndian.Uint16(data[8:10])), int(binary.LittleEndian.Uint16(data[10:12]))
	if length%2 != 0 || 16+offset+length > len(data) {
		return false
	}
	units := make([]uint16, length/2)
	for index := range units {
		units[index] = binary.LittleEndian.Uint16(data[16+offset+2*index:])
	}
	name := string(utf16.Decode(units))
	return strings.HasPrefix(name, `\??\Volume{`) && strings.HasSuffix(name, `}\`)
}

// directories_untagged is the refusal for path, a directory that is a reparse
// point the server does not follow (link) whose tag is tag, at or within a
// directory the server keeps: a copy of a directory whose tag no filter on
// this computer handles fails, so the remedy removes the reparse point,
// leaving the directory and what is in it. again says that a program that
// opened it before the server locked it could set a reparse point on it
// again, as it can on the directory the server locks, which keeps its object:
// the computer is then restarted first, which closes every such handle.
func directories_untagged(path string, tag uint32, again bool) error {
	restart := ""
	if again {
		restart = ", restart the computer, since a program that opened it before Mochi locked it can set it again"
	}
	return fmt.Errorf(`%s is a reparse point (tag 0x%08x) that the server does not follow; remove the reparse point from an elevated command prompt with: fsutil reparsepoint delete "%s"%s, then start Mochi again`, path, tag, path, restart)
}

// directory reports whether object is a directory.
func (object directories_object) directory() bool {
	return object.attributes&ini_directory != 0
}

// directories_layout reads raw, one DACL entry as Windows lays it out: its
// type, its flags, the rights it allows or denies, and the offset of its SID
// in raw, -1 when raw is too short to hold one where its type puts it, or the
// type, ACCESS_ALLOWED_COMPOUND, holds two.
func directories_layout(raw []byte) (kind, flags uint8, mask uint32, start int) {
	if len(raw) < 8 {
		return 0, 0, 0, -1
	}
	kind, flags, mask, start = raw[0], raw[1], binary.LittleEndian.Uint32(raw[4:8]), 8
	switch kind {
	case 4:
		return kind, flags, mask, -1
	case 5, 6, 7, 8, 11, 12, 15, 16:
		// The object types: flags saying which of two GUIDs follow, then those.
		if len(raw) < 12 {
			return kind, flags, mask, -1
		}
		present := binary.LittleEndian.Uint32(raw[8:12])
		start = 12
		if present&1 != 0 {
			start += 16
		}
		if present&2 != 0 {
			start += 16
		}
	}
	// A SID is 8 bytes and 4 for each of the sub-authorities its second byte
	// counts.
	if len(raw) < start+8 || len(raw) < start+8+4*int(raw[start+1]) {
		return kind, flags, mask, -1
	}
	return kind, flags, mask, start
}

// directories_allows reports whether kind, a DACL entry's type, allows rather
// than denies: ACCESS_ALLOWED and its compound, object and callback forms.
func directories_allows(kind uint8) bool {
	switch kind {
	case 0, 4, 5, 9, 11:
		return true
	}
	return false
}

// directories_specific is mask with its generic rights replaced by the file
// rights Windows maps them to: GENERIC_WRITE grants writing data and
// attributes, but not DELETE, WRITE_DAC or WRITE_OWNER.
func directories_specific(mask uint32) uint32 {
	const (
		all     = 0x10000000 // GENERIC_ALL
		execute = 0x20000000 // GENERIC_EXECUTE
		write   = 0x40000000 // GENERIC_WRITE
		read    = 0x80000000 // GENERIC_READ
	)
	specific := mask &^ (all | execute | write | read)
	if mask&all != 0 {
		specific |= 0x001F01FF // FILE_ALL_ACCESS
	}
	if mask&execute != 0 {
		specific |= 0x001200A0 // FILE_GENERIC_EXECUTE
	}
	if mask&write != 0 {
		specific |= 0x00120116 // FILE_GENERIC_WRITE
	}
	if mask&read != 0 {
		specific |= 0x00120089 // FILE_GENERIC_READ
	}
	return specific
}

// directories_named is what a refusal calls each right the checks test.
var directories_named = []struct {
	right uint32
	name  string
}{
	{directories_write, "write to it (FILE_WRITE_DATA)"},
	{directories_append, "append to it (FILE_APPEND_DATA)"},
	{directories_children, "delete what is in it (FILE_DELETE_CHILD)"},
	{directories_delete, "delete it (DELETE)"},
	{directories_permissions, "change its permissions (WRITE_DAC)"},
	{directories_ownership, "take ownership of it (WRITE_OWNER)"},
}

// directories_describe names the rights in mask, for a refusal.
func directories_describe(mask uint32) string {
	var names []string
	rest := mask
	for _, named := range directories_named {
		if mask&named.right != 0 {
			names = append(names, named.name)
			rest &^= named.right
		}
	}
	if rest != 0 {
		names = append(names, fmt.Sprintf("use it with rights 0x%08x", rest))
	}
	return strings.Join(names, ", ")
}

// directories_holder names the account a DACL entry is for, for a refusal.
func directories_holder(identity, name string) string {
	switch {
	case identity == "":
		return "an account whose SID cannot be read"
	case name != "":
		return name + " (" + identity + ")"
	}
	return identity
}

// directories_unlisted is the refusal for path, read with no DACL or a NULL
// one, which grants every account everything.
func directories_unlisted(path string) error {
	return fmt.Errorf("%s %s; give it one that grants only SYSTEM and the Administrators group full control", path, directories_listless)
}

// directories_rights is the refusal for path, read as object, when its DACL
// lets an account directories_trustee does not accept hold any of wanted, or
// nil. Only the entries that apply to object count: a deny entry grants
// nothing and is passed over, as is an inherit-only one. What a deny entry
// would take from an allow entry behind it is not judged, so an allow entry
// is refused whatever is denied ahead of it.
func directories_rights(path string, object directories_object, wanted uint32, accounts []string) error {
	if object.null {
		return directories_unlisted(path)
	}
	if rule, held, found := directories_holding(object, wanted, accounts); found {
		return fmt.Errorf("%s lets %s %s; remove that entry from its permissions or take those rights from it", path, directories_holder(rule.identity, rule.name), directories_describe(held))
	}
	return nil
}

// directories_holding is the first entry of object's DACL that lets an
// account directories_trustee does not accept hold any of wanted, as
// directories_rights judges them, and which of wanted it holds; false when
// there is none.
func directories_holding(object directories_object, wanted uint32, accounts []string) (directories_rule, uint32, bool) {
	for _, rule := range object.rules {
		if !directories_allows(rule.kind) || rule.flags&directories_descendants != 0 {
			continue
		}
		held := directories_specific(rule.mask) & wanted
		if held == 0 || directories_trustee(rule.identity, accounts) {
			continue
		}
		return rule, held, true
	}
	return directories_rule{}, 0, false
}

// directories_exposed is the rights over a file no account directories_trustee
// does not accept may hold, by any entry: to write to it, append to it, delete
// it, or change its DACL or owner.
const directories_exposed = directories_write | directories_append | directories_delete | directories_permissions | directories_ownership

// directories_writable is the refusal for path, a file below a directory being
// locked, read as object, an owner directories_trusted accepts, when its DACL
// lets an account directories_trustee does not accept hold any of
// directories_exposed, by an entry given or inherited, or nil. A lock replaces
// an inherited entry only where its parent passes it on, so a file moved in
// beneath a directory whose DACL is protected keeps the entries it brought,
// marked inherited, from wherever it was. Such a file is the server's, owned
// as it is, so it is refused in place, never moved out: a copy of it made in
// the directory gives it the directory's entries, once the copy is checked,
// since such an account may have written to the original. Resetting its
// permissions would keep the same file, and any handle that account opened
// on it.
func directories_writable(path string, object directories_object, accounts []string) error {
	if object.null {
		return directories_unlisted(path)
	}
	rule, held, found := directories_holding(object, directories_exposed, accounts)
	if !found {
		return nil
	}
	return fmt.Errorf("%s lets %s %s; %s, then start Mochi", path, directories_holder(rule.identity, rule.name), directories_describe(held), directories_recopy)
}

// directories_recopy is the remedy for a file of the server's that another
// account may write to: a copy takes the directory's DACL, and is checked
// before it takes the file's place, since what it copies may be that
// account's.
const directories_recopy = "copy it within its directory from an elevated command prompt, which gives the copy the directory's permissions, check what the copy holds, since that account may have written to it, then delete the original and give the copy its name"

// directories_listless is the reason an entry with no access control list is
// refused for (directories_unlisted).
const directories_listless = "has no access control list, so every account has full control of it"

// directories_explicit is the refusal for path, read as object, an entry an
// owner directories_trusted accepts owns below a directory being locked, when
// its DACL keeps entries granting accounts directories_trustee does not accept
// anything, naming each, what it may do, and what removes it, or nil. The
// lock replaces only what a DACL inherits, and nothing in a protected one, so
// every other entry would survive it. An inherit-only entry counts: what is
// created beneath inherits it. Such an entry is the server's, as its owner
// says, and only an elevated administrator gives it an entry of its own, as
// Explorer's "Continue" does for the administrator's own account, so it is
// refused in place, never moved out: moving the db directory would take the
// server's data with it.
func directories_explicit(path string, object directories_object, accounts []string) error {
	if object.null {
		return directories_unlisted(path)
	}
	var holders, identities []string
	unread := false
	for _, rule := range object.rules {
		if !directories_allows(rule.kind) || (!object.protected && rule.flags&directories_inherited != 0) {
			continue
		}
		held := directories_specific(rule.mask)
		if held == 0 || directories_trustee(rule.identity, accounts) {
			continue
		}
		holders = append(holders, directories_holder(rule.identity, rule.name)+" "+directories_describe(held))
		if rule.identity == "" {
			unread = true
		} else if !slices.Contains(identities, rule.identity) {
			identities = append(identities, rule.identity)
		}
	}
	if len(holders) == 0 {
		return nil
	}
	through := "through an entry of its own"
	if len(holders) > 1 {
		through = "through entries of its own"
	}
	return fmt.Errorf("%s lets %s %s, which locking the directory would keep; %s, then start Mochi", path, strings.Join(holders, ", and lets "), through, directories_revocation(path, identities, unread))
}

// directories_revocation is what removes from path's DACL what it grants
// identities, the SIDs of accounts the checks do not trust, and, unread true,
// what entries whose SID cannot be read grant: an icacls command for each
// SID, run elevated, when path can stand in one (directories_quotable), and
// otherwise path's Security properties, opened elevated.
func directories_revocation(path string, identities []string, unread bool) string {
	var remedies []string
	switch {
	case len(identities) > 0 && directories_quotable(path):
		commands := []string{}
		for _, identity := range identities {
			commands = append(commands, fmt.Sprintf(`icacls "%s" /remove:g *%s /l`, path, identity))
		}
		remedies = append(remedies, "remove what it grants them from an elevated command prompt with: "+strings.Join(commands, ", then: "))
	case len(identities) > 0:
		remedies = append(remedies, "remove the entries for them in its Security properties, opened elevated")
	}
	if unread {
		remedies = append(remedies, "remove each entry whose SID cannot be read in its Security properties")
	}
	return strings.Join(remedies, ", and ")
}

// directories_quotable reports whether path may stand double-quoted in a
// command a refusal names: it holds only letters, digits, spaces and
// characters neither PowerShell nor the command prompt gives a meaning inside
// double quotes, so no name in it, whoever chose it, can make the command do
// more than it says. PowerShell runs $( ) and takes a backtick as an escape
// there, and the command prompt expands % and !; a quote of any kind, [ ] and
// ' are left out too.
func directories_quotable(path string) bool {
	for _, character := range path {
		if !unicode.IsLetter(character) && !unicode.IsDigit(character) && !unicode.IsMark(character) && !strings.ContainsRune(` \:._-~()+,=#@`, character) {
			return false
		}
	}
	return path != ""
}

// directories_readable is FILE_READ_DATA, the right to read a file's contents,
// which directories_secret judges a private key by.
const directories_readable = 0x00000001

// directories_secret is the refusal for path, a private key the server reads,
// read as object, when an account directories_trustee does not accept may
// read it, by an entry given or inherited, such as %ProgramData%'s for Users,
// or when it has no DACL, or a NULL one, or is on a volume that keeps no
// access control lists, which lets every account read it; nil when none may.
// A deny entry never grants, an inherit-only one applies only to what is made
// beneath, and generic rights count as the file rights Windows maps them to.
// A file moved into the data directory keeps the entries it had, so the remedy
// is a copy, or a move and a reset of its entries.
func directories_secret(path string, object directories_object, accounts []string) error {
	remedy := `; copy it into the data directory and delete the original, since a file moved there keeps the permissions it has now, or move it there and then reset its permissions from an elevated command prompt with: icacls "<its new path>" /reset /l`
	if !object.persistent || object.null {
		return fmt.Errorf("%s holds a private key and every account may read it%s", path, remedy)
	}
	for _, rule := range object.rules {
		if !directories_allows(rule.kind) || rule.flags&directories_descendants != 0 || directories_specific(rule.mask)&directories_readable == 0 || directories_trustee(rule.identity, accounts) {
			continue
		}
		return fmt.Errorf("%s holds a private key and lets %s read it%s", path, directories_holder(rule.identity, rule.name), remedy)
	}
	return nil
}

// directories_locked reports whether object's DACL is already target, the
// entries directories_descriptor lays down, protected: the lock then changes
// nothing, and the tree below it is not walked again.
func directories_locked(object directories_object, target []directories_rule) bool {
	return object.protected && !object.null && slices.EqualFunc(object.rules, target, func(one, other directories_rule) bool {
		return one.kind == other.kind && one.flags == other.flags && one.mask == other.mask && one.identity == other.identity
	})
}

// directories_remedy is what a refusal of a directory on the way to the one
// key names says to do: point the setting elsewhere, or, for mochi.conf's
// directory, whose path is fixed, replace it.
func directories_remedy(key, setting, otherwise string) string {
	if key == "" {
		return otherwise
	}
	return "set " + key + " in the [directories] section of mochi.conf to " + setting
}

// directories_component is the refusal for path, a directory on the way from
// its volume's root to one the server keeps or reads from, or that directory
// itself, read as object, or nil. parent is the directory path is in and
// above what was read of it, both empty for the root. key is the [directories]
// setting the way leads to, empty for mochi.conf's directory. owners and
// accounts are the owners and the DACL entries the check accepts
// (directories_trusted). An account but a trusted one that owns path, may
// delete it or change its DACL or owner, or may delete it from parent, can put
// a junction in its place and lead the server's reads and writes wherever it
// likes. The root's own DACL is not judged, as a root cannot be moved, but it
// is the parent of the first directory below it. Only the root of a volume or
// a share is judged as a root: a substituted or mapped drive's root is walked
// to from the root it is really on (directories_beneath).
//
// A junction or link on the way leads somewhere the setting can name instead.
// A volume mounted in a folder is one too, and is named by its
// \\?\Volume{...}\ path, which the walk takes as that volume's root. Any other
// reparse point on the way, such as a cloud folder, leads nowhere, and holds
// what removing its reparse point could lose, so the remedy names a path that
// does not pass through it. The directory the walk leads to is judged by
// directories_locking.
func directories_component(path, key string, object directories_object, parent string, above directories_object, accounts, owners []string) error {
	if object.link() {
		remedy := directories_remedy(key, "the directory it leads to instead of using a link", "replace it with the directory it leads to")
		if object.volume && key != "" {
			remedy += `; a volume mounted in a folder is named by the \\?\Volume{...}\ path mountvol lists for it`
		}
		return fmt.Errorf("%s is a reparse point (a junction or link); %s", path, remedy)
	}
	if !object.directory() {
		return fmt.Errorf("%s is not a directory; %s", path, directories_remedy(key, "a directory", "replace it with a directory"))
	}
	if object.reparse() {
		return fmt.Errorf("%s is a reparse point (tag 0x%08x) that the server does not follow; %s", path, object.tag, directories_remedy(key, "a directory whose path does not pass through it", "replace it with an ordinary directory holding what it holds"))
	}
	if !object.persistent {
		return nil
	}
	if err := directories_owner(path, object.owner, object.account, owners); err != nil {
		return err
	}
	if parent == "" {
		return nil
	}
	if err := directories_rights(path, object, directories_delete|directories_permissions|directories_ownership, accounts); err != nil {
		return err
	}
	return directories_rights(parent, above, directories_children, accounts)
}

// directories_locking is the refusal for path, the directory a walk leads to
// that is about to be locked, read as object, or nil: as directories_component
// judges a directory on the way, with the remedies for the directory itself. A
// junction or link there is never followed: one set on an empty directory
// nobody had locked leads where whoever set it chose, and whoever made it may
// replace it by the time an operator acts, so the remedy names no command
// (directories_replaceable), and the server makes the directory again once it
// is gone, locked from the start. A volume mounted there is named by its own path, as
// on the way. Any other reparse point is removed, keeping the directory, and
// the computer restarted, since the directory keeps its object
// (directories_untagged). A DACL a lock or an administrator set, protected,
// that lets another account delete path or change its DACL or owner is refused
// as directories_granted refuses it: a handle that account opened while the
// entry was there keeps those rights after the lock, which no lock can take
// back. An entry granting less, such as one letting an account read, is
// removed by the lock.
func directories_locking(path, key string, object directories_object, parent string, above directories_object, accounts, owners []string) error {
	if object.link() && !object.volume {
		return directories_replaceable(path, key)
	}
	if object.reparse() && !object.link() && object.directory() {
		return directories_untagged(path, object.tag, true)
	}
	if !object.protected || object.null || !object.persistent || object.reparse() {
		return directories_component(path, key, object, parent, above, accounts, owners)
	}
	rules := object.rules
	object.rules = nil
	if err := directories_component(path, key, object, parent, above, accounts, owners); err != nil {
		return err
	}
	object.rules = rules
	return directories_granted(path, object, accounts)
}

// directories_topmost is directories_locking's judgement of path, the
// directory a walk leads to, read as object, except that when replaced is
// true, so a first lock replaces it with a new directory made locked
// (directories_secure), what a DACL no lock set (directories_unlocked) grants
// is not refused: no handle opened through it reaches what the server keeps
// once it is replaced. Its kind, its owner and what parent, read as above,
// lets other accounts do to it are judged as ever.
func directories_topmost(path, key string, object directories_object, parent string, above directories_object, replaced bool, accounts, owners []string) error {
	if replaced && directories_unlocked(object) {
		object.rules, object.null = nil, false
	}
	return directories_locking(path, key, object, parent, above, accounts, owners)
}

// directories_granted is the refusal for path, a directory whose DACL is
// protected, read as object, when that DACL lets accounts directories_trustee
// does not accept delete it or change its DACL or owner, naming each, what it
// may do, and the icacls command that removes what that account is granted;
// nil when none may. An entry whose SID cannot be read is removed in the
// directory's Security properties. Resetting the DACL is not offered: the
// directory would then take entries from its parent again, and the next start
// would take it for one never locked.
func directories_granted(path string, object directories_object, accounts []string) error {
	var holders, commands, seen []string
	unread := false
	for _, rule := range object.rules {
		if !directories_allows(rule.kind) || rule.flags&directories_descendants != 0 {
			continue
		}
		held := directories_specific(rule.mask) & (directories_delete | directories_permissions | directories_ownership)
		if held == 0 || directories_trustee(rule.identity, accounts) {
			continue
		}
		holders = append(holders, directories_holder(rule.identity, rule.name)+" "+directories_describe(held))
		if rule.identity == "" {
			unread = true
		} else if !slices.Contains(seen, rule.identity) {
			seen = append(seen, rule.identity)
			commands = append(commands, fmt.Sprintf(`icacls "%s" /remove:g *%s /l`, path, rule.identity))
		}
	}
	if len(holders) == 0 {
		return nil
	}
	var remedies []string
	if len(commands) > 0 {
		remedies = append(remedies, "remove what it grants them from an elevated command prompt with: "+strings.Join(commands, ", then: "))
	}
	if unread {
		remedies = append(remedies, "remove each entry whose SID cannot be read in the directory's Security properties")
	}
	return fmt.Errorf("%s lets %s, which a program that opened it while it did keeps after Mochi locks it; %s, then %s", path, strings.Join(holders, ", and lets "), strings.Join(remedies, ", and "), directories_reboot)
}

// directories_moved is the refusal of path when the walk to it made again once
// it is locked reaches another object than the one locked: an account its
// DACL let move it moved it before the lock took that away.
func directories_moved(path string) error {
	return fmt.Errorf("%s is no longer the directory that was locked: another account moved it before the lock took that right away; start Mochi again", path)
}

// directories_taken is the refusal of path when the new directory a first
// lock made, at fresh, could not be put in its place because another process
// made an entry there meanwhile, which a rename never replaces.
func directories_taken(path, fresh string) error {
	return fmt.Errorf("%s was made by another process as the server put its locked directory, %s, in its place; remove it, then start Mochi again", path, fresh)
}

// directories_entry is the refusal for path, read as object, an entry in a
// directory the server keeps, or nil when the server may use it. A reparse
// point, a junction or link, would carry the server's writes wherever it
// points now, and whoever may write to the link may point it elsewhere later.
// A reparse point of another kind holds data the server does not read.
// Anything else must have an owner directories_trusted accepts among owners.
// Each is refused as what is not the server's (directories_alien), which the
// server moves out itself, and so is a file with other names (hard links)
// another account owns. One the server's accounts own that has other names is
// never moved out, but neither is it taken as the server's: a hard link takes
// the owner of the file it names, so it may be a file another account could
// write to, linked in under a name the server reads. It is refused where it
// is at every lock, the first included (directories_linked).
func directories_entry(path string, object directories_object, owners []string) error {
	made := directories_proprietor(object.owner, object.account)
	trusted := directories_trusted(object.owner, owners)
	switch {
	case object.link():
		return directories_stranger(path, "is a reparse point (a junction or link)", made, false)
	case object.reparse():
		return directories_stranger(path, fmt.Sprintf("is a reparse point (tag 0x%08x) that the server does not follow", object.tag), made, false)
	case !object.directory() && object.links > 1 && !trusted:
		return directories_stranger(path, "has other names (hard links)", made, false)
	case !object.directory() && object.links > 1:
		return &directories_linked{path: path}
	case trusted:
		return nil
	}
	return directories_stranger(path, "is owned by "+made+", "+directories_owners, made, true)
}

// directories_linked is the refusal of path, a file the server's accounts own
// that has other names (hard links), which share what is in it wherever they
// are. A hard link takes the owner of the file it names, so another account
// may have linked in a file it can write to, under a name the server reads:
// it is never carried into a lock as the server's, nor moved out, which
// would take the server's own file away, but refused where it is at every
// lock, the first included, with what to do said in words, since its name
// may be that account's choice: delete it, from cmd or Explorer, where a name
// is only a name, or, for a file Mochi made, put a copy of it, of one name,
// in its place.
type directories_linked struct {
	path string
}

func (linked *directories_linked) Error() string {
	return fmt.Sprintf("%s has other names (hard links), which share what is in it wherever they are, and another account may have linked it in; delete it, from an elevated cmd prompt or in Explorer, never PowerShell, which runs what a name holds, unless it is a file Mochi made, in which case replace it with a copy of itself made in its directory, which has one name, then start Mochi", linked.path)
}

// directories_alien is the refusal of path, an entry in a directory the
// server keeps, or a file it reads its configuration from, that is not the
// server's: reason says why, as a predicate of it, made names the account
// that owns it, empty when it cannot be read, and restore says whether
// whoever put it there may copy it back as the server's own. No command is
// named for it: its name is another account's choice, and a command carrying
// it could do what that account chose, as PowerShell does with $( ) in a
// quoted argument. Once what holds it is locked or sealed, so no other
// account can change what is at its name, the server moves it out itself, as
// itself, into a directory only the server's accounts can change
// (directories_expel), and names what it moved (directories_reported).
type directories_alien struct {
	path    string
	reason  string
	made    string
	restore bool
}

// directories_stranger is the refusal of path as what is not the server's
// (directories_alien).
func directories_stranger(path, reason, made string, restore bool) error {
	return &directories_alien{path: path, reason: reason, made: made, restore: restore}
}

// Error is the refusal of what could not be moved out, which a later start
// moves once nothing holds it.
func (alien *directories_alien) Error() string {
	return fmt.Sprintf("%s %s, so it is not the server's, and could not be moved out; restart the computer, then start Mochi", alien.path, alien.reason)
}

// directories_movement is one entry the server moved out (directories_alien):
// what it was, why, who made it, the directory it was moved into, whether
// whoever put it there may copy it back, whether it is a directory, of which
// only files are copied back, and whether that directory is the data or
// cache directory itself, which only the next start makes again. A file
// [files] domains names (ini_served) carries setting, what names it, to be
// pointed at a copy of the operator's own, and copy, the free name in the
// locked data directory the copy goes to, empty when there is none; the
// server's own mochi.conf, moved out for what another account could do to it
// (ini_exposed), carries copy alone, the path it is copied back to, and
// checked, the copy the server made of it in its place (ini_frozen). earlier
// is a move an earlier start made but stopped before it named
// (directories_recall), named from the record the place holds
// (directories_noted); unrecorded, one whose place holds no record the server
// can read, path then only the name it had. own is the server's own file,
// moved out for what another account could do to it (ini_exposed), which is
// only ever put back; mochi.conf another account owns carries copy and
// checked too, put back only if the operator put it there. Any other file
// or directory whoever put it there may put back carries checked too, the
// copy the server made of what it held in its place (directories_freeze),
// which is what is copied back. held is a file of which no copy was made
// since another process held it open for writing, and partial a directory
// whose copy lacks something it held, both of which the way back says
// (directories_uncopied, directories_lacking).
type directories_movement struct {
	path       string
	reason     string
	made       string
	place      string
	restore    bool
	directory  bool
	top        bool
	own        bool
	setting    string
	copy       string
	checked    string
	held       bool
	partial    bool
	earlier    bool
	unrecorded bool
}

// directories_note is what a place records of the move into it
// (directories_noting), so a start that stops before its refusal is made
// leaves the next one all its report needs (directories_recalled).
type directories_note struct {
	Name      string `json:"name"`
	Path      string `json:"path"`
	Reason    string `json:"reason"`
	Made      string `json:"made"`
	Restore   bool   `json:"restore"`
	Directory bool   `json:"directory"`
	Top       bool   `json:"top"`
	Own       bool   `json:"own"`
	Setting   string `json:"setting"`
	Copy      string `json:"copy"`
	Checked   string `json:"checked"`
	Held      bool   `json:"held,omitempty"`
	Partial   bool   `json:"partial,omitempty"`
}

// directories_record_maximum bounds the record a place holds, which a start
// reads whole.
const directories_record_maximum = 64 << 10

// directories_record is the name of the file in a place that records the
// move of name into it: ~record, or ~record~ when what was moved is called
// ~record, so the two never meet.
func directories_record(name string) string {
	if strings.EqualFold(name, "~record") {
		return "~record~"
	}
	return "~record"
}

// directories_noting is the record of move, of name, for its place.
func directories_noting(move directories_movement, name string) []byte {
	data, _ := json.Marshal(directories_note{Name: name, Path: move.path, Reason: move.reason, Made: move.made, Restore: move.restore, Directory: move.directory, Top: move.top, Own: move.own, Setting: move.setting, Copy: move.copy, Checked: move.checked, Held: move.held, Partial: move.partial})
	return data
}

// directories_noted is the move data, a place's record (directories_noting),
// says went into place, an earlier start's, and the name it has there; false
// when data is no such record.
func directories_noted(data []byte, place string) (directories_movement, string, bool) {
	var note directories_note
	if len(data) > directories_record_maximum || json.Unmarshal(data, &note) != nil || note.Name == "" || note.Path == "" || strings.ContainsAny(note.Name, `\/`) {
		return directories_movement{}, "", false
	}
	return directories_movement{path: note.Path, reason: note.Reason, made: note.Made, place: place, restore: note.Restore, directory: note.Directory, top: note.Top, own: note.Own, setting: note.Setting, copy: note.Copy, checked: note.Checked, held: note.Held, partial: note.Partial, earlier: true}, note.Name, true
}

// directories_report is the refusal of a start that moved what is not the
// server's out of a directory it keeps or a file it reads
// (directories_reported): text, and err, what else refused the start, which
// errors.Is and errors.As find. A refusal of this kind always stops the start.
type directories_report struct {
	text  string
	err   error
	file  string
	count int
}

// brief is what stands for the report's text in the event log once it is
// long (main_event): how many entries were moved and file, the whole report,
// which the server wrote where it moved them, where only its own accounts
// and the administrators can read it.
func (report *directories_report) brief() string {
	entries := "entries"
	if report.count == 1 {
		entries = "entry"
	}
	return fmt.Sprintf("the server moved out %d %s that are not its own, and wrote what it moved, where, and what to do with each to %s; read it from an elevated command prompt, then start Mochi", report.count, entries, report.file)
}

func (report *directories_report) Error() string {
	if report.err != nil {
		return report.err.Error() + "; " + report.text
	}
	return report.text
}

func (report *directories_report) Unwrap() error {
	return report.err
}

// directories_unchanged is why what was moved is never what is copied back:
// it keeps its owner, its own list and every handle open to it, so the
// account that made it could change it after the operator checked it. Only a
// copy the server made of it in its place (ini_frozen, directories_freeze)
// is copied back.
const directories_unchanged = "never copying what was moved, which the account that made it can still change"

// directories_restored is what follows the report of move, a file moved out
// that its owner may have put there, of which the server could make no copy
// (directories_uncopied): written anew elevated, it is owned by
// Administrators, and so taken as the server's.
func directories_restored(move directories_movement) string {
	return "if you put it there yourself, " + directories_uncopied(move) + "write it anew from an elevated command prompt, which makes Administrators its owner, with what it should hold, " + directories_unchanged
}

// directories_remaking is what follows the report of a directory moved out of
// one the server keeps that its owner may have put there, of which the server
// could make no copy: it is made again elevated, so Administrators own it,
// and only the files in it written anew, never the directory copied back,
// which would take whatever its new parent passes down, and could carry a
// junction another account put in it.
const directories_remaking = "if it is yours, make it again from an elevated command prompt and write into it anew only the files you recognise, with what they should hold, " + directories_unchanged

// directories_recovering is what follows the report of the data or cache
// directory itself moved out (directories_evict), of which the server could
// make no copy: the next start makes a new one, locked, and only once it is
// stopped are files written into it, as directories_remaking says why.
const directories_recovering = "if it is yours, start Mochi, which makes a new directory, stop it, and write into the new directory anew from an elevated command prompt only the files you recognise, with what they should hold, " + directories_unchanged

// directories_frozen_back is how move, a file or directory whoever put it
// there may put back, is put back from move.checked, the copy the server made
// of what it held in its place (directories_freeze), which no other account
// can change, as what was moved may still be: a file checked, then copied
// back to the path it was at from an elevated command prompt, which makes
// Administrators its owner; a directory made again elevated, the data or
// cache directory itself by the next start, stopped then, and only the files
// the operator recognises copied into it from the copy, never the copy's
// directory itself, which would take whatever its new parent passes down;
// and what the copy lacks written anew (directories_lacking). In words, the
// paths unquoted, when one cannot stand in a command (directories_quotable).
func directories_frozen_back(move directories_movement) string {
	switch {
	case move.directory && move.top:
		return fmt.Sprintf("if it is yours, start Mochi, which makes a new directory, stop it, and copy into the new directory from an elevated command prompt only the files you recognise (such as the files of its db directory) from %s, the copy the server made of what it held, never that directory itself, %s%s", directories_quoted(move.checked), directories_unchanged, directories_lacking(move))
	case move.directory:
		return fmt.Sprintf("if it is yours, make it again from an elevated command prompt and copy into it only the files you recognise from %s, the copy the server made of what it held, never that directory itself, %s%s", directories_quoted(move.checked), directories_unchanged, directories_lacking(move))
	case directories_quotable(move.checked) && directories_quotable(move.path):
		return fmt.Sprintf(`if you put it there yourself, check "%s", the copy the server made of what it held, then copy that back from an elevated command prompt, which makes Administrators its owner, with: copy "%s" "%s"`, move.checked, move.checked, move.path)
	}
	return fmt.Sprintf("if you put it there yourself, check %s, the copy the server made of what it held, then copy that back to %s from an elevated command prompt, which makes Administrators its owner, %s", move.checked, move.path, directories_unchanged)
}

// directories_quoted is path as a command names it: in double quotes when it
// can stand in one (directories_quotable), and as it is otherwise.
func directories_quoted(path string) string {
	if directories_quotable(path) {
		return `"` + path + `"`
	}
	return path
}

// directories_lacking says what follows the way back of move, a directory
// whose copy lacks something it held (move.partial): a file another process
// held open for writing, one that could not be read or copied, or what is
// neither a regular file nor a directory; else nothing.
func directories_lacking(move directories_movement) string {
	if !move.partial {
		return ""
	}
	return ", and write anew from an elevated command prompt, with what they should hold, any files you recognise that the copy lacks, since another process held them open for writing, they could not be copied, they were too large to copy, or they were not regular files"
}

// directories_reported is the refusal of a start that moved moves out, each
// into a directory of its own the server made for it: what it moved, where,
// who made it and why, and what to do with each: delete the directory made
// for it, with all it holds (directories_deleting), never naming what was
// moved, whose name another account may have chosen; or restore it, a file,
// a directory and the data or cache directory each its own way, a file
// [files] domains names as a copy of the operator's own in the data
// directory (directories_serving). err, when the start was refused for
// something else too, or stopped, leads, and errors.Is finds it.
func directories_reported(moves []directories_movement, err error) error {
	lines, places, file, directory, unrecorded := []string{}, []string{}, false, false, false
	for _, move := range moves {
		made := move.made
		if made == "" {
			made = "an account the server cannot read"
		}
		switch {
		case move.earlier && move.reason == "":
			lines = append(lines, fmt.Sprintf("an earlier start moved %s into %s, made by %s, and stopped before it said so", move.path, move.place, made))
		case move.earlier:
			lines = append(lines, fmt.Sprintf("an earlier start moved %s into %s, made by %s, since it %s, and stopped before it said so", move.path, move.place, made, move.reason))
		default:
			lines = append(lines, fmt.Sprintf("moved %s into %s, made by %s, since it %s", move.path, move.place, made, move.reason))
		}
		places = append(places, move.place)
		unrecorded = unrecorded || move.unrecorded
		if directories_own(move) == "" {
			file = file || move.restore && !move.directory
			directory = directory || move.restore && move.directory
		}
	}
	remedy := directories_deleting(places)
	// An earlier move no record says the way back of may be the operator's
	// own file or directory, mochi.conf itself: it is checked before anything
	// is deleted, never deleted alone.
	if unrecorded {
		remedy = "check what was moved before you delete anything, since no record says where it was moved from or why, and it may be a file or directory of yours, such as mochi.conf, which you then write anew from an elevated command prompt with what it should hold, " + directories_unchanged + "; otherwise " + remedy
	}
	switch move := moves[0]; {
	case len(moves) > 1:
		joining := "; or"
		if file {
			remedy += "; or if you put one there yourself, write it anew from an elevated command prompt, which makes Administrators its owner, with what it should hold"
			joining = ", or"
		}
		if directory {
			remedy += joining + " for a directory that is yours, make it again from an elevated command prompt and write into it anew only the files you recognise, with what they should hold"
		}
		if file || directory {
			remedy += ", " + directories_unchanged
		}
		// A move with a way back of its own keeps it among others.
		for _, move := range moves {
			if own := directories_own(move); own != "" {
				remedy += "; for " + move.path + ", " + own
			}
		}
	case !move.restore:
	case move.own:
		remedy = directories_returning(move)
	case move.setting == "" && move.copy != "":
		remedy += "; or if you put it there yourself, " + directories_returning(move)
	case move.setting != "":
		remedy += "; or if you put it there yourself, " + directories_serving(move)
	case move.checked != "":
		remedy += "; or " + directories_frozen_back(move)
	case move.directory && move.top:
		remedy += "; or " + directories_recovering
	case move.directory:
		remedy += "; or " + directories_remaking
	default:
		remedy += "; or " + directories_restored(move)
	}
	return &directories_report{text: "the server moved out what is not its own: " + strings.Join(lines, "; ") + "; " + remedy + "; then start Mochi", err: err}
}

// directories_deleting is how places, directories the server made for what
// it moved, are deleted with all they hold: cmd's rmdir, which removes a link
// it meets as itself, run through cmd /c so a PowerShell prompt runs it as
// the command prompt does, for each, when each can stand in a command
// (directories_quotable), and otherwise in words. PowerShell's Remove-Item
// has followed a junction into what it leads to.
func directories_deleting(places []string) string {
	commands := []string{}
	for _, place := range places {
		if !directories_quotable(place) {
			if len(places) > 1 {
				return "delete each directory they were moved into, with all each holds, from an elevated command prompt"
			}
			return "delete the directory it was moved into, with all it holds, from an elevated command prompt"
		}
		commands = append(commands, fmt.Sprintf(`cmd /c rmdir /s /q "%s"`, place))
	}
	if len(places) > 1 {
		return "delete each with: " + strings.Join(commands, ", then ")
	}
	return "delete it with: " + commands[0]
}

// directories_serving is how move, a file [files] domains names, is put back
// when it is the operator's own: never over the path it was moved from, where
// another account may make a file or a link again, but as a copy in the data
// directory, which no other account can read or change, at move.copy, a name
// free there, and the setting that named it pointed at that copy; with no
// such name, or a path that cannot stand in a command, in words. The copy is
// made from move.checked, the one the server made in its place (ini_frozen),
// never from what was moved, which the account that made it may still hold
// open and change after it is checked; with no such copy, the operator
// copies the file it should be from one of their own.
func directories_serving(move directories_movement) string {
	switch {
	case move.checked == "":
		return fmt.Sprintf("%scopy the file it should be from an elevated command prompt into a directory only SYSTEM, Administrators and the server's accounts can read, and point %s at that copy, %s", directories_uncopied(move), move.setting, directories_unchanged)
	case move.copy != "" && directories_quotable(move.checked) && directories_quotable(move.copy):
		return fmt.Sprintf(`check what it holds, then copy it into the data directory from an elevated command prompt with: copy "%s" "%s", and point %s at that copy`, move.checked, move.copy, move.setting)
	}
	return fmt.Sprintf("check what %s holds, then copy it from an elevated command prompt into a directory only SYSTEM, Administrators and the server's accounts can read, and point %s at that copy", move.checked, move.setting)
}

// directories_returning is how move, mochi.conf or its default, the server's
// own, moved out because another account could delete it or write to it
// (ini_exposed), is put back: move.checked, the copy the server made of it in
// its place, which no other account can change, as what was moved may still
// be, is checked, then copied back to move.copy, the path it was at, from an
// elevated cmd prompt, a new file the copy gives Administrators, and nothing
// deleted or renamed at that path, where the account could have put a
// junction; in words when a path cannot stand in a command. With no such copy
// it is written anew, never copied from what was moved.
func directories_returning(move directories_movement) string {
	switch {
	case move.checked == "":
		return fmt.Sprintf("what was at %s is in %s; %swrite %s anew from an elevated cmd prompt with what it should hold, %s", move.copy, move.place, directories_uncopied(move), move.copy, directories_unchanged)
	case directories_quotable(move.checked) && directories_quotable(move.copy):
		return fmt.Sprintf(`check "%s", then from an elevated cmd prompt: copy "%s" "%s"`, move.checked, move.checked, move.copy)
	}
	return fmt.Sprintf("check %s, then from an elevated cmd prompt copy it back to %s", move.checked, move.copy)
}

// directories_uncopied says why move has no copy the server made of it in its
// place, where it says: another process held it open for writing, so it
// could not be read whole (ini_frozen); else nothing.
func directories_uncopied(move directories_movement) string {
	if move.held {
		return "another process held it open for writing, so no copy of it could be made: "
	}
	return ""
}

// directories_own is the way back of move when it has one of its own, as
// mochi.conf the server moved out for what another account could do to it
// (directories_returning), a file [files] domains names
// (directories_serving), what the server made a copy of in its place
// (directories_frozen_back) and a file another process held open for writing
// as it was to be copied (directories_restored) have, which a report of
// several moves names for each; empty for any other.
func directories_own(move directories_movement) string {
	switch {
	case !move.restore:
		return ""
	case move.own:
		return directories_returning(move)
	case move.setting == "" && move.copy != "":
		return "if you put it there yourself, " + directories_returning(move)
	case move.setting != "":
		return "if you put it there yourself, " + directories_serving(move)
	case move.checked != "":
		return directories_frozen_back(move)
	case move.held && !move.directory:
		return directories_restored(move)
	}
	return ""
}

// directories_homeless is the refusal of alien when no directory to move it
// into can be made in dir, err saying why, held whether another process holds
// dir open, which a restart ends, and denied whether the account the server
// runs as may not, which running it as its service or elevated mends: no
// move is named, so none is improvised into somewhere another account chose.
func directories_homeless(alien *directories_alien, dir string, err error, held, denied bool) error {
	why := fmt.Sprintf(" (%v)", err)
	if held {
		why = ", which another process holds open"
	}
	return fmt.Errorf("%s %s, so it is not the server's, and no directory to move it into can be made in %s%s; %s", alien.path, alien.reason, dir, why, directories_moving(denied))
}

// directories_unmoved is the refusal of alien when moving it failed, err:
// held whether another process holds it open, which a restart ends, and
// denied whether the account the server runs as may not move it, which
// running it as its service or elevated mends.
func directories_unmoved(alien *directories_alien, err error, held, denied bool) error {
	if held {
		return fmt.Errorf("%s %s, so it is not the server's, and cannot be moved out, since another process holds it open (%v); %s", alien.path, alien.reason, err, directories_moving(false))
	}
	return fmt.Errorf("%s %s, so it is not the server's, and cannot be moved out (%v); %s", alien.path, alien.reason, err, directories_moving(denied))
}

// directories_moving is what to do when what is not the server's could not
// be moved out: denied, start the server as an account the lock grants full
// control, which can; otherwise restart the computer, which ends what holds
// it open.
func directories_moving(denied bool) string {
	if denied {
		return "start Mochi as its service, or elevated, which can move it out"
	}
	return directories_reboot
}

// directories_owners is the owners the checks trust, as a refusal names them.
const directories_owners = "not by SYSTEM, TrustedInstaller, the Administrators group, this server's account or the Mochi service's account"

// directories_proprietor is how a refusal names owner, a SID, and account,
// its name, empty when the SID does not resolve.
func directories_proprietor(owner, account string) string {
	switch {
	case account != "":
		return account + " (" + owner + ")"
	case owner != "":
		return owner
	}
	return "no account"
}

// directories_owner is the refusal for path, a data or cache directory or one
// on the way to it, when owner, its SID, is not one directories_trusted
// accepts among owners, naming account, the owner's name, empty when the SID
// does not resolve (directories_usurper); nil when it is.
func directories_owner(path, owner, account string, owners []string) error {
	if directories_trusted(owner, owners) {
		return nil
	}
	return &directories_usurper{path: path, made: directories_proprietor(owner, account)}
}

// directories_usurper is the refusal of path, a directory another account
// made, made naming it, on the way to one the server keeps, or that directory
// itself. Its ownership is never offered to be taken: an owner's handle opened
// before keeps what it was opened with, so a taken directory would stay
// another account's to change. A directory on the way is the operator's to
// replace with a new one, made elevated, into which the directory the server
// keeps is moved back, which keeps its own permissions, and only files the
// operator recognises written anew: a directory tree copied back takes the
// new directory's permissions, its maker may have put links in it, and a
// file in it is still that account's to change after the operator checks it;
// the server moves nothing here, and so has made no copy of it to name.
// The directory the server keeps is moved out by the server itself
// (directories_summit), so the next start makes a new one locked.
type directories_usurper struct {
	path string
	made string
}

// Error is the refusal of a directory on the way to one the server keeps.
func (usurper *directories_usurper) Error() string {
	return fmt.Sprintf("%s is owned by %s, %s; rename it aside from an elevated command prompt and make it again, then move back into it the directories the server keeps there, which keep their own permissions, and write into it anew only the files you recognise, with what they should hold, never copying them from the directory renamed aside, which the account that owns it can still change, then start Mochi again", usurper.path, usurper.made, directories_owners)
}

// directories_reboot ends the remedy for what another account owned or could
// change the permissions of: a handle that account opened before keeps the
// rights it was opened with, and only a restart closes it.
const directories_reboot = "restart the computer, then start Mochi"

// directories_volume splits path, an absolute Windows path as filepath.Abs
// makes it, into the root of its volume and the names below it. The root is
// given twice: spelled with the \\?\ prefix, which has Windows open a name
// exactly as given, never trimming a trailing dot or space from it onto
// another object, and as a refusal names it. A drive (C:\), a share
// (\\server\share\), and a \\?\ path to either or to a volume
// (\\?\Volume{...}\) are taken; anything else, or a name that is empty, . or
// .., is an error.
func directories_volume(path string) (long, plain string, names []string, err error) {
	invalid := fmt.Errorf("%s is not an absolute path on a drive, a share or a volume", path)
	drive := func(name string) bool {
		return len(name) == 2 && name[1] == ':' && 'a' <= name[0]|0x20 && name[0]|0x20 <= 'z'
	}
	var rest, share string
	switch {
	case len(path) >= 8 && strings.EqualFold(path[:8], `\\?\UNC\`):
		share = path[8:]
	case strings.HasPrefix(path, `\\?\`), strings.HasPrefix(path, `\\.\`):
	case strings.HasPrefix(path, `\\`):
		share = path[2:]
	}
	switch {
	case share != "":
		parts := strings.SplitN(share, `\`, 3)
		if len(parts) < 2 || parts[0] == "" || parts[1] == "" {
			return "", "", nil, invalid
		}
		long = `\\?\UNC\` + parts[0] + `\` + parts[1] + `\`
		plain = `\\` + parts[0] + `\` + parts[1] + `\`
		if len(parts) == 3 {
			rest = parts[2]
		}
	case strings.HasPrefix(path, `\\?\`):
		volume, after, _ := strings.Cut(path[4:], `\`)
		switch {
		case drive(volume):
			long, plain = `\\?\`+volume+`\`, volume+`\`
		case strings.HasPrefix(volume, "Volume{") && strings.HasSuffix(volume, "}"):
			long, plain = `\\?\`+volume+`\`, `\\?\`+volume+`\`
		default:
			return "", "", nil, invalid
		}
		rest = after
	case len(path) >= 3 && drive(path[:2]) && path[2] == '\\':
		long, plain, rest = `\\?\`+path[:3], path[:3], path[3:]
	default:
		return "", "", nil, invalid
	}
	rest = strings.TrimSuffix(rest, `\`)
	if rest == "" {
		return long, plain, nil, nil
	}
	names = strings.Split(rest, `\`)
	for _, name := range names {
		if name == "" || name == "." || name == ".." {
			return "", "", nil, invalid
		}
	}
	return long, plain, names, nil
}

// directories_long is path, an absolute Windows path, spelled with the \\?\
// prefix (directories_volume).
func directories_long(path string) (string, error) {
	long, _, names, err := directories_volume(path)
	if err != nil {
		return "", err
	}
	return long + strings.Join(names, `\`), nil
}

// directories_beneath is the path to walk in place of names below long, the
// \\?\ form of a root as directories_volume gives it, when final, the name
// Windows gives what that root opens, is not that root: a substituted drive
// (SUBST) opens a directory on another volume, and a mapped drive a share, so
// every directory above the one asked for is then judged from the root of the
// volume or share it is really on, never passed over as a root. It is empty
// when final is long itself.
func directories_beneath(long, final string, names []string) string {
	if strings.EqualFold(strings.TrimSuffix(final, `\`), strings.TrimSuffix(long, `\`)) {
		return ""
	}
	return strings.Join(append([]string{strings.TrimSuffix(final, `\`)}, names...), `\`)
}

// directories_restart is the path the walk starts again from in place of names
// below long, or empty (directories_beneath), given final, the name Windows
// gives what long opens, with a drive letter where it has one, and identity,
// its name by volume GUID, read only when long names a volume by its GUID. A
// volume mounted in a folder alone has a drive letter's name through that
// folder, which is a reparse point the walk refuses; opened by its GUID, it
// is the volume's own root when identity says so, and is walked from there.
func directories_restart(long, final, identity string, names []string) string {
	beneath := directories_beneath(long, final, names)
	if beneath != "" && directories_guid(long) && identity != "" && directories_beneath(long, identity, nil) == "" {
		return ""
	}
	return beneath
}

// directories_guid reports whether long, a root as directories_volume gives
// it, names a volume by its GUID.
func directories_guid(long string) bool {
	return strings.HasPrefix(long, `\\?\Volume{`)
}

// directories_rooted is the refusal of path, the root of a volume or a share,
// as a directory the server keeps and locks, from the [directories] setting
// key: the lock would take every other account's access to the whole volume.
func directories_rooted(path, key string) error {
	return fmt.Errorf("%s is the root of a volume or a share; %s", path, directories_remedy(key, "a directory on it", "use a directory on it"))
}

// directories_single is the refusal of name as one component of a path,
// opened, made or renamed to relative to the handle of the directory it is in:
// anything but a name, such as . or .., or one holding a separator, would
// reach somewhere else.
func directories_single(name string) error {
	if name == "" || name == "." || name == ".." || strings.ContainsAny(name, `\/`) {
		return fmt.Errorf("%q is not the name of an entry in a directory", name)
	}
	return nil
}

// directories_listed is one entry as a directory's listing gives it.
type directories_listed struct {
	name       string
	attributes uint32
}

// directories_listing reads data, FILE_FULL_DIR_INFO entries as
// GetFileInformationByHandleEx fills a buffer with them, into the entries it
// names, leaving out . and ..; false when the entries run past data or one is
// malformed.
func directories_listing(data []byte) ([]directories_listed, bool) {
	listed := []directories_listed{}
	for offset := 0; ; {
		// NextEntryOffset at 0, FileAttributes at 56, FileNameLength at 60, and
		// the name from 68.
		if offset < 0 || offset+68 > len(data) {
			return nil, false
		}
		entry := data[offset:]
		next := int(binary.LittleEndian.Uint32(entry[0:4]))
		attributes := binary.LittleEndian.Uint32(entry[56:60])
		length := int(binary.LittleEndian.Uint32(entry[60:64]))
		if length%2 != 0 || length > len(entry)-68 || (next != 0 && next < 68+length) {
			return nil, false
		}
		units := make([]uint16, length/2)
		for index := range units {
			units[index] = binary.LittleEndian.Uint16(entry[68+2*index:])
		}
		if name := string(utf16.Decode(units)); name != "." && name != ".." {
			listed = append(listed, directories_listed{name: name, attributes: attributes})
		}
		if next == 0 {
			return listed, true
		}
		offset += next
	}
}

// directories_marker is the empty file the server keeps directly in each
// directory it locks, so the directory is never empty: Windows makes only an
// empty directory a junction, so an account that held a handle to it from
// before the lock, with the right to write to it, cannot make it one. The
// server never removes it.
const directories_marker = ".keep"

// directories_settable is attributes, a file's Windows attributes, reduced to
// those a copy of it can be given: read-only, hidden, system, archive,
// temporary, offline and not content indexed, or FILE_ATTRIBUTE_NORMAL when it
// has none of them, which clears what a new file starts with.
func directories_settable(attributes uint32) uint32 {
	const settable = 0x00000001 | 0x00000002 | 0x00000004 | 0x00000020 | 0x00000100 | 0x00001000 | 0x00002000
	if attributes&settable == 0 {
		return 0x00000080 // FILE_ATTRIBUTE_NORMAL
	}
	return attributes & settable
}

// directories_occupied is the refusal for path, which a first lock could not
// put aside, copy or delete because Windows refused it, err: another process
// holds it open, or it is being deleted.
func directories_occupied(path string, err error) error {
	return fmt.Errorf("%s cannot be replaced, since another process holds it open (%v); restart the computer, then start Mochi", path, err)
}

// directories_busy is the refusal for path, a directory the server must list
// or rename what it holds in, doing, when another process holds it open
// without sharing that, err.
func directories_busy(path string, err error, doing string) error {
	return fmt.Errorf("%s is held open by another process (%v), which keeps the server from %s; close what holds it, or restart the computer, then start Mochi", path, err, doing)
}

// directories_contended is the refusal for path, a directory a first lock
// claims, when another process holds it open to rename or delete it, or
// without sharing its deletion, err: another start of Mochi locking it at
// once, or a program with it open, either of which ends without a restart.
func directories_contended(path string, err error) error {
	return fmt.Errorf("%s is held open by another process (%v), which may be another start of Mochi; close what holds it, or let that start finish, then start Mochi again", path, err)
}

// directories_full is the refusal for path, a file a first lock carries into
// destination, size bytes long, or -1 when that could not be read, when the
// volume has no room for its copy, err: what is carried is deleted file by
// file once its copy is whole, so the copy of this one is what needs the
// room. The partial copy is deleted and made again by the next start.
func directories_full(path, destination string, size int64, err error) error {
	needed := "the size of that file"
	if size >= 0 {
		needed += ", " + directories_size(size) + ","
	}
	return fmt.Errorf("%s could not be copied to %s, since its volume is full (%v); free at least %s on it, then start Mochi again", path, destination, err, needed)
}

// directories_size is size, a number of bytes, as a refusal names it, in the
// largest binary unit that leaves at least one of it, to one decimal place.
func directories_size(size int64) string {
	units := []string{"bytes", "KiB", "MiB", "GiB", "TiB"}
	value, unit := float64(size), 0
	for value >= 1024 && unit < len(units)-1 {
		value, unit = value/1024, unit+1
	}
	if unit == 0 {
		return fmt.Sprintf("%d bytes", size)
	}
	return fmt.Sprintf("%.1f %s", value, units[unit])
}

// directories_exhausted is the refusal when the server could not do doing to
// path, making a directory or a file, since its volume is full, err.
func directories_exhausted(doing, path string, err error) error {
	return fmt.Errorf("could not %s %s, since its volume is full (%v); free space on it, then start Mochi again", doing, path, err)
}

// directories_inhabited is the refusal for path, the server's own old
// directory a first lock renames aside, when Windows denies the rename, err:
// a directory with anything in it held open by another process cannot be
// renamed, and only a restart is sure to end that hold.
func directories_inhabited(path string, err error) error {
	return fmt.Errorf("%s cannot be renamed aside, since another process holds something in it open (%v); restart the computer, then start Mochi", path, err)
}

// directories_claimant is an entry named as the new directory a first lock
// makes that the server does not take for its own (directories_survey): its
// path, and who made it, as a refusal names it, empty when that cannot be
// read.
type directories_claimant struct {
	path string
	made string
}

// directories_stranded is the refusal for path, a directory a first lock was
// replacing, carrying what it held into a new one beside it, when no new
// directory there is one the server takes for its own, unclaimed naming those
// that look like one, and who made each: making another would leave what was
// carried behind. Their ownership is never offered to be taken, which would
// have the server take what another account planted for its own; a start run
// as the account that made one takes it for its own and finishes the
// replacement. With none there, remaining says path still holds what had not
// been carried when the replacement stopped. Neither is moved by the server,
// so it has made no copy of either to name (directories_freeze), and what
// another account may have made or changed is never copied back: the
// operator writes the files they recognise anew into the new directory the
// next start makes.
func directories_stranded(path string, unclaimed []directories_claimant, remaining bool) error {
	if len(unclaimed) > 0 {
		named := []string{}
		for _, claimant := range unclaimed {
			made := claimant.made
			if made == "" {
				made = "an account the server cannot read"
			}
			named = append(named, claimant.path+", made by "+made)
		}
		return fmt.Errorf("%s was being replaced by a new directory beside it, which holds what was carried out of it, but the server does not take %s, for its own, and finishes no replacement another account may have begun; rename %s, if it is there, and that new directory aside from an elevated command prompt, to names of your own, start Mochi, which makes a new directory, stop it, and write into the new directory anew from an elevated command prompt only the files you recognise, with what they should hold, never copying them from a directory renamed aside, which the account that made it can still change; then start Mochi", path, strings.Join(named, ", or "), path)
	}
	if remaining {
		return fmt.Errorf("%s still holds what had not been carried out of it when a first lock replacing it stopped, but the new directory it was carrying into is gone, and with it what had been carried; rename %s aside from an elevated command prompt, start Mochi, which makes a new directory, stop it, and write into the new directory anew from an elevated command prompt only the files you recognise, with what they should hold, never copying them from the one renamed aside, which another account may still change; then start Mochi", path, path)
	}
	return fmt.Errorf("%s was being replaced by a new directory beside it, which held what was carried out of it, and none is there; restore it from a backup, then start Mochi again", path)
}

// directories_barred is the refusal for path, an entry in the data or cache
// directory, which a lock could not open, copy or delete because Windows
// denied the server access, err, by its owner or its permissions: the server
// can always read what it made, so an entry it cannot is another account's,
// planted with permissions of its own, and whoever planted it controls what
// is in it, junctions included. It is moved out whole (directories_alien),
// never taken ownership of or reset, which would act through such a
// junction, and never kept, which would give what another account wrote a
// place among what the server trusts. Who made it cannot be read, and what
// is in it is unknown, so no copy back is offered.
func directories_barred(path string, err error) error {
	return directories_stranger(path, fmt.Sprintf("keeps the server out (%v)", err), "", false)
}

// directories_unknown is the refusal for path, an entry Windows denied the
// server, err, that the listing of the directory holding it no longer shows,
// or could not be read: what it is cannot be told, so no remedy is offered
// that could act through a junction or link put there since.
func directories_unknown(path string, err error) error {
	return fmt.Errorf("%s keeps the server out (%v), and what it is cannot be told, since it is no longer listed where it was; start Mochi again", path, err)
}

// directories_unreached is the refusal for path, a directory the server keeps,
// itself not a junction or link, that Windows denied the server opening, err,
// when the server runs as neither SYSTEM nor an elevated administrator: the
// directory may be a lock made for another account, holding what the server
// keeps, so it is never moved, and the server is to be run as its service or
// elevated. Every lock grants those accounts full control, so to a server
// run as one of them it is no lock of Mochi's, and the server moves it out
// itself (directories_denied).
func directories_unreached(path string, err error) error {
	return fmt.Errorf("%s does not let the account the server runs as open it (%v), so that account is not one its lock grants; run Mochi as its service, or elevated", path, err)
}

// directories_denied is the reason a directory the server keeps that keeps
// out a server every lock grants full control is moved out, err the denial.
func directories_denied(err error) string {
	return fmt.Sprintf("does not let the account the server runs as open it (%v), though every lock grants that account full control, so Mochi did not lock it", err)
}

// directories_replaceable is the refusal for path, a directory the server
// keeps, key's, that is a junction or link: the directory holding it lets
// other accounts make entries in it, as %ProgramData%\Mochi and a volume's
// root do, and nothing locks a link, so whoever made it may replace it with
// another kind of link by the time an operator acts, which a command naming
// it could then act through (del, given a directory junction, deletes what is
// in its target), and none is named.
func directories_replaceable(path, key string) error {
	return fmt.Errorf("%s is a reparse point (a junction or link), which the account that made it may still replace with another, so no command is named for it; %s, then start Mochi again", path, directories_remedy(key, "a directory of its own, or remove the link itself, not what it leads to", "remove the link itself, not what it leads to"))
}

// directories_written reports whether name, at the top of the directory the
// [directories] setting key names, is one only Mochi writes there, whatever
// case it is spelled in: the marker, and in the data directory its peer key's
// directory, its audit log, the probe of whether it can write there and what
// an earlier version kept media in. Names any directory may hold, such as db,
// users, apps, tmp, logs or certs, are not, though the server writes them
// too: a directory holding them may be another account's own.
func directories_written(key, name string) bool {
	name = strings.ToLower(name)
	if name == directories_marker {
		return true
	}
	return key == "data" && slices.Contains([]string{"p2p", "pictrs", "audit.log", ".mochi_write_check"}, name)
}

// directories_unmovable is the refusal of alien, the directory the
// [directories] setting key names, which is not the server's, when it may be
// another account's own that the setting names by mistake, holding its
// documents: it is left as it is, and no command is named for it.
func directories_unmovable(alien *directories_alien, key string) error {
	return fmt.Errorf("%s %s, so it is not the server's, and Mochi moves no directory that may be another account's own; %s, then start Mochi", alien.path, alien.reason, directories_remedy(key, "a directory of its own, or remove that one", "remove it"))
}

// directories_plantable reports whether object, read from the directory a
// configured file is in, lets an account directories_trustee does not accept
// among accounts make a file there, change the directory's DACL or take it,
// so that another account could have put the file there: only then is a file
// there that another account owns moved out (ini_served). One on a volume
// that keeps no lists, or with a NULL DACL, lets every account. Deny entries
// count, in the order Windows reads a DACL: what one denies an account, or
// Everyone or Authenticated Users, the groups every account that can make a
// file is in, is not granted it by an entry after it. A deny for any other
// group, such as Users or Interactive, is not counted, since an account
// outside it is not denied: the judgement fails toward moving the file. An
// inherit-only entry does not apply to the directory itself.
func directories_plantable(object directories_object, accounts []string) bool {
	if !object.persistent || object.null {
		return true
	}
	denied := map[string]uint32{}
	for _, rule := range object.rules {
		if rule.flags&directories_descendants != 0 {
			continue
		}
		held := directories_specific(rule.mask) & (directories_write | directories_permissions | directories_ownership)
		if !directories_allows(rule.kind) {
			denied[rule.identity] |= held
			continue
		}
		held &^= denied[rule.identity] | denied["S-1-1-0"] | denied["S-1-5-11"]
		if held != 0 && !directories_trustee(rule.identity, accounts) {
			return true
		}
	}
	return false
}

// directories_settled is the refusal of alien, a file [files] domains or
// mochi.conf's path names, that is not the server's, when no account the
// checks do not trust can make a file in the directory it is in
// (directories_plantable): it may be another account's own that the setting
// names by mistake, so it is left as it is, never moved and never copied
// over, which would keep that account's object, its owner, DACL and every
// handle open to it. elsewhere is what to use instead.
func directories_settled(alien *directories_alien, elsewhere string) error {
	return fmt.Errorf("%s %s, so it is not the server's, and Mochi moves no file another account may keep as its own; %s, then start Mochi", alien.path, alien.reason, elsewhere)
}

// directories_sheltered is the refusal of path, a file [files] domains names,
// when the way to it passes usurper, a directory another account owns, which
// that account may change: a setting may name a file in a user's profile, so
// no directory on the way is offered to be renamed or made again; the file
// is kept where only the server's accounts can change it, and setting, what
// names it, pointed there.
func directories_sheltered(usurper *directories_usurper, path, setting string) error {
	return fmt.Errorf("%s is owned by %s, %s, so that account may change what is in it, %s among it; keep the file in a directory only SYSTEM, Administrators and the server's accounts own, and point %s at it, then start Mochi", usurper.path, usurper.made, directories_owners, path, setting)
}

// directories_kept reports whether object, read through the handle
// directories_marker was opened by, is the marker the server keeps: an
// ordinary file, not a reparse point, with no other names, owned by an owner
// directories_trusted accepts among owners, and which no account
// directories_trustee does not accept among accounts may write, delete, or
// change the DACL or owner of (directories_writable). Any other an account
// may hold a handle to that deletes it, after which the directory, empty, could
// be made a junction.
func directories_kept(object directories_object, owners, accounts []string) bool {
	return !object.directory() && !object.reparse() && object.links == 1 && directories_trusted(object.owner, owners) && directories_writable("", object, accounts) == nil
}

// directories_crowded is the refusal for path, where the server keeps
// directories_marker in the data or cache directory, when a directory made
// by made is there: what is in it is not the server's to delete, and it is
// moved out whole (directories_alien).
func directories_crowded(path, made string) error {
	return directories_stranger(path, "is a directory, where the server keeps an empty file of that name", made, false)
}

// directories_spelt reports whether name is directories_marker spelt in
// another case, which Windows opens as the marker: only the ASCII letters of
// the marker's name can differ.
func directories_spelt(name string) bool {
	return name != directories_marker && strings.EqualFold(name, directories_marker) && len(name) == len(directories_marker)
}

// directories_holds reports whether inner, a path, is outer, another, or lies
// beneath it, compared without regard to case, as Windows compares names.
func directories_holds(outer, inner string) bool {
	outer, inner = strings.ToUpper(strings.TrimSuffix(outer, `\`)), strings.ToUpper(strings.TrimSuffix(inner, `\`))
	return outer != "" && (inner == outer || strings.HasPrefix(inner, outer+`\`))
}

// directories_folders is where Windows keeps its own directories and its
// users', and where Mochi is installed, each in the \\?\ form of its name,
// empty when it cannot be read: the Windows directory, %ProgramData%, the
// directory user profiles are made in, the Public profile, and Mochi's
// directory in Program Files, whose bin holds the running server.
type directories_folders struct {
	system    string
	shared    string
	profiles  string
	public    string
	installed string
}

// directories_reserved is the refusal of path, the directory the
// [directories] setting key names, whose final name is final, when it is one
// of folders, whose DACL a lock would replace and whose entries a first lock
// would replace or clear, before any of that is done: the Windows directory or
// one in it, %ProgramData% itself, the directory user profiles are made in, a
// profile in it, or the Public profile; nil when it is none of them.
func directories_reserved(path, key, final string, folders directories_folders) error {
	same := func(one, other string) bool {
		return directories_holds(one, other) && directories_holds(other, one)
	}
	parent := ""
	if index := strings.LastIndex(strings.TrimSuffix(final, `\`), `\`); index > 0 {
		parent = final[:index]
	}
	var what string
	switch {
	case directories_holds(folders.system, final):
		what = "the Windows directory or one in it"
	case directories_holds(folders.installed, final):
		what = "the directory Mochi is installed in or one in it"
	case same(folders.shared, final):
		what = "%ProgramData%"
	case same(folders.profiles, final):
		what = "the directory user profiles are made in"
	case same(folders.public, final):
		what = "the Public profile"
	case same(folders.profiles, parent):
		what = "a user's profile"
	default:
		return nil
	}
	return fmt.Errorf("%s is %s, which holds what is not the server's; %s", path, what, directories_remedy(key, "a directory of its own", "use a directory of its own"))
}

// directories_overlapping is the refusal of path, the cache directory, when
// it is or holds inner, what is named, the data directory or mochi.conf's
// directory: the first lock of the cache deletes everything in it.
func directories_overlapping(path, inner, what string) error {
	return fmt.Errorf("%s, the cache directory, is or holds %s, %s, which Mochi would delete when it first empties the cache; set cache in the [directories] section of mochi.conf to a directory of its own", path, what, inner)
}

// directories_denial is err, why the data or cache directory could not be
// secured, with what to do when it is denied, Windows refusing this server's
// account access: a run neither elevated nor as the service can neither read
// nor lock a directory the service has locked.
func directories_denial(err, denied error) error {
	if !errors.Is(err, denied) {
		return err
	}
	return &directories_hinted{text: strings.TrimSuffix(err.Error(), ".") + "; run it elevated, or as the service", err: err}
}

// directories_hinted is a refusal with what to do added (directories_denial),
// which keeps what it adds to, so errors.As still finds a report in it
// (main_event).
type directories_hinted struct {
	text string
	err  error
}

func (hinted *directories_hinted) Error() string {
	return hinted.text
}

func (hinted *directories_hinted) Unwrap() error {
	return hinted.err
}
