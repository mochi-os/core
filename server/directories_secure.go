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
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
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

// directories_unfinished is the DACL every lock that changes a directory's
// DACL sets while it works (directories_secure): directories_descriptor's,
// with one entry ahead of them, a deny of everything to the NULL SID on the
// directory alone. No token holds that SID, so the entry denies nothing; and
// no lock names it, so no other entry can be merged into it. A start that
// finds it (directories_marked) knows the lock did not finish, whichever
// accounts the interrupted start named, and does all its work again. The lock's
// own DACL is set only once that work is done. The deny entry comes first, as
// Windows orders a DACL.
func directories_unfinished(accounts ...string) string {
	return "D:PAI(D;;FA;;;" + directories_null + ")" + directories_entries(accounts)
}

// directories_marked reports whether object's DACL holds the entry
// directories_unfinished adds: a deny entry for the NULL SID.
func directories_marked(object directories_object) bool {
	for _, rule := range object.rules {
		if !directories_allows(rule.kind) && rule.identity == directories_null {
			return true
		}
	}
	return false
}

// directories_first reports whether locking a directory read as object is a
// first lock, which replaces or clears everything beneath it
// (directories_secure): its DACL is not protected, so it still takes entries
// from its parent's, as a directory never locked does, or it is NULL, or it
// carries the mark of a lock that did not finish (directories_marked). Any
// other DACL is a re-lock, which only changes the accounts it names: only an
// administrator or SYSTEM can add an entry to a directory once it is locked,
// so an entry found there, such as one Explorer adds for an administrator's
// own account, is that administrator's doing, and the lock removes it.
func directories_first(object directories_object) bool {
	return !object.protected || object.null || directories_marked(object)
}

// directories_contents is what a first lock does with what is already beneath
// the directory it locks.
type directories_contents int

const (
	// directories_replace gives every entry a new object, made under the lock
	// (directories_secure): the data directory, which holds what the server
	// cannot fetch again.
	directories_replace directories_contents = iota
	// directories_clear deletes every entry but directories_marker: the cache,
	// whose contents the server fetches or makes again.
	directories_clear
	// directories_within leaves every entry as it is: a directory in the data
	// directory, which this start has locked already, so nothing in it
	// predates a lock. The self-update's directory is one: the installer
	// about to run is in it, and so is what the running server writes there
	// and holds open, which a replacement would stop at.
	directories_within
)

// directories_interval is how often a lock still at work reports that it is
// (directories_pending). var so tests can lower it.
var directories_interval = 3 * time.Second

// directories_pending calls report every directories_interval until the
// function it returns is called, which waits for a report in progress to
// finish; with no report it does nothing. A Windows service still starting
// reports its progress to the service manager this way while a lock works
// through a large tree, which no single call it makes can show.
func directories_pending(report func()) func() {
	if report == nil {
		return func() {}
	}
	done := make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		ticker := time.NewTicker(directories_interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				report()
			}
		}
	}()
	return func() {
		close(done)
		<-finished
	}
}

// directories_membership is one group a token holds, and its attributes.
type directories_membership struct {
	identity   string
	attributes uint32
}

// The attributes of a token's group directories_naming reads.
const (
	directories_enabled = 0x00000004 // SE_GROUP_ENABLED
	directories_denying = 0x00000010 // SE_GROUP_USE_FOR_DENY_ONLY
)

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
	named := user != "" && user != "S-1-5-18"
	for _, group := range groups {
		if group.identity == "S-1-5-32-544" && group.attributes&directories_enabled != 0 && group.attributes&directories_denying == 0 {
			named = false
		}
	}
	if named {
		accounts = append(accounts, user)
	}
	if service != "" {
		accounts = append(accounts, service)
	}
	return accounts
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
// TrustedInstaller, the Administrators group, or one of accounts. As the
// owners a check accepts (directories_owner), accounts are those
// directories_descriptor names and the owner this server's process gives what
// it makes; as the accounts a DACL entry may grant to (directories_trustee),
// those directories_descriptor names alone. An object with no owner is not
// trusted.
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

// directories_unfollowed is the refusal for path, a reparse point the server
// does not follow (link) whose tag is tag, within a directory the server
// keeps. Such a reparse point holds data of its own, so the remedy keeps it:
// a copy is a new file holding the contents alone. fsutil's removal of the
// reparse point is not offered here: for a deduplicated or compressed file it
// leaves the file without its contents.
func directories_unfollowed(path string, tag uint32) error {
	return fmt.Errorf("%s is a reparse point (tag 0x%08x) that the server does not follow; replace it with a copy of its contents: copy it elsewhere, delete it, and copy the copy back", path, tag)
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
	return fmt.Errorf("%s has no access control list, so every account has full control of it; give it one that grants only SYSTEM and the Administrators group full control", path)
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

// directories_writable is the refusal for path, a file below a directory being
// locked, read as object, when its DACL lets an account directories_trustee
// does not accept write to it, append to it, delete it or change its DACL or
// owner, by an entry given or inherited, or nil. A lock replaces an inherited
// entry only where its parent passes it on, so a file moved in beneath a
// directory whose DACL is protected keeps the entries it brought, marked
// inherited, from wherever it was. A copy of the file takes the directory's
// entries instead, and so does one whose own are reset.
func directories_writable(path string, object directories_object, accounts []string) error {
	if object.null {
		return directories_unlisted(path)
	}
	rule, held, found := directories_holding(object, directories_write|directories_append|directories_delete|directories_permissions|directories_ownership, accounts)
	if !found {
		return nil
	}
	return fmt.Errorf(`%s lets %s %s; replace it with a copy of itself, which takes the permissions of the directory it is in, or reset its permissions from an elevated command prompt with: icacls "%s" /reset`, path, directories_holder(rule.identity, rule.name), directories_describe(held), path)
}

// directories_explicit is the refusal for path, read as object, below a
// directory about to be locked for the first time, when its DACL keeps an
// entry granting an account directories_trustee does not accept anything, or
// nil. The lock replaces only what a DACL inherits, and nothing in a protected
// one, so every other entry would survive it. An inherit-only entry counts:
// what is created beneath inherits it.
func directories_explicit(path string, object directories_object, accounts []string) error {
	if object.null {
		return directories_unlisted(path)
	}
	for _, rule := range object.rules {
		if !directories_allows(rule.kind) || (!object.protected && rule.flags&directories_inherited != 0) {
			continue
		}
		held := directories_specific(rule.mask)
		if held == 0 || directories_trustee(rule.identity, accounts) {
			continue
		}
		return fmt.Errorf("%s lets %s %s through an entry of its own, which locking the directory would keep; remove that entry from its permissions", path, directories_holder(rule.identity, rule.name), directories_describe(held))
	}
	return nil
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
	remedy := `; copy it into the data directory and delete the original, since a file moved there keeps the permissions it has now, or move it there and then reset its permissions from an elevated command prompt with: icacls "<its new path>" /reset`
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
// A junction or link leads somewhere the setting can name instead. A volume
// mounted in a folder is one too, and is named by its \\?\Volume{...}\ path,
// which the walk takes as that volume's root. Any other reparse point leads
// nowhere, and the remedy removes it.
func directories_component(path, key string, object directories_object, parent string, above directories_object, accounts, owners []string) error {
	if object.link() {
		remedy := directories_remedy(key, "the directory it leads to instead of using a link", "replace it with the directory it leads to")
		if object.tag == directories_mount && key != "" {
			remedy += `; a volume mounted in a folder is named by the \\?\Volume{...}\ path mountvol lists for it`
		}
		return fmt.Errorf("%s is a reparse point (a junction or link); %s", path, remedy)
	}
	if !object.directory() {
		return fmt.Errorf("%s is not a directory; %s", path, directories_remedy(key, "a directory", "replace it with a directory"))
	}
	if object.reparse() {
		return fmt.Errorf(`%s is a reparse point (tag 0x%08x) that the server does not follow; remove the reparse point from an elevated command prompt with: fsutil reparsepoint delete "%s"`, path, object.tag, path)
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
// judges it, except that when its DACL is protected and not NULL, so a lock or
// an administrator has set it, what that DACL lets other accounts do to path
// itself is not refused. The lock about to be set replaces that DACL, removing
// an entry an administrator's Explorer adds for the administrator's own
// account; until then such an account could move path, so the walk is made
// again once the lock is set, and must reach the object locked
// (directories_secure). Its owner, its kind and what its parent lets other
// accounts do are judged as anywhere on the way, and a DACL that still takes
// entries from its parent's, a directory never locked, is judged whole.
func directories_locking(path, key string, object directories_object, parent string, above directories_object, accounts, owners []string) error {
	if object.protected && !object.null {
		object.rules = nil
	}
	return directories_component(path, key, object, parent, above, accounts, owners)
}

// directories_moved is the refusal of path when the walk to it made again once
// it is locked reaches another object than the one locked: an account its
// DACL let move it moved it before the lock took that away.
func directories_moved(path string) error {
	return fmt.Errorf("%s is no longer the directory that was locked: another account moved it before the lock took that right away; start Mochi again", path)
}

// directories_entry is the refusal for path, read as object, an entry in a
// directory the server keeps, or nil when the server may use it. A reparse
// point, a junction or link, would carry the server's writes wherever it
// points now, and whoever may write to the link may point it elsewhere later.
// A file with other names (hard links) takes the owner of the file they name,
// which a trusted account may own and the account that made the link may
// write to, and carries the server's writes to it. Anything else must have an
// owner directories_trusted accepts among owners. A reparse point of another
// kind (link) holds data the server does not read, and is refused with a
// remedy that keeps it (directories_unfollowed).
func directories_entry(path string, object directories_object, owners []string) error {
	if object.link() {
		return fmt.Errorf("%s is a reparse point (a junction or link); remove it", path)
	}
	if object.reparse() {
		return directories_unfollowed(path, object.tag)
	}
	if !object.directory() && object.links > 1 {
		return fmt.Errorf("%s has other names (hard links); remove it", path)
	}
	return directories_owner(path, object.owner, object.account, owners)
}

// directories_owner is the refusal for path when owner, its SID, is not one
// directories_trusted accepts among owners, naming account, the owner's name,
// empty when the SID does not resolve, and the command that makes the
// Administrators group its owner; nil when it is.
func directories_owner(path, owner, account string, owners []string) error {
	if directories_trusted(owner, owners) {
		return nil
	}
	name := "no account"
	if owner != "" {
		name = owner
	}
	if account != "" {
		name = account + " (" + owner + ")"
	}
	return fmt.Errorf(`%s is owned by %s, not by SYSTEM, TrustedInstaller, the Administrators group, this server's account or the Mochi service's account; remove it, or make the Administrators group its owner from an elevated command prompt with: icacls "%s" /setowner *S-1-5-32-544`, path, name, path)
}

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

// directories_suffix marks an entry directly in a locked directory that a
// first lock has put aside to replace (directories_secure): no name the server
// gives an entry there ends in it.
const directories_suffix = "~replaced"

// directories_leftover is the name an entry named name had before a first lock
// put it aside, and true, when name is that name with directories_suffix; an
// entry named the suffix alone was not put aside, and is replaced like any
// other.
func directories_leftover(name string) (string, bool) {
	original, found := strings.CutSuffix(name, directories_suffix)
	return original, found && original != ""
}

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

// directories_denial is err, why the data or cache directory could not be
// secured, with what to do when it is denied, Windows refusing this server's
// account access: a run neither elevated nor as the service can neither read
// nor lock a directory the service has locked.
func directories_denial(err, denied error) error {
	if !errors.Is(err, denied) {
		return err
	}
	return fmt.Errorf("%s; run it elevated, or as the service", strings.TrimSuffix(err.Error(), "."))
}
