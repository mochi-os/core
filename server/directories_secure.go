// Mochi server: the Windows data directory's DACL and the owners it trusts,
// decided here on every platform so their tests run where the suite does.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import "fmt"

// directories_descriptor is the protected DACL the Windows data directory
// carries: full control, inherited by every file and directory beneath, for
// SYSTEM, the Administrators group and user, the SID of the account the server
// runs as. PAI stops the permissive %ProgramData% entry (BUILTIN\Users: read and
// create) from flowing back in. OW, OWNER RIGHTS, gives an object's owner only
// READ_CONTROL: without it the owner keeps implicit READ_CONTROL and WRITE_DAC
// through the protected DACL, so an account that created the directory or an
// entry in it before the lock could grant itself the rest. The account is named
// because a server run as any account but LocalSystem would otherwise lock
// itself out of its own data: a non-elevated administrator's Administrators SID
// is deny-only.
func directories_descriptor(user string) string {
	descriptor := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	if user == "" || user == "S-1-5-18" { // LocalSystem is SY
		return descriptor
	}
	return descriptor + "(A;OICI;FA;;;" + user + ")"
}

// directories_trusted reports whether owner, a SID string, may own the data
// directory or an entry directly in it: SYSTEM, the Administrators group, or
// user, the account the server runs as. An object with no owner is not
// trusted.
func directories_trusted(owner, user string) bool {
	switch owner {
	case "":
		return false
	case "S-1-5-18", "S-1-5-32-544":
		return true
	}
	return owner == user
}

// directories_entry is the refusal for path, the data directory or an entry
// directly in it, or nil when the server may use it. A reparse point, a
// junction or link, would carry the server's writes wherever it points. Any
// other object must have an owner directories_trusted accepts; owner is its SID
// and account its name, empty when the SID does not resolve.
func directories_entry(path string, reparse bool, owner, account, user string) error {
	if reparse {
		return fmt.Errorf("%s is a reparse point (a junction or link); remove it from the data directory", path)
	}
	if directories_trusted(owner, user) {
		return nil
	}
	name := "no account"
	if owner != "" {
		name = owner
	}
	if account != "" {
		name = account + " (" + owner + ")"
	}
	return fmt.Errorf("%s is owned by %s, not by SYSTEM, the Administrators group or this server's account; remove it or change its owner", path, name)
}
