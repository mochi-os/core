// Mochi server: the Windows data directory's DACL and the owners it trusts,
// decided here on every platform so their tests run where the suite does.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
)

// directories_descriptor is the protected DACL the Windows data directory
// carries: full control, inherited by every file and directory beneath, for
// SYSTEM, the Administrators group and accounts, the SIDs of the account the
// server runs as and of the account the installed Mochi service runs as. PAI
// stops the permissive %ProgramData% entry (BUILTIN\Users: read and create)
// from flowing back in. OW, OWNER RIGHTS, gives an object's owner only
// READ_CONTROL: without it the owner keeps implicit READ_CONTROL and WRITE_DAC
// through the protected DACL, so an account that created the directory or an
// entry in it before the lock could grant itself the rest. The accounts are
// named because a server run as any account but LocalSystem would otherwise
// lock itself out of its own data, since a non-elevated administrator's
// Administrators SID is deny-only, and because an administrator's run would
// otherwise lock out a service that runs as another account. Each account is
// named once, and LocalSystem not at all: it is SY.
func directories_descriptor(accounts ...string) string {
	descriptor := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)(A;OICI;RC;;;OW)"
	var named []string
	for _, account := range accounts {
		if account == "" || account == "S-1-5-18" || slices.Contains(named, account) {
			continue
		}
		named = append(named, account)
		descriptor += "(A;OICI;FA;;;" + account + ")"
	}
	return descriptor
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

// directories_trusted reports whether owner, a SID string, may own the data
// directory or an entry directly in it: SYSTEM, the Administrators group, or
// one of accounts, the accounts directories_descriptor names. An object with
// no owner is not trusted.
func directories_trusted(owner string, accounts []string) bool {
	switch owner {
	case "":
		return false
	case "S-1-5-18", "S-1-5-32-544":
		return true
	}
	return slices.Contains(accounts, owner)
}

// directories_entry is the refusal for path, the data directory itself when
// root is true and otherwise an entry directly in it, or nil when the server
// may use it. A reparse point, a junction or link, would carry the server's
// writes wherever it points now, and whoever may write to the link may point
// it elsewhere later; mochi.conf names the data directory without one. Any
// other object must have an owner directories_trusted accepts; owner is its SID
// and account its name, empty when the SID does not resolve.
func directories_entry(path string, root, reparse bool, owner, account string, accounts []string) error {
	if reparse && root {
		return fmt.Errorf("%s is a reparse point (a junction or link); set data in the [directories] section of mochi.conf to the directory it leads to instead of using a link", path)
	}
	if reparse {
		return fmt.Errorf("%s is a reparse point (a junction or link); remove it from the data directory", path)
	}
	return directories_owner(path, owner, account, accounts)
}

// directories_owner is the refusal for path when owner, its SID, is not one
// directories_trusted accepts, naming account, the owner's name, empty when the
// SID does not resolve; nil when it is.
func directories_owner(path, owner, account string, accounts []string) error {
	if directories_trusted(owner, accounts) {
		return nil
	}
	name := "no account"
	if owner != "" {
		name = owner
	}
	if account != "" {
		name = account + " (" + owner + ")"
	}
	return fmt.Errorf("%s is owned by %s, not by SYSTEM, the Administrators group, this server's account or the Mochi service's account; remove it or change its owner", path, name)
}

// directories_denial is err, why the data directory could not be secured,
// with what to do when it is denied, Windows refusing this server's account
// access: a run neither elevated nor as the service can neither read nor lock
// a data directory the service has locked.
func directories_denial(err, denied error) error {
	if !errors.Is(err, denied) {
		return err
	}
	return fmt.Errorf("%s; run it elevated, or as the service", strings.TrimSuffix(err.Error(), "."))
}
