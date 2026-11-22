// Mochi server: the Windows data directory's DACL, built here on every
// platform so its tests run where the suite does.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

// directories_descriptor is the protected DACL the Windows data directory
// carries: full control, inherited by every file and directory beneath, for
// SYSTEM, the Administrators group and user, the SID of the account the server
// runs as. PAI stops the permissive %ProgramData% entry (BUILTIN\Users: read and
// create) from flowing back in. The account is named because a server run as
// any account but LocalSystem would otherwise lock itself out of its own data:
// a non-elevated administrator's Administrators SID is deny-only.
func directories_descriptor(user string) string {
	descriptor := "D:PAI(A;OICI;FA;;;SY)(A;OICI;FA;;;BA)"
	if user == "" || user == "S-1-5-18" { // LocalSystem is SY
		return descriptor
	}
	return descriptor + "(A;OICI;FA;;;" + user + ")"
}
