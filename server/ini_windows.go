// Mochi server: whether the configuration named with -f is the Windows
// installer's, by the final name of what it opens.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build windows

package main

import (
	"strings"

	"golang.org/x/sys/windows"
)

// ini_same reports whether path names installer, an absolute path, by the
// final name of what path opens. Nothing is opened at installer before the
// walk to it: path alone is opened, for nothing but its name, as
// identification only, so a pipe on the way cannot act as this server.
// It catches a short (8.3) name, a link on the way and a substituted drive.
func ini_same(path, installer string) bool {
	expected, err := directories_long(installer)
	if err != nil {
		return false
	}
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return false
	}
	handle, err := windows.CreateFile(name, 0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION, 0)
	if err != nil {
		return false
	}
	defer windows.CloseHandle(handle)
	buffer := make([]uint16, windows.MAX_LONG_PATH)
	// 0: FILE_NAME_NORMALIZED with VOLUME_NAME_DOS, a \\?\ path.
	length, err := windows.GetFinalPathNameByHandle(handle, &buffer[0], uint32(len(buffer)), 0)
	if err != nil || length == 0 || int(length) >= len(buffer) {
		return false
	}
	return strings.EqualFold(windows.UTF16ToString(buffer[:length]), expected)
}
