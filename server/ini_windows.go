// Mochi server: whether the configuration named with -f is the Windows
// installer's, by the final name of what it opens, and putting a new one in
// place.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build windows

package main

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/windows"
)

// ini_same reports whether path names installer, an absolute path, by the
// final name of what path opens. Nothing is opened at installer before the
// walk to it: path alone is opened, for nothing but its name, as
// identification only, so a pipe on the way cannot act as this server. While
// path's file is missing, its directory is opened the same way, and its final
// name, joined with path's own last name, is compared instead, so the
// installer's configuration is recognised before the server has made it. It
// catches a short (8.3) name, a link on the way and a substituted drive. The
// file itself is opened as itself, a link at its name included, so its final
// name is where it is, never where a link another account put there leads,
// and such a link is recognised as the installer's, for ini_check to refuse.
func ini_same(path, installer string) bool {
	expected, err := directories_long(installer)
	if err != nil {
		return false
	}
	final, err := ini_final(path, windows.FILE_FLAG_OPEN_REPARSE_POINT)
	if err == nil {
		return strings.EqualFold(final, expected)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return false
	}
	folder, err := ini_final(filepath.Dir(path), 0)
	if err != nil {
		return false
	}
	return strings.EqualFold(strings.TrimSuffix(folder, `\`)+`\`+filepath.Base(path), expected)
}

// ini_final is the final name of what path opens, a \\?\ path, opened with no
// access, as identification only, with flags, FILE_FLAG_OPEN_REPARSE_POINT
// to open a link at path's last name as itself.
func ini_final(path string, flags uint32) (string, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return "", err
	}
	handle, err := windows.CreateFile(name, 0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION|flags, 0)
	if err != nil {
		return "", err
	}
	defer windows.CloseHandle(handle)
	buffer := make([]uint16, windows.MAX_LONG_PATH)
	// 0: FILE_NAME_NORMALIZED with VOLUME_NAME_DOS, a \\?\ path.
	length, err := windows.GetFinalPathNameByHandle(handle, &buffer[0], uint32(len(buffer)), 0)
	if err != nil {
		return "", err
	}
	if length == 0 || int(length) >= len(buffer) {
		return "", windows.ERROR_INSUFFICIENT_BUFFER
	}
	return windows.UTF16ToString(buffer[:length]), nil
}

// ini_place puts temporary, a file ini_create wrote, at path without replacing
// a file there, which is fs.ErrExist: a move, which Windows makes whole or not
// at all, written through to the disk before it returns.
func ini_place(temporary, path string) error {
	from, err := windows.UTF16PtrFromString(temporary)
	if err != nil {
		return err
	}
	to, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	if err := windows.MoveFileEx(from, to, windows.MOVEFILE_WRITE_THROUGH); err != nil {
		return &os.LinkError{Op: "rename", Old: temporary, New: path, Err: err}
	}
	return nil
}
