// Mochi server: the Windows data directory inherits %ProgramData%'s permissive
// ACL, so its private keys would otherwise be readable by every local account.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build windows

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/svc"
)

// directories_secure locks the data directory down to SYSTEM, Administrators
// and the account the server runs as (directories_descriptor), and refuses it
// when it or an entry directly in it has an owner other than those, or an entry
// in it is a reparse point (directories_check). The data directory itself may
// be a junction to another drive, which directories_resolve follows when its
// own owner is one of those. The check runs before the lock, so the lock
// never follows a planted link, and again after it, so nothing planted in
// between survives. Only the top level is checked: once the directory is
// locked, no other account can add an entry anywhere in it.
//
// Only the Windows service does this. The DACL names the account the process
// runs as, so an administrator running mochi-server interactively would rebuild
// it without the account of a service not run as LocalSystem, which could then
// not reach its own data; an interactive run leaves the directory as it is.
//
// The installer cannot do this: the MSI is built with wixl, which rejects both
// <Permission> and the WiX-only <PermissionEx>. Doing it here also repairs
// installations that predate the fix, which an installer change never would.
// This is the Windows counterpart of the UMask=0077 / chmod go-rwx the Linux
// packaging applies to the same tree.
func directories_secure(dir string) error {
	if dir == "" {
		return nil
	}
	service, err := svc.IsWindowsService()
	if err != nil {
		return fmt.Errorf("determine whether this server is the Windows service: %w", err)
	}
	if !service {
		return nil
	}
	token, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return fmt.Errorf("read this server's account: %w", err)
	}
	user := token.User.Sid.String()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create %s: %w", dir, err)
	}
	dir, err = directories_resolve(dir, user)
	if err != nil {
		return err
	}
	if err := directories_check(dir, user); err != nil {
		return err
	}
	descriptor, err := windows.SecurityDescriptorFromString(directories_descriptor(user))
	if err != nil {
		return fmt.Errorf("parse data directory security descriptor: %w", err)
	}
	dacl, _, err := descriptor.DACL()
	if err != nil {
		return fmt.Errorf("read data directory DACL: %w", err)
	}
	err = windows.SetNamedSecurityInfo(
		dir,
		windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil,
	)
	if err != nil {
		return fmt.Errorf("set data directory DACL on %s: %w", dir, err)
	}
	return directories_check(dir, user)
}

// directories_resolve is dir, or, when dir is itself a reparse point, the
// directory it leads to: an operator may keep the data on another drive with a
// junction. The link's own owner must be one directories_trusted accepts, as an
// entry's must, since its owner can point it anywhere at will. Everything after
// works on the target, so the server keeps the directory it checked even if
// the link is changed while it runs.
func directories_resolve(dir, user string) (string, error) {
	information, err := os.Lstat(dir)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", dir, err)
	}
	attributes, ok := information.Sys().(*syscall.Win32FileAttributeData)
	if !ok {
		return "", fmt.Errorf("read the attributes of %s", dir)
	}
	if attributes.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return dir, nil
	}
	link, err := directories_open(dir, windows.FILE_FLAG_OPEN_REPARSE_POINT)
	if err != nil {
		return "", err
	}
	defer windows.CloseHandle(link)
	security, err := windows.GetSecurityInfo(link, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	if err != nil {
		return "", fmt.Errorf("read the owner of %s: %w", dir, err)
	}
	identity, _, err := security.Owner()
	if err != nil {
		return "", fmt.Errorf("read the owner of %s: %w", dir, err)
	}
	owner := ""
	if identity != nil {
		owner = identity.String()
	}
	if err := directories_entry(dir, false, owner, directories_account(identity, user), user); err != nil {
		return "", err
	}
	target, err := directories_open(dir, 0)
	if err != nil {
		return "", err
	}
	defer windows.CloseHandle(target)
	buffer := make([]uint16, windows.MAX_LONG_PATH)
	// Flags 0: the normalised name, on the volume's drive letter.
	length, err := windows.GetFinalPathNameByHandle(target, &buffer[0], uint32(len(buffer)), 0)
	if err != nil {
		return "", fmt.Errorf("follow %s to its target: %w", dir, err)
	}
	if int(length) >= len(buffer) {
		return "", fmt.Errorf("follow %s to its target: the path is too long", dir)
	}
	return windows.UTF16ToString(buffer[:length]), nil
}

// directories_open opens path, a directory or a link to one, for reading its
// security; flags are added to the backup semantics a directory needs.
func directories_open(path string, flags uint32) (windows.Handle, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, fmt.Errorf("open %s: %w", path, err)
	}
	handle, err := windows.CreateFile(name, windows.READ_CONTROL,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|flags, 0)
	if err != nil {
		return 0, fmt.Errorf("open %s: %w", path, err)
	}
	return handle, nil
}

// directories_account is the name of identity for a refusal, empty when it is
// trusted, has no name, or cannot be resolved. Resolving a domain account can
// ask a domain controller, so a trusted owner is not looked up.
func directories_account(identity *windows.SID, user string) string {
	if identity == nil || directories_trusted(identity.String(), user) {
		return ""
	}
	name, domain, _, err := identity.LookupAccount("")
	if err != nil {
		return ""
	}
	if domain != "" {
		return domain + `\` + name
	}
	return name
}

// directories_check refuses dir when it or an entry directly in it is one
// directories_entry refuses. user is the SID of the account the server runs as.
func directories_check(dir, user string) error {
	if err := directories_inspect(dir, user); err != nil {
		return err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("list %s: %w", dir, err)
	}
	for _, entry := range entries {
		if err := directories_inspect(filepath.Join(dir, entry.Name()), user); err != nil {
			return err
		}
	}
	return nil
}

// directories_inspect reads whether path is a reparse point and, when it is
// not, its owner, and applies directories_entry. Go reports a junction as
// irregular rather than as a symbolic link, so the attribute is read directly.
// A path removed since it was listed has nothing to refuse.
func directories_inspect(path, user string) error {
	information, err := os.Lstat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	attributes, ok := information.Sys().(*syscall.Win32FileAttributeData)
	if !ok {
		return fmt.Errorf("read the attributes of %s", path)
	}
	reparse := attributes.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0
	owner, account := "", ""
	if !reparse {
		identity, err := directories_owner(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read the owner of %s: %w", path, err)
		}
		if identity != nil {
			owner = identity.String()
		}
		account = directories_account(identity, user)
	}
	return directories_entry(path, reparse, owner, account, user)
}

// directories_owner is the SID of path's owner, nil when path has no owner.
func directories_owner(path string) (*windows.SID, error) {
	security, err := windows.GetNamedSecurityInfo(path, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	if err != nil || security == nil {
		return nil, err
	}
	identity, _, err := security.Owner()
	if err != nil {
		return nil, err
	}
	return identity, nil
}
