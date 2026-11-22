// Mochi server: the Windows data directory inherits %ProgramData%'s permissive
// ACL, so its private keys would otherwise be readable by every local account,
// and any local account may create mochi.conf beside it while there is none.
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
	"unsafe"

	"golang.org/x/sys/windows"
)

// directories_secure locks the data directory down to SYSTEM, Administrators,
// the account the server runs as and the account the installed Mochi service
// runs as (directories_descriptor), and refuses it when it is a reparse point,
// or it or an entry directly in it has an owner other than those, or an entry
// in it is a reparse point (directories_check). The check runs before the
// lock, so the lock never follows a planted link, and again after it, so
// nothing planted in between survives. Only the top level is checked: once the
// directory is locked, no other account can add an entry anywhere in it.
//
// Every run locks, as the service, under another service wrapper or from a
// console. Naming the service's account as well as its own keeps a run as an
// administrator from locking out a service that runs as another account.
//
// It reports false, locking nothing, when the directory is on a volume that
// keeps no access control lists, such as FAT or exFAT: there nothing can be
// protected.
//
// The installer cannot do this: the MSI is built with wixl, which rejects both
// <Permission> and the WiX-only <PermissionEx>. Doing it here also repairs
// installations that predate the fix, which an installer change never would.
// This is the Windows counterpart of the UMask=0077 / chmod go-rwx the Linux
// packaging applies to the same tree.
func directories_secure(dir string) (bool, error) {
	if dir == "" {
		return true, nil
	}
	accounts, err := directories_accounts()
	if err != nil {
		return false, err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return false, fmt.Errorf("create %s: %w", dir, err)
	}
	persistent, err := directories_check(dir, accounts)
	if err != nil {
		return false, err
	}
	if !persistent {
		return false, nil
	}
	descriptor, err := windows.SecurityDescriptorFromString(directories_descriptor(accounts...))
	if err != nil {
		return false, fmt.Errorf("parse data directory security descriptor: %w", err)
	}
	dacl, _, err := descriptor.DACL()
	if err != nil {
		return false, fmt.Errorf("read data directory DACL: %w", err)
	}
	err = windows.SetNamedSecurityInfo(
		dir,
		windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil,
	)
	if err != nil {
		return false, fmt.Errorf("set data directory DACL on %s: %w", dir, err)
	}
	_, err = directories_check(dir, accounts)
	return err == nil, err
}

// directories_hint is err, why directories_secure could not secure the data
// directory, saying how to run the server when Windows denied it access.
func directories_hint(err error) error {
	return directories_denial(err, windows.ERROR_ACCESS_DENIED)
}

// directories_accounts is the SIDs of the account the server runs as and of
// the account the installed Mochi service runs as, when that can be read: the
// accounts directories_descriptor names and directories_trusted accepts.
func directories_accounts() ([]string, error) {
	token, err := windows.GetCurrentProcessToken().GetTokenUser()
	if err != nil {
		return nil, fmt.Errorf("read this server's account: %w", err)
	}
	accounts := []string{token.User.Sid.String()}
	if service := directories_service(); service != "" {
		accounts = append(accounts, service)
	}
	return accounts, nil
}

// ini_check refuses path, mochi.conf at the installer's path or the default it
// is made from, when ini_refusal does, reading it as itself through one handle
// (directories_read). A missing file is fs.ErrNotExist rather than nothing to
// refuse, so nothing is read from a path another account may fill between this
// check and the read.
func ini_check(path string) error {
	accounts, err := directories_accounts()
	if err != nil {
		return err
	}
	object, err := directories_read(path)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	owner := ""
	if object.owner != nil {
		owner = object.owner.String()
	}
	return ini_refusal(path, object.attributes, object.links, owner, directories_account(object.owner, accounts), accounts)
}

// directories_service is the SID of the account the installed Mochi service is
// set to run as, or empty when the service is not installed or its account
// cannot be read or resolved; the DACL then names only the running account.
func directories_service() string {
	manager, err := windows.OpenSCManager(nil, nil, windows.SC_MANAGER_CONNECT)
	if err != nil {
		return ""
	}
	defer windows.CloseServiceHandle(manager)
	name, err := windows.UTF16PtrFromString(windows_service_name)
	if err != nil {
		return ""
	}
	service, err := windows.OpenService(manager, name, windows.SERVICE_QUERY_CONFIG)
	if err != nil {
		return ""
	}
	defer windows.CloseServiceHandle(service)
	var config *windows.QUERY_SERVICE_CONFIG
	for size := uint32(1024); ; {
		buffer := make([]byte, size)
		config = (*windows.QUERY_SERVICE_CONFIG)(unsafe.Pointer(&buffer[0]))
		err = windows.QueryServiceConfig(service, config, size, &size)
		if err == nil {
			break
		}
		if err != windows.ERROR_INSUFFICIENT_BUFFER || size <= uint32(len(buffer)) {
			return ""
		}
	}
	computer, _ := windows.ComputerName()
	sid, account := directories_service_account(windows.UTF16PtrToString(config.ServiceStartName), computer)
	if sid != "" {
		return sid
	}
	identity, _, _, err := windows.LookupSID("", account)
	if err != nil {
		return ""
	}
	return identity.String()
}

// directories_check refuses dir when it or an entry directly in it is one
// directories_entry refuses. accounts are the SIDs directories_descriptor
// names. It reports false, refusing nothing, when dir is on a volume that keeps
// no access control lists: there no object has an owner, and nothing can be
// locked. dir is the data directory itself, or, for the self-update, its tmp
// directory, an entry in it.
func directories_check(dir string, accounts []string) (bool, error) {
	object, err := directories_read(dir)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", dir, err)
	}
	if !object.reparse && !object.persistent {
		return false, nil
	}
	if err := directories_refuse(dir, dir == data_dir, object, accounts); err != nil {
		return true, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true, fmt.Errorf("list %s: %w", dir, err)
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		object, err := directories_read(path)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since it was listed: nothing to refuse
		}
		if err != nil {
			return true, fmt.Errorf("read %s: %w", path, err)
		}
		if err := directories_refuse(path, false, object, accounts); err != nil {
			return true, err
		}
	}
	return true, nil
}

// directories_refuse applies directories_entry to path and what
// directories_read read of it.
func directories_refuse(path string, root bool, object directories_object, accounts []string) error {
	owner := ""
	if object.owner != nil {
		owner = object.owner.String()
	}
	return directories_entry(path, root, object.reparse, owner, directories_account(object.owner, accounts), accounts)
}

// directories_object is what directories_read reads of one path.
type directories_object struct {
	attributes uint32       // its file attributes
	links      uint32       // its number of names, hard links included
	reparse    bool         // a junction or link, read as itself
	persistent bool         // on a volume that keeps access control lists
	owner      *windows.SID // nil when it has none, or is a reparse point, or its volume keeps no owners
}

// directories_read reads path itself, never what a reparse point there leads
// to, through one handle: its attributes, its volume's flags and its owner. Read
// by name, the owner would be the link's target's, and a link put in place
// between reading the attributes and the owner would pass as the directory it
// replaced. Go reports a junction as irregular rather than as a symbolic link,
// so the attribute is read directly. A missing path is fs.ErrNotExist.
func directories_read(path string) (directories_object, error) {
	var object directories_object
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return object, err
	}
	// FILE_READ_ATTRIBUTES for GetFileInformationByHandle; READ_CONTROL for the
	// owner. Neither is subject to sharing, so an open database does not stop it.
	handle, err := windows.CreateFile(name, windows.READ_CONTROL|windows.FILE_READ_ATTRIBUTES,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		return object, err
	}
	defer windows.CloseHandle(handle)
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &information); err != nil {
		return object, fmt.Errorf("read its attributes: %w", err)
	}
	object.attributes = information.FileAttributes
	object.links = information.NumberOfLinks
	object.reparse = information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0
	var flags uint32
	if err := windows.GetVolumeInformationByHandle(handle, nil, 0, nil, nil, &flags, nil, 0); err != nil {
		return object, fmt.Errorf("read its volume: %w", err)
	}
	object.persistent = flags&windows.FILE_PERSISTENT_ACLS != 0
	if object.reparse || !object.persistent {
		return object, nil
	}
	security, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION)
	if err != nil {
		return object, fmt.Errorf("read its owner: %w", err)
	}
	object.owner, _, err = security.Owner()
	if err != nil {
		return object, fmt.Errorf("read its owner: %w", err)
	}
	return object, nil
}

// directories_account is the name of identity for a refusal, empty when it is
// trusted, has no name, or cannot be resolved. Resolving a domain account can
// ask a domain controller, so a trusted owner is not looked up.
func directories_account(identity *windows.SID, accounts []string) string {
	if identity == nil || directories_trusted(identity.String(), accounts) {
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
