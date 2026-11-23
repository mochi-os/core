// Mochi server: the Windows data and cache directories inherit %ProgramData%'s
// permissive ACL, so their private keys would otherwise be readable by every
// local account, and any local account may create mochi.conf beside them
// while there is none.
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
	"slices"
	"strings"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"
)

// directories_secure locks dir, the data or cache directory or one in the data
// directory, down to SYSTEM, Administrators, the account the server runs as
// and the account the installed Mochi service runs as (directories_descriptor).
//
// Every directory from the volume's root down to dir is opened as itself and
// judged first (directories_walk), and a missing one is made by the server,
// so no account but a trusted one can put a junction anywhere on the way. dir
// is then refused when it or an entry directly in it is a reparse point, an
// entry in it is a file with other names, or any of them has an owner other
// than those (directories_check). The lock is set through the handle the walk
// opened and judged dir by, so it lands on that directory whatever has
// happened to its name since, and the check runs again after it, so nothing
// planted in between survives.
//
// The lock replaces only what a DACL inherits: an entry another account made
// before it keeps the owner and entries of its own. So when the lock changes
// dir's DACL, which it does once, the whole tree below is judged instead,
// before and after it (directories_tree). Later starts judge only the top
// level: below a locked directory only the accounts its DACL names, and any a
// trusted account has named on an entry since, can add anything. A directory
// an earlier release locked is not walked again: its DACL is already the one
// applied.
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
// <Permission> and the WiX-only <PermissionEx>. This is the Windows
// counterpart of the UMask=0077 / chmod go-rwx the Linux packaging applies to
// the same tree.
func directories_secure(dir string) (bool, error) {
	if dir == "" {
		return true, nil
	}
	accounts, err := directories_accounts()
	if err != nil {
		return false, err
	}
	trust := directories_trusting(accounts)
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return false, fmt.Errorf("resolve %s: %w", dir, err)
	}
	key := directories_key(dir)
	handle, object, err := directories_walk(absolute, key, true, windows.WRITE_DAC, trust)
	if err != nil {
		return false, err
	}
	defer windows.CloseHandle(handle)
	if !object.persistent {
		return false, nil
	}
	descriptor, err := windows.SecurityDescriptorFromString(directories_descriptor(accounts...))
	if err != nil {
		return false, fmt.Errorf("parse the directory security descriptor: %w", err)
	}
	dacl, _, err := descriptor.DACL()
	if err != nil {
		return false, fmt.Errorf("read the directory DACL: %w", err)
	}
	target, err := directories_rules(dacl)
	if err != nil {
		return false, fmt.Errorf("read the directory DACL: %w", err)
	}
	contents := directories_check
	if !directories_locked(object, target) {
		contents = directories_tree
	}
	if err := contents(absolute, trust); err != nil {
		return false, err
	}
	err = windows.SetSecurityInfo(
		handle,
		windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil,
	)
	if err != nil {
		return false, fmt.Errorf("set the DACL of %s: %w", absolute, err)
	}
	locked, err := directories_examine(handle, trust)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", absolute, err)
	}
	if err := directories_component(absolute, key, locked, "", directories_object{}, trust.accounts); err != nil {
		return false, err
	}
	if err := contents(absolute, trust); err != nil {
		return false, err
	}
	return true, nil
}

// directories_hint is err, why directories_secure could not secure a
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

// ini_folder refuses the directory that holds path, mochi.conf at the
// installer's path, when directories_walk refuses the way to it: until it
// passes, nothing in it is opened by name.
func ini_folder(path string) error {
	accounts, err := directories_accounts()
	if err != nil {
		return err
	}
	_, _, _, err = ini_walk(path, directories_trusting(accounts))
	return err
}

// ini_check refuses path, mochi.conf at the installer's path or the default it
// is made from, when directories_walk refuses the way to it or ini_refusal
// refuses what is read of it as itself through one handle (directories_read).
// A missing file is fs.ErrNotExist rather than nothing to refuse, so nothing
// is read from a path another account may fill between this check and the
// read.
func ini_check(path string) error {
	accounts, err := directories_accounts()
	if err != nil {
		return err
	}
	trust := directories_trusting(accounts)
	absolute, folder, above, err := ini_walk(path, trust)
	if err != nil {
		return err
	}
	object, err := directories_read(absolute, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return ini_refusal(path, object, folder, above, trust.accounts)
}

// ini_walk applies directories_walk to the directory that holds path, and
// returns path made absolute, that directory and what was read of it.
func ini_walk(path string, trust *directories_trust) (string, string, directories_object, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", "", directories_object{}, fmt.Errorf("resolve %s: %w", path, err)
	}
	folder := filepath.Dir(absolute)
	handle, above, err := directories_walk(folder, "", false, 0, trust)
	if err != nil {
		return "", "", directories_object{}, err
	}
	windows.CloseHandle(handle)
	return absolute, folder, above, nil
}

// directories_service is the SID of the account the installed Mochi service is
// set to run as, or empty when the service is not installed or its account
// cannot be read or resolved, which is warned of; the DACL then names only
// the running account. It is read once a start, though every check asks for
// it, so a failure is warned of once.
func directories_service() string {
	directories_service_once.Do(func() {
		identity, err := directories_configured()
		if err != nil {
			warn("Unable to read the account the %s service runs as, so only this server's account is given its directories: %v", windows_service_name, err)
		}
		directories_service_identity = identity
	})
	return directories_service_identity
}

// directories_service_once and directories_service_identity hold what
// directories_service read.
var (
	directories_service_once     sync.Once
	directories_service_identity string
)

// directories_configured reads the installed Mochi service's account from the
// service manager, with no more access than any local account has: its SID,
// or empty when no such service is installed.
func directories_configured() (string, error) {
	manager, err := windows.OpenSCManager(nil, nil, windows.SC_MANAGER_CONNECT)
	if err != nil {
		return "", fmt.Errorf("connect to the service manager: %w", err)
	}
	defer windows.CloseServiceHandle(manager)
	name, err := windows.UTF16PtrFromString(windows_service_name)
	if err != nil {
		return "", err
	}
	service, err := windows.OpenService(manager, name, windows.SERVICE_QUERY_CONFIG)
	if errors.Is(err, windows.ERROR_SERVICE_DOES_NOT_EXIST) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("open the service: %w", err)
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
		if !errors.Is(err, windows.ERROR_INSUFFICIENT_BUFFER) || size <= uint32(len(buffer)) {
			return "", fmt.Errorf("read the service's configuration: %w", err)
		}
	}
	computer, _ := windows.ComputerName()
	sid, account := directories_service_account(windows.UTF16PtrToString(config.ServiceStartName), computer)
	if sid != "" {
		return sid, nil
	}
	identity, _, _, err := windows.LookupSID("", account)
	if err != nil {
		return "", fmt.Errorf("look up %s: %w", account, err)
	}
	return identity.String(), nil
}

// directories_walk opens path, an absolute directory, through a handle with
// READ_CONTROL, FILE_READ_ATTRIBUTES and access, once every directory from its
// volume's root down to it has passed directories_component, each opened as
// itself through the \\?\ form of its name (directories_volume); it returns
// that handle, for the caller to close, and what was read through it. When
// create is true a missing directory is made, by the server and only in one
// that has passed, and judged as one that was there would be: it inherits its
// parent's entries. key is the [directories] setting path comes from, for a
// refusal, empty for mochi.conf's directory.
func directories_walk(path, key string, create bool, access uint32, trust *directories_trust) (windows.Handle, directories_object, error) {
	long, plain, names, err := directories_volume(path)
	if err != nil {
		return 0, directories_object{}, err
	}
	var object directories_object
	parent := ""
	for index := 0; index <= len(names); index++ {
		below := strings.Join(names[:index], `\`)
		current := plain + below
		rights := uint32(windows.READ_CONTROL | windows.FILE_READ_ATTRIBUTES)
		if index == len(names) {
			rights |= access
		}
		handle, err := directories_open(long+below, rights)
		if create && index > 0 && errors.Is(err, fs.ErrNotExist) {
			err = directories_make(long + below)
			if err == nil {
				handle, err = directories_open(long+below, rights)
			}
		}
		if err != nil {
			return 0, directories_object{}, fmt.Errorf("read %s: %w", current, err)
		}
		above := object
		object, err = directories_examine(handle, trust)
		if err != nil {
			windows.CloseHandle(handle)
			return 0, directories_object{}, fmt.Errorf("read %s: %w", current, err)
		}
		if err := directories_component(current, key, object, parent, above, trust.accounts); err != nil {
			windows.CloseHandle(handle)
			return 0, directories_object{}, err
		}
		if index == len(names) {
			return handle, object, nil
		}
		windows.CloseHandle(handle)
		parent = current
	}
	return 0, directories_object{}, fmt.Errorf("walk %s: nothing to open", path)
}

// directories_make creates path, a directory named in its \\?\ form; one
// another process has made since it was found missing is judged as found.
func directories_make(path string) error {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return err
	}
	if err := windows.CreateDirectory(name, nil); err != nil && !errors.Is(err, windows.ERROR_ALREADY_EXISTS) {
		return err
	}
	return nil
}

// directories_check refuses dir, a directory directories_walk has passed, when
// an entry directly in it is one directories_entry refuses. Each is read as
// itself through the \\?\ form of its name, so one whose name ends in a dot or
// a space is not read as another.
func directories_check(dir string, trust *directories_trust) error {
	long, err := directories_long(dir)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(long)
	if err != nil {
		return fmt.Errorf("list %s: %w", dir, err)
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		object, err := directories_read(path, trust)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since it was listed: nothing to refuse
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		if err := directories_entry(path, object, trust.accounts); err != nil {
			return err
		}
	}
	return nil
}

// directories_tree refuses dir, a directory about to be locked for the first
// time, when anything at any depth below it is one directories_entry or
// directories_explicit refuses, each read as itself through the \\?\ form of
// its name. A reparse point is refused, never followed.
func directories_tree(dir string, trust *directories_trust) error {
	long, err := directories_long(dir)
	if err != nil {
		return err
	}
	entries, err := os.ReadDir(long)
	if err != nil {
		return fmt.Errorf("list %s: %w", dir, err)
	}
	for _, entry := range entries {
		path := filepath.Join(dir, entry.Name())
		object, err := directories_read(path, trust)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since it was listed: nothing to refuse
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		if err := directories_entry(path, object, trust.accounts); err != nil {
			return err
		}
		if err := directories_explicit(path, object, trust.accounts); err != nil {
			return err
		}
		if object.directory() {
			if err := directories_tree(path, trust); err != nil {
				return err
			}
		}
	}
	return nil
}

// directories_open opens path, named in its \\?\ form, as itself: a reparse
// point there is opened rather than followed, the opens of others are not held
// off, and a named pipe that something on the way sends the open to sees this
// server's account only to identify it, never to act as it. A missing path is
// fs.ErrNotExist.
func directories_open(path string, access uint32) (windows.Handle, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, err
	}
	// FILE_READ_ATTRIBUTES for GetFileInformationByHandle; READ_CONTROL for the
	// owner and DACL. Neither is subject to sharing, so an open database does
	// not stop it.
	return windows.CreateFile(name, access,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION, 0)
}

// directories_read applies directories_examine to path, an absolute path,
// through a handle of its own (directories_open).
func directories_read(path string, trust *directories_trust) (directories_object, error) {
	long, err := directories_long(path)
	if err != nil {
		return directories_object{}, err
	}
	handle, err := directories_open(long, windows.READ_CONTROL|windows.FILE_READ_ATTRIBUTES)
	if err != nil {
		return directories_object{}, err
	}
	defer windows.CloseHandle(handle)
	return directories_examine(handle, trust)
}

// directories_examine reads what handle has open, never what a reparse point
// there leads to: its attributes, its volume's flags, its owner and its DACL,
// all through the one handle. Read by name, the owner would be the link's
// target's, and a link put in place between reading the attributes and the
// owner would pass as the directory it replaced. Go reports a junction as
// irregular rather than as a symbolic link, so the attribute is read
// directly.
func directories_examine(handle windows.Handle, trust *directories_trust) (directories_object, error) {
	var object directories_object
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &information); err != nil {
		return object, fmt.Errorf("read its attributes: %w", err)
	}
	object.attributes = information.FileAttributes
	object.links = information.NumberOfLinks
	var flags uint32
	if err := windows.GetVolumeInformationByHandle(handle, nil, 0, nil, nil, &flags, nil, 0); err != nil {
		return object, fmt.Errorf("read its volume: %w", err)
	}
	object.persistent = flags&windows.FILE_PERSISTENT_ACLS != 0
	if object.reparse() || !object.persistent {
		return object, nil
	}
	security, err := windows.GetSecurityInfo(handle, windows.SE_FILE_OBJECT, windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return object, fmt.Errorf("read its owner and DACL: %w", err)
	}
	owner, _, err := security.Owner()
	if err != nil {
		return object, fmt.Errorf("read its owner: %w", err)
	}
	if owner != nil {
		object.owner = owner.String()
	}
	control, _, err := security.Control()
	if err != nil {
		return object, fmt.Errorf("read its DACL: %w", err)
	}
	object.protected = control&windows.SE_DACL_PROTECTED != 0
	dacl, _, err := security.DACL()
	switch {
	case errors.Is(err, windows.ERROR_OBJECT_NOT_FOUND), err == nil && dacl == nil:
		object.null = true
	case err != nil:
		return object, fmt.Errorf("read its DACL: %w", err)
	default:
		if object.rules, err = directories_rules(dacl); err != nil {
			return object, fmt.Errorf("read its DACL: %w", err)
		}
	}
	trust.learn(&object)
	return object, nil
}

// directories_rules reads each entry of dacl (directories_layout).
func directories_rules(dacl *windows.ACL) ([]directories_rule, error) {
	rules := make([]directories_rule, 0, dacl.AceCount)
	for index := uint32(0); index < uint32(dacl.AceCount); index++ {
		var entry *windows.ACCESS_ALLOWED_ACE
		if err := windows.GetAce(dacl, index, &entry); err != nil {
			return nil, err
		}
		raw := unsafe.Slice((*byte)(unsafe.Pointer(entry)), entry.Header.AceSize)
		kind, flags, mask, start := directories_layout(raw)
		rule := directories_rule{kind: kind, flags: flags, mask: mask}
		if start >= 0 {
			if identity := (*windows.SID)(unsafe.Pointer(&raw[start])); identity.IsValid() {
				rule.identity = identity.String()
			}
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

// directories_trust is what a check trusts: accounts, the SIDs
// directories_trusted accepts, joined by each user it finds to be in the
// Administrators group, and the names of the SIDs it has looked up.
type directories_trust struct {
	accounts []string
	names    map[string]string
}

// directories_trusting is a directories_trust for accounts, the accounts
// directories_accounts reads.
func directories_trusting(accounts []string) *directories_trust {
	return &directories_trust{accounts: slices.Clone(accounts), names: map[string]string{}}
}

// learn names object's owner and each account its DACL grants to that is not
// trusted, for a refusal.
func (trust *directories_trust) learn(object *directories_object) {
	if object.owner != "" && !directories_trusted(object.owner, trust.accounts) {
		object.account = trust.lookup(object.owner)
	}
	for index := range object.rules {
		rule := &object.rules[index]
		if rule.identity != "" && !directories_trustee(rule.identity, trust.accounts) {
			rule.name = trust.lookup(rule.identity)
		}
	}
}

// lookup is the name of identity, a SID, empty when it does not resolve; a
// user directories_member finds in the Administrators group joins accounts.
// Resolving a domain account can ask a domain controller, so only a SID that
// is not trusted is looked up, and each only once.
func (trust *directories_trust) lookup(identity string) string {
	if name, found := trust.names[identity]; found {
		return name
	}
	name := ""
	if parsed, err := windows.StringToSid(identity); err == nil {
		if account, domain, kind, err := parsed.LookupAccount(""); err == nil {
			name = account
			if domain != "" {
				name = domain + `\` + account
			}
			if kind == windows.SidTypeUser && directories_member(name) {
				trust.accounts = append(trust.accounts, identity)
			}
		}
	}
	trust.names[identity] = name
	return name
}

// The function directories_member asks, in netapi32.dll.
var (
	directories_library = windows.NewLazySystemDLL("netapi32.dll")
	directories_groups  = directories_library.NewProc("NetUserGetLocalGroups")
)

// directories_member reports whether name, a user's DOMAIN\name, is in the
// local Administrators group, directly or through a group, as
// NetUserGetLocalGroups reports it on this computer; any failure is false.
func directories_member(name string) bool {
	user, err := windows.UTF16PtrFromString(name)
	if err != nil {
		return false
	}
	if directories_groups.Find() != nil {
		return false
	}
	const (
		level    = 0          // LOCALGROUP_USERS_INFO_0: the group's name
		indirect = 1          // LG_INCLUDE_INDIRECT
		maximum  = 0xFFFFFFFF // MAX_PREFERRED_LENGTH
	)
	var buffer *byte
	var read, total uint32
	status, _, _ := directories_groups.Call(0, uintptr(unsafe.Pointer(user)), level, indirect,
		uintptr(unsafe.Pointer(&buffer)), maximum, uintptr(unsafe.Pointer(&read)), uintptr(unsafe.Pointer(&total)))
	if buffer != nil {
		defer windows.NetApiBufferFree(buffer)
	}
	if status != 0 || buffer == nil {
		return false
	}
	for _, group := range unsafe.Slice((**uint16)(unsafe.Pointer(buffer)), read) {
		identity, _, _, err := windows.LookupSID("", windows.UTF16PtrToString(group))
		if err == nil && identity.String() == "S-1-5-32-544" {
			return true
		}
	}
	return false
}
