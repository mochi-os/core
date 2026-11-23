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
	"io"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"unsafe"

	"golang.org/x/sys/windows"
)

// directories_kernel and directories_mitigation are kernel32's
// SetProcessMitigationPolicy, looked up when first called.
var (
	directories_kernel     = windows.NewLazySystemDLL("kernel32.dll")
	directories_mitigation = directories_kernel.NewProc("SetProcessMitigationPolicy")
)

// directories_guard has Windows refuse, for the rest of this process, to
// follow a junction that an account other than an administrator made: the
// redirection trust mitigation, enforced. It runs first in main, before
// anything is opened, so a junction made from a handle the server's checks
// cannot see is not followed either. Windows before Windows 11 lacks the
// policy, and the call fails there, which changes nothing: the walk to each
// directory the server keeps refuses a junction on the way regardless.
func directories_guard() {
	const (
		policy  = 16 // ProcessRedirectionTrustPolicy in PROCESS_MITIGATION_POLICY, winnt.h
		enforce = 1  // EnforceRedirectionTrust, bit 0 of PROCESS_MITIGATION_REDIRECTION_TRUST_POLICY
	)
	if directories_mitigation.Find() != nil {
		debug("Windows has no SetProcessMitigationPolicy, so junctions other accounts made are not refused for this process")
		return
	}
	flags := uint32(enforce)
	if result, _, err := directories_mitigation.Call(policy, uintptr(unsafe.Pointer(&flags)), unsafe.Sizeof(flags)); result == 0 {
		debug("Windows did not enforce redirection trust for this process: %v", err)
	}
}

// directories_secure locks dir, the data or cache directory or one in the data
// directory, down to SYSTEM, Administrators, the account the server runs as
// and the account the installed Mochi service runs as (directories_descriptor).
//
// Every directory from the volume's root down to dir is opened through the one
// above it, as itself, and judged first (directories_walk), and a missing one
// is made by the server, so no account but a trusted one can put a junction
// anywhere on the way. dir is then refused when it or an entry directly in it
// is a reparse point, an entry in it is a file with other names, or any of
// them has an owner other than those (directories_check). The lock is set
// through the handle the walk opened and judged dir by, so it lands on that
// directory whatever has happened to its name since, and is not set again
// when dir already carries it.
//
// The lock replaces only what a DACL inherits: an entry another account made
// before it keeps the owner and entries of its own. So when the lock changes
// dir's DACL, the whole tree below is judged instead, before and after it
// (directories_tree). Later starts judge only the top level: below a locked
// directory only the accounts its DACL names, and any a trusted account has
// named on an entry since, can add anything.
//
// Nor does the lock take back a handle an account opened before it, since
// Windows checks access only when a handle is opened. So when dir's DACL grants
// an account it does not trust anything at all, the lock is a first lock
// (directories_first), and everything beneath dir is replaced by new objects
// made under the lock: each entry directly in dir is put aside under its name
// with directories_suffix (directories_aside) and moved into a new object of
// its own name (directories_recover), each file copied and each directory made
// again, so such a handle reaches only what the server leaves behind and
// deletes. Until that is done dir carries directories_unfinished's DACL,
// which the next start takes for a first lock again, so a replacement a crash
// interrupted is done again whole; directories_recover runs first on every
// start, and finishes the entry a crash interrupted. dir itself keeps its
// object, and is never empty once locked: directories_marker is made in it, so
// a handle to it from before the lock cannot make it a junction.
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
	handle, object, err := directories_walk(absolute, key, true, windows.WRITE_DAC|windows.FILE_LIST_DIRECTORY, trust)
	if err != nil {
		return false, err
	}
	defer windows.CloseHandle(handle)
	if !object.persistent {
		return false, nil
	}
	dacl, target, err := directories_parse(directories_descriptor(accounts...))
	if err != nil {
		return false, err
	}
	unfinished, _, err := directories_parse(directories_unfinished(accounts...))
	if err != nil {
		return false, err
	}
	locked := directories_locked(object, target)
	first := directories_first(object, trust.accounts)
	contents := directories_check
	if !locked {
		contents = directories_tree
	}
	if err := contents(handle, absolute, trust); err != nil {
		return false, err
	}
	switch {
	case first:
		err = directories_set(handle, absolute, unfinished)
	case !locked:
		err = directories_set(handle, absolute, dacl)
	}
	if err != nil {
		return false, err
	}
	if err := directories_keep(handle, absolute); err != nil {
		return false, err
	}
	again, err := directories_examine(handle, trust)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", absolute, err)
	}
	if err := directories_component(absolute, key, again, "", directories_object{}, trust.accounts); err != nil {
		return false, err
	}
	if err := directories_recover(handle, absolute, trust); err != nil {
		return false, err
	}
	if first {
		if err := directories_aside(handle, absolute); err != nil {
			return false, err
		}
		if err := directories_recover(handle, absolute, trust); err != nil {
			return false, err
		}
		if err := directories_set(handle, absolute, dacl); err != nil {
			return false, err
		}
	}
	if err := contents(handle, absolute, trust); err != nil {
		return false, err
	}
	return true, nil
}

// directories_parse reads descriptor, an SDDL string, into its DACL and what
// directories_rules reads of it.
func directories_parse(descriptor string) (*windows.ACL, []directories_rule, error) {
	parsed, err := windows.SecurityDescriptorFromString(descriptor)
	if err != nil {
		return nil, nil, fmt.Errorf("parse the directory security descriptor: %w", err)
	}
	dacl, _, err := parsed.DACL()
	if err != nil {
		return nil, nil, fmt.Errorf("read the directory DACL: %w", err)
	}
	rules, err := directories_rules(dacl)
	if err != nil {
		return nil, nil, fmt.Errorf("read the directory DACL: %w", err)
	}
	return dacl, rules, nil
}

// directories_set gives dir, open as handle, dacl, protected, through the
// handle; Windows passes what it lets be inherited to what is beneath.
func directories_set(handle windows.Handle, dir string, dacl *windows.ACL) error {
	err := windows.SetSecurityInfo(
		handle,
		windows.SE_FILE_OBJECT,
		windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION,
		nil, nil, dacl, nil,
	)
	if err != nil {
		return fmt.Errorf("set the DACL of %s: %w", dir, err)
	}
	return nil
}

// directories_hint is err, why directories_secure could not secure a
// directory, saying how to run the server when Windows denied it access.
func directories_hint(err error) error {
	return directories_denial(err, windows.ERROR_ACCESS_DENIED)
}

// directories_accounts is the accounts directories_descriptor names and
// directories_trusted accepts besides the well-known ones (directories_naming):
// the account the server runs as, read with its groups from this process's
// token, unless that is SYSTEM or an elevated administrator, and the account
// the installed Mochi service runs as, when that can be read.
func directories_accounts() ([]string, error) {
	token := windows.GetCurrentProcessToken()
	user, err := token.GetTokenUser()
	if err != nil {
		return nil, fmt.Errorf("read this server's account: %w", err)
	}
	groups, err := token.GetTokenGroups()
	if err != nil {
		return nil, fmt.Errorf("read this server's groups: %w", err)
	}
	var memberships []directories_membership
	for _, group := range groups.AllGroups() {
		memberships = append(memberships, directories_membership{identity: group.Sid.String(), attributes: group.Attributes})
	}
	return directories_naming(user.User.Sid.String(), memberships, directories_service()), nil
}

// ini_folder refuses the directory that holds path, mochi.conf at the
// installer's path, when directories_walk refuses the way to it: until it
// passes, nothing in it is opened by name.
func ini_folder(path string) error {
	accounts, err := directories_accounts()
	if err != nil {
		return err
	}
	_, _, handle, _, err := ini_walk(path, directories_trusting(accounts))
	if err != nil {
		return err
	}
	windows.CloseHandle(handle)
	return nil
}

// ini_check refuses path, a file the server reads its configuration from
// (mochi.conf at the installer's path, the default it is made from, or the
// file of certificates [files] domains names, and each certificate in it), as
// ini_judge does.
func ini_check(path string) error {
	return ini_judge(path, false)
}

// ini_secret refuses path, a private key a file [files] domains names, as
// ini_judge does, and also when another account may read it
// (directories_secret).
func ini_secret(path string) error {
	return ini_judge(path, true)
}

// ini_judge refuses path when directories_walk refuses the way to it or
// ini_refusal refuses what is read of it as itself through one handle, opened
// through the handle the walk judged its directory by, and, when secret is
// true, when directories_secret refuses it. A missing file is fs.ErrNotExist
// rather than nothing to refuse, so nothing is read from a path another
// account may fill between this check and the read.
func ini_judge(path string, secret bool) error {
	accounts, err := directories_accounts()
	if err != nil {
		return err
	}
	trust := directories_trusting(accounts)
	absolute, folder, handle, above, err := ini_walk(path, trust)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(handle)
	object, err := directories_read(handle, filepath.Base(absolute), trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if secret {
		if err := directories_secret(path, object, trust.accounts); err != nil {
			return err
		}
	}
	return ini_refusal(path, object, folder, above, trust.accounts)
}

// ini_walk applies directories_walk to the directory that holds path, and
// returns path made absolute, that directory, the handle the walk opened it
// by, for the caller to close, and what was read through it.
func ini_walk(path string, trust *directories_trust) (string, string, windows.Handle, directories_object, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", "", 0, directories_object{}, fmt.Errorf("resolve %s: %w", path, err)
	}
	folder := filepath.Dir(absolute)
	handle, above, err := directories_walk(folder, "", false, 0, trust)
	if err != nil {
		return "", "", 0, directories_object{}, err
	}
	return absolute, folder, handle, above, nil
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

// directories_reading is what every open of a directory or entry the checks
// judge asks for: READ_CONTROL for its owner and DACL, FILE_READ_ATTRIBUTES for
// its attributes. Neither is subject to sharing, so an open database does not
// stop it.
const directories_reading = windows.READ_CONTROL | windows.FILE_READ_ATTRIBUTES

// directories_replacing is what a first lock opens an entry it replaces with:
// what it is judged by, FILE_READ_DATA to copy a file or list a directory, and
// DELETE.
const directories_replacing = directories_reading | windows.FILE_READ_DATA | windows.DELETE

// directories_walk opens path, an absolute directory, through a handle with
// READ_CONTROL, FILE_READ_ATTRIBUTES and access, once every directory from its
// volume's root down to it has passed directories_component, the root opened
// as itself through the \\?\ form of its name (directories_volume) and each
// directory below through the handle of the one above it, which stays open
// until its child has passed; it returns that handle, for the caller to close,
// and what was read through it. When the root is not the root of a volume or
// a share, a substituted drive's or a mapped one's, the walk starts again from
// the root Windows names for it (directories_beneath). When create is true a
// missing directory is made, by the server and only in one that has passed,
// through that one's handle; the one it was made in is judged again, and the
// new one as one that was there would be: it inherits its parent's entries.
// key is the [directories] setting path comes from, for a refusal, empty for
// mochi.conf's directory.
func directories_walk(path, key string, create bool, access uint32, trust *directories_trust) (windows.Handle, directories_object, error) {
	long, plain, names, err := directories_volume(path)
	if err != nil {
		return 0, directories_object{}, err
	}
	handle, err := directories_root(long, plain, names, access)
	if err != nil {
		return 0, directories_object{}, err
	}
	final, err := directories_final(handle)
	if err != nil {
		windows.CloseHandle(handle)
		return 0, directories_object{}, fmt.Errorf("read %s: %w", plain, err)
	}
	if beneath := directories_beneath(long, final, names); beneath != "" {
		windows.CloseHandle(handle)
		substituted := plain
		if long, plain, names, err = directories_volume(beneath); err != nil {
			return 0, directories_object{}, fmt.Errorf("%s leads to %s: %w", substituted, beneath, err)
		}
		if handle, err = directories_root(long, plain, names, access); err != nil {
			return 0, directories_object{}, err
		}
		if final, err = directories_final(handle); err != nil {
			windows.CloseHandle(handle)
			return 0, directories_object{}, fmt.Errorf("read %s: %w", plain, err)
		}
		if directories_beneath(long, final, nil) != "" {
			windows.CloseHandle(handle)
			return 0, directories_object{}, fmt.Errorf("%s, which %s leads to, is not the root of a volume or a share: Windows names it %s", plain, substituted, final)
		}
	}
	object, err := directories_examine(handle, trust)
	if err != nil {
		windows.CloseHandle(handle)
		return 0, directories_object{}, fmt.Errorf("read %s: %w", plain, err)
	}
	if err := directories_component(plain, key, object, "", directories_object{}, trust.accounts); err != nil {
		windows.CloseHandle(handle)
		return 0, directories_object{}, err
	}
	current, parent, above := plain, "", directories_object{}
	for index, name := range names {
		child := plain + strings.Join(names[:index+1], `\`)
		rights := uint32(directories_reading)
		if index == len(names)-1 {
			rights |= access
		}
		next, err := directories_relative(handle, name, rights, windows.FILE_OPEN, 0)
		made := false
		if create && errors.Is(err, fs.ErrNotExist) {
			next, made, err = directories_make(handle, name, rights)
		}
		if err != nil {
			windows.CloseHandle(handle)
			return 0, directories_object{}, fmt.Errorf("read %s: %w", child, err)
		}
		if made {
			again, err := directories_examine(handle, trust)
			if err != nil {
				err = fmt.Errorf("read %s: %w", current, err)
			} else {
				object = again
				err = directories_component(current, key, object, parent, above, trust.accounts)
			}
			if err != nil {
				windows.CloseHandle(next)
				windows.CloseHandle(handle)
				return 0, directories_object{}, err
			}
		}
		below, err := directories_examine(next, trust)
		if err != nil {
			err = fmt.Errorf("read %s: %w", child, err)
		} else {
			err = directories_component(child, key, below, current, object, trust.accounts)
		}
		windows.CloseHandle(handle)
		if err != nil {
			windows.CloseHandle(next)
			return 0, directories_object{}, err
		}
		parent, above = current, object
		current, object, handle = child, below, next
	}
	return handle, object, nil
}

// directories_root opens long, the \\?\ form of the root of plain's volume or
// share, as itself, with access too when names, the directories below it to
// walk, are none.
func directories_root(long, plain string, names []string, access uint32) (windows.Handle, error) {
	rights := uint32(directories_reading)
	if len(names) == 0 {
		rights |= access
	}
	handle, err := directories_open(long, rights)
	if err != nil {
		return 0, fmt.Errorf("read %s: %w", plain, err)
	}
	return handle, nil
}

// directories_final is the name Windows gives what handle has open, in its
// \\?\ form: by drive letter, or by volume GUID for a volume with none.
func directories_final(handle windows.Handle) (string, error) {
	const (
		letter = 0x0 // VOLUME_NAME_DOS, winbase.h
		volume = 0x1 // VOLUME_NAME_GUID
	)
	buffer := make([]uint16, windows.MAX_LONG_PATH)
	var err error
	for _, flags := range []uint32{letter, volume} {
		var length uint32
		length, err = windows.GetFinalPathNameByHandle(handle, &buffer[0], uint32(len(buffer)), flags)
		if err == nil && length > 0 && int(length) < len(buffer) {
			return windows.UTF16ToString(buffer[:length]), nil
		}
		if err == nil {
			err = fmt.Errorf("its name is %d characters long", length)
		}
	}
	return "", err
}

// directories_check refuses dir, a directory directories_walk has passed and
// opened as handle, when an entry directly in it is one directories_entry
// refuses. Each is listed through handle and read as itself through a handle
// opened relative to it (directories_read).
func directories_check(handle windows.Handle, dir string, trust *directories_trust) error {
	listed, err := directories_list(handle, dir)
	if err != nil {
		return err
	}
	for _, entry := range listed {
		path := directories_join(dir, entry.name)
		object, err := directories_read(handle, entry.name, trust)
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

// directories_tree refuses dir, a directory about to be locked, or just
// locked, for the first time or with other accounts, and open as handle, when
// anything at any depth below it is one directories_entry or
// directories_explicit refuses. Each directory is listed through its handle,
// and each entry opened as itself relative to it; a reparse point is refused,
// never followed.
func directories_tree(handle windows.Handle, dir string, trust *directories_trust) error {
	listed, err := directories_list(handle, dir)
	if err != nil {
		return err
	}
	for _, entry := range listed {
		path := directories_join(dir, entry.name)
		listable := entry.attributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && entry.attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0
		access := uint32(directories_reading)
		if listable {
			access |= windows.FILE_LIST_DIRECTORY
		}
		child, err := directories_relative(handle, entry.name, access, windows.FILE_OPEN, 0)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since it was listed: nothing to refuse
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", path, err)
		}
		err = directories_branch(child, path, listable, trust)
		windows.CloseHandle(child)
		if err != nil {
			return err
		}
	}
	return nil
}

// directories_branch applies directories_tree's refusals to path, open as
// handle, and, when it is a directory, to what is below it. listable is
// whether its listing called it a directory, and so whether handle may list
// it: one listed as anything else that is a directory now was replaced while
// it was examined.
func directories_branch(handle windows.Handle, path string, listable bool, trust *directories_trust) error {
	object, err := directories_examine(handle, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if err := directories_entry(path, object, trust.accounts); err != nil {
		return err
	}
	if err := directories_explicit(path, object, trust.accounts); err != nil {
		return err
	}
	if !object.directory() {
		return nil
	}
	if !listable {
		return fmt.Errorf("%s was replaced while it was examined; start Mochi again", path)
	}
	return directories_tree(handle, path, trust)
}

// directories_keep makes directories_marker directly in dir, open as handle,
// when it is missing, so dir is not empty.
func directories_keep(handle windows.Handle, dir string) error {
	marker, err := directories_relative(handle, directories_marker, windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN_IF, 0)
	if err != nil {
		return fmt.Errorf("create %s: %w", directories_join(dir, directories_marker), err)
	}
	windows.CloseHandle(marker)
	return nil
}

// directories_aside renames each entry directly in dir, open as handle, to its
// name with directories_suffix, for directories_recover to replace, once dir
// carries directories_unfinished's DACL: after the lock, no other account can
// make an entry there under the name an entry leaves. An entry that carries
// the suffix already is left for directories_recover; one whose name with the
// suffix is taken is refused.
func directories_aside(handle windows.Handle, dir string) error {
	listed, err := directories_list(handle, dir)
	if err != nil {
		return err
	}
	for _, entry := range listed {
		if strings.HasSuffix(entry.name, directories_suffix) {
			continue
		}
		path := directories_join(dir, entry.name)
		old, err := directories_relative(handle, entry.name, windows.DELETE|windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since it was listed
		}
		if err == nil {
			err = directories_rename(old, handle, entry.name+directories_suffix)
			windows.CloseHandle(old)
		}
		if errors.Is(err, fs.ErrExist) {
			return fmt.Errorf("%s and %s are both there; remove the one Mochi did not make, then start Mochi", path, path+directories_suffix)
		}
		if err != nil {
			return directories_failure(path, "rename", err)
		}
	}
	return nil
}

// directories_recover moves each entry directly in dir, open as handle, that
// carries directories_suffix into a new object under its name without it, in
// dir, and deletes it (directories_move): the rest of a first lock, and at
// every start, before anything is put aside, what a crash left of one. Moving
// copies each file before deleting it, never keeping both, so it can be
// interrupted at any point and run again.
func directories_recover(handle windows.Handle, dir string, trust *directories_trust) error {
	listed, err := directories_list(handle, dir)
	if err != nil {
		return err
	}
	for _, entry := range listed {
		original, found := strings.CutSuffix(entry.name, directories_suffix)
		if !found || original == "" {
			continue
		}
		if err := directories_move(handle, entry.name, directories_join(dir, entry.name), handle, original, directories_join(dir, original), trust); err != nil {
			return err
		}
	}
	return nil
}

// directories_move replaces name, at path in from, a directory handle, with a
// new object named again in into, at destination, and deletes it, every handle
// opened relative to the one above. A file is copied, with its times and
// attributes. A directory is made again, and what it holds moved into the new
// one the same way, depth first. A reparse point, which only a handle from
// before the first lock could have made, of an empty directory, since the
// tree was judged, is deleted as itself, never followed, and an empty
// directory made in its place when it was one. Anything else is refused as
// directories_entry and directories_explicit refuse it, so what another
// account made is never given the server's ownership by a copy. An entry
// already gone is nothing to move.
func directories_move(from windows.Handle, name, path string, into windows.Handle, again, destination string, trust *directories_trust) error {
	old, err := directories_relative(from, name, directories_replacing, windows.FILE_OPEN, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return directories_failure(path, "open", err)
	}
	defer windows.CloseHandle(old)
	object, err := directories_examine(old, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if object.reparse() {
		if err := directories_remove(old); err != nil {
			return directories_failure(path, "delete", err)
		}
		if !object.directory() {
			return nil
		}
		fresh, err := directories_fresh(into, again, destination, trust)
		if err != nil {
			return err
		}
		windows.CloseHandle(fresh)
		return nil
	}
	if err := directories_entry(path, object, trust.accounts); err != nil {
		return err
	}
	if err := directories_explicit(path, object, trust.accounts); err != nil {
		return err
	}
	if object.directory() {
		fresh, err := directories_fresh(into, again, destination, trust)
		if err != nil {
			return err
		}
		defer windows.CloseHandle(fresh)
		listed, err := directories_list(old, path)
		if err != nil {
			return err
		}
		for _, entry := range listed {
			if err := directories_move(old, entry.name, directories_join(path, entry.name), fresh, entry.name, directories_join(destination, entry.name), trust); err != nil {
				return err
			}
		}
	} else if err := directories_copy(old, path, into, again, destination); err != nil {
		return err
	}
	if err := directories_remove(old); err != nil {
		return directories_failure(path, "delete", err)
	}
	return nil
}

// directories_fresh makes name, a directory, in into, at path, where it
// inherits the lock, and returns its handle for the caller to close. One there
// already, which an interrupted replacement made, is opened as found, and must
// be a directory directories_entry and directories_explicit accept.
func directories_fresh(into windows.Handle, name, path string, trust *directories_trust) (windows.Handle, error) {
	handle, made, err := directories_make(into, name, directories_reading)
	if err != nil {
		return 0, fmt.Errorf("create %s: %w", path, err)
	}
	if made {
		return handle, nil
	}
	object, err := directories_examine(handle, trust)
	if err != nil {
		err = fmt.Errorf("read %s: %w", path, err)
	} else if err = directories_entry(path, object, trust.accounts); err == nil {
		if err = directories_explicit(path, object, trust.accounts); err == nil && !object.directory() {
			err = fmt.Errorf("%s is not a directory, so what is to be moved into it cannot be; remove it", path)
		}
	}
	if err != nil {
		windows.CloseHandle(handle)
		return 0, err
	}
	return handle, nil
}

// directories_copy copies old, the file at path, to a new file named name in
// into, at destination, with old's times and attributes, and flushes it. A
// file there already is a copy an interrupted replacement made, not known to
// be whole: it is deleted and copied again.
func directories_copy(old windows.Handle, path string, into windows.Handle, name, destination string) error {
	fresh, err := directories_relative(into, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	if errors.Is(err, fs.ErrExist) {
		if err := directories_stale(into, name, destination); err != nil {
			return err
		}
		fresh, err = directories_relative(into, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	}
	if err != nil {
		return fmt.Errorf("create %s: %w", destination, err)
	}
	defer windows.CloseHandle(fresh)
	buffer := make([]byte, 1<<16)
	for {
		var read uint32
		if err := windows.ReadFile(old, buffer, &read, nil); err != nil {
			return directories_failure(path, "read", err)
		}
		if read == 0 {
			break
		}
		for written := uint32(0); written < read; {
			var count uint32
			if err := windows.WriteFile(fresh, buffer[written:read], &count, nil); err != nil {
				return fmt.Errorf("write %s: %w", destination, err)
			}
			if count == 0 {
				return fmt.Errorf("write %s: %w", destination, io.ErrShortWrite)
			}
			written += count
		}
	}
	var basic directories_basic
	if err := windows.GetFileInformationByHandleEx(old, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&basic)), uint32(unsafe.Sizeof(basic))); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	basic.attributes = directories_settable(basic.attributes)
	if err := windows.SetFileInformationByHandle(fresh, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&basic)), uint32(unsafe.Sizeof(basic))); err != nil {
		return fmt.Errorf("set the times and attributes of %s: %w", destination, err)
	}
	if err := windows.FlushFileBuffers(fresh); err != nil {
		return fmt.Errorf("flush %s: %w", destination, err)
	}
	return nil
}

// directories_stale deletes name, at destination in into, a file an
// interrupted copy left; a directory there is refused.
func directories_stale(into windows.Handle, name, destination string) error {
	stale, err := directories_relative(into, name, windows.DELETE|windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)
	if err != nil {
		return directories_failure(destination, "open", err)
	}
	defer windows.CloseHandle(stale)
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(stale, &information); err != nil {
		return fmt.Errorf("read %s: %w", destination, err)
	}
	if information.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return fmt.Errorf("%s is a directory, so a file cannot be moved there; remove it", destination)
	}
	if err := directories_remove(stale); err != nil {
		return directories_failure(destination, "delete", err)
	}
	return nil
}

// directories_failure is err, why path could not be opened, renamed, read or
// deleted (doing) to replace it, as a refusal: directories_occupied when
// Windows found it shared, locked or denied.
func directories_failure(path, doing string, err error) error {
	if errors.Is(err, windows.ERROR_SHARING_VIOLATION) || errors.Is(err, windows.ERROR_LOCK_VIOLATION) || errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		return directories_occupied(path, err)
	}
	return fmt.Errorf("%s %s: %w", doing, path, err)
}

// directories_basic is FILE_BASIC_INFO: a file's four times and its
// attributes.
type directories_basic struct {
	creation   int64
	access     int64
	write      int64
	change     int64
	attributes uint32
	_          uint32
}

// directories_join is name, an entry in dir, appended to dir as Windows names
// it, with nothing in name cleaned away.
func directories_join(dir, name string) string {
	return strings.TrimSuffix(dir, `\`) + `\` + name
}

// directories_open opens path, named in its \\?\ form, as itself: a reparse
// point there is opened rather than followed, the opens of others are not held
// off, and a named pipe that something on the way sends the open to sees this
// server's account only to identify it, never to act as it. Only a volume's
// or a share's root is opened by name; everything below it is opened through
// the handle of the directory it is in (directories_relative). A missing path
// is fs.ErrNotExist.
func directories_open(path string, access uint32) (windows.Handle, error) {
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		return 0, err
	}
	return windows.CreateFile(name, access,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING,
		windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT|windows.SECURITY_SQOS_PRESENT|windows.SECURITY_IDENTIFICATION, 0)
}

// directories_relative opens name, one entry of the directory parent has open,
// through parent itself: whatever has become of the directory's name, the
// entry is looked up in that directory. It is opened as itself, as
// directories_open opens a root, for access and synchronous use, its name
// compared without regard to case. disposition is FILE_OPEN, FILE_CREATE or
// FILE_OPEN_IF, and options adds FILE_DIRECTORY_FILE or
// FILE_NON_DIRECTORY_FILE where one is required. A name that is not one
// component (directories_single) is refused before anything is opened, a
// missing entry is fs.ErrNotExist and one FILE_CREATE finds is fs.ErrExist.
func directories_relative(parent windows.Handle, name string, access, disposition, options uint32) (windows.Handle, error) {
	if err := directories_single(name); err != nil {
		return 0, err
	}
	unicode, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return 0, err
	}
	quality := windows.SECURITY_QUALITY_OF_SERVICE{ImpersonationLevel: windows.SecurityIdentification}
	quality.Length = uint32(unsafe.Sizeof(quality))
	attributes := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: unicode, Attributes: windows.OBJ_CASE_INSENSITIVE, SecurityQoS: &quality}
	attributes.Length = uint32(unsafe.Sizeof(attributes))
	var handle windows.Handle
	var block windows.IO_STATUS_BLOCK
	err = windows.NtCreateFile(&handle, access|windows.SYNCHRONIZE, &attributes, &block, nil, windows.FILE_ATTRIBUTE_NORMAL,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, disposition,
		options|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_OPEN_FOR_BACKUP_INTENT|windows.FILE_SYNCHRONOUS_IO_NONALERT, 0, 0)
	if status, ok := err.(windows.NTStatus); ok {
		return 0, status.Errno()
	}
	if err != nil {
		return 0, err
	}
	return handle, nil
}

// directories_make makes name, a directory, in the directory parent has open,
// and returns a handle to it with access, and true. One another process made
// first is opened as found, and judged as that, and false.
func directories_make(parent windows.Handle, name string, access uint32) (windows.Handle, bool, error) {
	handle, err := directories_relative(parent, name, access, windows.FILE_CREATE, windows.FILE_DIRECTORY_FILE)
	if errors.Is(err, fs.ErrExist) {
		handle, err = directories_relative(parent, name, access, windows.FILE_OPEN, 0)
		return handle, false, err
	}
	return handle, err == nil, err
}

// directories_renaming is FILE_RENAME_INFORMATION, laid out as Windows lays it
// out on a 64-bit build: the flags (ReplaceIfExists) at 0, RootDirectory at 8,
// FileNameLength at 16, and the name from 20.
type directories_renaming struct {
	flags  uint32
	root   windows.Handle
	length uint32
	name   [1]uint16
}

// directories_rename gives what handle, opened with DELETE, has open the name
// name in the directory parent has open, never replacing an entry there
// (fs.ErrExist). It asks NtSetInformationFile, which takes name relative to
// parent; SetFileInformationByHandle may take it relative to the process's
// current directory instead.
func directories_rename(handle, parent windows.Handle, name string) error {
	if err := directories_single(name); err != nil {
		return err
	}
	units, err := windows.UTF16FromString(name)
	if err != nil {
		return err
	}
	units = units[:len(units)-1]
	offset := unsafe.Offsetof(directories_renaming{}.name)
	size := offset + 2*uintptr(len(units))
	buffer := make([]uint64, (size+7)/8)
	renaming := (*directories_renaming)(unsafe.Pointer(&buffer[0]))
	renaming.root = parent
	renaming.length = uint32(2 * len(units))
	copy(unsafe.Slice((*uint16)(unsafe.Add(unsafe.Pointer(renaming), offset)), len(units)), units)
	var block windows.IO_STATUS_BLOCK
	err = windows.NtSetInformationFile(handle, &block, (*byte)(unsafe.Pointer(renaming)), uint32(size), windows.FileRenameInformation)
	if status, ok := err.(windows.NTStatus); ok {
		return status.Errno()
	}
	return err
}

// directories_reopen is kernel32's ReOpenFile, which x/sys lacks.
var directories_reopen = directories_kernel.NewProc("ReOpenFile")

// directories_remove deletes what handle, opened with DELETE and
// FILE_READ_ATTRIBUTES, has open, as itself: a reparse point, not what it
// leads to. Its name goes at once, though another process holds it open, and
// a read-only one goes too. Where Windows or the file system lacks those
// semantics, the read-only attribute is cleared, through a handle reopened
// from this one for that alone, and it goes once the last handle to it is
// closed.
func directories_remove(handle windows.Handle) error {
	flags := uint32(windows.FILE_DISPOSITION_DELETE | windows.FILE_DISPOSITION_POSIX_SEMANTICS | windows.FILE_DISPOSITION_IGNORE_READONLY_ATTRIBUTE)
	err := windows.SetFileInformationByHandle(handle, windows.FileDispositionInfoEx, (*byte)(unsafe.Pointer(&flags)), uint32(unsafe.Sizeof(flags)))
	if !errors.Is(err, windows.ERROR_INVALID_PARAMETER) && !errors.Is(err, windows.ERROR_NOT_SUPPORTED) && !errors.Is(err, windows.ERROR_INVALID_FUNCTION) {
		return err
	}
	var basic directories_basic
	if err := windows.GetFileInformationByHandleEx(handle, windows.FileBasicInfo, (*byte)(unsafe.Pointer(&basic)), uint32(unsafe.Sizeof(basic))); err != nil {
		return err
	}
	if basic.attributes&windows.FILE_ATTRIBUTE_READONLY != 0 {
		if err := directories_reopen.Find(); err != nil {
			return err
		}
		writer, _, err := directories_reopen.Call(uintptr(handle), windows.FILE_WRITE_ATTRIBUTES,
			windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
			windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT)
		if windows.Handle(writer) == windows.InvalidHandle {
			return err
		}
		cleared := directories_basic{attributes: basic.attributes &^ windows.FILE_ATTRIBUTE_READONLY}
		if cleared.attributes == 0 {
			cleared.attributes = windows.FILE_ATTRIBUTE_NORMAL
		}
		err = windows.SetFileInformationByHandle(windows.Handle(writer), windows.FileBasicInfo, (*byte)(unsafe.Pointer(&cleared)), uint32(unsafe.Sizeof(cleared)))
		windows.CloseHandle(windows.Handle(writer))
		if err != nil {
			return err
		}
	}
	remove := byte(1)
	return windows.SetFileInformationByHandle(handle, windows.FileDispositionInfo, &remove, 1)
}

// directories_list lists what handle, a directory open with
// FILE_LIST_DIRECTORY, path, holds, through the handle itself rather than by
// name (directories_listing).
func directories_list(handle windows.Handle, path string) ([]directories_listed, error) {
	buffer := make([]uint64, 8192) // 64 KiB, aligned as the entries need
	data := unsafe.Slice((*byte)(unsafe.Pointer(&buffer[0])), len(buffer)*8)
	listed := []directories_listed{}
	class := uint32(windows.FileFullDirectoryRestartInfo)
	for {
		err := windows.GetFileInformationByHandleEx(handle, class, &data[0], uint32(len(data)))
		if errors.Is(err, windows.ERROR_NO_MORE_FILES) {
			return listed, nil
		}
		if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) && class == windows.FileFullDirectoryRestartInfo {
			return listed, nil // an empty volume root, which lists not even . and ..
		}
		if err != nil {
			return nil, fmt.Errorf("list %s: %w", path, err)
		}
		entries, valid := directories_listing(data)
		if !valid {
			return nil, fmt.Errorf("list %s: the listing is malformed", path)
		}
		listed = append(listed, entries...)
		class = windows.FileFullDirectoryInfo
	}
}

// directories_read applies directories_examine to name, an entry of the
// directory parent has open, through a handle of its own opened relative to
// parent (directories_relative).
func directories_read(parent windows.Handle, name string, trust *directories_trust) (directories_object, error) {
	handle, err := directories_relative(parent, name, directories_reading, windows.FILE_OPEN, 0)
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
// directories_trusted accepts, and the names of the SIDs it has looked up.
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

// lookup is the name of identity, a SID, for a refusal to name, empty when it
// does not resolve. Resolving a domain account can ask a domain controller,
// so only a SID that is not trusted is looked up, and each only once.
func (trust *directories_trust) lookup(identity string) string {
	if name, found := trust.names[identity]; found {
		return name
	}
	name := ""
	if parsed, err := windows.StringToSid(identity); err == nil {
		if account, domain, _, err := parsed.LookupAccount(""); err == nil {
			name = account
			if domain != "" {
				name = domain + `\` + account
			}
		}
	}
	trust.names[identity] = name
	return name
}
