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
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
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
// contents says what a first lock does with what is beneath dir: the cache's
// is cleared, the data directory's carried into a new directory, and that of
// a directory within the data directory left as it is (directories_contents).
// A lock asked to stop meanwhile ends at the next step it can stop at, which
// a later start finishes (directories_stopped).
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
// counterpart of the service's UMask=0077 and the 0710 data and 0700 cache
// directories the Linux and macOS packages lay.
func directories_secure(dir string, contents directories_contents) (bool, error) {
	if dir == "" {
		return true, nil
	}
	accounts, trust, err := directories_present()
	if err != nil {
		return false, err
	}
	return directories_lock(dir, contents, accounts, trust)
}

// directories_lock is directories_secure for accounts, the accounts the lock
// names, and trust, what its checks trust.
//
// Every directory from the volume's root down to the one holding dir is opened
// through the one above it, as itself, and judged first (directories_reach),
// and a missing one is made by the server, so no account but a trusted one can
// put a junction anywhere on the way; a volume's or a share's root is refused.
// dir is opened through the handle of the directory holding it, kept open, and
// judged (directories_summit); so, before anything is changed, are a directory
// Windows keeps for itself or its users (directories_system), and a cache that
// is or holds the data directory or mochi.conf's (directories_overlap). It is
// then locked, made locked, or replaced (directories_settle), always through
// handles, so the lock lands on the object judged whatever has happened to its
// name since; and the walk to it is made again, and must reach what was locked
// (directories_same).
func directories_lock(dir string, contents directories_contents, accounts []string, trust *directories_trust) (bool, error) {
	protected, err := directories_fasten(dir, contents, accounts, trust)
	// What the server moved out refuses the start, named all at once, with
	// whatever else refused it; the next start goes ahead without it.
	if errors.Is(err, directories_evicted) && len(trust.moved) > 0 {
		err = nil
	}
	err = directories_announced(err, trust)
	trust.release()
	return protected, err
}

// directories_fasten is directories_lock, but for naming what it moved out.
func directories_fasten(dir string, contents directories_contents, accounts []string, trust *directories_trust) (bool, error) {
	absolute, err := filepath.Abs(dir)
	if err != nil {
		return false, fmt.Errorf("resolve %s: %w", dir, err)
	}
	key := directories_key(dir)
	// What is not the server's is moved out beside the data or cache
	// directory, the data directory for a directory within it.
	trust.kept = absolute
	if contents == directories_within && data_dir != "" {
		if data, err := filepath.Abs(data_dir); err == nil {
			trust.kept = data
		}
	}
	way, err := directories_reach(absolute, key, true, false, 0, trust)
	if err != nil {
		return false, err
	}
	defer windows.CloseHandle(way.handle)
	if !way.object.persistent {
		return false, directories_unlockable(way, absolute, key, trust)
	}
	// Moves an earlier start made beside it but stopped before it named are
	// named with this start's.
	if contents != directories_within {
		directories_recall(way.handle, way.path, way.name, trust)
	}
	top, object, found, err := directories_summit(way, absolute, key, contents, trust)
	if err != nil {
		return false, err
	}
	if found {
		err = directories_system(top, absolute, key)
		if err == nil && contents == directories_clear {
			err = directories_overlap(top, absolute, trust)
		}
		if err != nil {
			windows.CloseHandle(top)
			return false, err
		}
	}
	top, err = directories_settle(way, top, object, found, absolute, key, contents, accounts, trust)
	if err != nil {
		return false, err
	}
	defer windows.CloseHandle(top)
	return true, directories_same(top, absolute, key, trust)
}

// directories_securing is what dir is opened with to be locked: what it is
// judged by, FILE_LIST_DIRECTORY and WRITE_DAC. DELETE, which a rename needs,
// is asked for only when the directory is to be replaced (directories_swap),
// since a process that holds it open without sharing deletion would
// otherwise stop every start.
const directories_securing = directories_reading | windows.FILE_LIST_DIRECTORY | windows.WRITE_DAC

// directories_unlockable opens dir, named way.name in the directory way has
// open, or makes it when it is missing, on a volume that keeps no access
// control lists, and judges it as directories_locking does: there nothing is
// locked, but a junction is still refused.
func directories_unlockable(way directories_way, dir, key string, trust *directories_trust) error {
	handle, _, err := directories_make(way.handle, way.name, directories_reading, directories_sharing, nil)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	defer windows.CloseHandle(handle)
	object, err := directories_examine(handle, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	return directories_locking(dir, key, object, way.path, way.object, trust.accounts, trust.owners)
}

// directories_refused is the refusal for dir, the directory the server keeps,
// named way.name in the directory way has open, when Windows denies the server
// opening it, err, judged by what the listing of the directory holding it
// says it is, never through it: a junction or link, which the account that
// made it may replace with another, is refused naming no command
// (directories_replaceable); anything else may hold what the server keeps,
// and is never removed: a server run as an account every lock grants full
// control moves it out whole itself, since Mochi did not lock it, so the
// next start makes a new one locked (directories_evict), but only from the
// server's own default path (directories_default), since what it holds
// cannot be read to tell it from another account's own directory a setting
// names by mistake, and never when it is or holds what Windows or another
// program keeps (directories_spared); any other server is told to run as
// one (directories_unreached).
func directories_refused(way directories_way, dir, key string, contents directories_contents, err error, trust *directories_trust) error {
	if attributes, listed := directories_attributes(way.handle, way.name, dir); listed && attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		return directories_replaceable(dir, key)
	}
	if !trust.elevated {
		return directories_unreached(dir, err)
	}
	alien := &directories_alien{path: dir, reason: directories_denied(err), restore: true}
	if err := directories_spared(way, 0, dir, key, contents, trust); err != nil {
		return err
	}
	if !directories_default(dir, key) {
		return directories_unmovable(alien, key)
	}
	top, opened := directories_relative(way.handle, way.name, directories_relocating, windows.FILE_OPEN, 0)
	if opened != nil {
		return directories_unmoved(alien, opened, directories_held(opened), directories_forbidden(opened))
	}
	defer windows.CloseHandle(top)
	return directories_evict(top, way.name, alien, trust)
}

// directories_spared refuses dir, the directory the [directories] setting key
// names, way.name in the directory way has open, before it is moved out,
// which would take a directory from Windows or another program: one Windows
// keeps for itself or its users, or Mochi's in Program Files
// (directories_reserved), and a cache that is or holds the data directory or
// mochi.conf's (directories_overlapping). It is judged by the final name
// Windows gives what top has open, or, with top 0, what an open asking only
// for FILE_READ_ATTRIBUTES, which the directory holding it grants, reaches,
// or, when even that is refused, the final name of the directory holding it
// with way.name.
func directories_spared(way directories_way, top windows.Handle, dir, key string, contents directories_contents, trust *directories_trust) error {
	if top == 0 {
		node, err := directories_relative(way.handle, way.name, windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)
		if err == nil {
			defer windows.CloseHandle(node)
			top = node
		}
	}
	final, err := "", error(nil)
	if top != 0 {
		final, err = directories_final(top)
	} else if final, err = directories_final(way.handle); err == nil {
		final = directories_join(final, way.name)
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	if err := directories_reserved(dir, key, final, directories_known()); err != nil {
		return err
	}
	if contents == directories_clear {
		return directories_covers(dir, final, trust)
	}
	return nil
}

// directories_default reports whether dir is the directory the [directories]
// setting key names when mochi.conf does not set it, under %ProgramData%,
// which no setting names by mistake: the installed layout's own.
func directories_default(dir, key string) bool {
	if key != "data" && key != "cache" {
		return false
	}
	shared, err := windows.KnownFolderPath(windows.FOLDERID_ProgramData, 0)
	if err != nil {
		return false
	}
	own, err := directories_long(filepath.Join(shared, "Mochi", key))
	if err != nil {
		return false
	}
	given, err := directories_long(dir)
	return err == nil && strings.EqualFold(own, given)
}

// directories_movable reports whether dir, the directory the [directories]
// setting key names, open as top, refused as another account's, may be moved
// out: a setting may name another account's own directory by mistake,
// holding its documents, so only one at the server's own default path
// (directories_default), or one holding nothing but names the server writes
// there (directories_written), listed through top, is. One that cannot be
// listed cannot be known to be either, and is not.
func directories_movable(top windows.Handle, dir, key string) bool {
	if directories_default(dir, key) {
		return true
	}
	listed, err := directories_list(top, dir)
	if err != nil {
		return false
	}
	for _, entry := range listed {
		if !directories_written(key, entry.name) {
			return false
		}
	}
	return true
}

// directories_watch takes Ctrl+C in a console, and Ctrl+Break, while the
// directories are locked: the first ends the lock at its next step
// (directories_stopping), as a service's stop does, and gives the signal back
// to Windows, so a second ends the process at once, as it would have. Its
// answer, called once the directories are locked, stops the watch, gives the
// signals back, and reports whether one was taken.
func directories_watch() func() bool {
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	ended, watched := make(chan struct{}), make(chan struct{})
	taken := false
	go func() {
		defer close(watched)
		select {
		case <-interrupts:
			taken = true
			directories_stopping.Store(true)
			signal.Stop(interrupts)
		case <-ended:
		}
	}()
	return func() bool {
		close(ended)
		<-watched
		signal.Stop(interrupts)
		return taken
	}
}

// directories_evicted is what a judgement of the directory the server keeps
// answers once it has moved that directory out (directories_evict): the
// start is refused naming what it moved (directories_lock), and the next one
// makes a new directory, locked.
var directories_evicted = errors.New("the directory the server keeps was moved out")

// directories_evict moves out top, the directory the server keeps, open with
// DELETE, named name, refused as alien, into a directory of its own beside it
// (directories_expel), answering directories_evicted, or why it could not.
// The move, the last expel recorded, is marked as the directory itself, so
// the refusal says the next start makes it again (directories_recovering).
func directories_evict(top windows.Handle, name string, alien *directories_alien, trust *directories_trust) error {
	if err := directories_expel(top, name, alien, trust); err != nil {
		return err
	}
	trust.moved[len(trust.moved)-1].top = true
	directories_inscribe(trust.places[len(trust.places)-1], name, trust.moved[len(trust.moved)-1])
	return directories_evicted
}

// directories_summit opens dir, named way.name in the directory way has open,
// relative to it, as itself, with directories_securing, and judges it
// (directories_topmost, saying whether contents has a first lock replace
// it); found is false, and nothing opened, when it is missing.
func directories_summit(way directories_way, dir, key string, contents directories_contents, trust *directories_trust) (windows.Handle, directories_object, bool, error) {
	top, err := directories_relative(way.handle, way.name, directories_securing, windows.FILE_OPEN, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, directories_object{}, false, nil
	}
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		return 0, directories_object{}, false, directories_refused(way, dir, key, contents, err, trust)
	}
	if err != nil {
		return 0, directories_object{}, false, directories_opening(dir, err)
	}
	object, err := directories_examine(top, trust)
	if err != nil {
		err = fmt.Errorf("read %s: %w", dir, err)
	} else {
		err = directories_topmost(dir, key, object, way.path, way.object, contents != directories_within, trust.accounts, trust.owners)
	}
	// One another account made is never taken as the server's: it is moved
	// out whole, claimed as the object judged, so the next start makes a new
	// one locked, when it may be moved at all.
	var usurper *directories_usurper
	if errors.As(err, &usurper) && usurper.path == dir {
		err = directories_displace(way, top, dir, key, contents, usurper, trust)
	}
	if err != nil {
		windows.CloseHandle(top)
		return 0, directories_object{}, false, err
	}
	return top, object, true, nil
}

// directories_displace moves out dir, the directory the server keeps, named
// way.name in the directory way has open, open as top, which usurper says
// another account made (directories_evict), claimed again as the object top
// has open, with directories_relocating alone: only after what Windows or
// another program keeps is refused (directories_spared), and only when it
// cannot be another account's own (directories_movable); one that may be is
// refused with no command, naming its owner, and left as it is.
func directories_displace(way directories_way, top windows.Handle, dir, key string, contents directories_contents, usurper *directories_usurper, trust *directories_trust) error {
	alien := &directories_alien{path: dir, reason: "is owned by " + usurper.made + ", " + directories_owners, made: usurper.made, restore: true}
	if err := directories_spared(way, top, dir, key, contents, trust); err != nil {
		return err
	}
	if !directories_movable(top, dir, key) {
		return directories_unmovable(alien, key)
	}
	identifier, err := directories_identify(top)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	claimed, err := directories_claim(way.handle, way.name, dir, identifier, directories_relocating)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(claimed)
	return directories_evict(claimed, way.name, alien, trust)
}

// directories_settle locks dir, open as top when found is true and otherwise
// to be made as way.name in the directory way has open, read as object, and
// returns the handle of the directory then at its name, which the caller
// closes; top is closed or returned.
//
// When dir already carries the lock, an ordinary start, only its top level is
// judged (directories_ordinary): below a locked directory only the accounts
// its DACL names, and any a trusted account has named on an entry since, can
// add anything. A missing one is made with the lock's descriptor, so it is
// locked from the start. A directory never locked (directories_unlocked), the
// data directory or the cache, is replaced by a new one made locked
// (directories_swap): the lock does not take back a handle an account opened
// before it, since Windows checks access only when a handle is opened, so
// nothing such a handle reaches may hold what the server keeps from now on.
// Before any of that, the directory holding it is looked through for what an
// interrupted first lock left (directories_survey): a new directory found
// while the old one is still there, or in place of a missing one, is the one
// the lock goes on with, and the new directory renamed into place carries its
// own mark, and has its lock finished (directories_begin). Any other
// directory, and a directory within the data directory, is re-locked in place
// (directories_relock).
func directories_settle(way directories_way, top windows.Handle, object directories_object, found bool, dir, key string, contents directories_contents, accounts []string, trust *directories_trust) (windows.Handle, error) {
	fail := func(err error) (windows.Handle, error) {
		if found {
			windows.CloseHandle(top)
		}
		return 0, err
	}
	descriptor, dacl, target, err := directories_parse(directories_descriptor(accounts...))
	if err != nil {
		return fail(err)
	}
	if found && directories_locked(object, target) {
		if err := directories_ordinary(top, dir, key, trust); err != nil {
			return fail(err)
		}
		return top, nil
	}
	replaced := contents != directories_within
	if found && replaced && directories_unlocked(object) {
		// Claimed before anything is looked for or made, so a second process
		// locking it at once is refused here, and one new directory at most is
		// ever made for it, the claim ending with the process however it ends.
		identifier, err := directories_identify(top)
		if err != nil {
			return fail(fmt.Errorf("read %s: %w", dir, err))
		}
		old, err := directories_claim(way.handle, way.name, dir, identifier, directories_securing|windows.DELETE)
		if err != nil {
			return fail(err)
		}
		windows.CloseHandle(top)
		top = old
	}
	var remnants directories_remnants
	if replaced && (!found || directories_first(object)) {
		if remnants, err = directories_survey(way, trust); err != nil {
			return fail(err)
		}
	}
	successor, called := remnants.successor, remnants.called
	// The data directory carrying an old directory's mark, or, missing, an
	// old one renamed aside or anything named as a new one beside it, says a
	// new one holds what was carried out of it: with none the server takes
	// for its own, nothing is made in its place, which would leave what was
	// carried behind. The cache carries nothing.
	mark := directories_marked(object)
	if successor == 0 && contents != directories_clear && (found && (mark == directories_discarding || mark == directories_discarded) || !found && len(remnants.discarded)+len(remnants.unclaimed) > 0) {
		return fail(directories_stranded(dir, remnants.unclaimed, found && mark == directories_discarding))
	}
	switch {
	case successor != 0 && !found:
		if err := directories_rename(successor, way.handle, way.name); err != nil {
			err = directories_placing(way, called, dir, err, trust)
			windows.CloseHandle(successor)
			return 0, err
		}
		if err := directories_sweep(way, remnants.discarded, descriptor, trust); err != nil {
			windows.CloseHandle(successor)
			return 0, err
		}
		return directories_begin(successor, dir, key, descriptor, dacl, target, trust)
	case successor != 0 && directories_unlocked(object):
		if err := directories_sweep(way, remnants.discarded, descriptor, trust); err != nil {
			windows.CloseHandle(successor)
			return fail(err)
		}
		return directories_swap(way, top, successor, called, dir, key, contents, accounts, trust)
	case successor != 0:
		windows.CloseHandle(successor) // the lock it was made for went on with another
	}
	if err := directories_sweep(way, remnants.discarded, descriptor, trust); err != nil {
		return fail(err)
	}
	if !found {
		made, created, err := directories_make(way.handle, way.name, directories_securing, directories_sharing, descriptor)
		if err == nil && !created {
			windows.CloseHandle(made)
			err = fmt.Errorf("%s was made by another process as the server made it; start Mochi again", dir)
		}
		if err == nil {
			if err = directories_rejudge(way, key, trust); err == nil {
				err = directories_ordinary(made, dir, key, trust)
			}
			if err != nil {
				windows.CloseHandle(made)
			}
		}
		if err != nil {
			return 0, err
		}
		return made, nil
	}
	if err := directories_step(); err != nil {
		return fail(err)
	}
	if replaced && directories_unlocked(object) {
		called = way.name + directories_successor + directories_unique()
		fresh := directories_join(way.path, called)
		initial, _, _, err := directories_parse(directories_unfinished(directories_initial, accounts...))
		if err != nil {
			return fail(err)
		}
		made, created, err := directories_make(way.handle, called, directories_securing|windows.DELETE, directories_claiming, initial)
		if err == nil && !created {
			windows.CloseHandle(made)
			err = fmt.Errorf("%s was made by another process as the server made it; start Mochi again", fresh)
		}
		if err != nil {
			return fail(fmt.Errorf("create %s: %w", fresh, err))
		}
		if _, err := directories_keep(made, fresh, trust); err != nil {
			windows.CloseHandle(made)
			return fail(err)
		}
		if err := directories_rejudge(way, key, trust); err != nil {
			windows.CloseHandle(made)
			return fail(err)
		}
		return directories_swap(way, top, made, called, dir, key, contents, accounts, trust)
	}
	if directories_marked(object) == directories_initial {
		return directories_begin(top, dir, key, descriptor, dacl, target, trust)
	}
	if err := directories_relock(top, dir, key, accounts, descriptor, dacl, target, trust); err != nil {
		return fail(err)
	}
	return top, nil
}

// directories_ordinary judges dir, open as top and carrying the lock already,
// as an ordinary start does: its top level (directories_check) and its marker
// (directories_keep). A marker made again leaves dir empty for a moment, so
// dir is then judged again, refusing it if it has been made a junction
// meanwhile.
func directories_ordinary(top windows.Handle, dir, key string, trust *directories_trust) error {
	if err := directories_check(top, dir, trust); err != nil {
		return err
	}
	remade, err := directories_keep(top, dir, trust)
	if err != nil || !remade {
		return err
	}
	again, err := directories_examine(top, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	return directories_locking(dir, key, again, "", directories_object{}, trust.accounts, trust.owners)
}

// directories_relock locks dir, open as top, in place, a re-lock, which
// replaces nothing: the lock goes on first, before anything beneath is judged,
// so a refusal leaves dir locked and no other account can go on adding to it
// while the operator looks. It goes on as directories_unfinished's DACL with
// a re-lock's mark, and the next start does it all again whatever stopped it,
// a crash during the propagation included. Then the marker is made at once,
// dir judged again, and the whole tree below judged (directories_tree): the
// lock replaces only what a DACL inherits, so an entry another account made
// keeps the owner and entries of its own through it, and is refused. Only
// once that is done does dir carry the lock's own DACL (directories_finish).
func directories_relock(top windows.Handle, dir, key string, accounts []string, descriptor *windows.SECURITY_DESCRIPTOR, dacl *windows.ACL, target []directories_rule, trust *directories_trust) error {
	_, unfinished, _, err := directories_parse(directories_unfinished(directories_renewal, accounts...))
	if err != nil {
		return err
	}
	if err := directories_step(); err != nil {
		return err
	}
	if err := directories_set(top, dir, unfinished); err != nil {
		return err
	}
	if _, err := directories_keep(top, dir, trust); err != nil {
		return err
	}
	again, err := directories_examine(top, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	if err := directories_locking(dir, key, again, "", directories_object{}, trust.accounts, trust.owners); err != nil {
		return err
	}
	if err := directories_tree(top, dir, nil, trust); err != nil {
		return err
	}
	return directories_finish(top, dir, descriptor, dacl, target, trust)
}

// directories_begin finishes the lock of dir, a new directory a first lock
// made and put in place, open as top, which carries that lock's mark: the
// marker made, its top level and its tree judged, though only the server has
// put anything there, and the lock's own DACL set (directories_finish). top
// may be claimed (directories_claim), held without sharing its deletion: it is
// opened again through itself, sharing everything, and closed, so nothing the
// lock's last step may open of it again, as SetSecurityInfo can, meets a hold
// of the server's own. It returns the handle it finished the lock through, or
// nothing on a failure; top is closed either way.
func directories_begin(top windows.Handle, dir, key string, descriptor *windows.SECURITY_DESCRIPTOR, dacl *windows.ACL, target []directories_rule, trust *directories_trust) (windows.Handle, error) {
	shared, err := directories_again(top, directories_securing, directories_sharing)
	windows.CloseHandle(top)
	if err != nil {
		return 0, directories_opening(dir, err)
	}
	top = shared
	_, err = directories_keep(top, dir, trust)
	if err == nil {
		err = directories_check(top, dir, trust)
	}
	if err == nil {
		err = directories_tree(top, dir, nil, trust)
	}
	if err == nil {
		err = directories_finish(top, dir, descriptor, dacl, target, trust)
	}
	if err != nil {
		windows.CloseHandle(top)
		return 0, err
	}
	return top, nil
}

// directories_remnants is what an interrupted first lock left beside the
// directory it was replacing (directories_survey): successor, the new
// directory, claimed, named called, or 0; discarded, the old directories,
// emptied of what the server keeps, to be deleted once the new one is in
// place; and unclaimed, entries named as new directories that are not the
// server's, or that it cannot read, with who made each.
type directories_remnants struct {
	successor windows.Handle
	called    string
	discarded []directories_remnant
	unclaimed []directories_claimant
}

// directories_remnant is an old directory a survey found: its name, and the
// object it was, which is all that is deleted by that name.
type directories_remnant struct {
	name       string
	identifier directories_identifier
}

// directories_survey looks through the directory way has open, which holds
// the directory the server keeps named way.name, for what a first lock
// interrupted there left (directories_leftover), and returns it
// (directories_remnants). Each is opened first to be read alone, asking
// nothing another process's open could stop, so a look-alike another account
// made and holds open blocks nothing; only the new directory is opened again,
// by its name, claimed, and must be the object read. Nothing is deleted here:
// the old directories are deleted after the new one is put in place
// (directories_sweep).
func directories_survey(way directories_way, trust *directories_trust) (directories_remnants, error) {
	var remnants directories_remnants
	listed, err := directories_enumerate(way.handle, way.path)
	if err != nil {
		return remnants, err
	}
	for _, entry := range listed {
		lowered, stem := strings.ToLower(entry.name), strings.ToLower(way.name)
		successor := strings.HasPrefix(lowered, stem+directories_successor)
		if !successor && !strings.HasPrefix(lowered, stem+directories_aside) {
			continue
		}
		object, identifier, err := directories_inspect(way.handle, entry.name, trust)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since it was listed
		}
		kind := directories_unrelated
		if err == nil {
			kind = directories_leftover(entry.name, way.name, object, trust.owners)
		}
		switch {
		case kind == directories_new && remnants.successor == 0:
			path := directories_join(way.path, entry.name)
			if remnants.successor, err = directories_claim(way.handle, entry.name, path, identifier, directories_securing|windows.DELETE); err != nil {
				return remnants, err
			}
			remnants.called = entry.name
		case kind == directories_old:
			remnants.discarded = append(remnants.discarded, directories_remnant{name: entry.name, identifier: identifier})
		case kind == directories_unrelated && successor:
			made := ""
			if err == nil {
				made = directories_proprietor(object.owner, object.account)
			}
			remnants.unclaimed = append(remnants.unclaimed, directories_claimant{path: directories_join(way.path, entry.name), made: made})
		}
	}
	return remnants, nil
}

// directories_sweep deletes each old directory discarded names in the
// directory way has open, claimed again as the object the survey read, with
// everything in it (directories_purge), each directory below sealed with
// sealed's DACL before it is listed, so nothing more can be made in it by
// name while it is cleared.
func directories_sweep(way directories_way, discarded []directories_remnant, sealed *windows.SECURITY_DESCRIPTOR, trust *directories_trust) error {
	for _, remnant := range discarded {
		if err := directories_step(); err != nil {
			return err
		}
		path := directories_join(way.path, remnant.name)
		old, err := directories_claim(way.handle, remnant.name, path, remnant.identifier, directories_reading|windows.FILE_LIST_DIRECTORY|windows.DELETE)
		if err == nil {
			err = directories_purge(old, path, sealed, trust)
			windows.CloseHandle(old)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// directories_inspect reads name, an entry of the directory parent has open,
// through a handle of its own that asks only what it is judged by
// (directories_examine), and the identifier of the object it is.
func directories_inspect(parent windows.Handle, name string, trust *directories_trust) (directories_object, directories_identifier, error) {
	handle, err := directories_relative(parent, name, directories_reading, windows.FILE_OPEN, 0)
	if err != nil {
		return directories_object{}, directories_identifier{}, err
	}
	defer windows.CloseHandle(handle)
	object, err := directories_examine(handle, trust)
	if err != nil {
		return directories_object{}, directories_identifier{}, err
	}
	identifier, err := directories_identify(handle)
	return object, identifier, err
}

// directories_claim opens name, at path in the directory parent has open,
// again, with access, sharing all but deleting (directories_claiming), and
// refuses it unless it is the object identifier names: one put in its place
// since is not the one judged. While the handle is open, no other process can
// open it to rename or delete it, nor can it be claimed again, and another
// process that holds it open to do either refuses the claim, another start
// of Mochi included (directories_contended); one being deleted is held until
// a restart (directories_opening).
func directories_claim(parent windows.Handle, name, path string, identifier directories_identifier, access uint32) (windows.Handle, error) {
	handle, err := directories_create(parent, name, access, windows.FILE_OPEN, 0, directories_claiming, nil)
	if directories_held(err) && !errors.Is(err, windows.STATUS_DELETE_PENDING) && !errors.Is(err, windows.ERROR_DELETE_PENDING) {
		return 0, directories_contended(path, err)
	}
	if err != nil {
		return 0, directories_opening(path, err)
	}
	found, err := directories_identify(handle)
	if err != nil {
		windows.CloseHandle(handle)
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	if found != identifier {
		windows.CloseHandle(handle)
		return 0, fmt.Errorf("%s was replaced while it was examined; start Mochi again", path)
	}
	return handle, nil
}

// directories_swap replaces dir, a directory the server keeps that was never
// locked, open as old, claimed (directories_claim), whose name is way.name in
// the directory way has open, with successor, the new directory a first lock
// made beside it, named called, claimed too, locked as it was made and holding
// the marker, so that no handle another account opened before the lock, to
// dir or to anything in it, reaches what the server keeps from now on.
//
// dir is given directories_unfinished's DACL with the old directory's mark, on
// itself alone, protected, so no other account can open it by name; nothing
// is passed down, so each file below keeps the entries it had before the lock,
// inherited ones too. For the data directory each directory below is then
// judged and given the lock's DACL on itself alone, and each file judged by
// the entries it brought (directories_tree), so one moved in from a tree that
// let other accounts change it is refused here, at every start until it is
// put right, and what dir holds is carried into successor as new objects
// (directories_emptied); the cache's is not, and goes with dir. dir is then
// given the mark of an old directory emptied of what the server keeps, the
// only one by which a start finds it to delete, renamed aside, to way.name
// and directories_aside, successor put at way.name, and dir, with anything
// another account put there meanwhile through a handle opened before, cleared
// and deleted (directories_purge).
// successor's lock is then finished (directories_begin), and it returned. A
// start interrupted at any point is finished by the next
// (directories_survey): dir and successor carry their marks, and each entry
// is in one of them, or, for a file, in both, the copy deleted and made again
// since it is not known to be whole. old is closed, and successor closed or
// returned.
func directories_swap(way directories_way, old, successor windows.Handle, called, dir, key string, contents directories_contents, accounts []string, trust *directories_trust) (windows.Handle, error) {
	fresh := directories_join(way.path, called)
	descriptor, dacl, target, err := directories_parse(directories_descriptor(accounts...))
	var discarding, discarded *windows.SECURITY_DESCRIPTOR
	if err == nil {
		discarding, _, _, err = directories_parse(directories_unfinished(directories_discarding, accounts...))
	}
	if err == nil {
		discarded, _, _, err = directories_parse(directories_unfinished(directories_discarded, accounts...))
	}
	if err == nil {
		err = directories_seal(old, dir, discarding)
	}
	if err == nil && contents == directories_replace {
		if err = directories_tree(old, dir, descriptor, trust); err == nil {
			err = directories_emptied(old, dir, successor, fresh, trust)
		}
	}
	if err == nil {
		err = directories_step()
	}
	if err == nil {
		err = directories_seal(old, dir, discarded)
	}
	aside := way.name + directories_aside + directories_unique()
	if err == nil {
		// dir is the server's own, marked: a denied rename is something held
		// open in it, never what is not the server's.
		if err = directories_rename(old, way.handle, aside); errors.Is(err, windows.ERROR_ACCESS_DENIED) {
			err = directories_inhabited(dir, err)
		} else if err != nil {
			err = directories_renamed(way, way.name, dir, err, trust)
		}
	}
	if err == nil {
		if err = directories_rename(successor, way.handle, way.name); err != nil {
			err = directories_placing(way, called, dir, err, trust)
		}
	}
	if err == nil {
		err = directories_purge(old, directories_join(way.path, aside), descriptor, trust)
	}
	windows.CloseHandle(old)
	if err != nil {
		windows.CloseHandle(successor)
		return 0, err
	}
	return directories_begin(successor, dir, key, descriptor, dacl, target, trust)
}

// directories_placing is the refusal for err, met putting the new directory
// called in the directory way has open in place of dir: another process made
// an entry at dir meanwhile (directories_taken), or directories_failure's.
func directories_placing(way directories_way, called, dir string, err error, trust *directories_trust) error {
	if errors.Is(err, fs.ErrExist) {
		return directories_taken(dir, directories_join(way.path, called))
	}
	return directories_renamed(way, called, directories_join(way.path, called), err, trust)
}

// directories_renamed is the refusal for err, met renaming name, at path in
// the directory way has open: a rename opens that directory again to change
// it, so another process that holds it open without sharing writing stops the
// rename, and the refusal then names that directory (directories_busy), not
// the one renamed; anything else is directories_failure's.
func directories_renamed(way directories_way, name, path string, err error, trust *directories_trust) error {
	if directories_held(err) {
		probe, failed := directories_again(way.handle, directories_write|directories_append, directories_sharing)
		if failed == nil {
			windows.CloseHandle(probe)
		} else if directories_held(failed) {
			return directories_busy(way.path, err, "renaming what it holds")
		}
	}
	return directories_failure(way.handle, name, path, "rename", err, trust)
}

// directories_emptied carries everything old, open as dir, holds into
// successor, open as fresh, as new objects (directories_move), passing over
// nothing by its name: a marker there is copied over successor's own, and a
// directory named as the marker is refused where successor's marker is
// (directories_fresh), rather than left to be deleted with old.
func directories_emptied(old windows.Handle, dir string, successor windows.Handle, fresh string, trust *directories_trust) error {
	listed, err := directories_list(old, dir)
	if err != nil {
		return err
	}
	for _, entry := range listed {
		if err := directories_step(); err != nil {
			return err
		}
		path := directories_join(dir, entry.name)
		if err := directories_dispose(old, entry.name, path, directories_move(old, entry.name, path, successor, entry.name, directories_join(fresh, entry.name), trust), trust); err != nil {
			return err
		}
	}
	return nil
}

// directories_purge deletes everything below handle, a directory open as path
// with DELETE and FILE_LIST_DIRECTORY, each entry as itself, following
// nothing, each directory below sealed with sealed's DACL before it is listed
// (directories_discard), and then handle itself: the old directory a first
// lock replaced, once what the server keeps was carried out of it. handle
// keeps the mark it carries, by which a start interrupted here finds it.
func directories_purge(handle windows.Handle, path string, sealed *windows.SECURITY_DESCRIPTOR, trust *directories_trust) error {
	listed, err := directories_list(handle, path)
	if err != nil {
		return err
	}
	for _, entry := range listed {
		if err := directories_step(); err != nil {
			return err
		}
		inner := directories_join(path, entry.name)
		if err := directories_dispose(handle, entry.name, inner, directories_discard(handle, entry, inner, sealed, trust), trust); err != nil {
			return err
		}
	}
	if err := directories_remove(handle); err != nil {
		return directories_failure(0, "", path, "delete", err, trust)
	}
	return nil
}

// directories_rejudge reads the directory way has open again, through its
// handle, and judges it as the walk did, once something has been made in it.
func directories_rejudge(way directories_way, key string, trust *directories_trust) error {
	again, err := directories_examine(way.handle, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", way.path, err)
	}
	return directories_component(way.path, key, again, way.above, way.upper, trust.accounts, trust.owners)
}

// directories_seal gives what handle, path, has open descriptor's DACL on
// itself alone, protected: SetKernelObjectSecurity sets the descriptor of the
// one object it is given, where SetSecurityInfo would pass what it lets be
// inherited to everything beneath.
func directories_seal(handle windows.Handle, path string, descriptor *windows.SECURITY_DESCRIPTOR) error {
	if err := windows.SetKernelObjectSecurity(handle, windows.DACL_SECURITY_INFORMATION|windows.PROTECTED_DACL_SECURITY_INFORMATION, descriptor); err != nil {
		return fmt.Errorf("set the DACL of %s: %w", path, err)
	}
	return nil
}

// directories_same refuses dir, just locked through handle, unless the walk
// to it, made again from its volume's root now that the lock lets no other
// account move it, passes and reaches the object handle has open: a handle
// opened with DELETE while an earlier DACL allowed it keeps that right, and
// could have moved dir before the lock went on (directories_moved).
func directories_same(handle windows.Handle, dir, key string, trust *directories_trust) error {
	found, _, err := directories_walk(dir, key, false, 0, trust)
	if errors.Is(err, fs.ErrNotExist) {
		return directories_moved(dir)
	}
	if err != nil {
		return err
	}
	defer windows.CloseHandle(found)
	locked, err := directories_identify(handle)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	reached, err := directories_identify(found)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	if reached != locked {
		return directories_moved(dir)
	}
	return nil
}

// directories_system refuses dir, the directory the [directories] setting key
// names, open as handle, when it is one Windows keeps for itself or its users,
// or Mochi's own in Program Files (directories_reserved), compared by the
// final name Windows gives handle, which the walk reached following nothing,
// before a lock changes anything there. Each folder's name is read from
// Windows and compared as it is, never resolved through a link another
// account could have made; one it cannot give is not compared.
func directories_system(handle windows.Handle, dir, key string) error {
	final, err := directories_final(handle)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	return directories_reserved(dir, key, final, directories_known())
}

// directories_known is where Windows keeps its own directories and its
// users', and where Mochi is installed (directories_folders), each as Windows
// names it.
func directories_known() directories_folders {
	known := func(folder *windows.KNOWNFOLDERID) string {
		path, err := windows.KnownFolderPath(folder, 0)
		if err != nil {
			return ""
		}
		long, err := directories_long(path)
		if err != nil {
			return ""
		}
		return long
	}
	installed := known(windows.FOLDERID_ProgramFiles)
	if installed != "" {
		installed = directories_join(installed, "Mochi")
	}
	return directories_folders{
		system:    known(windows.FOLDERID_Windows),
		shared:    known(windows.FOLDERID_ProgramData),
		profiles:  known(windows.FOLDERID_UserProfiles),
		public:    known(windows.FOLDERID_Public),
		installed: installed,
	}
}

// directories_overlap refuses dir, the cache directory, open as handle, when
// it is or holds the data directory or the directory mochi.conf is in, which
// its first lock would clear with the rest (directories_overlapping), compared
// by the final names Windows gives each, the cache's through handle and the
// others' through the handle a walk to each opens, which takes a substituted
// drive to the directory it stands for. One that is missing is not compared;
// one the walk refuses is compared by its name as given.
func directories_overlap(handle windows.Handle, dir string, trust *directories_trust) error {
	cache, err := directories_final(handle)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	return directories_covers(dir, cache, trust)
}

// directories_covers is directories_overlap for cache, the final name of dir,
// the cache directory.
func directories_covers(dir, cache string, trust *directories_trust) error {
	for _, other := range []struct{ path, what string }{
		{data_dir, "the data directory"},
		{filepath.Dir(config_file), "the directory mochi.conf is in"},
	} {
		if other.path == "" || other.path == "." {
			continue
		}
		absolute, err := filepath.Abs(other.path)
		if err != nil {
			continue
		}
		final, err := directories_long(absolute)
		found, _, walked := directories_walk(absolute, "", false, 0, trust)
		if errors.Is(walked, fs.ErrNotExist) {
			continue
		}
		if walked == nil {
			final, err = directories_final(found)
			windows.CloseHandle(found)
		}
		if err == nil && directories_holds(cache, final) {
			return directories_overlapping(dir, absolute, other.what)
		}
	}
	return nil
}

// directories_identifier is what tells one object on a volume from every
// other: its volume's serial number and its file identifier, FILE_ID_INFO as
// Windows lays it out.
type directories_identifier struct {
	serial     uint64
	identifier [16]byte
}

// directories_identify reads what handle has open's directories_identifier,
// through the handle: by FILE_ID_INFO, or where Windows or the file system
// lacks that, by the volume serial number and the 64-bit file index
// GetFileInformationByHandle reads.
func directories_identify(handle windows.Handle) (directories_identifier, error) {
	var identifier directories_identifier
	err := windows.GetFileInformationByHandleEx(handle, windows.FileIdInfo, (*byte)(unsafe.Pointer(&identifier)), uint32(unsafe.Sizeof(identifier)))
	if !errors.Is(err, windows.ERROR_INVALID_PARAMETER) && !errors.Is(err, windows.ERROR_NOT_SUPPORTED) && !errors.Is(err, windows.ERROR_INVALID_FUNCTION) {
		return identifier, err
	}
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &information); err != nil {
		return directories_identifier{}, err
	}
	identifier = directories_identifier{serial: uint64(information.VolumeSerialNumber)}
	binary.LittleEndian.PutUint32(identifier.identifier[0:], information.FileIndexLow)
	binary.LittleEndian.PutUint32(identifier.identifier[4:], information.FileIndexHigh)
	return identifier, nil
}

// directories_parse reads descriptor, an SDDL string, into the security
// descriptor it is, its DACL and what directories_rules reads of that.
func directories_parse(descriptor string) (*windows.SECURITY_DESCRIPTOR, *windows.ACL, []directories_rule, error) {
	parsed, err := windows.SecurityDescriptorFromString(descriptor)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("parse the directory security descriptor: %w", err)
	}
	dacl, _, err := parsed.DACL()
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the directory DACL: %w", err)
	}
	rules, err := directories_rules(dacl)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the directory DACL: %w", err)
	}
	return parsed, dacl, rules, nil
}

// directories_finish gives dir, open as handle and carrying
// directories_unfinished's DACL, the lock's own, descriptor, whose DACL is
// dacl and reads as target: the step that ends a lock. It removes the one
// entry of dir's own the two differ by, which applies to dir alone, so
// nothing beneath changes, and it is set on dir alone (directories_seal),
// since what the first step or the directory's making passed on already is
// what the lock passes on. descriptor carries SE_DACL_PROTECTED and
// SE_DACL_AUTO_INHERITED, as directories_set leaves them. Either dir keeps
// the unfinished DACL or it has the lock's, so a start after a crash at any
// point finds one or the other. Should that fail, or what is read back through
// handle not be the lock's DACL, the lock is set as directories_set sets it,
// which passes it on again.
func directories_finish(handle windows.Handle, dir string, descriptor *windows.SECURITY_DESCRIPTOR, dacl *windows.ACL, target []directories_rule, trust *directories_trust) error {
	if directories_seal(handle, dir, descriptor) != nil {
		return directories_set(handle, dir, dacl)
	}
	object, err := directories_examine(handle, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", dir, err)
	}
	if directories_locked(object, target) {
		return nil
	}
	return directories_set(handle, dir, dacl)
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
	user, memberships, err := directories_token()
	if err != nil {
		return nil, err
	}
	return directories_naming(user, memberships, directories_service()), nil
}

// directories_token is the SID of the account this process runs as, and the
// groups its token holds.
func directories_token() (string, []directories_membership, error) {
	token := windows.GetCurrentProcessToken()
	user, err := token.GetTokenUser()
	if err != nil {
		return "", nil, fmt.Errorf("read this server's account: %w", err)
	}
	groups, err := token.GetTokenGroups()
	if err != nil {
		return "", nil, fmt.Errorf("read this server's groups: %w", err)
	}
	var memberships []directories_membership
	for _, group := range groups.AllGroups() {
		memberships = append(memberships, directories_membership{identity: group.Sid.String(), attributes: group.Attributes})
	}
	return user.User.Sid.String(), memberships, nil
}

// directories_assign makes the Administrators group the owner of what this
// process creates from now on, when its token gives that ownership to an
// account the checks do not trust as an owner and holds the group as one it
// may make an owner (directories_reassign): an elevated administrator under
// the policy that makes what an administrator creates the administrator's
// own. The directories, the marker and mochi.conf the server makes are then
// owned by an owner the checks trust, which they do not trust the
// administrator's own account as. It runs first in main, after
// directories_guard, before anything is created. A failure is warned of: the
// checks then refuse what the server made, naming the command that makes the
// Administrators group its owner.
func directories_assign() {
	var token windows.Token
	if err := windows.OpenProcessToken(windows.CurrentProcess(), windows.TOKEN_QUERY|windows.TOKEN_ADJUST_DEFAULT, &token); err != nil {
		warn("Unable to make the Administrators group the owner of what this server creates: open this process's token: %v", err)
		return
	}
	defer token.Close()
	if err := directories_reown(token); err != nil {
		warn("Unable to make the Administrators group the owner of what this server creates: %v", err)
	}
}

// directories_reown makes the Administrators group the owner token, opened
// with TOKEN_QUERY and TOKEN_ADJUST_DEFAULT, gives what its process creates,
// when directories_reassign says so (directories_assign).
func directories_reown(token windows.Token) error {
	owner, err := directories_creator(token)
	if err != nil {
		return err
	}
	groups, err := token.GetTokenGroups()
	if err != nil {
		return fmt.Errorf("read this process's groups: %w", err)
	}
	var memberships []directories_membership
	for _, group := range groups.AllGroups() {
		memberships = append(memberships, directories_membership{identity: group.Sid.String(), attributes: group.Attributes})
	}
	if !directories_reassign(owner, memberships) {
		return nil
	}
	administrators, err := windows.CreateWellKnownSid(windows.WinBuiltinAdministratorsSid)
	if err != nil {
		return err
	}
	// TOKEN_OWNER: a pointer to the SID.
	assigned := struct{ identity *windows.SID }{administrators}
	err = windows.SetTokenInformation(token, windows.TokenOwner, (*byte)(unsafe.Pointer(&assigned)), uint32(unsafe.Sizeof(assigned)))
	runtime.KeepAlive(administrators)
	if err != nil {
		return fmt.Errorf("what it creates stays owned by %s: %w", owner, err)
	}
	return nil
}

// directories_creator is the SID token makes the owner of what its process
// creates (TokenOwner): BUILTIN\Administrators for an elevated administrator
// by default, or the administrator's own account where a policy says so until
// directories_assign has made it the group, and otherwise the account the
// process runs as. Empty when the token names none.
func directories_creator(token windows.Token) (string, error) {
	size := uint32(64)
	for {
		buffer := make([]byte, size)
		err := windows.GetTokenInformation(token, windows.TokenOwner, &buffer[0], size, &size)
		if errors.Is(err, windows.ERROR_INSUFFICIENT_BUFFER) && size > uint32(len(buffer)) {
			continue
		}
		if err != nil {
			return "", fmt.Errorf("read the owner this server gives what it makes: %w", err)
		}
		// TOKEN_OWNER: a pointer to the SID, which follows it in the buffer.
		owner := (*struct{ identity *windows.SID })(unsafe.Pointer(&buffer[0]))
		if owner.identity == nil {
			return "", nil
		}
		return owner.identity.String(), nil
	}
}

// directories_present is what this server's checks trust: the accounts
// directories_descriptor names (directories_accounts), as owners and in DACL
// entries alike, besides the well-known ones; and whether it runs elevated.
func directories_present() ([]string, *directories_trust, error) {
	user, memberships, err := directories_token()
	if err != nil {
		return nil, nil, err
	}
	accounts := directories_naming(user, memberships, directories_service())
	trust := directories_trusting(accounts)
	trust.elevated = directories_elevated(user, memberships)
	return accounts, trust, nil
}

// ini_folder refuses the directory that holds path, mochi.conf at the
// installer's path, when directories_walk refuses the way to it: until it
// passes, nothing in it is opened by name.
func ini_folder(path string) error {
	_, trust, err := directories_present()
	if err != nil {
		return err
	}
	_, _, handle, _, err := ini_walk(path, trust)
	if err != nil {
		return err
	}
	windows.CloseHandle(handle)
	return nil
}

// ini_strays removes from the directory holding path, mochi.conf at the
// installer's path, each file at a name ini_create writes its copy under
// (ini_temporary) that an interrupted start left: a regular file of one name
// the server's accounts own, judged and deleted through one handle opened
// relative to the walked directory. Anything else at such a name, which
// another account may make, is passed over: the names ini_create writes are
// random, so it stops nothing.
func ini_strays(path string) {
	_, trust, err := directories_present()
	if err != nil {
		return
	}
	_, folder, handle, _, err := ini_walk(path, trust)
	if err != nil {
		return
	}
	defer windows.CloseHandle(handle)
	listed, err := directories_enumerate(handle, folder)
	if err != nil {
		return
	}
	for _, entry := range listed {
		if !ini_temporary(path, entry.name) {
			continue
		}
		stray, err := directories_relative(handle, entry.name, directories_reading|windows.DELETE, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE)
		if err != nil {
			continue
		}
		object, err := directories_examine(stray, trust)
		if err == nil && object.persistent && !object.reparse() && object.attributes&(ini_directory|ini_device) == 0 && object.links == 1 && directories_trusted(object.owner, trust.owners) {
			directories_remove(stray)
		}
		windows.CloseHandle(stray)
	}
}

// ini_pending refuses to make mochi.conf at path, the installer's, while a
// place an earlier start moved something beside it into is still pending
// (directories_recall), naming each as ini_judged would: that start may have
// moved the operator's own mochi.conf out and stopped before it said so, and
// a configuration made from the default now would have the next start run
// on it, with the operator's settings in a directory they are told to check.
func ini_pending(path string) error {
	_, trust, err := directories_present()
	if err != nil {
		return err
	}
	absolute, folder, handle, _, err := ini_walk(path, trust)
	if err != nil {
		return err
	}
	defer windows.CloseHandle(handle)
	trust.kept = absolute
	defer trust.release()
	directories_recall(handle, folder, filepath.Base(absolute), trust)
	return directories_announced(nil, trust)
}

// ini_check refuses path, mochi.conf at the installer's path or the default
// it is made from, as ini_judge does.
func ini_check(path string) error {
	return ini_judge(path, false, "")
}

// ini_served refuses path, the file of certificates [files] domains names, or
// a certificate or, secret true, a private key it names, as ini_judge does,
// setting saying what names it, and a key also when another account may read
// it (directories_secret).
func ini_served(path string, secret bool, setting string) error {
	return ini_judge(path, secret, setting)
}

// ini_judge refuses path when directories_walk refuses the way to it or
// ini_refusal refuses what is read of it as itself through one handle, opened
// through the handle the walk judged its directory by, and, when secret is
// true, when directories_secret refuses it. setting is what names path when
// it is a file [files] domains names, and empty for mochi.conf and its
// default. A missing file is fs.ErrNotExist rather than nothing to refuse, so
// nothing is read from a path another account may fill between this check
// and the read.
func ini_judge(path string, secret bool, setting string) error {
	_, trust, err := directories_present()
	if err != nil {
		return err
	}
	return ini_judged(path, secret, setting, trust)
}

// ini_judged is ini_judge for trust, what the checks trust. A directory on
// the way to a file [files] domains names that another account owns is
// refused saying where to keep the file instead, since it may be a user's
// own profile (directories_sheltered). What is not the server's is moved out
// through the handle of the directory holding it, into a directory the
// server makes beside it, and the start refused naming it, but only where
// another account could have put it, its directory letting such an account
// make a file (directories_plantable): elsewhere it may be that account's own
// file a setting names by mistake, and it is refused, naming its owner, and
// left as it is (directories_settled). A move an earlier start made beside it
// but did not name is named with this one's (directories_recall).
func ini_judged(path string, secret bool, setting string, trust *directories_trust) error {
	absolute, folder, handle, above, err := ini_walk(path, trust)
	var usurper *directories_usurper
	if err != nil && setting != "" && errors.As(err, &usurper) {
		return directories_sheltered(usurper, path, setting)
	}
	if err != nil {
		return err
	}
	defer windows.CloseHandle(handle)
	name := filepath.Base(absolute)
	object, err := directories_read(handle, name, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	trust.kept = absolute
	defer trust.release()
	// What it moves is copied by ini_returned, within ini_frozen_maximum.
	trust.configured = true
	defer func() { trust.configured = false }()
	directories_recall(handle, folder, name, trust)
	// mochi.conf, and its default, the server's own, that another account
	// could delete or write to, are moved out as what is not the server's is,
	// to be copied back to the path they were at, a new object (ini_exposed).
	refusal := ini_refusal(path, object, folder, above, trust.accounts, trust.owners, setting == "")
	var exposed *ini_exposed
	if errors.As(refusal, &exposed) {
		before := len(trust.moved)
		err := directories_dispose(handle, name, path, directories_stranger(path, exposed.reason, directories_proprietor(object.owner, object.account), true), trust)
		if len(trust.moved) > before {
			ini_returned(name, absolute, setting, true, trust)
		}
		return directories_announced(err, trust)
	}
	var alien *directories_alien
	if errors.As(refusal, &alien) && !directories_plantable(above, trust.accounts) {
		return directories_announced(directories_settled(alien, ini_elsewhere(path, setting, trust)), trust)
	}
	before := len(trust.moved)
	if err := directories_dispose(handle, name, path, refusal, trust); err != nil {
		return directories_announced(err, trust)
	}
	switch moved := len(trust.moved); {
	case moved > before:
		ini_returned(name, absolute, setting, false, trust)
	case secret:
		if err := directories_secret(path, object, trust.accounts); err != nil {
			return directories_announced(err, trust)
		}
	}
	return directories_announced(nil, trust)
}

// ini_frozen_maximum bounds the copy ini_frozen makes of what was moved.
const ini_frozen_maximum = 16 << 20

// ini_returned gives the last move trust made, of name, from absolute, a file
// ini_judged moved out, its way back: own, the server's own file moved for
// what another account could do to it (ini_exposed), or another account's,
// which is put back only if the operator put it there. Either way the copy
// the server made of it in its place (ini_frozen) is what the operator
// checks and copies back, never what was moved, which that account may
// still hold open and change after the check. mochi.conf and its default go
// back to their path; a file [files] domains names, setting saying what
// names it, into the data directory, the setting pointed at it, only from
// such a copy. The place's record is written again with all of it
// (directories_inscribe).
func ini_returned(name, absolute, setting string, own bool, trust *directories_trust) {
	place := trust.places[len(trust.places)-1]
	move := &trust.moved[len(trust.moved)-1]
	move.checked, move.held = ini_frozen(place, move.place, name, trust)
	move.own, move.setting, move.copy = own, setting, absolute
	if setting != "" {
		move.copy = ""
		if move.checked != "" {
			move.copy = ini_destination(name, trust)
		}
	}
	directories_inscribe(place, name, *move)
}

// ini_frozen copies name, moved into place, the place open as handle, at
// path, into a new file beside it, name with -checked after it, read through
// a handle of its own on what was moved, which must be a regular file, and
// returns the copy's path; empty when it is anything else, as a junction put
// at mochi.conf's name before the move would be, or the copy fails. The
// account the refusal names may still hold what was moved open, and so
// change it after the operator checks it; the copy, made in the place, which
// only the server's accounts can change, cannot be, and is what the operator
// checks and copies back. What was moved is opened sharing reading alone, so
// no process writes to it while it is copied, and one still holding it open
// for writing refuses the open: no copy is made then, and held says so, for
// the way back to tell the operator (directories_uncopied). A copy that fails
// is deleted, and one that saw what was moved change while it was read (a
// writer holding a view it mapped before) is told as held too.
func ini_frozen(handle windows.Handle, place, name string, trust *directories_trust) (string, bool) {
	source, err := directories_create(handle, name, directories_reading|windows.FILE_READ_DATA, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE, windows.FILE_SHARE_READ, nil)
	if err != nil {
		return "", errors.Is(err, windows.ERROR_SHARING_VIOLATION)
	}
	defer windows.CloseHandle(source)
	object, err := directories_examine(source, trust)
	if err != nil || object.reparse() || object.directory() || object.attributes&ini_device != 0 {
		return "", false
	}
	// Another account's file is copied too, so its size is bounded: no
	// configuration, certificate or key comes near it.
	var information windows.ByHandleFileInformation
	if windows.GetFileInformationByHandle(source, &information) != nil || int64(information.FileSizeHigh)<<32|int64(information.FileSizeLow) > ini_frozen_maximum {
		return "", false
	}
	frozen := name + "-checked"
	destination := directories_join(place, frozen)
	if err := directories_copy(source, directories_join(place, name), handle, frozen, destination, trust, true); err != nil {
		// Part of a copy is not what was moved, and nothing may name it.
		if partial, err := directories_relative(handle, frozen, directories_relocating, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE); err == nil {
			directories_remove(partial)
			windows.CloseHandle(partial)
		}
		return "", errors.Is(err, windows.ERROR_SHARING_VIOLATION)
	}
	return destination, false
}

// directories_base is the last name in path, a Windows path.
func directories_base(path string) string {
	return path[strings.LastIndexAny(path, `\/`)+1:]
}

// ini_elsewhere is what the operator uses instead of path, a configured file
// another account owns that ini_judged leaves as it is: a file of the
// operator's own, somewhere only the server's accounts can read or change,
// named where path was, never a copy over path, which keeps the other
// account's object, its owner, DACL and every handle open to it. A file
// [files] domains names, setting saying what names it, goes into the data
// directory, locked at this start (ini_destination); mochi.conf, read only at
// the installer's path, is renamed aside and copied back as the operator's
// own (ini_replacing); and with its default refused, mochi.conf is written
// beside it, a new file, which the server reads in place of the default.
func ini_elsewhere(path, setting string, trust *directories_trust) string {
	switch {
	case setting != "" && ini_destination(directories_base(path), trust) != "":
		absolute, _ := filepath.Abs(data_dir)
		return fmt.Sprintf("copy a file of your own from an elevated command prompt into the data directory, %s, never over this one, and point %s at that copy", absolute, setting)
	case setting != "":
		return fmt.Sprintf("copy a file of your own from an elevated command prompt into a directory only SYSTEM, Administrators and the server's accounts can read, never over this one, and point %s at that copy", setting)
	case strings.HasSuffix(strings.ToLower(path), ".default"):
		return fmt.Sprintf("write %s yourself from an elevated command prompt, which makes Administrators its owner, and Mochi reads it and leaves this one as it is", path[:len(path)-len(".default")])
	}
	return ini_replacing(path, directories_base(path)+"-replaced-"+directories_unique())
}

// ini_destination is the path in the data directory a moved file [files]
// domains names, called name, is copied back to: name, or name with a number
// before its extension, the first free there that is not a name the server
// writes (directories_written), so a copy never meets what the server keeps;
// empty when the data directory does not carry this start's lock, so other
// accounts could read the copy, cannot be walked to, or has no such name
// free.
func ini_destination(name string, trust *directories_trust) string {
	if data_dir == "" {
		return ""
	}
	absolute, err := filepath.Abs(data_dir)
	if err != nil {
		return ""
	}
	_, _, target, err := directories_parse(directories_descriptor(trust.accounts...))
	if err != nil {
		return ""
	}
	handle, object, err := directories_walk(absolute, "data", false, 0, trust)
	if err != nil {
		return ""
	}
	defer windows.CloseHandle(handle)
	if !directories_locked(object, target) {
		return ""
	}
	extension := filepath.Ext(name)
	stem := strings.TrimSuffix(name, extension)
	for attempt := range 8 {
		candidate := name
		if attempt > 0 {
			candidate = stem + "-" + strconv.Itoa(attempt) + extension
		}
		if directories_written("data", candidate) {
			continue
		}
		node, err := directories_relative(handle, candidate, windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)
		if err == nil {
			windows.CloseHandle(node)
			continue
		}
		if errors.Is(err, fs.ErrNotExist) {
			return directories_join(absolute, candidate)
		}
		return ""
	}
	return ""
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
// the root Windows names for it (directories_restart). When locking is true,
// for a directory the server keeps and is about to lock, a missing directory
// on the way is made, by the server and only in one that has passed, through
// that one's handle; the one it was made in is judged again, and the new one
// as one that was there would be: it inherits its parent's entries. Such a
// directory must not be a volume's or a share's root (directories_rooted).
// key is the [directories] setting path comes from, for a refusal, empty for
// mochi.conf's directory.
func directories_walk(path, key string, locking bool, access uint32, trust *directories_trust) (windows.Handle, directories_object, error) {
	way, err := directories_reach(path, key, locking, true, access, trust)
	return way.handle, way.object, err
}

// directories_way is where directories_reach stopped: handle, the directory
// open there, path, its path, object, what was read of it, above, the path of
// the directory holding it, and upper, what was read of that one, empty at a
// volume's root; and name, the last name of the path walked to when the walk
// stopped at the directory holding it, empty when it did not.
type directories_way struct {
	handle windows.Handle
	path   string
	object directories_object
	above  string
	upper  directories_object
	name   string
}

// directories_reach is directories_walk, stopping at the directory holding
// path when whole is false, with path's last name in what it returns: a
// directory the server keeps is opened, made or replaced relative to the
// handle of the one holding it (directories_lock), which stays open while a
// new one is put in its place. That directory is opened with access.
func directories_reach(path, key string, locking, whole bool, access uint32, trust *directories_trust) (directories_way, error) {
	walked := func(names []string) []string {
		if whole || len(names) == 0 {
			return names
		}
		return names[:len(names)-1]
	}
	long, plain, names, err := directories_volume(path)
	if err != nil {
		return directories_way{}, err
	}
	handle, err := directories_root(long, plain, walked(names), access)
	if err != nil {
		return directories_way{}, err
	}
	final, err := directories_final(handle)
	if err != nil {
		windows.CloseHandle(handle)
		return directories_way{}, fmt.Errorf("read %s: %w", plain, err)
	}
	identity := ""
	if directories_guid(long) {
		// Unread, a volume mounted in a folder alone is walked to again through
		// that folder, which the walk refuses.
		identity, _ = directories_spelled(handle, directories_identified)
	}
	if beneath := directories_restart(long, final, identity, names); beneath != "" {
		windows.CloseHandle(handle)
		substituted := plain
		if long, plain, names, err = directories_volume(beneath); err != nil {
			return directories_way{}, fmt.Errorf("%s leads to %s: %w", substituted, beneath, err)
		}
		if handle, err = directories_root(long, plain, walked(names), access); err != nil {
			return directories_way{}, err
		}
		if final, err = directories_final(handle); err != nil {
			windows.CloseHandle(handle)
			return directories_way{}, fmt.Errorf("read %s: %w", plain, err)
		}
		if directories_beneath(long, final, nil) != "" {
			windows.CloseHandle(handle)
			return directories_way{}, fmt.Errorf("%s, which %s leads to, is not the root of a volume or a share: Windows names it %s", plain, substituted, final)
		}
	}
	if (locking || !whole) && len(names) == 0 {
		windows.CloseHandle(handle)
		return directories_way{}, directories_rooted(plain, key)
	}
	last := ""
	if !whole {
		last, names = names[len(names)-1], names[:len(names)-1]
	}
	object, err := directories_examine(handle, trust)
	if err != nil {
		windows.CloseHandle(handle)
		return directories_way{}, fmt.Errorf("read %s: %w", plain, err)
	}
	if err := directories_component(plain, key, object, "", directories_object{}, trust.accounts, trust.owners); err != nil {
		windows.CloseHandle(handle)
		return directories_way{}, err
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
		if locking && errors.Is(err, fs.ErrNotExist) {
			next, made, err = directories_make(handle, name, rights, directories_sharing, nil)
		}
		if err != nil {
			windows.CloseHandle(handle)
			return directories_way{}, fmt.Errorf("read %s: %w", child, err)
		}
		if made {
			again, err := directories_examine(handle, trust)
			if err != nil {
				err = fmt.Errorf("read %s: %w", current, err)
			} else {
				object = again
				err = directories_component(current, key, object, parent, above, trust.accounts, trust.owners)
			}
			if err != nil {
				windows.CloseHandle(next)
				windows.CloseHandle(handle)
				return directories_way{}, err
			}
		}
		below, err := directories_examine(next, trust)
		if err != nil {
			err = fmt.Errorf("read %s: %w", child, err)
		} else {
			err = directories_component(child, key, below, current, object, trust.accounts, trust.owners)
		}
		windows.CloseHandle(handle)
		if err != nil {
			windows.CloseHandle(next)
			return directories_way{}, err
		}
		parent, above = current, object
		current, object, handle = child, below, next
	}
	return directories_way{handle: handle, path: current, object: object, above: parent, upper: above, name: last}, nil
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

// The ways GetFinalPathNameByHandle spells a volume, from winbase.h.
const (
	directories_lettered   = 0x0 // VOLUME_NAME_DOS: by drive letter, or the folder the volume is mounted in
	directories_identified = 0x1 // VOLUME_NAME_GUID: by the volume's GUID
)

// directories_final is the name Windows gives what handle has open, in its
// \\?\ form: by drive letter, or by volume GUID for a volume with none.
func directories_final(handle windows.Handle) (string, error) {
	name, err := directories_spelled(handle, directories_lettered)
	if err != nil {
		name, err = directories_spelled(handle, directories_identified)
	}
	return name, err
}

// directories_spelled is the name Windows gives what handle has open, in its
// \\?\ form, its volume spelled as flags says.
func directories_spelled(handle windows.Handle, flags uint32) (string, error) {
	buffer := make([]uint16, windows.MAX_LONG_PATH)
	length, err := windows.GetFinalPathNameByHandle(handle, &buffer[0], uint32(len(buffer)), flags)
	if err != nil {
		return "", err
	}
	if length == 0 || int(length) >= len(buffer) {
		return "", fmt.Errorf("its name is %d characters long", length)
	}
	return windows.UTF16ToString(buffer[:length]), nil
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
		// The marker, the server's own, with other names is made again, a
		// file of one name (directories_keep).
		refusal := directories_entry(path, object, trust.owners)
		var linked *directories_linked
		if errors.As(refusal, &linked) && strings.EqualFold(entry.name, directories_marker) {
			continue
		}
		if err := directories_dispose(handle, entry.name, path, refusal, trust); err != nil {
			return err
		}
	}
	return nil
}

// directories_tree refuses dir, a directory locked or about to be replaced,
// open as handle, when anything at any depth below it is one directories_entry
// or directories_explicit refuses, or a file directories_writable refuses.
// What directories_entry refuses, or the server cannot open, is not the
// server's (directories_alien), and is moved out (directories_dispose); what
// the others refuse is the server's, owned as it is: at a first lock, sealed
// set, they are not asked, since it is carried into a new object that takes
// the lock's DACL (directories_move), and at a re-lock it is refused where it
// is, so nothing of the server's is taken out for its permissions.
// Each directory is listed through its handle, and each entry opened as itself
// relative to it; a reparse point is refused, never followed. When sealed is
// set, each directory below, once judged and before what is in it is, is given
// its DACL on itself alone (directories_seal), protected, so no other account
// can open it, or make anything in it, by name from then on, and nothing is
// passed down to what it holds: the old directory a first lock replaces is
// judged so (directories_swap), each file by the entries it has had since
// before the lock.
func directories_tree(handle windows.Handle, dir string, sealed *windows.SECURITY_DESCRIPTOR, trust *directories_trust) error {
	listed, err := directories_list(handle, dir)
	if err != nil {
		return err
	}
	for _, entry := range listed {
		if err := directories_step(); err != nil {
			return err
		}
		path := directories_join(dir, entry.name)
		listable := entry.attributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && entry.attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0
		access := uint32(directories_reading)
		if listable {
			access |= windows.FILE_LIST_DIRECTORY
			if sealed != nil {
				access |= windows.WRITE_DAC
			}
		}
		child, err := directories_relative(handle, entry.name, access, windows.FILE_OPEN, 0)
		if errors.Is(err, fs.ErrNotExist) {
			continue // removed since it was listed: nothing to refuse
		}
		if err != nil {
			err = directories_failure(handle, entry.name, path, "open", err, trust)
		} else {
			err = directories_branch(child, path, listable, sealed, trust)
			windows.CloseHandle(child)
		}
		if err := directories_dispose(handle, entry.name, path, err, trust); err != nil {
			return err
		}
	}
	return nil
}

// directories_branch applies directories_tree's refusals to path, open as
// handle, and, when it is a directory, to what is below it, giving it sealed's
// DACL first when that is set. listable is whether its listing called it a
// directory, and so whether handle may list it: one listed as anything else
// that is a directory now was replaced while it was examined.
func directories_branch(handle windows.Handle, path string, listable bool, sealed *windows.SECURITY_DESCRIPTOR, trust *directories_trust) error {
	object, err := directories_examine(handle, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	// The server's own entry is carried at a first lock, sealed set, into a
	// new object that takes the lock's DACL whatever its own grants
	// (directories_move); a re-lock leaves it in place, so what it grants
	// another account is refused there. A file with other names is refused
	// at either (directories_linked).
	if err := directories_entry(path, object, trust.owners); err != nil {
		return err
	}
	if sealed == nil {
		if err := directories_explicit(path, object, trust.accounts); err != nil {
			return err
		}
	}
	if !object.directory() {
		if sealed != nil {
			return nil
		}
		return directories_writable(path, object, trust.accounts)
	}
	if !listable {
		return fmt.Errorf("%s was replaced while it was examined; start Mochi again", path)
	}
	if sealed != nil {
		if err := directories_seal(handle, path, sealed); err != nil {
			return err
		}
	}
	return directories_tree(handle, path, sealed, trust)
}

// directories_keep makes directories_marker directly in dir, open as handle,
// when it is missing, so dir is not empty, and reports whether it made one
// again. One already there is judged first (directories_kept): one another
// account owns, may change or holds a handle to, a hard link, a reparse point,
// or one whose permissions keep the server from reading them, is deleted, as
// itself, and made again, and a directory there is refused
// (directories_crowded). So is one spelt in another case (directories_spelt),
// which Windows would open as the marker and the server's other walks would
// not take for it. dir may be empty for a moment while a marker is made
// again, so the caller judges dir once more when one was, refusing it if it
// has been made a junction meanwhile (directories_ordinary).
func directories_keep(handle windows.Handle, dir string, trust *directories_trust) (bool, error) {
	path := directories_join(dir, directories_marker)
	listed, err := directories_list(handle, dir)
	if err != nil {
		return false, err
	}
	remade := false
	for _, entry := range listed {
		if directories_spelt(entry.name) {
			if err := directories_unkeep(handle, entry.name, directories_join(dir, entry.name), trust); err != nil {
				return false, err
			}
			remade = true
		}
	}
	// Opened to be judged, asking nothing another process's open could stop;
	// DELETE is asked only of one to be deleted (directories_unkeep).
	marker, err := directories_relative(handle, directories_marker, directories_reading, windows.FILE_OPEN_IF, 0)
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) {
		if err := directories_unkeep(handle, directories_marker, path, trust); err != nil {
			return false, err
		}
		remade = true
		marker, err = directories_relative(handle, directories_marker, directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	}
	if err != nil {
		if err := directories_dispose(handle, directories_marker, path, directories_failure(handle, directories_marker, path, "create", err, trust), trust); err != nil {
			return false, err
		}
		return true, directories_remark(handle, path, trust)
	}
	object, err := directories_examine(marker, trust)
	windows.CloseHandle(marker)
	if err != nil {
		return false, fmt.Errorf("read %s: %w", path, err)
	}
	if directories_kept(object, trust.owners, trust.accounts) {
		return remade, nil
	}
	if object.directory() && !object.reparse() {
		if err := directories_dispose(handle, directories_marker, path, directories_crowded(path, directories_proprietor(object.owner, object.account)), trust); err != nil {
			return false, err
		}
		return true, directories_remark(handle, path, trust)
	}
	if err := directories_unkeep(handle, directories_marker, path, trust); err != nil {
		return false, err
	}
	return true, directories_remark(handle, path, trust)
}

// directories_remark makes directories_marker, at path, in the directory
// handle has open, once what was at its name is gone.
func directories_remark(handle windows.Handle, path string, trust *directories_trust) error {
	marker, err := directories_relative(handle, directories_marker, directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		return directories_failure(handle, directories_marker, path, "create", err, trust)
	}
	windows.CloseHandle(marker)
	return nil
}

// directories_unkeep deletes name, at path in the directory parent has open,
// which is not the marker directories_keep keeps, as itself, through a handle
// that asks only DELETE and FILE_READ_ATTRIBUTES, both of which the lock on
// parent grants whatever the entry's own permissions say. A directory there,
// and one that cannot be deleted for what it is, is moved out
// (directories_crowded, directories_dispose). One already gone is nothing to
// delete.
func directories_unkeep(parent windows.Handle, name, path string, trust *directories_trust) error {
	handle, err := directories_relative(parent, name, directories_relocating, windows.FILE_OPEN, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return directories_dispose(parent, name, path, directories_failure(parent, name, path, "open", err, trust), trust)
	}
	defer windows.CloseHandle(handle)
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &information); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if information.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		var alien *directories_alien
		errors.As(directories_crowded(path, directories_maker(parent, name, trust)), &alien)
		return directories_expel(handle, name, alien, trust)
	}
	if err := directories_remove(handle); err != nil {
		return directories_dispose(parent, name, path, directories_failure(parent, name, path, "delete", err, trust), trust)
	}
	return nil
}

// directories_discard deletes entry, listed in the directory parent has open,
// at path, through a handle opened relative to parent, as itself: a reparse
// point of any kind is deleted, never followed, and a directory is sealed
// with sealed's DACL, when it is given, so no other account can make anything
// more in it by name, and emptied first, the same way, asking whether to stop
// before each entry (directories_step). One already gone is nothing to
// delete.
func directories_discard(parent windows.Handle, entry directories_listed, path string, sealed *windows.SECURITY_DESCRIPTOR, trust *directories_trust) error {
	listable := entry.attributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && entry.attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0
	access := uint32(windows.DELETE | windows.FILE_READ_ATTRIBUTES)
	if listable {
		access |= windows.FILE_LIST_DIRECTORY
		if sealed != nil {
			access |= windows.WRITE_DAC
		}
	}
	handle, err := directories_relative(parent, entry.name, access, windows.FILE_OPEN, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return directories_failure(parent, entry.name, path, "open", err, trust)
	}
	defer windows.CloseHandle(handle)
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &information); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if information.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		if !listable {
			return fmt.Errorf("%s was replaced while it was cleared; start Mochi again", path)
		}
		if sealed != nil {
			if err := directories_seal(handle, path, sealed); err != nil {
				return err
			}
		}
		listed, err := directories_list(handle, path)
		if err != nil {
			return err
		}
		for _, child := range listed {
			if err := directories_step(); err != nil {
				return err
			}
			inner := directories_join(path, child.name)
			if err := directories_dispose(handle, child.name, inner, directories_discard(handle, child, inner, sealed, trust), trust); err != nil {
				return err
			}
		}
	}
	if err := directories_remove(handle); err != nil {
		return directories_failure(parent, entry.name, path, "delete", err, trust)
	}
	return nil
}

// directories_move replaces name, at path in from, a directory handle, with a
// new object named again in into, at destination, and deletes it, every handle
// opened relative to the one above. A file is copied, with its times and
// attributes, read-only included, which the server gives some of its files. A
// directory is made again, and what it holds moved into the new one the same
// way, depth first. A junction or link set on an empty directory, which a
// handle from before the first lock could have done since the tree was
// judged, is deleted as itself, never followed, and an empty directory made in
// its place. Any other reparse point holds what the server cannot copy, and is
// refused (directories_entry). Anything else directories_entry refuses, by
// what it has been since before the lock, is not the server's, so what
// another account made is never given the server's ownership by a copy, and
// it is moved out (directories_dispose); a file of theirs with other names is
// refused where it is (directories_linked), never carried, since another
// account may have linked it in. What the server's accounts own is carried
// whatever its own DACL grants: the new object takes the lock's DACL
// instead, which is what a lock gives it, so nothing of the server's is moved
// out for its permissions. An entry already gone is nothing to move.
func directories_move(from windows.Handle, name, path string, into windows.Handle, again, destination string, trust *directories_trust) error {
	old, err := directories_relative(from, name, directories_replacing, windows.FILE_OPEN, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return directories_failure(from, name, path, "open", err, trust)
	}
	defer windows.CloseHandle(old)
	object, err := directories_examine(old, trust)
	if err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if object.reparse() {
		if !object.link() || !object.directory() {
			return directories_entry(path, object, trust.owners)
		}
		listed, err := directories_list(old, path)
		if err != nil {
			return err
		}
		if len(listed) > 0 {
			return directories_entry(path, object, trust.owners)
		}
		if err := directories_remove(old); err != nil {
			return directories_failure(from, name, path, "delete", err, trust)
		}
		fresh, err := directories_fresh(into, again, destination, trust)
		if err != nil {
			return err
		}
		windows.CloseHandle(fresh)
		return nil
	}
	if err := directories_entry(path, object, trust.owners); err != nil {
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
			if err := directories_step(); err != nil {
				return err
			}
			inner := directories_join(path, entry.name)
			if err := directories_dispose(old, entry.name, inner, directories_move(old, entry.name, inner, fresh, entry.name, directories_join(destination, entry.name), trust), trust); err != nil {
				return err
			}
		}
	} else if err := directories_copy(old, path, into, again, destination, trust, false); err != nil {
		return err
	}
	if err := directories_remove(old); err != nil {
		return directories_failure(from, name, path, "delete", err, trust)
	}
	return nil
}

// directories_fresh makes name, a directory, in into, at path, where it
// inherits the lock, and returns its handle for the caller to close. One there
// already, which an interrupted replacement made, is opened as found, and must
// be a directory directories_entry and directories_explicit accept: what is
// not the server's there is moved out (directories_dispose), and the
// directory made again, and one directories_explicit refuses is refused.
func directories_fresh(into windows.Handle, name, path string, trust *directories_trust) (windows.Handle, error) {
	handle, made, err := directories_make(into, name, directories_reading, directories_sharing, nil)
	if err != nil {
		return 0, directories_failure(into, name, path, "create", err, trust)
	}
	if made {
		return handle, nil
	}
	object, err := directories_examine(handle, trust)
	if err != nil {
		windows.CloseHandle(handle)
		return 0, fmt.Errorf("read %s: %w", path, err)
	}
	err = directories_entry(path, object, trust.owners)
	if err == nil {
		err = directories_explicit(path, object, trust.accounts)
	}
	if err == nil && !object.directory() {
		err = directories_stranger(path, "is not a directory, where the server makes one", directories_proprietor(object.owner, object.account), false)
	}
	if err == nil {
		return handle, nil
	}
	windows.CloseHandle(handle)
	if err := directories_dispose(into, name, path, err, trust); err != nil {
		return 0, err
	}
	handle, made, err = directories_make(into, name, directories_reading, directories_sharing, nil)
	if err == nil && !made {
		windows.CloseHandle(handle)
		err = fmt.Errorf("%s was made by another process as the server made it; start Mochi again", path)
	}
	if err != nil {
		return 0, directories_failure(into, name, path, "create", err, trust)
	}
	return handle, nil
}

// directories_copy copies old, the file at path, to a new file named name in
// into, at destination, with old's times and attributes, and flushes it. A
// file there already is a copy an interrupted replacement made, not known to
// be whole: it is deleted and copied again. Where check is set (a frozen copy
// the operator is to judge), old is read again once copied, and a copy of what
// changed while it was read fails as a sharing violation: whatever the volume
// makes of a handle sharing only reading, a process still writing to old
// through a view it mapped before leaves no torn copy. A move's copy, whose
// original is deleted once it is made, is not read twice.
func directories_copy(old windows.Handle, path string, into windows.Handle, name, destination string, trust *directories_trust, check bool) error {
	fresh, err := directories_relative(into, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	if errors.Is(err, fs.ErrExist) {
		if err := directories_stale(into, name, destination, trust); err != nil {
			return err
		}
		fresh, err = directories_relative(into, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	}
	if err != nil {
		return directories_failure(into, name, destination, "create", err, trust)
	}
	defer windows.CloseHandle(fresh)
	buffer := make([]byte, 1<<16)
	copied := sha256.New()
	for {
		// A stop is taken between chunks: the copy left is deleted and made
		// again by the next start, since it is not known to be whole.
		if err := directories_step(); err != nil {
			return err
		}
		var read uint32
		if err := windows.ReadFile(old, buffer, &read, nil); err != nil {
			return directories_failure(0, "", path, "read", err, trust)
		}
		if read == 0 {
			break
		}
		copied.Write(buffer[:read])
		for written := uint32(0); written < read; {
			var count uint32
			if err := windows.WriteFile(fresh, buffer[written:read], &count, nil); err != nil {
				if errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL) {
					var information windows.ByHandleFileInformation
					size := int64(-1)
					if windows.GetFileInformationByHandle(old, &information) == nil {
						size = int64(information.FileSizeHigh)<<32 | int64(information.FileSizeLow)
					}
					return directories_full(path, destination, size, err)
				}
				return fmt.Errorf("write %s: %w", destination, err)
			}
			if count == 0 {
				return fmt.Errorf("write %s: %w", destination, io.ErrShortWrite)
			}
			written += count
		}
	}
	if check {
		if _, err := windows.Seek(old, 0, 0); err != nil {
			return directories_failure(0, "", path, "read", err, trust)
		}
		again := sha256.New()
		for {
			if err := directories_step(); err != nil {
				return err
			}
			var read uint32
			if err := windows.ReadFile(old, buffer, &read, nil); err != nil {
				return directories_failure(0, "", path, "read", err, trust)
			}
			if read == 0 {
				break
			}
			again.Write(buffer[:read])
		}
		if !bytes.Equal(copied.Sum(nil), again.Sum(nil)) {
			return fmt.Errorf("%s changed while it was copied to %s; start Mochi again: %w", path, destination, windows.ERROR_SHARING_VIOLATION)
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
// interrupted copy left; a directory there, and what cannot be deleted for
// what it is, is moved out (directories_dispose).
func directories_stale(into windows.Handle, name, destination string, trust *directories_trust) error {
	stale, err := directories_relative(into, name, directories_relocating, windows.FILE_OPEN, 0)
	if err != nil {
		return directories_dispose(into, name, destination, directories_failure(into, name, destination, "open", err, trust), trust)
	}
	defer windows.CloseHandle(stale)
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(stale, &information); err != nil {
		return fmt.Errorf("read %s: %w", destination, err)
	}
	if information.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT == 0 {
		return directories_expel(stale, name, &directories_alien{path: destination, reason: "is a directory, where the server copies a file", made: directories_maker(into, name, trust)}, trust)
	}
	if err := directories_remove(stale); err != nil {
		return directories_dispose(into, name, destination, directories_failure(into, name, destination, "delete", err, trust), trust)
	}
	return nil
}

// directories_failure is err, why path, name in the directory parent has
// open, below a directory the server keeps, could not be opened, created,
// renamed, read or deleted (doing) to replace or clear it, as a refusal with
// the remedy for what stopped it. Another process's hold on it is
// directories_occupied (directories_held). Access denied and a directory not
// empty are judged by what is there (directories_cause); parent 0, a read of a
// file already open, judges nothing and takes them for a hold.
func directories_failure(parent windows.Handle, name, path, doing string, err error, trust *directories_trust) error {
	if directories_held(err) {
		return directories_occupied(path, err)
	}
	if errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL) {
		return directories_exhausted(doing, path, err)
	}
	if errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_DIR_NOT_EMPTY) {
		if parent == 0 {
			return directories_occupied(path, err)
		}
		return directories_cause(parent, name, path, err, trust)
	}
	return fmt.Errorf("%s %s: %w", doing, path, err)
}

// directories_held reports whether err says another process keeps what the
// server opened, renamed or deleted from it, which restarting the computer
// ends: a sharing violation (open without the sharing asked for), a lock
// violation (a byte range locked, as SQLite locks its databases), a mapped
// section, a pending delete, or a delete of a file a process runs as a
// program, which Windows reports as access denied with its own status.
func directories_held(err error) bool {
	for _, held := range []error{
		windows.ERROR_SHARING_VIOLATION,
		windows.ERROR_LOCK_VIOLATION,
		windows.ERROR_USER_MAPPED_FILE,
		windows.ERROR_DELETE_PENDING,
		windows.STATUS_DELETE_PENDING,
		windows.STATUS_CANNOT_DELETE,
	} {
		if errors.Is(err, held) {
			return true
		}
	}
	return false
}

// directories_opening is err, why path, a directory the server keeps or one
// a first lock left beside it, could not be opened, as a refusal: held by
// another process (directories_held), or as it is, which says when the server
// is denied it how to run it (directories_hint). Its remedy never removes it:
// what the server keeps is there.
func directories_opening(path string, err error) error {
	if directories_held(err) {
		return directories_occupied(path, err)
	}
	return fmt.Errorf("open %s: %w", path, err)
}

// directories_standard is FILE_STANDARD_INFO: a file's sizes, its number of
// names, and whether it is delete-pending or a directory.
type directories_standard struct {
	allocation int64
	end        int64
	links      uint32
	pending    bool
	directory  bool
	_          [2]byte
}

// directories_cause is the refusal for path, name in the directory parent has
// open, which Windows refused the server access to or would not delete since
// it is not empty, err, judged by what is there, read through a handle that
// asks only FILE_READ_ATTRIBUTES, which the lock on parent grants whatever its
// own permissions say, or, when even that is refused, by what parent's
// listing says it is. One delete-pending, or gone, is held by another process
// (directories_occupied); so is a directory not empty that is not a reparse
// point, which holds an entry another process keeps delete-pending or made
// since. A reparse point of any kind, and anything else the server is denied,
// which it did not make, since it can always read what it made, is not the
// server's, and is moved out whole, as itself, never through it
// (directories_alien, directories_barred): a running program's file, which
// is held, Windows reports with its own status (directories_held).
func directories_cause(parent windows.Handle, name, path string, err error, trust *directories_trust) error {
	handle, open := directories_relative(parent, name, windows.FILE_READ_ATTRIBUTES, windows.FILE_OPEN, 0)
	if errors.Is(open, windows.STATUS_DELETE_PENDING) || errors.Is(open, fs.ErrNotExist) {
		return directories_occupied(path, err)
	}
	if open != nil {
		attributes, listed := directories_attributes(parent, name, path)
		switch {
		case !listed:
			return directories_unknown(path, err)
		case attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0:
			return directories_stranger(path, "is a reparse point (a junction or link)", "", false)
		}
		return directories_barred(path, err)
	}
	defer windows.CloseHandle(handle)
	var standard directories_standard
	if windows.GetFileInformationByHandleEx(handle, windows.FileStandardInfo, (*byte)(unsafe.Pointer(&standard)), uint32(unsafe.Sizeof(standard))) == nil && standard.pending {
		return directories_occupied(path, err)
	}
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(handle, &information); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	if information.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		var tagged directories_tagged
		windows.GetFileInformationByHandleEx(handle, windows.FileAttributeTagInfo, (*byte)(unsafe.Pointer(&tagged)), uint32(unsafe.Sizeof(tagged)))
		if tagged.tag&directories_surrogate != 0 {
			return directories_stranger(path, "is a reparse point (a junction or link)", "", false)
		}
		return directories_stranger(path, fmt.Sprintf("is a reparse point (tag 0x%08x) that the server does not follow", tagged.tag), "", false)
	}
	if errors.Is(err, windows.ERROR_DIR_NOT_EMPTY) {
		return directories_occupied(path, err)
	}
	return directories_barred(path, err)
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

// directories_tagged is FILE_ATTRIBUTE_TAG_INFO: a file's attributes, which
// directories_examine has read already, and, when it is a reparse point, its
// reparse tag.
type directories_tagged struct {
	_   uint32
	tag uint32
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
	return directories_create(parent, name, access, disposition, options, directories_sharing, nil)
}

// What an open lets other opens of the same object do: directories_sharing,
// everything, so nothing the server opens stops another process; and
// directories_claiming, all but deleting, which a lock asks of a directory it
// is to rename or delete (directories_claim), so a second process locking the
// same directory at once, which asks for DELETE, is refused until the first
// is done.
const (
	directories_sharing  = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE | windows.FILE_SHARE_DELETE
	directories_claiming = windows.FILE_SHARE_READ | windows.FILE_SHARE_WRITE
)

// directories_create is directories_relative, sharing as share says, and
// giving what it creates descriptor, when that is set, in place of what it
// would inherit from parent. The error of a call that failed is a
// directories_status.
func directories_create(parent windows.Handle, name string, access, disposition, options, share uint32, descriptor *windows.SECURITY_DESCRIPTOR) (windows.Handle, error) {
	if err := directories_single(name); err != nil {
		return 0, err
	}
	return directories_native(parent, name, access, disposition, options, share, descriptor)
}

// directories_again opens what handle, a directory, has open again, relative
// to itself with no name, with access and share: such an open is of the
// directory it is relative to, so nothing by name comes between the two.
func directories_again(handle windows.Handle, access, share uint32) (windows.Handle, error) {
	return directories_native(handle, "", access, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE, share, nil)
}

// directories_relocating is what an open of something the server moves out
// asks for, and all it asks for: DELETE, which a rename needs, and
// FILE_READ_ATTRIBUTES, which tells a file from a directory, both of which the
// directory holding it grants, by FILE_DELETE_CHILD and FILE_LIST_DIRECTORY,
// whatever its own DACL says, so no DACL another account gave it keeps it in
// place. Such an open is made without SYNCHRONIZE, which only that DACL can
// grant, and so without synchronous I/O, which needs it (directories_native).
const directories_relocating = windows.DELETE | windows.FILE_READ_ATTRIBUTES

// directories_native is directories_create without the check of name, which
// directories_again leaves empty. Every open but one asking for
// directories_relocating alone also asks for SYNCHRONIZE, for synchronous
// I/O.
func directories_native(parent windows.Handle, name string, access, disposition, options, share uint32, descriptor *windows.SECURITY_DESCRIPTOR) (windows.Handle, error) {
	if access != directories_relocating {
		access |= windows.SYNCHRONIZE
		options |= windows.FILE_SYNCHRONOUS_IO_NONALERT
	}
	unicode, err := windows.NewNTUnicodeString(name)
	if err != nil {
		return 0, err
	}
	quality := windows.SECURITY_QUALITY_OF_SERVICE{ImpersonationLevel: windows.SecurityIdentification}
	quality.Length = uint32(unsafe.Sizeof(quality))
	attributes := windows.OBJECT_ATTRIBUTES{RootDirectory: parent, ObjectName: unicode, Attributes: windows.OBJ_CASE_INSENSITIVE, SecurityDescriptor: descriptor, SecurityQoS: &quality}
	attributes.Length = uint32(unsafe.Sizeof(attributes))
	var handle windows.Handle
	var block windows.IO_STATUS_BLOCK
	err = windows.NtCreateFile(&handle, access, &attributes, &block, nil, windows.FILE_ATTRIBUTE_NORMAL,
		share, disposition,
		options|windows.FILE_OPEN_REPARSE_POINT|windows.FILE_OPEN_FOR_BACKUP_INTENT, 0, 0)
	if status, ok := err.(windows.NTStatus); ok {
		return 0, directories_status{status}
	}
	if err != nil {
		return 0, err
	}
	return handle, nil
}

// directories_status is an NTSTATUS a call failed with: errors.Is finds it,
// and the Windows error it maps to, by which a caller tells a missing entry
// or one that exists, and it reads as that error. Windows maps a pending
// delete to access denied, which the status tells apart (directories_cause).
type directories_status struct {
	status windows.NTStatus
}

func (status directories_status) Error() string {
	return status.status.Errno().Error()
}

func (status directories_status) Unwrap() []error {
	return []error{status.status.Errno(), status.status}
}

// directories_make makes name, a directory, in the directory parent has open,
// with descriptor when that is set, sharing as share says (directories_create),
// and returns a handle to it with access, and true. One another process made
// first is opened as found, and judged as that, and false.
func directories_make(parent windows.Handle, name string, access, share uint32, descriptor *windows.SECURITY_DESCRIPTOR) (windows.Handle, bool, error) {
	handle, err := directories_create(parent, name, access, windows.FILE_CREATE, windows.FILE_DIRECTORY_FILE, share, descriptor)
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
		return directories_status{status}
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
// closed. The delete is asked of NtSetInformationFile, whose error is a
// directories_status, so a delete Windows refuses because a process runs the
// file as a program is told from one refused for its permissions
// (directories_held).
func directories_remove(handle windows.Handle) error {
	dispose := func(class uint32, information unsafe.Pointer, size uintptr) error {
		var block windows.IO_STATUS_BLOCK
		err := windows.NtSetInformationFile(handle, &block, (*byte)(information), uint32(size), class)
		if status, ok := err.(windows.NTStatus); ok {
			return directories_status{status}
		}
		return err
	}
	flags := uint32(windows.FILE_DISPOSITION_DELETE | windows.FILE_DISPOSITION_POSIX_SEMANTICS | windows.FILE_DISPOSITION_IGNORE_READONLY_ATTRIBUTE)
	err := dispose(windows.FileDispositionInformationEx, unsafe.Pointer(&flags), unsafe.Sizeof(flags))
	if !errors.Is(err, windows.ERROR_INVALID_PARAMETER) && !errors.Is(err, windows.ERROR_NOT_SUPPORTED) && !errors.Is(err, windows.ERROR_INVALID_FUNCTION) && !errors.Is(err, windows.STATUS_INVALID_INFO_CLASS) {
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
	return dispose(windows.FileDispositionInformation, unsafe.Pointer(&remove), 1)
}

// directories_attributes is what the listing of the directory parent has open
// says name, at path, is, its attributes, read without opening it, and whether
// it is listed at all: false when it is not, or when the listing fails.
func directories_attributes(parent windows.Handle, name, path string) (uint32, bool) {
	listed, err := directories_enumerate(parent, filepath.Dir(path))
	if err != nil {
		return 0, false
	}
	for _, entry := range listed {
		if strings.EqualFold(entry.name, name) {
			return entry.attributes, true
		}
	}
	return 0, false
}

// directories_enumerate lists what handle, a directory open as path, holds,
// whatever handle was opened with, through a second handle to the same
// object, opened relative to it with no name, so nothing can come between
// them, and asking FILE_LIST_DIRECTORY only for as long as the listing takes:
// the walk opens the directories it passes with no access another process's
// open can stop (directories_reading), so a handle another account holds on
// one of them without sharing reading stops only what must list it.
func directories_enumerate(handle windows.Handle, path string) ([]directories_listed, error) {
	listing, err := directories_again(handle, directories_reading|windows.FILE_LIST_DIRECTORY, directories_sharing)
	if directories_held(err) {
		return nil, directories_busy(path, err, "listing it")
	}
	if err != nil {
		return nil, directories_opening(path, err)
	}
	defer windows.CloseHandle(listing)
	return directories_list(listing, path)
}

// directories_list lists what handle, a directory open with
// FILE_LIST_DIRECTORY, path, holds, through the handle itself rather than by
// name (directories_batch).
func directories_list(handle windows.Handle, path string) ([]directories_listed, error) {
	listed := []directories_listed{}
	for first := true; ; first = false {
		entries, more, err := directories_batch(handle, path, first)
		if err != nil {
			return nil, err
		}
		if !more {
			return listed, nil
		}
		listed = append(listed, entries...)
	}
}

// directories_batch reads the next of what handle, a directory open with
// FILE_LIST_DIRECTORY, path, holds, through the handle itself rather than by
// name (directories_listing): as many entries as fill a buffer, from the first
// when first is set. more is false, with no entries, once there are none
// left. The buffer is its own, so a walk that goes into each directory it
// meets before reading on holds no listing's buffer as it goes deeper.
func directories_batch(handle windows.Handle, path string, first bool) ([]directories_listed, bool, error) {
	buffer := make([]uint64, 8192) // 64 KiB, aligned as the entries need
	data := unsafe.Slice((*byte)(unsafe.Pointer(&buffer[0])), len(buffer)*8)
	class := uint32(windows.FileFullDirectoryInfo)
	if first {
		class = windows.FileFullDirectoryRestartInfo
	}
	err := windows.GetFileInformationByHandleEx(handle, class, &data[0], uint32(len(data)))
	if errors.Is(err, windows.ERROR_NO_MORE_FILES) {
		return nil, false, nil
	}
	if errors.Is(err, windows.ERROR_FILE_NOT_FOUND) && first {
		return nil, false, nil // an empty volume root, which lists not even . and ..
	}
	if err != nil {
		return nil, false, fmt.Errorf("list %s: %w", path, err)
	}
	entries, valid := directories_listing(data)
	if !valid {
		return nil, false, fmt.Errorf("list %s: the listing is malformed", path)
	}
	return entries, true, nil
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
	if object.reparse() {
		var tagged directories_tagged
		if err := windows.GetFileInformationByHandleEx(handle, windows.FileAttributeTagInfo, (*byte)(unsafe.Pointer(&tagged)), uint32(unsafe.Sizeof(tagged))); err != nil {
			return object, fmt.Errorf("read its reparse tag: %w", err)
		}
		object.tag = tagged.tag
		if object.tag == directories_mount {
			buffer := make([]byte, windows.MAXIMUM_REPARSE_DATA_BUFFER_SIZE)
			var returned uint32
			if windows.DeviceIoControl(handle, windows.FSCTL_GET_REPARSE_POINT, nil, 0, &buffer[0], uint32(len(buffer)), &returned, nil) == nil {
				object.volume = directories_mounted(buffer[:returned])
			}
		}
	}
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
// directories_trusted accepts in DACL entries, owners, those it accepts as
// owners, and the names of the SIDs it has looked up; and what its refusals
// say: elevated, whether the server runs as SYSTEM or an elevated
// administrator (directories_elevated), kept, the data or cache directory a
// lock is at work in, or the file a check judges, beside which what is not
// the server's is moved out, moved, what has been (directories_expel), and
// haven, the directory it was moved into, open, at refuge, which the start
// keeps open until it is done (release). configured is a check of a file the
// configuration names (ini_judged), whose move is copied by ini_returned,
// within ini_frozen_maximum, rather than by directories_expel.
type directories_trust struct {
	accounts   []string
	owners     []string
	names      map[string]string
	elevated   bool
	kept       string
	moved      []directories_movement
	places     []windows.Handle
	haven      windows.Handle
	refuge     string
	configured bool
	// frozen is how many bytes this start's copies of what it moved
	// (directories_frozen) have taken, held within directories_frozen_maximum.
	frozen int64
}

// directories_frozen_maximum bounds the bytes one start copies of what it
// moves out (directories_frozen), so files another account planted cost at
// most that much in copies however large they are; a file past what is left
// is moved but not copied, and the refusal says to write it anew.
const directories_frozen_maximum = 1 << 30

// directories_frozen_entry is the least each entry of a copy is charged
// against directories_frozen_maximum (directories_frozen_charge): a cluster,
// what the volume spends on it however small, so a planted tree of empty files
// and directories is bounded as surely as one large file. A directory's copy
// charges each entry it reaches before it opens it, whether or not it is
// copied in the end, so what a copy does is bounded as well as what it writes.
const directories_frozen_entry = 4096

// directories_frozen_charge takes what one entry of a copy costs, its size and
// never less than directories_frozen_entry, less paid, what was taken for it
// already, from what is left of the start's directories_frozen_maximum. False,
// and nothing taken, when it does not fit.
func directories_frozen_charge(trust *directories_trust, size, paid int64) bool {
	size = max(size, directories_frozen_entry) - paid
	if size > directories_frozen_maximum-trust.frozen {
		return false
	}
	trust.frozen += size
	return true
}

// release closes the directory what was moved out went into, and the places
// in it moves went into, once the start is done with them; a place still
// marked pending is named by the next start (directories_recall).
func (trust *directories_trust) release() {
	if trust.haven != 0 {
		windows.CloseHandle(trust.haven)
		trust.haven, trust.refuge = 0, ""
	}
	for _, place := range trust.places {
		windows.CloseHandle(place)
	}
	trust.places = nil
}

// shelter opens the directory beside trust.kept that what is not the
// server's is moved into (directories_expel), and gives its path: one an
// earlier start made, found in the directory holding kept by what marks it as
// the server's, its exact DACL among them (directories_keeper), never by its
// name alone, or one made now, through the handle of that directory, walked
// to as every walk is, with that DACL, the lock's with the mark
// directories_keeping, protected, set as it is made, under a random name, so
// no other account can make anything in it, nor have made it in advance at a
// name it could know. A move into it is a rename on kept's volume. The
// operator deletes it once what was moved there has been dealt with. The
// start keeps the one it found or made open, and moves everything into it.
func (trust *directories_trust) shelter() (windows.Handle, string, error) {
	if trust.haven != 0 {
		return trust.haven, trust.refuge, nil
	}
	haven, refuge, err := trust.harbour()
	if err == nil {
		trust.haven, trust.refuge = haven, refuge
	}
	return haven, refuge, err
}

// harbour finds or makes the directory shelter gives.
func (trust *directories_trust) harbour() (windows.Handle, string, error) {
	if trust.kept == "" {
		return 0, "", errors.New("no data or cache directory is being locked")
	}
	descriptor, _, target, err := directories_parse(directories_unfinished(directories_keeping, trust.accounts...))
	if err != nil {
		return 0, "", err
	}
	way, err := directories_reach(trust.kept, "", false, false, 0, trust)
	if err != nil {
		return 0, "", err
	}
	defer windows.CloseHandle(way.handle)
	listed, err := directories_enumerate(way.handle, way.path)
	if err != nil {
		return 0, "", err
	}
	for _, entry := range listed {
		if !strings.HasPrefix(strings.ToLower(entry.name), strings.ToLower(way.name)+directories_removal) {
			continue
		}
		object, identifier, err := directories_inspect(way.handle, entry.name, trust)
		if err != nil || !directories_keeper(entry.name, way.name, object, trust.owners, target) {
			continue
		}
		path := directories_join(way.path, entry.name)
		if shelter, err := directories_claim(way.handle, entry.name, path, identifier, directories_reading); err == nil {
			return shelter, path, nil
		}
	}
	name := way.name + directories_removal + directories_unique()
	path := directories_join(way.path, name)
	made, created, err := directories_make(way.handle, name, directories_reading, directories_sharing, descriptor)
	if err != nil {
		return 0, "", fmt.Errorf("create %s: %w", path, err)
	}
	if !created {
		windows.CloseHandle(made)
		return 0, "", fmt.Errorf("%s was made by another process as the server made it", path)
	}
	return made, path, nil
}

// directories_dispose is err, met judging name, at path in the directory
// parent has open, which is locked or sealed: when it refuses that entry as
// what is not the server's (directories_alien), the entry is moved out
// (directories_expel) and nil returned, so the judging goes on past it, and
// otherwise err as it is.
func directories_dispose(parent windows.Handle, name, path string, err error, trust *directories_trust) error {
	var alien *directories_alien
	if !errors.As(err, &alien) || !strings.EqualFold(alien.path, path) {
		return err
	}
	entry, opened := directories_relative(parent, name, directories_relocating, windows.FILE_OPEN, 0)
	if errors.Is(opened, fs.ErrNotExist) {
		return nil // gone since it was judged: nothing to move
	}
	if opened != nil {
		return directories_unmoved(alien, opened, directories_held(opened), directories_forbidden(opened))
	}
	defer windows.CloseHandle(entry)
	return directories_expel(entry, name, alien, trust)
}

// directories_forbidden reports whether err is Windows denying the account
// the server runs as what it asked, rather than another process holding
// what it asked for (directories_held), which Windows reports as a denial
// too.
func directories_forbidden(err error) bool {
	return errors.Is(err, windows.ERROR_ACCESS_DENIED) && !directories_held(err)
}

// directories_maker is how a refusal names who made name, in the directory
// parent has open, read as itself through a handle of its own, or empty when
// that cannot be read.
func directories_maker(parent windows.Handle, name string, trust *directories_trust) string {
	object, _, err := directories_inspect(parent, name, trust)
	if err != nil {
		return ""
	}
	return directories_proprietor(object.owner, object.account)
}

// directories_expel moves what entry has open, opened with
// directories_relocating alone, named name, refused as alien, as itself, into
// a directory of its own the server makes for it in the shelter beside the
// directory it keeps (shelter), with the lock's DACL, protected, and a random
// name, so that what it moves meets nothing of the same name and nothing
// another account chose, and records the move for the start's refusal
// (directories_reported), with whether entry is a directory, whose files
// alone are copied back, read through entry first: what cannot be read so is
// not moved, since its refusal could not say how to put it back. A rename
// follows no junction or link and touches nothing in what it moves. The
// directory made for it is deleted again when the move fails. It carries
// directories_pending's mark until the refusal naming the move is made
// (announce), kept open until then in trust.places, so a start that stops
// between the two leaves a place the next one names (directories_recall).
// It is made and held sharing no deletion, so another start looking for
// such places at once cannot open it to name or delete it as an earlier
// start's.
func directories_expel(entry windows.Handle, name string, alien *directories_alien, trust *directories_trust) error {
	var information windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(entry, &information); err != nil {
		return directories_unmoved(alien, err, directories_held(err), directories_forbidden(err))
	}
	directory := information.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0
	shelter, holding, err := trust.shelter()
	if err != nil {
		return directories_homeless(alien, filepath.Dir(trust.kept), err, directories_held(err), directories_forbidden(err))
	}
	descriptor, _, _, err := directories_parse(directories_unfinished(directories_pending, trust.accounts...))
	if err != nil {
		return err
	}
	called := directories_unique()
	place := directories_join(holding, called)
	made, created, err := directories_make(shelter, called, directories_reading|windows.DELETE|windows.WRITE_DAC, directories_claiming, descriptor)
	if err == nil && !created {
		windows.CloseHandle(made)
		err = fmt.Errorf("%s was made by another process as the server made it", place)
	}
	if err != nil {
		return directories_homeless(alien, holding, err, directories_held(err), directories_forbidden(err))
	}
	// Recorded before the move, so a start that stops between the two leaves
	// the next one the way back (directories_recalled).
	move := directories_movement{path: alien.path, reason: alien.reason, made: alien.made, place: place, restore: alien.restore, directory: directory}
	record := directories_inscribe(made, name, move)
	if err := directories_rename(entry, made, name); err != nil {
		if record != "" {
			directories_erase(made, record)
		}
		directories_remove(made)
		windows.CloseHandle(made)
		return directories_unmoved(alien, err, directories_held(err), directories_forbidden(err))
	}
	// What whoever put it there may put back is copied in its place, and the
	// copy, which no other account can change, is what the refusal names
	// (directories_frozen_back), recorded with the move. A file the
	// configuration names is copied by ini_returned instead.
	if move.restore && !trust.configured {
		move.checked, move.held, move.partial = directories_freeze(made, place, name, directory, trust)
		directories_inscribe(made, name, move)
	}
	trust.places = append(trust.places, made)
	trust.moved = append(trust.moved, move)
	return nil
}

// directories_freeze copies what was moved into place, open as handle, under
// name, into a new entry beside it, name with -checked after it, which takes
// the place's DACL, so only the server's accounts can change it, as what was
// moved, which keeps its owner, its own list and every handle open to it,
// may still be changed by the account that made it: a file read through a
// handle of its own sharing reading alone, so no process writes to it as it
// is copied (directories_frozen); a directory made again, with each regular
// file in it copied so and each directory in it made again, to
// directories_frozen_depth levels below. It returns the copy's path, empty
// when there is none, as once what is left of directories_frozen_maximum
// covers not one entry, when nothing is opened; held, a file another process
// held open for writing, of which there is then no copy; and partial, a
// directory's copy that lacks something it held: a file another process held
// open for writing, one that could not be read or copied, what is neither a
// regular file nor a directory, as a link or a junction is, which is never
// followed, or what lay past the maximum or deeper than
// directories_frozen_depth.
func directories_freeze(handle windows.Handle, place, name string, directory bool, trust *directories_trust) (string, bool, bool) {
	if directories_frozen_maximum-trust.frozen < directories_frozen_entry {
		return "", false, false
	}
	frozen := name + "-checked"
	destination := directories_join(place, frozen)
	if !directory {
		copied, held := directories_frozen(handle, name, directories_join(place, name), handle, frozen, destination, 0, trust)
		if !copied {
			return "", held, false
		}
		return destination, false, false
	}
	source, err := directories_relative(handle, name, directories_reading, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE)
	if err != nil {
		return "", false, false
	}
	defer windows.CloseHandle(source)
	if object, err := directories_examine(source, trust); err != nil || object.reparse() || !object.directory() {
		return "", false, false
	}
	duplicate, made, err := directories_make(handle, frozen, directories_reading, directories_sharing, nil)
	if err != nil {
		return "", false, false
	}
	defer windows.CloseHandle(duplicate)
	if !made {
		return "", false, false
	}
	return destination, false, directories_frozen_tree(source, directories_join(place, name), duplicate, destination, 0, trust)
}

// directories_frozen_depth bounds how many directories deep below what was
// moved its copy goes (directories_frozen_tree). Each level the copy is in
// holds three handles open, its listing, the directory and its copy, and
// names a longer path, so a tree planted as deep as
// directories_frozen_maximum's entries reach would hold hundreds of
// thousands of handles and paths of gigabytes between them; however deep a
// tree, a copy holds at most so many. What lies deeper is not copied, the
// copy said to lack it. The server's own trees are a few levels deep.
const directories_frozen_depth = 64

// directories_frozen_tree copies what source, a directory open at path,
// depth directories below what was moved, holds into duplicate, the
// directory made for it at destination, as directories_freeze says, and
// reports whether the copy lacks anything it holds. It reads source a batch
// at a time (directories_batch), never holding a listing whole, and charges
// each entry before anything of it is opened (directories_frozen_charge). A
// stop the server is told of ends it, as does what is left of
// directories_frozen_maximum covering not one more entry, the copy lacking
// what was not reached, and a directory past directories_frozen_depth is not
// opened.
func directories_frozen_tree(source windows.Handle, path string, duplicate windows.Handle, destination string, depth int, trust *directories_trust) bool {
	listing, err := directories_again(source, directories_reading|windows.FILE_LIST_DIRECTORY, directories_sharing)
	if err != nil {
		return true
	}
	defer windows.CloseHandle(listing)
	partial := false
	for first := true; ; first = false {
		listed, more, err := directories_batch(listing, path, first)
		if err != nil {
			return true
		}
		if !more {
			return partial
		}
		for _, entry := range listed {
			if directories_step() != nil || !directories_frozen_charge(trust, 0, 0) {
				return true
			}
			inner, copied := directories_join(path, entry.name), directories_join(destination, entry.name)
			switch {
			case entry.attributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0:
				partial = true
			case entry.attributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 && depth >= directories_frozen_depth:
				partial = true
			case entry.attributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0:
				child, err := directories_relative(source, entry.name, directories_reading, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE)
				if err != nil {
					partial = true
					continue
				}
				object, err := directories_examine(child, trust)
				if err != nil || object.reparse() || !object.directory() {
					windows.CloseHandle(child)
					partial = true
					continue
				}
				made, fresh, err := directories_make(duplicate, entry.name, directories_reading, directories_sharing, nil)
				if err != nil || !fresh {
					if err == nil {
						windows.CloseHandle(made)
					}
					windows.CloseHandle(child)
					partial = true
					continue
				}
				if directories_frozen_tree(child, inner, made, copied, depth+1, trust) {
					partial = true
				}
				windows.CloseHandle(made)
				windows.CloseHandle(child)
			default:
				if done, _ := directories_frozen(source, entry.name, inner, duplicate, entry.name, copied, directories_frozen_entry, trust); !done {
					partial = true
				}
			}
		}
	}
}

// directories_frozen copies name, a regular file in the directory parent has
// open, at path, into a new file named frozen in into, at destination, read
// through a handle sharing no writing, so no process writes to it while it
// is copied, and one still holding it open for writing refuses the open:
// held then. Deleting is shared, so the handle the move was made through,
// which asked for it alone and is still open, does not refuse it. What is not
// a regular file is not copied, nor one costing more than paid, what its
// directory's copy charged for it already, and what is left of the start's
// directories_frozen_maximum (directories_frozen_charge), and a copy cut short
// is deleted, never left to be taken for whole; one that saw the file change
// while it was read is deleted too, and held. True once it is copied.
func directories_frozen(parent windows.Handle, name, path string, into windows.Handle, frozen, destination string, paid int64, trust *directories_trust) (bool, bool) {
	source, err := directories_create(parent, name, directories_reading|windows.FILE_READ_DATA, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE, windows.FILE_SHARE_READ|windows.FILE_SHARE_DELETE, nil)
	if err != nil {
		return false, errors.Is(err, windows.ERROR_SHARING_VIOLATION)
	}
	defer windows.CloseHandle(source)
	object, err := directories_examine(source, trust)
	if err != nil || object.reparse() || object.directory() || object.attributes&ini_device != 0 {
		return false, false
	}
	var information windows.ByHandleFileInformation
	if windows.GetFileInformationByHandle(source, &information) != nil {
		return false, false
	}
	if !directories_frozen_charge(trust, int64(information.FileSizeHigh)<<32|int64(information.FileSizeLow), paid) {
		return false, false
	}
	if err := directories_copy(source, path, into, frozen, destination, trust, true); err != nil {
		if partial, err := directories_relative(into, frozen, directories_relocating, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE); err == nil {
			directories_remove(partial)
			windows.CloseHandle(partial)
		}
		return false, errors.Is(err, windows.ERROR_SHARING_VIOLATION)
	}
	return true, false
}

// directories_inscribe writes the record of move, of name, into the place
// open as place (directories_noting), replacing an earlier record of it, and
// returns the record's name; empty when it could not be written, which stops
// no move: a place without a record is named for the operator to check
// before deleting anything (directories_reported). Only the server's
// accounts can change a place.
func directories_inscribe(place windows.Handle, name string, move directories_movement) string {
	record := directories_record(name)
	file, err := directories_relative(place, record, windows.GENERIC_WRITE|directories_reading, windows.FILE_OVERWRITE_IF, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		return ""
	}
	defer windows.CloseHandle(file)
	data := directories_noting(move, name)
	for written := 0; written < len(data); {
		var count uint32
		if err := windows.WriteFile(file, data[written:], &count, nil); err != nil || count == 0 {
			return ""
		}
		written += int(count)
	}
	if err := windows.FlushFileBuffers(file); err != nil {
		return ""
	}
	return record
}

// directories_erase deletes name, a file the server made in the directory
// parent has open, through a handle of its own.
func directories_erase(parent windows.Handle, name string) {
	file, err := directories_relative(parent, name, directories_reading|windows.DELETE, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		return
	}
	directories_remove(file)
	windows.CloseHandle(file)
}

// directories_recollected is the move the record in the place open as
// handle, at path, says went into it (directories_noted), and the name what
// was moved has there, which held, what the place holds, must list: read
// through a handle of its own, a regular file of one name the server's
// accounts own, of at most directories_record_maximum bytes. The copy the
// record names (ini_frozen) is kept only while the place still holds it, and
// with it the copy's destination for a file [files] domains names. False
// when the place holds no such record.
func directories_recollected(handle windows.Handle, path string, held []directories_listed, trust *directories_trust) (directories_movement, string, bool) {
	names := map[string]bool{}
	for _, entry := range held {
		names[strings.ToLower(entry.name)] = true
	}
	for _, record := range []string{"~record", "~record~"} {
		if !names[record] {
			continue
		}
		file, err := directories_relative(handle, record, directories_reading|windows.FILE_READ_DATA, windows.FILE_OPEN, windows.FILE_NON_DIRECTORY_FILE)
		if err != nil {
			continue
		}
		object, err := directories_examine(file, trust)
		data := []byte{}
		if err == nil && !object.reparse() && object.links == 1 && directories_trusted(object.owner, trust.owners) {
			buffer := make([]byte, directories_record_maximum+1)
			for len(data) <= directories_record_maximum {
				var read uint32
				if windows.ReadFile(file, buffer[:directories_record_maximum+1-len(data)], &read, nil) != nil || read == 0 {
					break
				}
				data = append(data, buffer[:read]...)
			}
		}
		windows.CloseHandle(file)
		move, name, ok := directories_noted(data, path)
		if !ok || strings.EqualFold(name, record) || !names[strings.ToLower(name)] {
			continue
		}
		if move.checked != "" && !names[strings.ToLower(name+"-checked")] {
			move.checked = ""
			if move.setting != "" {
				move.copy = ""
			}
		}
		return move, name, true
	}
	return directories_movement{}, "", false
}

// directories_announced is the refusal of the start trust judged when it
// moved what is not the server's out (directories_reported), err leading, or
// err as it is when it moved nothing. Each place a move went into is given
// the lock's DACL first, its directories_pending mark taken off, so the next
// start does not name it again (directories_recall); a place it cannot be
// taken off is named again then.
func directories_announced(err error, trust *directories_trust) error {
	if len(trust.moved) == 0 {
		return err
	}
	descriptor, _, _, failed := directories_parse(directories_descriptor(trust.accounts...))
	for _, place := range trust.places {
		if failed == nil {
			directories_seal(place, "", descriptor)
		}
		windows.CloseHandle(place)
	}
	trust.places = nil
	reported := directories_reported(trust.moved, err)
	// The whole report is also written where what it names was moved, which
	// only the server's accounts and the administrators can read, so an event
	// log entry can name it however many entries were moved (main_event).
	var report *directories_report
	if trust.haven != 0 && errors.As(reported, &report) {
		report.file = directories_account(trust.haven, trust.refuge, reported.Error())
		report.count = len(trust.moved)
	}
	return reported
}

// directories_account writes text, a start's report, to a new file of a
// random name in the shelter open as haven, at refuge, and returns its path;
// empty when it could not be written whole.
func directories_account(haven windows.Handle, refuge, text string) string {
	name := "report-" + directories_unique() + ".txt"
	file, err := directories_relative(haven, name, windows.GENERIC_WRITE|directories_reading, windows.FILE_CREATE, windows.FILE_NON_DIRECTORY_FILE)
	if err != nil {
		return ""
	}
	defer windows.CloseHandle(file)
	data := []byte(text + "\r\n")
	for written := 0; written < len(data); {
		var count uint32
		if err := windows.WriteFile(file, data[written:], &count, nil); err != nil || count == 0 {
			return ""
		}
		written += int(count)
	}
	if err := windows.FlushFileBuffers(file); err != nil {
		return ""
	}
	return directories_join(refuge, name)
}

// directories_recall looks through the directory parent has open, at path,
// for the directories a refusal moves what is not the server's into, beside
// stem, the directory the server keeps or the file it reads there, as shelter
// finds them, for a place an earlier start made, and moved what was not the
// server's into, but stopped before the refusal naming it was made, which
// still carries directories_pending's mark: each that holds what it moved is
// named with this start's moves, an earlier one (directories_movement), and
// kept open in trust.places until they are (directories_announced); one
// holding nothing, made by a start that stopped before it moved anything
// into it, is deleted. What it cannot read is passed over, for a later start
// to name: looking stops no start.
func directories_recall(parent windows.Handle, path, stem string, trust *directories_trust) {
	_, _, target, err := directories_parse(directories_unfinished(directories_keeping, trust.accounts...))
	if err != nil {
		return
	}
	listed, err := directories_enumerate(parent, path)
	if err != nil {
		return
	}
	for _, entry := range listed {
		if !strings.HasPrefix(strings.ToLower(entry.name), strings.ToLower(stem)+directories_removal) {
			continue
		}
		object, identifier, err := directories_inspect(parent, entry.name, trust)
		if err != nil || !directories_keeper(entry.name, stem, object, trust.owners, target) {
			continue
		}
		holding := directories_join(path, entry.name)
		shelter, err := directories_claim(parent, entry.name, holding, identifier, directories_reading)
		if err != nil {
			continue
		}
		places, _ := directories_enumerate(shelter, holding)
		for _, place := range places {
			directories_recalled(shelter, holding, place.name, trust)
		}
		windows.CloseHandle(shelter)
	}
}

// directories_recalled names, or deletes when it holds nothing, the place
// called name in shelter, at holding, when it still carries
// directories_pending's mark and is the server's (directories_recall),
// opened asking DELETE and sharing none: one the start that made it still
// holds, sharing no deletion, is that start's to name, and is passed over.
func directories_recalled(shelter windows.Handle, holding, name string, trust *directories_trust) {
	object, _, err := directories_inspect(shelter, name, trust)
	if err != nil || !object.directory() || object.reparse() || !directories_trusted(object.owner, trust.owners) || !object.protected || directories_marked(object) != directories_pending {
		return
	}
	place := directories_join(holding, name)
	handle, err := directories_create(shelter, name, directories_reading|windows.FILE_LIST_DIRECTORY|windows.DELETE|windows.WRITE_DAC, windows.FILE_OPEN, windows.FILE_DIRECTORY_FILE, directories_claiming, nil)
	if err != nil {
		return // held by the start that made it, which names it itself
	}
	held, err := directories_list(handle, place)
	if err != nil || len(held) == 0 {
		if err == nil {
			directories_remove(handle)
		}
		windows.CloseHandle(handle)
		return
	}
	trust.places = append(trust.places, handle)
	// The record the start that moved it wrote says what it was, why it was
	// moved and the way back, as that start would have said.
	if move, name, found := directories_recollected(handle, place, held, trust); found {
		if made := directories_maker(handle, name, trust); made != "" {
			move.made = made
		}
		trust.moved = append(trust.moved, move)
		return
	}
	// Without one, what was moved is what is neither a record nor a copy the
	// server made of it, and is named for the operator to check before
	// deleting anything.
	moved := held[0]
	for _, entry := range held {
		lower := strings.ToLower(entry.name)
		if lower != "~record" && lower != "~record~" && !strings.HasSuffix(lower, "-checked") {
			moved = entry
			break
		}
	}
	trust.moved = append(trust.moved, directories_movement{path: moved.name, place: place, made: directories_maker(handle, moved.name, trust), directory: moved.attributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0, earlier: true, unrecorded: true})
}

// directories_trusting is a directories_trust for accounts, the accounts
// directories_accounts reads, trusted as owners and in DACL entries alike:
// what the server creates is owned by one of them or a well-known owner
// (directories_trusted).
func directories_trusting(accounts []string) *directories_trust {
	return &directories_trust{accounts: slices.Clone(accounts), owners: slices.Clone(accounts), names: map[string]string{}}
}

// learn names object's owner and each account its DACL grants to that is not
// trusted, for a refusal.
func (trust *directories_trust) learn(object *directories_object) {
	if object.owner != "" && !directories_trusted(object.owner, trust.owners) {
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
