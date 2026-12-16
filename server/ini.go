// Mochi server: Read ini file (thin shim over core/common/ini), and create
// mochi.conf from its shipped default, refusing either on Windows when another
// account may have planted it.
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"core/common/ini"

	goini "gopkg.in/ini.v1"
)

// ini_create makes the configuration file at path from the default beside it,
// path + ".default", when there is no file at path. The Windows installer ships
// only the default: Windows Installer replaces an unversioned file it judges
// unedited by its dates, which a copied or restored mochi.conf can pass for, so
// the live file must be one no installer holds.
//
// folder, ini_folder, is applied first, before anything in path's directory
// is opened by name. check, ini_check, is applied to the default before it is
// read, since any local account may create it before the installer writes it.
// With no default there is nothing to create, and checking path then reports
// the missing file.
//
// The configuration appears whole or not at all: the default's bytes are
// written and synced to a temporary name of its own (ini_temporary), random
// and created exclusively, which is then put at path without replacing a file
// there, however late it appeared (ini_place): moved on Windows, linked and
// removed elsewhere. A crash leaves at most that file, which the next start
// removes (ini_strays), never a partial configuration that would load as one
// the operator never wrote. Whatever another account makes beside path, at a
// name it could know, stops nothing.
func ini_create(path string, folder, check func(string) error) error {
	if err := folder(path); err != nil {
		return err
	}
	// Removed whether or not the configuration was made: a crash between the
	// link and the removal leaves one as the configuration's second name.
	ini_strays(path)
	if _, err := os.Lstat(path); err == nil {
		return nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if err := ini_pending(path); err != nil {
		return err
	}
	err := check(path + ".default")
	var source []byte
	if err == nil {
		source, err = os.ReadFile(path + ".default")
	}
	if errors.Is(err, fs.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	temporary := path + ".temporary-" + random_alphanumeric(16)
	if err := ini_write(temporary, source); err != nil {
		// What is at the name already is not this start's to remove.
		if !errors.Is(err, fs.ErrExist) {
			os.Remove(temporary)
		}
		return err
	}
	err = ini_place(temporary, path)
	if err == nil {
		return nil
	}
	// A configuration that appeared meanwhile is kept, for ini_check to judge.
	// Left in place, the temporary file could be a second name of the
	// configuration, which ini_check refuses.
	removed := os.Remove(temporary)
	if !errors.Is(err, fs.ErrExist) {
		return err
	}
	return removed
}

// ini_temporary reports whether name, an entry of the directory path is in,
// is a name ini_create writes its copy under: path's last name with
// .temporary-, then sixteen letters and digits, or with .temporary alone, as
// starts before those were random wrote it. Windows names files without
// regard to case.
func ini_temporary(path, name string) bool {
	stem := strings.ToLower(filepath.Base(path)) + ".temporary"
	name = strings.ToLower(name)
	if name == stem {
		return true
	}
	rest, found := strings.CutPrefix(name, stem+"-")
	return found && len(rest) == 16 && strings.Trim(rest, "0123456789abcdefghijklmnopqrstuvwxyz") == ""
}

// ini_write writes source to path, a file it creates, and syncs it to disk.
func ini_write(path string, source []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, err = file.Write(source)
	if err == nil {
		err = file.Sync()
	}
	if closed := file.Close(); err == nil {
		err = closed
	}
	return err
}

// ini_installed reports whether path names installer, the configuration the
// Windows installer's service is started with, however it is spelled. Windows
// names files without regard to case, so the cleaned absolute paths are
// compared that way; and otherwise by the file path names (ini_same), which
// catches a short (8.3) name.
func ini_installed(path, installer string) bool {
	if installer == "" {
		return false
	}
	first, err := filepath.Abs(path)
	if err != nil {
		return false
	}
	second, err := filepath.Abs(installer)
	if err != nil {
		return false
	}
	return strings.EqualFold(first, second) || ini_same(path, second)
}

// The Windows file attributes ini_refusal and the directory checks read, as
// GetFileInformationByHandle reports them.
const (
	ini_directory = 0x00000010 // FILE_ATTRIBUTE_DIRECTORY
	ini_device    = 0x00000040 // FILE_ATTRIBUTE_DEVICE
	ini_reparse   = 0x00000400 // FILE_ATTRIBUTE_REPARSE_POINT
)

// ini_refusal is the refusal for path, mochi.conf at the installer's path or
// the default it is made from, read as object, or nil when the server may
// read it. parent is the directory path is in, and above what was read of it.
// Any local account may create either file while it is missing, so a reparse
// point, which carries the read wherever it points, anything but a regular
// file, and an owner directories_trusted does not accept among owners are
// refused, and so is a file with more than one name another account owns.
// Each of these is not the server's (directories_alien): it is never taken as
// the server's by a change of owner or permissions, which leave a handle its
// maker opened as it was, and is moved out by the server (ini_judged). One
// the server's accounts own is the operator's configuration, never moved,
// which would have the next start run on the default, but refused where it
// is when it has other names, which share what is in it wherever they are,
// and a hard link takes the owner of the file it names, or when an account
// directories_trustee does not accept among accounts may write to, append
// to, delete, or change the DACL or owner of it, whether its DACL was given
// or inherited, or it has no DACL. Such a file is moved out by the server
// and copied back by the operator, a new object (ini_exposed), since a reset
// or a new DACL keeps the object, and with it any handle another account
// opened to write to it; so is one with other names when replace is true,
// for mochi.conf and its default, while one a file [files] domains names
// with other names is replaced by a copy of itself. One such an account may
// delete from parent is refused, that directory the operator's to fix.
func ini_refusal(path string, object directories_object, parent string, above directories_object, accounts, owners []string, replace bool) error {
	made := directories_proprietor(object.owner, object.account)
	trusted := directories_trusted(object.owner, owners)
	switch {
	case object.reparse():
		return directories_stranger(path, "is a reparse point (a junction or link)", made, false)
	case object.attributes&(ini_directory|ini_device) != 0:
		return directories_stranger(path, "is not a regular file", made, false)
	case !object.persistent:
		// No owner or DACL is kept to judge it by, nor would one be kept for
		// a copy made there, which the next start would move out again.
		return fmt.Errorf("%s is on a volume that keeps no access control lists (such as FAT32 or exFAT), so every account may read and change it, and the server leaves it where it is; keep it on a volume that keeps them (NTFS), and point what names it there, then start Mochi", path)
	case object.links > 1 && !trusted:
		return directories_stranger(path, "has other names (hard links)", made, false)
	case !trusted:
		return directories_stranger(path, "is owned by "+made+", "+directories_owners, made, true)
	case object.links > 1 && replace:
		return &ini_exposed{path: path, reason: "has other names (hard links), which share what is in it wherever they are"}
	case object.links > 1:
		return fmt.Errorf("%s has other names (hard links), which share what is in it wherever they are; replace it with a copy of itself made in its directory from an elevated command prompt, which has one name, then start Mochi", path)
	case object.null:
		return &ini_exposed{path: path, reason: directories_listless}
	}
	if rule, held, found := directories_holding(object, directories_exposed, accounts); found {
		return &ini_exposed{path: path, reason: fmt.Sprintf("lets %s %s, which a program it let open the file keeps", directories_holder(rule.identity, rule.name), directories_describe(held))}
	}
	return directories_rights(parent, above, directories_children, accounts)
}

// ini_exposed is the refusal of path, mochi.conf, its default or a file
// [files] domains names, the server's own, for reason, its other names or
// what its DACL lets another account do: that account may delete it, or keep
// a handle open to write to it, so keeping it protects nothing. The server
// moves it out itself, through the handle of the directory holding it, into
// a place of its own in the holding directory, as it does what is not its
// own (ini_judged), and the operator checks a copy the server made there and
// copies it back, a new file of one name owned by Administrators, mochi.conf
// to its path, never deleting or renaming anything there, where that account
// could have put a junction, and a file [files] domains names into the data
// directory, the setting pointed at it.
type ini_exposed struct {
	path   string
	reason string
}

func (exposed *ini_exposed) Error() string {
	return fmt.Sprintf("%s %s, so the server moves it out, to be checked and copied back from an elevated cmd prompt, then start Mochi", exposed.path, exposed.reason)
}

// ini_replacing is how mochi.conf, at path, the installer's, which another
// account owns where no such account can make a file, is replaced by one of
// the operator's own: renamed aside to aside, a name in the same directory,
// then copied back from there from an elevated command prompt, which makes
// Administrators the copy's owner, and what the copy holds checked, so the
// next start reads a file the server's accounts own at the installer's path,
// the only one it judges. Never a configuration named with -f, which no
// start judges and which an upgrade or repair of the installation sets back
// to the installer's path. The commands are named only when path can stand
// in one (directories_quotable).
func ini_replacing(path, aside string) string {
	moved := path[:strings.LastIndexAny(path, `\/`)+1] + aside
	if !directories_quotable(path) || !directories_quotable(moved) {
		return "rename it aside and write a new one from an elevated command prompt, which makes Administrators its owner, never over this one, and check what the new one holds"
	}
	return fmt.Sprintf(`rename it aside and write a new one from an elevated command prompt, which makes Administrators its owner, never over this one, with: ren "%s" "%s", then: copy "%s" "%s", and check what the copy holds`, path, aside, moved, path)
}

// ini_parse reads an ini source with inline comments disabled, so a ";" or "#"
// inside a value is text rather than the start of a comment. go-ini's default
// truncates at the first one, silently: errors.populated_server read "This
// server has users" and lost the sentence saying what to do instead, in every
// locale. Full-line ";" and "#" comments are unaffected - the option governs
// only what happens after a value has begun.
//
// Every ini source in this package goes through here. core/common/ini parses
// mochi.conf with the same option, for the same reason.
func ini_parse(source any) (*goini.File, error) {
	return goini.LoadSources(goini.LoadOptions{IgnoreInlineComment: true}, source)
}

func ini_bool(section string, key string, def bool) bool {
	return ini.Bool(section, key, def)
}

func ini_int(section string, key string, def int) int {
	return ini.Int(section, key, def)
}

func ini_load(file string) error {
	return ini.Load(file)
}

func ini_loaded() bool {
	return ini.Loaded()
}

func ini_string(section string, key string, def string) string {
	return ini.String(section, key, def)
}

func ini_strings_commas(section string, key string) []string {
	return ini.Strings(section, key)
}

func ini_ints_commas(section string, key string) []int {
	return ini.Ints(section, key)
}
