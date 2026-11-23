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
// written and synced to path + ".temporary", created exclusively, which is
// then put at path without replacing a file there, however late it appeared
// (ini_place): moved on Windows, linked and removed elsewhere. A crash leaves
// at most that file, which the next start removes, never a partial
// configuration that would load as one the operator never wrote.
func ini_create(path string, folder, check func(string) error) error {
	if err := folder(path); err != nil {
		return err
	}
	// Removed whether or not the configuration was made: a crash between the
	// link and the removal leaves it as the configuration's second name. Any
	// local account may make one there that cannot be removed, such as a
	// directory with something in it, which stops nothing once the
	// configuration exists.
	temporary := path + ".temporary"
	stray := os.Remove(temporary)
	if _, err := os.Lstat(path); err == nil {
		return nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if stray != nil && !errors.Is(stray, fs.ErrNotExist) {
		return stray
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
	if err := ini_write(temporary, source); err != nil {
		os.Remove(temporary)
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
// refused. So is a file with more than one name: a hard link takes the owner
// of the file it names, which may be one a trusted account owns and the
// account that made the link may write to. And so is one that an account
// directories_trustee does not accept among accounts may write to, append to,
// delete, or change the DACL or owner of, whether its DACL was given or
// inherited, or may delete from parent.
func ini_refusal(path string, object directories_object, parent string, above directories_object, accounts, owners []string) error {
	if object.reparse() {
		return fmt.Errorf("%s is a reparse point (a junction or link); remove it", path)
	}
	if object.attributes&(ini_directory|ini_device) != 0 {
		return fmt.Errorf("%s is not a regular file; remove it", path)
	}
	if object.links > 1 {
		return fmt.Errorf("%s has other names (hard links); remove it and create it again", path)
	}
	if err := directories_owner(path, object.owner, object.account, owners); err != nil {
		return err
	}
	if err := directories_rights(path, object, directories_write|directories_append|directories_delete|directories_permissions|directories_ownership, accounts); err != nil {
		return err
	}
	return directories_rights(parent, above, directories_children, accounts)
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
