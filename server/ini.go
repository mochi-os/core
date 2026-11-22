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

	"core/common/ini"

	goini "gopkg.in/ini.v1"
)

// ini_create makes the configuration file at path from the default beside it,
// path + ".default", when there is no file at path. The Windows installer ships
// only the default: Windows Installer replaces an unversioned file it judges
// unedited by its dates, which a copied or restored mochi.conf can pass for, so
// the live file must be one no installer holds. O_EXCL leaves any file at path
// as it is, however late it appeared. check, ini_check, is applied to the
// default before it is read, since any local account may create it before the
// installer writes it. With no default there is nothing to create, and
// checking path then reports the missing file.
func ini_create(path string, check func(string) error) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if errors.Is(err, fs.ErrExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var source []byte
	err = check(path + ".default")
	if err == nil {
		source, err = os.ReadFile(path + ".default")
	}
	if err == nil {
		_, err = file.Write(source)
	}
	if closed := file.Close(); err == nil {
		err = closed
	}
	if err != nil {
		// A partial file would load as a configuration the operator never wrote.
		os.Remove(path)
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	}
	return nil
}

// The Windows file attributes ini_refusal reads, as
// GetFileInformationByHandle reports them.
const (
	ini_directory = 0x00000010 // FILE_ATTRIBUTE_DIRECTORY
	ini_device    = 0x00000040 // FILE_ATTRIBUTE_DEVICE
	ini_reparse   = 0x00000400 // FILE_ATTRIBUTE_REPARSE_POINT
)

// ini_refusal is the refusal for path, mochi.conf at the installer's path or
// the default it is made from, or nil when the server may read it. attributes
// are its Windows file attributes and links its number of names; owner is its
// owner's SID and account that account's name, empty when the SID does not
// resolve. Any local account may create either file while it is missing, so a
// reparse point, which carries the read wherever it points, anything but a
// regular file, and an owner directories_trusted does not accept are refused.
// So is a file with more than one name: a hard link takes the owner of the
// file it names, which may be one a trusted account owns and the account that
// made the link may write to.
func ini_refusal(path string, attributes, links uint32, owner, account string, accounts []string) error {
	if attributes&ini_reparse != 0 {
		return fmt.Errorf("%s is a reparse point (a junction or link); remove it", path)
	}
	if attributes&(ini_directory|ini_device) != 0 {
		return fmt.Errorf("%s is not a regular file; remove it", path)
	}
	if links > 1 {
		return fmt.Errorf("%s has other names (hard links); remove it and create it again", path)
	}
	return directories_owner(path, owner, account, accounts)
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
