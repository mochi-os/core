// Mochi server: data and cache directory ACL hardening is Windows-only; the
// Linux packaging achieves the same with UMask=0077 and chmod go-rwx.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build !windows

package main

import "os"

// directories_guard does nothing off Windows.
func directories_guard() {}

// directories_secure does nothing off Windows, and reports nothing to warn of.
func directories_secure(_ string, _ directories_contents, _ func()) (bool, error) {
	return true, nil
}

// directories_hint adds nothing off Windows.
func directories_hint(err error) error { return err }

// ini_folder, ini_check and ini_secret refuse nothing off Windows, where the
// packages install mochi.conf with the owner and mode the package manager
// gives it.
func ini_folder(_ string) error { return nil }

func ini_check(_ string) error { return nil }

func ini_secret(_ string) error { return nil }

// ini_same reports whether path and installer, an absolute path, name one
// existing file.
func ini_same(path, installer string) bool {
	first, err := os.Stat(path)
	if err != nil {
		return false
	}
	second, err := os.Stat(installer)
	return err == nil && os.SameFile(first, second)
}

// ini_place puts temporary, a file ini_create wrote, at path without replacing
// a file there, which is fs.ErrExist: a link, which never replaces, then the
// temporary name removed. A crash between the two leaves the temporary name
// as the configuration's second name, which the next start removes.
func ini_place(temporary, path string) error {
	if err := os.Link(temporary, path); err != nil {
		return err
	}
	return os.Remove(temporary)
}
