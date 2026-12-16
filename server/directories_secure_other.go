// Mochi server: data and cache directory ACL hardening is Windows-only; on
// Linux and macOS the service's 0077 umask and the packages' 0710 data and
// 0700 cache directories achieve the same.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build !windows

package main

import (
	"os"
	"path/filepath"
)

// directories_guard does nothing off Windows.
func directories_guard() {}

// directories_assign does nothing off Windows.
func directories_assign() {}

// directories_watch leaves signals as they are off Windows, where there is no
// lock for one to stop: its answer reports that none was taken.
func directories_watch() func() bool {
	return func() bool { return false }
}

// directories_secure does nothing off Windows, and reports nothing to warn of.
func directories_secure(_ string, _ directories_contents) (bool, error) {
	return true, nil
}

// directories_hint adds nothing off Windows.
func directories_hint(err error) error { return err }

// ini_folder, ini_check and ini_served refuse nothing off Windows, where the
// packages install mochi.conf with the owner and mode the package manager
// gives it.
func ini_folder(_ string) error { return nil }

func ini_check(_ string) error { return nil }

func ini_served(_ string, _ bool, _ string) error { return nil }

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

// ini_strays removes from path's directory each regular file at a name
// ini_create writes its copy under (ini_temporary), which an interrupted
// start left; anything else at such a name is passed over, as it stops
// nothing.
func ini_strays(path string) {
	folder := filepath.Dir(path)
	entries, err := os.ReadDir(folder)
	if err != nil {
		return
	}
	for _, entry := range entries {
		if ini_temporary(path, entry.Name()) && entry.Type().IsRegular() {
			os.Remove(filepath.Join(folder, entry.Name()))
		}
	}
}

// ini_pending refuses nothing off Windows, where nothing is moved out beside
// the configuration.
func ini_pending(_ string) error { return nil }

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
