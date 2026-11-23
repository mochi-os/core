// Mochi server: what the directory tests need of the platform off Windows.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build !windows

package main

import (
	"os"
	"testing"
)

// directories_test_target is what directories_rules reads of the lock's DACL
// for account: here, where no DACL can be parsed, what the Windows tests check
// the real parse reads (directories_test_expected).
func directories_test_target(_ *testing.T, account string) []directories_rule {
	return directories_test_expected(account)
}

// directories_test_route makes link another route to target, a directory: a
// symbolic link.
func directories_test_route(target, link string) error {
	return os.Symlink(target, link)
}
