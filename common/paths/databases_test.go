// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package paths

import "testing"

func TestDatabase(t *testing.T) {
	for relative, want := range map[string]bool{
		"db":                   true,
		"users/u1":             true,
		"users/u1/feeds":       true,
		"users/u1/feeds/db":    true,
		"users/u1/files":       true,
		"users/u1/files/db":    true,
		"users/u1/feeds/files": false,
		"users/u1/files/files": false,
		"users/u1/feeds/x/db":  false,
		"users":                false,
		"run":                  false,
		"apps/feeds":           false,
		".":                    false,
		"../db":                false,
		"/db":                  false,
		"users/u1/../../db":    true,
		"db/":                  true,
	} {
		if got := Database(relative); got != want {
			t.Errorf("Database(%q) = %v, want %v", relative, got, want)
		}
	}
}
