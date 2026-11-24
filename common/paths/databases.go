// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package paths

import (
	"path"
	"path/filepath"
)

// Databases are the directories of a data directory whose files may be
// databases, as patterns relative to it: core's own, each account's, each
// app's within an account, and that app's db/. An app's directory is named
// for the app, whatever that name is, files included. Everywhere else - an
// app's files tree, a repository's objects, an installed app's package -
// holds files under names a user or an app chose, which are never taken for
// databases or snapshots of one, whatever they end in.
var Databases = []string{"db", "users/*", "users/*/*", "users/*/*/db"}

// Database reports whether a directory, given relative to the data directory,
// is one of Databases.
func Database(relative string) bool {
	relative = path.Clean(filepath.ToSlash(relative))
	for _, pattern := range Databases {
		if matched, _ := path.Match(pattern, relative); matched {
			return true
		}
	}
	return false
}
