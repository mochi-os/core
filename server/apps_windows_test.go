// Mochi server: the Windows spellings of the paths apps_contained judges.
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

//go:build windows

package main

import "testing"

// A path built with "/" under a root Clean writes with "\" is still below it:
// a prefix check on root+"/" refused every app download and install.
func TestAppsContainedOnWindows(t *testing.T) {
	root := `C:\ProgramData\Mochi\cache/tmp`
	for _, c := range []struct {
		path string
		want bool
	}{
		{`C:\ProgramData\Mochi\cache/tmp/app_x_1.0.zip`, true},
		{`C:\ProgramData\Mochi\cache\tmp\app_x_1.0.zip`, true},
		{`c:\programdata\mochi\cache\tmp\app_x_1.0.zip`, true},
		{`C:\ProgramData\Mochi\cache\tmp`, false},
		{`C:\ProgramData\Mochi\cache\tmpx\app.zip`, false},
		{`C:\ProgramData\Mochi\cache\tmp\..\app.zip`, false},
		{`D:\ProgramData\Mochi\cache\tmp\app.zip`, false},
	} {
		if got := apps_contained(root, c.path); got != c.want {
			t.Errorf("apps_contained(%q, %q) = %v, want %v", root, c.path, got, c.want)
		}
	}
}
