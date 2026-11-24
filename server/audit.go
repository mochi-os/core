// Mochi server: Audit log values, on every platform
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"strconv"
	"strings"
	"unicode/utf8"
)

// audit_maximum is how many bytes of a value an audit line keeps.
const audit_maximum = 256

// audit_value is a value as an audit line holds it: as it is when it holds
// nothing but letters, digits and @._:+-/, and otherwise quoted (%q), so no
// value can end its field or its line and begin another - several come
// straight from an anonymous request, such as the address a failed sign-in
// gave. Cut first to audit_maximum bytes, at a character boundary, so one
// field cannot make a line of any length.
func audit_value(value string) string {
	if len(value) > audit_maximum {
		cut := audit_maximum
		for cut > 0 && !utf8.RuneStart(value[cut]) {
			cut--
		}
		value = value[:cut]
	}
	for _, r := range value {
		if (r < 'a' || r > 'z') && (r < 'A' || r > 'Z') && (r < '0' || r > '9') && !strings.ContainsRune("@._:+-/", r) {
			return strconv.Quote(value)
		}
	}
	return value
}
