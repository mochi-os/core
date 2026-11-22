// Mochi server: data directory ACL hardening is Windows-only; the Linux
// packaging achieves the same with UMask=0077 and chmod go-rwx.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build !windows

package main

// directories_secure does nothing off Windows, and reports nothing to warn of.
func directories_secure(_ string) (bool, error) { return true, nil }

// directories_hint adds nothing off Windows.
func directories_hint(err error) error { return err }

// ini_check refuses nothing off Windows, where the packages install mochi.conf
// with the owner and mode the package manager gives it.
func ini_check(_ string) error { return nil }
