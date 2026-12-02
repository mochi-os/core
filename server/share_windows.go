// Mochi server: no names kept for a world server on Windows.
//
// share_unix.go keeps the names [web] share names for a world server running
// under an account of its own, and copies their certificates for it. On
// Windows the world service runs as LocalSystem, the data directory is locked
// to the server's accounts, and the lock refuses anything in it that grants
// another account rights of its own; and a world server walks to its [tls]
// files from the drive's root, refusing a directory on the way it cannot
// judge. A world server on the same Windows machine uses its own ACME client
// or a [tls] pair the operator supplies.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build windows

package main

import (
	"crypto/tls"
	"errors"

	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/acme"
	"golang.org/x/sys/windows"
)

// share_start keeps no name on Windows.
func share_start(_ *acme.Client) {}

// share_hosts shares no name on Windows, so every name is served as its
// domain is.
func share_hosts() map[string]bool { return nil }

// share_withheld withholds no name on Windows, where none was ever shared.
func share_withheld() map[string]bool { return nil }

// share_challenge is never asked on Windows, where no name is kept.
func share_challenge(_ *tls.ClientHelloInfo) (*tls.Certificate, error) {
	return nil, errors.New("no name is kept for a world server on Windows")
}

// share_middleware answers every request as it would be answered on Windows,
// where no name is kept.
func share_middleware(_ *gin.Context) {}

// web_held reports whether a listen failed because another socket holds the
// address: Winsock reports it as WSAEADDRINUSE, which syscall.EADDRINUSE is
// not.
func web_held(err error) bool { return errors.Is(err, windows.WSAEADDRINUSE) }
