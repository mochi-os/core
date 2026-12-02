// Mochi server: <data_dir>/run/ holds runtime state (the admin socket, the
// snapshot lock, and the world socket and certificates' copies where there is
// no world directory of their own: world_directory).
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"os"
	"path/filepath"
)

// run_dir returns the absolute path of the runtime-state directory.
// Contents are recreated on each server start; nothing here is shipped in
// any package or image, and nothing here should be backed up.
func run_dir() string {
	return filepath.Join(data_dir, "run")
}

// run_dir_create ensures <data_dir>/run/ exists, before the UDS admin listener
// binds, and the world directory (world_prepare). Mode 0751: the traverse bit
// is load-bearing - each socket is gated by its own 0660 and group, and a peer
// that is not the mochi user reaches it through this directory and its parent.
// The package post-install closes the data directory to everyone else, so the
// parent's group traverse bit is restored here as well (directory_traverse,
// which says what it could not do: the error is run/'s alone).
func run_dir_create() error {
	if err := os.MkdirAll(run_dir(), 0751); err != nil {
		return err
	}
	if err := os.Chmod(run_dir(), 0751); err != nil { // an existing directory keeps its old mode through MkdirAll
		return err
	}
	directory_traverse(data_dir)
	world_prepare()
	return nil
}

// directory_traverse adds the group's traverse bit to path, the data
// directory, and takes others' off where it is all they have: packages before
// this one left the directory 0711 for a world server under an account of its
// own, whose socket and certificates are in the world directory now. One other
// accounts may list or write to is as its operator made it. Nothing else about
// its mode changes, and what cannot be done is warned of.
func directory_traverse(path string) {
	information, err := os.Stat(path)
	if err != nil {
		warn("The data directory %s cannot be read: %v", path, err)
		return
	}
	mode := information.Mode().Perm()
	wanted := mode | 0010
	if mode&0007 == 0001 {
		wanted &^= 0001
	}
	if err := directory_permit(path, information, wanted); err != nil {
		warn("The data directory: its permissions could not be set: %v", err)
		return
	}
	if mode&^wanted&0001 != 0 {
		info("Closed the data directory %s to other accounts: a world server's socket and certificates are no longer kept in it", path)
	}
}

// directory_permit gives path, information was read of, permissions, where it
// has others. What carries setuid or setgid is left as it is: chmod sets them
// with the rest, which RestrictSUIDSGID in the server's unit refuses, or
// clears them.
func directory_permit(path string, information os.FileInfo, permissions os.FileMode) error {
	if information.Mode().Perm() == permissions {
		return nil
	}
	if information.Mode()&(os.ModeSetuid|os.ModeSetgid) != 0 {
		return fmt.Errorf("%s carries setuid or setgid, so its permissions are the operator's to change", path)
	}
	return os.Chmod(path, permissions|information.Mode()&os.ModeSticky)
}

// socket_path_maximum is the longest path net.Listen("unix", ...) can bind.
// sockaddr_un.sun_path is char[108] and the kernel wants a terminating NUL, so
// 107 bytes are usable.
const socket_path_maximum = 107

// socket_path_check rejects a path too long to bind. Past the limit bind
// returns EINVAL, which Go renders as "invalid argument" - a message that sends
// the operator looking at permissions instead of at data_dir's length.
func socket_path_check(kind, path string) error {
	if len(path) <= socket_path_maximum {
		return nil
	}
	return fmt.Errorf("%s socket path %s is %d bytes, over the %d the operating system allows: set a shorter directories.data",
		kind, path, len(path), socket_path_maximum)
}
