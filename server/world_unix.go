// Mochi server: Unix world-status transport - the UDS a co-located mochi-world
// server pushes its listing to.
//
// Same shape as the admin socket (admin_unix.go), different authority: group
// mochi-world rather than mochi, and it serves world_register_routes only,
// because its looser group must never reach the admin routes.//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

//go:build linux || darwin

package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"sync"

	"github.com/gin-gonic/gin"
)

var (
	world_gid        uint32
	world_creds_once sync.Once
)

// world_socket_path returns the absolute path of the world-status UDS.
func world_socket_path() string {
	return filepath.Join(world_directory(), "world.sock")
}

// world_directory is where the world socket and the certificates' copies
// (share_directory) are kept, outside the data directory, which is never
// opened to other accounts: [directories] world; else the runtime directory
// the service manager names, /run/mochi from the unit's RuntimeDirectory, or
// /var/lib/mochi-run from the macOS launch daemon; else run/ in the data
// directory, which a world server under an account of its own cannot reach
// (share_watch says so). One that is, lies in or holds the data directory is
// refused for run/ (world_overlap), and world_prepare says so; run/ itself,
// however it is spelt, is run/, so world_fallback knows it and world_prepare
// leaves its group and mode to run_dir_create.
func world_directory() string {
	if directory, _ := world_named(); directory != "" && world_overlap(directory) == "" && world_resolved(directory) != world_resolved(run_dir()) {
		return filepath.Clean(directory)
	}
	return run_dir()
}

// world_named is the world directory [directories] world or the service
// manager names, and which of them names it; empty where neither does.
func world_named() (string, string) {
	if directory := ini_string("directories", "world", ""); directory != "" {
		return directory, "[directories] world"
	}
	// systemd separates the directories of several RuntimeDirectory entries
	// with colons; the unit names one.
	if directory, _, _ := strings.Cut(os.Getenv("RUNTIME_DIRECTORY"), ":"); directory != "" {
		return directory, "the service manager's runtime directory"
	}
	return "", ""
}

// world_overlap says why directory cannot be the world directory, empty where
// it can: one that is the data directory, lies in it or holds it would have
// the world account's group given the data directory (world_prepare), and the
// copies' directory swept over the server's own files (share_sweep), its
// certificates' cache among them. run/ itself is the fallback, and allowed.
func world_overlap(directory string) string {
	world, data := world_resolved(directory), world_resolved(data_dir)
	switch {
	case world == world_resolved(run_dir()):
		return ""
	case world == data || apps_contained(data, world):
		return fmt.Sprintf("it is the data directory %s or in it", data_dir)
	case apps_contained(world, data):
		return fmt.Sprintf("it holds the data directory %s", data_dir)
	}
	return ""
}

// world_resolved is path made absolute, through the links of as much of it as
// exists, so that two spellings of one directory compare equal.
func world_resolved(path string) string {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return filepath.Clean(path)
	}
	if resolved, err := filepath.EvalSymlinks(absolute); err == nil {
		return resolved
	}
	parent := filepath.Dir(absolute)
	if parent == absolute {
		return absolute
	}
	return filepath.Join(world_resolved(parent), filepath.Base(absolute))
}

// world_fallback reports whether the world directory is run/ in the data
// directory.
func world_fallback() bool {
	return world_directory() == filepath.Clean(run_dir())
}

// world_prepare makes the world directory, where it is not run/, mode 0710 in
// the world group (share_group), or in the server's own where there is no such
// group: the group reaches world.sock and certificates/ by their names and
// lists nothing, and no other account reaches anything. An existing one, as
// the service manager leaves it, is given that mode and group. The group is
// given first, and a process may give a file only a group it is in, which the
// mochi account takes at its next start once the world package adds it. What
// cannot be done is warned of, and the socket and the copies then fail on
// their own. run_dir_create calls it.
func world_prepare() {
	if directory, source := world_named(); directory != "" {
		if reason := world_overlap(directory); reason != "" {
			warn("World: %s names %s for the world socket and the certificates' copies, but %s, so they are kept in %s, which a world server under an account of its own cannot reach: name a directory of their own, as /run/mochi", source, directory, reason, run_dir())
		}
	}
	if world_fallback() {
		return
	}
	directory := world_directory()
	if err := os.MkdirAll(directory, 0o710); err != nil {
		warn("World: unable to make %s: %v", directory, err)
		return
	}
	information, err := os.Lstat(directory)
	if err != nil {
		warn("World: unable to read %s: %v", directory, err)
		return
	}
	if !information.IsDir() {
		warn("World: %s is not a directory", directory)
		return
	}
	group, found := share_group()
	if !found {
		group = os.Getegid()
	}
	if err := os.Lchown(directory, -1, group); err != nil {
		warn("World: unable to give %s the group %s: %v; the server's account must be a member of it, which takes effect at the server's next start", directory, world_account_group, err)
	}
	if err := os.Chmod(directory, 0o710); err != nil {
		warn("World: unable to set the permissions of %s: %v", directory, err)
	}
}

// world_resolve_creds populates world_gid from the OS group database. A missing
// group (a development machine with no mochi-world package) is fine: the socket
// then answers to the same people the admin socket does.
func world_resolve_creds() {
	world_creds_once.Do(func() {
		if g, err := user.LookupGroup(world_account_group); err == nil {
			if gid, err := strconv.ParseUint(g.Gid, 10, 32); err == nil {
				world_gid = uint32(gid)
			}
		}
	})
}

// world_conn carries an accepted connection's verified peer credentials so the
// ConnContext callback can promote them into the request context. The same
// shape as admin_conn, and read back through the same admin_peer_credential, so
// a handler does not have to know which socket it arrived on.
type world_conn struct {
	net.Conn
	credential *admin_credential
}

// world_conn_listener wraps the Unix listener and drops any connection that
// fails the peer-credential check before it reaches the HTTP server.
type world_conn_listener struct {
	inner net.Listener
}

func (l *world_conn_listener) Accept() (net.Conn, error) {
	for {
		c, err := l.inner.Accept()
		if err != nil {
			return nil, err
		}
		uc, ok := c.(*net.UnixConn)
		if !ok {
			_ = c.Close()
			continue
		}
		authorized, credential := world_peer_authorized(uc)
		if !authorized {
			if credential != nil {
				warn("world: rejecting unauthorised peer uid=%d gid=%d pid=%d", credential.uid, credential.gid, credential.pid)
			} else {
				warn("world: rejecting peer with unreadable creds")
			}
			_ = c.Close()
			continue
		}
		return &world_conn{Conn: c, credential: credential}, nil
	}
}

func (l *world_conn_listener) Close() error   { return l.inner.Close() }
func (l *world_conn_listener) Addr() net.Addr { return l.inner.Addr() }

// world_start binds the world-status UDS in the world directory and serves its
// minimal router in a goroutine, and starts what keeps the certificates'
// copies in line with the world server's account (share_manager). Called once
// during startup, after run_dir_create.
func world_start() error {
	admin_resolve_creds() // the fallback authorization reuses the admin identities
	world_resolve_creds()
	go share_manager()

	path := world_socket_path()
	if err := socket_path_check("world", path); err != nil {
		return err
	}

	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return fmt.Errorf("remove stale world socket %s: %w", path, err)
	}

	// World-connectable between the bind and the chmod below, harmlessly:
	// every connection passes the peer-credential gate at accept whatever the
	// file mode says, and narrowing the process umask here masked whatever
	// other goroutines were creating at the same moment.
	ln, err := net.Listen("unix", path)
	if err != nil {
		return fmt.Errorf("listen on world socket %s: %w", path, err)
	}

	if err := os.Chmod(path, 0660); err != nil {
		_ = ln.Close()
		return fmt.Errorf("chmod world socket %s: %w", path, err)
	}
	if world_gid != 0 {
		if err := os.Chown(path, -1, int(world_gid)); err != nil {
			warn("world: chown %s to %s group failed: %v (continuing with caller's group)", path, world_account_group, err)
		}
	}

	router := gin.New()
	router.Use(gin.Recovery())
	world_register_routes(router)

	server := &http.Server{
		Handler: router,
		ConnContext: func(ctx context.Context, c net.Conn) context.Context {
			if wc, ok := c.(*world_conn); ok && wc.credential != nil {
				ctx = context.WithValue(ctx, peer_credential_key{}, wc.credential)
			}
			return ctx
		},
	}
	go func() {
		info("world: listening on %s", path)
		if err := server.Serve(&world_conn_listener{inner: ln}); err != nil && err != http.ErrServerClosed {
			warn("world: server.Serve returned: %v", err)
		}
	}()

	return nil
}
