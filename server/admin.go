// Mochi server: cross-platform /_/admin/* handlers (read-only and lifecycle).
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Handlers run only on the admin listener, registered in admin_routes.go.

package main

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"core/common/ini"

	"github.com/gin-gonic/gin"
)

// shutdown_request carries the exit code for an operator-initiated shutdown.
// Buffered so a handler that pushes onto it doesn't block on the main loop.
var shutdown_request = make(chan int, 1)

// admin_status returns runtime state — uptime, version, peer counts, app count.
func admin_status(c *gin.Context) {
	peers_connected := 0
	peers_known := 0
	if net_me != nil {
		peers_connected = len(net_me.Network().Peers())
		// Peerstore tracks every peer libp2p has heard about this run
		// (including currently-connected, past connections, and DHT/relay
		// referrals), so peers_known is always >= peers_connected.
		peers_known = len(net_me.Peerstore().Peers())
	}

	apps_lock.Lock()
	apps_count := len(apps)
	apps_lock.Unlock()

	c.JSON(http.StatusOK, gin.H{
		"status":          "ok",
		"version":         build_version,
		"uptime":          int(time.Since(server_started_at).Seconds()),
		"peers_connected": peers_connected,
		"peers_known":     peers_known,
		"apps":            apps_count,
	})
}

// admin_version returns the server build version. Equivalent information is
// already in /_/health and /_/admin/status, but a dedicated endpoint is
// convenient for `mochictl version` to call.
func admin_version(c *gin.Context) {
	c.JSON(http.StatusOK, gin.H{
		"server_version": build_version,
		"schema_version": schema_version,
	})
}

// admin_config returns the merged effective config (file values + MOCHI_*
// env overrides) with sensitive keys redacted.
func admin_config(c *gin.Context) {
	c.JSON(http.StatusOK, ini.Effective())
}

// admin_health returns the same liveness body as the public /_/health route.
// Exposed over the UDS so mochictl can probe a server bound to TLS-only ports
// (where a 127.0.0.1 HTTPS handshake fails on SNI mismatch).
func admin_health(c *gin.Context) {
	body, code := health_status()
	c.JSON(code, body)
}

// admin_identity returns the libp2p peer ID that identifies this server
// to the rest of the Mochi network.
func admin_identity(c *gin.Context) {
	if net_me == nil {
		respond_error(c, http.StatusServiceUnavailable, "net_not_started", "errors.net_not_started", nil)
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"peer_id":     net_id,
		"fingerprint": fingerprint_hyphens(fingerprint(net_id)),
		"data_dir":    data_dir,
	})
}

// admin_stop initiates graceful shutdown. Server exits 0; the supervisor
// decides whether to restart based on its policy.
func admin_stop(c *gin.Context) {
	select {
	case shutdown_request <- 0:
		c.JSON(http.StatusOK, gin.H{"status": "stopping"})
	default:
		respond_error(c, http.StatusConflict, "shutdown_in_progress", "errors.shutdown_in_progress", nil)
	}
}

// admin_restart initiates graceful shutdown with exit code 75 so a supervisor
// configured with Restart=on-failure (systemd) or --restart=on-failure
// (Docker) brings the server back up.
func admin_restart(c *gin.Context) {
	select {
	case shutdown_request <- 75:
		c.JSON(http.StatusOK, gin.H{"status": "restarting"})
	default:
		respond_error(c, http.StatusConflict, "shutdown_in_progress", "errors.shutdown_in_progress", nil)
	}
}

// admin_administrator is POST /_/admin/administrator?user=<username>: it gives
// the named user the administrator role. It is the operator's way back to an
// administrator for a server that has none - the first signup takes the role
// only while the server has no users, and nothing in the product promotes
// anyone without an administrator (api_user_update). Recorded in the audit log
// as an escalation by the operator, beside the socket's own row.
func admin_administrator(c *gin.Context) {
	name := strings.TrimSpace(c.Query("user"))
	if name == "" {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}
	users := db_open("db/users.db")
	u := &User{}
	found := users.scan(u, "select uid, username, role, methods, disabled, status from users where username=?", name)
	if !found {
		if canonical := email_address(name); canonical != "" && canonical != name {
			found = users.scan(u, "select uid, username, role, methods, disabled, status from users where username=?", canonical)
		}
	}
	if !found {
		respond_error(c, http.StatusNotFound, "user_not_found", "errors.user_not_found", nil)
		return
	}
	// A placeholder is deleted if its restore fails, and takes its role from
	// nothing the operator sees.
	if u.Status == "pending-restore" {
		respond_error(c, http.StatusConflict, "account_restoring", "errors.account_restoring", nil)
		return
	}
	if u.Role == "administrator" {
		c.JSON(http.StatusOK, gin.H{"user": u.Username, "role": u.Role, "changed": false})
		return
	}
	users.exec("update users set role='administrator' where uid=?", u.UID)
	// An administrator's storage is exempt and never measured, so a figure
	// kept from before the promotion would hold them to the quota.
	storage_forget(u.UID)
	role_changed(u.Role, "administrator")
	peer, _, _ := audit_peer_identity(c.Request.Context())
	audit_admin_escalation(fmt.Sprintf("operator:%d", peer), u.UID, "promote")
	info("Admin: %q given the administrator role by the operator", u.Username)
	c.JSON(http.StatusOK, gin.H{"user": u.Username, "role": "administrator", "changed": true})
}

// admin_migrate opens every installed app's data DB for every user, running any
// pending migrations - per-user DBs migrate on demand, so rarely-touched users
// lag. Run before removing migration code. Synchronous; reports per-user
// counts.
func admin_migrate(c *gin.Context) {
	users := db_open("db/users.db")
	rows, err := users.rows("select uid from users")
	if err != nil {
		c.JSON(500, gin.H{"error": err.Error()}) // i18n-ok: admin socket, peer-authenticated by uid; the operator wants the raw error
		return
	}
	apps_lock.Lock()
	names := make([]string, 0, len(apps))
	for id := range apps {
		names = append(names, id)
	}
	apps_lock.Unlock()
	opened := 0
	failed := 0
	skipped := 0
	for _, r := range rows {
		uid, _ := r["uid"].(string)
		// Deliberately not user_by_uid: it refuses suspended users and users with no
		// identity, and both own real databases that would be stranded at an old
		// schema.
		u := &User{}
		if !users.scan(u, "select uid, username, role, methods, disabled, status from users where uid=?", uid) {
			skipped++
			continue
		}
		for _, id := range names {
			a := app_by_id(id)
			if a == nil {
				continue
			}
			av := a.active(u)
			if av == nil || av.Database.File == "" {
				continue
			}
			// Only migrate databases that already exist - opening creates
			// on demand, and we don't want to mint empty DBs for every
			// (user, app) pair.
			path, key := db_app_locate(u, a, av)
			if _, err := os.Stat(filepath.Join(data_dir, path)); err != nil {
				continue
			}
			// db_app does not report reuse, so ask before opening: a handle this
			// scan opened is released, one that was already there is left to its
			// owner.
			cached := db_cached(key)
			if db := db_app(u, a); db != nil {
				opened++
				db_release(db, cached)
			} else {
				failed++
			}
		}
	}
	// skipped counts users whose row vanished between listing and loading.
	// Reported rather than swallowed: the value of this sweep is being able
	// to say every database was reached, so anything it did not reach has to
	// be visible to whoever is about to act on that claim.
	info("Admin migrate: %d databases opened/migrated, %d failed, %d users skipped", opened, failed, skipped)
	c.JSON(200, gin.H{"opened": opened, "failed": failed, "skipped": skipped})
}
