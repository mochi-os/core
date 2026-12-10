//go:build windows

// Mochi server: Audit logging (Windows implementation using file logging)
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

var (
	audit_file   *os.File
	audit_logger *log.Logger
	audit_mutex  sync.Mutex
)

// Initialize audit logging to file
func audit_init() {
	audit_mutex.Lock()
	defer audit_mutex.Unlock()

	// Create audit log in data directory
	log_path := filepath.Join(data_dir, "audit.log")
	if err := os.MkdirAll(filepath.Dir(log_path), 0755); err != nil {
		warn("Failed to create audit log directory: %v", err)
		return
	}

	var err error
	audit_file, err = os.OpenFile(log_path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		warn("Failed to initialize audit log file: %v", err)
		return
	}

	audit_logger = log.New(audit_file, "", 0)
}

// Close audit logging
func audit_close() {
	audit_mutex.Lock()
	defer audit_mutex.Unlock()

	if audit_file != nil {
		audit_file.Close()
		audit_file = nil
	}
}

// audit_write writes a message to the audit log with timestamp and facility
func audit_write(facility string, message string) {
	audit_mutex.Lock()
	defer audit_mutex.Unlock()

	if audit_logger != nil {
		timestamp := time.Now().Format("2006-01-02 15:04:05.000000")
		audit_logger.Printf("%s [%s] %s", timestamp, facility, message)
	}
}

// audit_log_daemon writes to the daemon facility. The Unix build uses syslog's
// LOG_DAEMON; here it routes through the file logger.
func audit_log_daemon(message string) {
	audit_write("DAEMON", message)
}

// LOG_AUTH: Authentication, authorization, and security events. Every value
// is written through audit_value, so none can end its field or line: the file
// holds one event per line, and a newline in a value would begin another.

// audit_login logs a successful login
func audit_login(user string, ip string) {
	audit_write("AUTH", fmt.Sprintf("login user=%s ip=%s", audit_value(user), audit_value(ip)))
}

// audit_login_failed logs a failed login attempt
func audit_login_failed(user string, ip string, reason string) {
	audit_write("AUTH", fmt.Sprintf("login_failed user=%s ip=%s reason=%s", audit_value(user), audit_value(ip), audit_value(reason)))
}

// audit_logout logs a user logout
func audit_logout(user string, ip string) {
	audit_write("AUTH", fmt.Sprintf("logout user=%s ip=%s", audit_value(user), audit_value(ip)))
}

// audit_session_anomaly logs session anomalies (e.g., token used after revocation)
func audit_session_anomaly(user string, ip string, reason string) {
	audit_write("AUTH", fmt.Sprintf("session_anomaly user=%s ip=%s reason=%s", audit_value(user), audit_value(ip), audit_value(reason)))
}

// audit_export logs a user data export. The bundle carries the user's
// passphrase-encrypted private keys, so it is a key-bearing,
// security-relevant operation worth a durable record.
func audit_export(user string, ip string) {
	audit_write("AUTH", fmt.Sprintf("export user=%s ip=%s", audit_value(user), audit_value(ip)))
}

// audit_access_denied logs access denied events
func audit_access_denied(user string, resource string, operation string) {
	audit_write("AUTH", fmt.Sprintf("access_denied user=%s resource=%s operation=%s", audit_value(user), audit_value(resource), audit_value(operation)))
}

// audit_permission_changed logs permission changes
func audit_permission_changed(admin string, subject string, resource string, operation string, grant bool) {
	action := "deny"
	if grant {
		action = "allow"
	}
	audit_write("AUTH", fmt.Sprintf("permission_changed admin=%s subject=%s resource=%s operation=%s action=%s", audit_value(admin), audit_value(subject), audit_value(resource), audit_value(operation), audit_value(action)))
}

// audit_permission_revoked logs a permission removed, as a permission change
// whose action is revoke
func audit_permission_revoked(admin string, subject string, resource string, operation string) {
	audit_write("AUTH", fmt.Sprintf("permission_changed admin=%s subject=%s resource=%s operation=%s action=revoke", audit_value(admin), audit_value(subject), audit_value(resource), audit_value(operation)))
}

// audit_admin_escalation logs admin privilege escalation
func audit_admin_escalation(admin string, target string, action string) {
	audit_write("AUTH", fmt.Sprintf("admin_escalation admin=%s target=%s action=%s", audit_value(admin), audit_value(target), audit_value(action)))
}

// audit_signature_failed logs signature verification failures
//
//lint:ignore U1000 audit vocabulary: the call exists so a future caller reaches for the right event name rather than inventing one
func audit_signature_failed(from string, reason string) {
	audit_write("AUTH", fmt.Sprintf("signature_failed from=%s reason=%s", audit_value(from), audit_value(reason)))
}

// audit_message_rejected logs rejected Net messages
func audit_message_rejected(from string, reason string) {
	audit_write("AUTH", fmt.Sprintf("message_rejected from=%s reason=%s", audit_value(from), audit_value(reason)))
}

// audit_broadcast_pending_purged logs a skipped-gap broadcast GC
// event. See the Linux counterpart for the field set.
func audit_broadcast_pending_purged(user, app, peer, entity, key string, from_seq, to_seq, gap_size int64) {
	audit_write("OPS", fmt.Sprintf("broadcast_pending_purged user=%s app=%s peer=%s entity=%s key=%s from_sequence=%d to_sequence=%d gap=%d",
		audit_value(user), audit_value(app), audit_value(peer), audit_value(entity), audit_value(key), from_seq, to_seq, gap_size))
}

// audit_key_generated logs key generation events
func audit_key_generated(entity string, class string) {
	audit_write("AUTH", fmt.Sprintf("key_generated entity=%s class=%s", audit_value(entity), audit_value(class)))
}

// audit_user_created logs user creation
func audit_user_created(admin string, user string, role string) {
	audit_write("AUTH", fmt.Sprintf("user_created admin=%s user=%s role=%s", audit_value(admin), audit_value(user), audit_value(role)))
}

// audit_user_deleted logs user deletion
func audit_user_deleted(admin string, user string) {
	audit_write("AUTH", fmt.Sprintf("user_deleted admin=%s user=%s", audit_value(admin), audit_value(user)))
}

// audit_user_suspended logs an administrator suspending a user
func audit_user_suspended(admin string, user string) {
	audit_write("AUTH", fmt.Sprintf("user_suspended admin=%s user=%s", audit_value(admin), audit_value(user)))
}

// audit_user_activated logs an administrator lifting a user's suspension
func audit_user_activated(admin string, user string) {
	audit_write("AUTH", fmt.Sprintf("user_activated admin=%s user=%s", audit_value(admin), audit_value(user)))
}

// audit_account_closed logs a self-service account closure
func audit_account_closed(user string, ip string) {
	audit_write("AUTH", fmt.Sprintf("account_closed user=%s ip=%s", audit_value(user), audit_value(ip)))
}

// audit_account_reactivated logs a cancelled closure (account reactivated)
func audit_account_reactivated(user string, ip string) {
	audit_write("AUTH", fmt.Sprintf("account_reactivated user=%s ip=%s", audit_value(user), audit_value(ip)))
}

// audit_identity_created logs identity creation
func audit_identity_created(user string, entity string, class string) {
	audit_write("AUTH", fmt.Sprintf("identity_created user=%s entity=%s class=%s", audit_value(user), audit_value(entity), audit_value(class)))
}

// audit_identity_deleted logs identity deletion
func audit_identity_deleted(user string, entity string) {
	audit_write("AUTH", fmt.Sprintf("identity_deleted user=%s entity=%s", audit_value(user), audit_value(entity)))
}

// audit_authentication_changed logs a change to how an account signs in: a
// passkey or authenticator added or removed, recovery codes regenerated, an
// OAuth identity unlinked, the required-factor set edited, or an admin reset.
func audit_authentication_changed(user string, method string) {
	audit_write("AUTH", fmt.Sprintf("authentication_changed user=%s method=%s", audit_value(user), audit_value(method)))
}

// audit_email_changed logs email changes
func audit_email_changed(admin string, user string, old_email string, new_email string) {
	audit_write("AUTH", fmt.Sprintf("email_changed admin=%s user=%s old=%s new=%s", audit_value(admin), audit_value(user), audit_value(old_email), audit_value(new_email)))
}

// audit_rate_limit logs rate limit triggers
func audit_rate_limit(ip string, limiter string) {
	audit_write("AUTH", fmt.Sprintf("rate_limit ip=%s limiter=%s", audit_value(ip), audit_value(limiter)))
}

// audit_repeated_failures logs repeated failures from same source
func audit_repeated_failures(ip string, count int, action string) {
	audit_write("AUTH", fmt.Sprintf("repeated_failures ip=%s count=%d action=%s", audit_value(ip), count, audit_value(action)))
}

// LOG_DAEMON: Service lifecycle events

// audit_server_start logs server startup
func audit_server_start(version string) {
	audit_write("DAEMON", fmt.Sprintf("server_start version=%s", audit_value(version)))
}

// audit_server_stop logs server shutdown
func audit_server_stop() {
	audit_write("DAEMON", "server_stop")
}

// audit_schema_migrated logs server schema migrations
//
//lint:ignore U1000 audit vocabulary: see audit_signature_failed
func audit_schema_migrated(from_version int, to_version int) {
	audit_write("DAEMON", fmt.Sprintf("schema_migrated from=%d to=%d", from_version, to_version))
}

// LOG_LOCAL0: Application configuration/operations

// audit_app_installed logs app installation
func audit_app_installed(app string, version string) {
	audit_write("OPS", fmt.Sprintf("app_installed app=%s version=%s", audit_value(app), audit_value(version)))
}

// audit_app_removed logs an administrator removing an app
func audit_app_removed(admin string, app string) {
	audit_write("OPS", fmt.Sprintf("app_removed admin=%s app=%s", audit_value(admin), audit_value(app)))
}

// audit_app_upgraded logs app upgrades
func audit_app_upgraded(app string, old_version string, new_version string) {
	audit_write("OPS", fmt.Sprintf("app_upgraded app=%s old_version=%s new_version=%s", audit_value(app), audit_value(old_version), audit_value(new_version)))
}

// audit_app_schema_migrated logs app schema migrations
func audit_app_schema_migrated(app string, from_version int, to_version int) {
	audit_write("OPS", fmt.Sprintf("app_schema_migrated app=%s from=%d to=%d", audit_value(app), from_version, to_version))
}

// audit_default_version_changed logs default app version changes
func audit_default_version_changed(admin string, app string, version string, track string) {
	audit_write("OPS", fmt.Sprintf("default_version_changed admin=%s app=%s version=%s track=%s", audit_value(admin), audit_value(app), audit_value(version), audit_value(track)))
}

// audit_default_track_changed logs default app track changes
func audit_default_track_changed(admin string, app string, track string, version string) {
	audit_write("OPS", fmt.Sprintf("default_track_changed admin=%s app=%s track=%s version=%s", audit_value(admin), audit_value(app), audit_value(track), audit_value(version)))
}

// audit_default_routing_changed logs default routing changes (class, path, service)
func audit_default_routing_changed(admin string, routing_type string, key string, app string) {
	audit_write("OPS", fmt.Sprintf("default_routing_changed admin=%s type=%s key=%s app=%s", audit_value(admin), audit_value(routing_type), audit_value(key), audit_value(app)))
}

// audit_settings_changed logs non-security settings changes
func audit_settings_changed(admin string, setting string, value string) {
	audit_write("OPS", fmt.Sprintf("settings_changed admin=%s setting=%s value=%s", audit_value(admin), audit_value(setting), audit_value(value)))
}

// audit_handle logs a handle reserved or released
func audit_handle(user string, action string, domain string, name string) {
	audit_write("OPS", fmt.Sprintf("handle user=%s action=%s domain=%s name=%s", audit_value(user), audit_value(action), audit_value(domain), audit_value(name)))
}

// audit_handle_given logs an administrator giving a handle to a user
func audit_handle_given(admin string, user string, domain string, name string) {
	audit_write("OPS", fmt.Sprintf("handle admin=%s user=%s action=give domain=%s name=%s", audit_value(admin), audit_value(user), audit_value(domain), audit_value(name)))
}

// audit_user_version_changed logs user app version changes
func audit_user_version_changed(user string, app string, version string, track string) {
	audit_write("OPS", fmt.Sprintf("user_version_changed user=%s app=%s version=%s track=%s", audit_value(user), audit_value(app), audit_value(version), audit_value(track)))
}

// audit_user_routing_changed logs user routing changes (class, path, service)
func audit_user_routing_changed(user string, routing_type string, key string, app string) {
	audit_write("OPS", fmt.Sprintf("user_routing_changed user=%s type=%s key=%s app=%s", audit_value(user), audit_value(routing_type), audit_value(key), audit_value(app)))
}
