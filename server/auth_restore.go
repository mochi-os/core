// Mochi server: POST /_/auth/restore — signup-with-restore-from-bundle
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Restore is single-shot: the destination becomes the new home for the
// account's data and network identity, and the source is left untouched. Fast
// inline errors (bad passphrase, schema too new) are checked synchronously; the
// unpack-and-swap runs in a goroutine with the user in
// status='pending-restore'.

package main

import (
	"archive/zip"
	"bufio"
	"context"
	"crypto/ed25519"
	"database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"filippo.io/age"
	"github.com/gin-gonic/gin"
	"golang.org/x/crypto/bcrypt"
)

// restore_slot admits one restore at a time, server-wide, from the unzip to
// the end of the apply: each holds a decrypt's scrypt memory and a bundle's
// worth of disk work, and uploads that stacked could exhaust both.
var restore_slot = make(chan struct{}, 1)

// restore_busy reports whether a restore is running now. Asked before the
// emailed code is spent, so a caller refused for it can try again with the
// same code; the slot itself is taken only once the bundle has arrived.
func restore_busy() bool {
	return len(restore_slot) == cap(restore_slot)
}

// restore_failure_lifetime is how long, in seconds, a failed restore's reason
// is kept for the page waiting on it, after the account is gone.
const restore_failure_lifetime = 600

// restore_cleanup_orphans deletes pending-restore placeholders left by a
// restart mid-restore - the apply goroutine does not survive a process exit, so
// the account is incomplete and unusable. Runs once at startup.
func restore_cleanup_orphans() {
	udb := db_open("db/users.db")
	rows, err := udb.rows("select uid from users where status='pending-restore'")
	if err != nil {
		return
	}
	for _, r := range rows {
		uid := as_string(r["uid"])
		if uid == "" {
			continue
		}
		info("Restore: deleting orphaned pending-restore placeholder %q (restarted mid-restore)", uid)
		// The placeholder may hold a bundle's files, which are the user's upload;
		// one whose purge panics must not stop the server at every start.
		guard("restore cleanup", nil, func() { user_delete(uid) })
	}
}

// restore_upload_maximum bounds the compressed bundle an unauthenticated POST
// /_/auth/restore spools before validation - the route is public and multipart
// is exempt from the global body limit. A var only so tests can lower it.
var restore_upload_maximum int64 = 2 * 1024 * 1024 * 1024 // 2 GiB

// restore_field_maximum bounds each non-bundle multipart field. An address, a
// passphrase and an eight-character code all fit far inside it; the cap is here so
// a caller cannot stream an unbounded "email" part instead of a bundle.
const restore_field_maximum int64 = 64 * 1024

// web_auth_restore is POST /_/auth/restore.
// multipart/form-data: email, passphrase, bundle (file).
func web_auth_restore(c *gin.Context) {
	// Before anything is read from the body: restore is a signup, so a server with
	// signups off can never answer, and this check reads nothing the caller sent.
	// Later would mean spooling a 2 GiB bundle to os.TempDir (tmpfs).
	if !setting_signup_enabled() {
		respond_error(c, http.StatusForbidden, "signup_disabled", "errors.signup_disabled", nil)
		return
	}

	udb := db_open("db/users.db")

	// Cap the compressed bundle before a byte of it is read. The decompressed
	// cap is separate (restore_cap, passed to restore_unzip). Headroom covers
	// zip framing.
	restore_cap := file_maximum_storage
	limit := restore_upload_maximum + 64*1024*1024
	if c.Request.ContentLength > limit {
		respond_error(c, http.StatusRequestEntityTooLarge, "bundle_too_large", "errors.bundle_too_large", nil)
		return
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, web_body_original(c), limit)

	// Streamed, not ParseMultipartForm: that spools the whole body - up to the
	// cap above - to os.TempDir before any field can be read, so a caller with no
	// code at all could push 2 GiB of (usually tmpfs) disk per request, 20 times
	// per 5 minutes per address. Reading the parts in order lets the emailed code
	// be checked while the bundle is still on the wire.
	reader, err := c.Request.MultipartReader()
	if err != nil {
		respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
		return
	}

	email, passphrase, code := "", "", ""
	// Captured before the local shadows it: the destination-side id generator.
	generate := uid
	uid, restore_dir, zip_path := "", "", ""
	stored := false
	var spent *Code
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			var exceeded *http.MaxBytesError
			if uid != "" {
				user_delete(uid)
			}
			if errors.As(err, &exceeded) {
				respond_error(c, http.StatusRequestEntityTooLarge, "bundle_too_large", "errors.bundle_too_large", nil)
			} else {
				respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
			}
			return
		}

		switch part.FormName() {
		case "email", "passphrase", "code":
			value, err := io.ReadAll(io.LimitReader(part, restore_field_maximum+1))
			if err != nil || int64(len(value)) > restore_field_maximum {
				// Not part.Close(): Close drains the rest of the part, which is
				// exactly the unbounded read the cap exists to prevent.
				respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
				return
			}
			part.Close()
			switch part.FormName() {
			case "email":
				email = strings.TrimSpace(string(value))
			case "passphrase":
				passphrase = string(value)
			case "code":
				code = strings.TrimSpace(string(value))
			}

		case "bundle":
			if stored {
				respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
				return
			}
			// Everything that decides whether this caller may restore at all
			// happens here, with the bundle still unread. The client sends email
			// and code ahead of the bundle for exactly this reason.
			if email == "" {
				respond_error(c, http.StatusBadRequest, "invalid_request", "errors.invalid_request", nil)
				return
			}
			// Canonical, so the taken check below and the code consumed here both
			// see the address however it was typed.
			email = email_address(email)
			if email == "" {
				respond_error(c, http.StatusBadRequest, "invalid_email", "errors.invalid_email", nil)
				return
			}
			// The taken check first, as it has always been: restore on an empty
			// server can make the account an administrator, so "this mailbox
			// already has an account" is the answer that matters most and it is
			// given without a code.
			if taken, _ := udb.exists("select 1 from users where username=?", email); taken {
				respond_error(c, http.StatusConflict, "username_taken", "errors.username_taken", nil)
				return
			}
			if code == "" {
				respond_error(c, http.StatusBadRequest, "missing_code", "errors.missing_code", nil)
				return
			}
			if restore_busy() {
				respond_error(c, http.StatusServiceUnavailable, "restore_busy", "errors.restore_busy", nil)
				return
			}
			spent = code_take_email(email, code)
			if spent == nil {
				respond_error(c, http.StatusUnauthorized, "invalid_code", "errors.invalid_code", nil)
				return
			}

			// Fresh destination-side uid; the bundle's uid is informational only.
			// The placeholder is never an administrator: it is deleted on any
			// failure, and holding the role meanwhile would make every signup
			// in the window a user. restore_activate decides the role when the
			// account goes live - never from the bundle, never from an earlier
			// read.
			uid = generate()
			udb.exec(`insert into users (uid, username, role, methods, status)
				values (?, ?, 'user', '', 'pending-restore')`,
				uid, email)

			// Belt-and-braces freshness check before any staging, so the walk
			// never has to skip the restore/ directory.
			if !user_is_fresh(uid) {
				part.Close()
				user_delete(uid)
				respond_error(c, http.StatusConflict, "account_not_fresh", "errors.account_not_fresh", nil)
				return
			}

			// Unpacked under the user's own data dir, on the same filesystem as
			// the eventual destination, so the swap is a rename(2).
			restore_dir = filepath.Join(data_dir, "users", uid, "restore")
			if err := storage_make(restore_dir, 0o700); err != nil {
				part.Close()
				user_delete(uid)
				respond_error(c, http.StatusInternalServerError, "restore_failed", "errors.restore_failed", nil)
				return
			}
			zip_path = filepath.Join(restore_dir, "bundle.zip")
			out, err := os.OpenFile(zip_path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
			if err != nil {
				part.Close()
				user_delete(uid)
				respond_error(c, http.StatusInternalServerError, "restore_failed", "errors.restore_failed", nil)
				return
			}
			_, err = io.Copy(out, part)
			out.Close()
			part.Close()
			if err != nil {
				user_delete(uid)
				var exceeded *http.MaxBytesError
				if errors.As(err, &exceeded) {
					respond_error(c, http.StatusRequestEntityTooLarge, "bundle_too_large", "errors.bundle_too_large", nil)
				} else {
					respond_error(c, http.StatusInternalServerError, "restore_failed", "errors.restore_failed", nil)
				}
				return
			}
			stored = true

		default:
			part.Close()
		}
	}

	if !stored {
		if uid != "" {
			user_delete(uid)
		}
		respond_error(c, http.StatusBadRequest, "bundle_required", "errors.bundle_required", nil)
		return
	}

	// From here to the end of the apply this restore holds the slot: released
	// on every refusal below, and by the apply's goroutine once it ends.
	// A restore that started while this bundle arrived holds the slot: the
	// code is put back, since it was refused for capacity, not for the code.
	select {
	case restore_slot <- struct{}{}:
	default:
		user_delete(uid)
		code_return(spent)
		respond_error(c, http.StatusServiceUnavailable, "restore_busy", "errors.restore_busy", nil)
		return
	}
	holding := true
	defer func() {
		if holding {
			<-restore_slot
		}
	}()

	staging := filepath.Join(restore_dir, "staging")
	bundle, err := restore_unzip(zip_path, staging, restore_cap)
	if err != nil {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "bundle_invalid", "errors.bundle_invalid", nil)
		return
	}

	// Manifest: must be a v1 bundle.
	var manifest export_manifest
	if err := restore_read_json(filepath.Join(bundle, "manifest.json"), &manifest); err != nil {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "bundle_invalid", "errors.bundle_invalid", nil)
		return
	}
	if manifest.Version != export_manifest_version {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "bundle_version", "errors.bundle_version", nil)
		return
	}

	// Every export carries keys.age (the user's encrypted private keys); a
	// bundle without it can't establish the identity, so it isn't a valid
	// restore source.
	keys_path := filepath.Join(bundle, "keys.age")
	if !file_exists(keys_path) {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "bundle_invalid", "errors.bundle_invalid", nil)
		return
	}

	// Decrypt keys.age (validates the passphrase) and read the account so
	// we can find the primary entity that signed the manifest.
	keys, err := restore_decrypt_keys(keys_path, passphrase)
	if err != nil {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "wrong_passphrase", "errors.wrong_passphrase", nil)
		return
	}
	var account export_account
	if err := restore_read_json(filepath.Join(bundle, "user.json"), &account); err != nil {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "bundle_invalid", "errors.bundle_invalid", nil)
		return
	}
	primary := restore_primary_entity(account)
	if primary == "" || keys[primary] == "" {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "bundle_invalid", "errors.bundle_invalid", nil)
		return
	}

	// Verify the manifest signature against the primary entity's public
	// key (the entity id is the key). Defends against tampering between
	// export and restore.
	if !export_manifest_signed_by(manifest, primary) {
		user_delete(uid)
		respond_error(c, http.StatusBadRequest, "bundle_tampered", "errors.bundle_tampered", nil)
		return
	}

	// Entity-collision check: every entity in the bundle must be absent
	// from this server. Importing an identity already hosted here would
	// fork it.
	for _, e := range account.Entities {
		// Fingerprint as well as id: both are routable (`/<app>/<fingerprint>/-/...`),
		// so a collision on either would fork an identity this server already hosts.
		if here, _ := udb.exists("select 1 from entities where id=? or fingerprint=?", e.ID, fingerprint(e.ID)); here {
			user_delete(uid)
			respond_error(c, http.StatusConflict, "entity_collision", "errors.entity_collision", nil)
			return
		}
	}

	// Forward-only: refuse a bundle whose app data is newer than this
	// server supports, BEFORE any staged DB is opened through db_open
	// (whose auto-downgrade path would otherwise silently fire).
	if app, _ := restore_schema_guard(bundle); app != "" {
		user_delete(uid)
		respond_error(c, http.StatusConflict, "bundle_schema_newer", "errors.bundle_schema_newer", map[string]any{"app": app})
		return
	}

	// Synchronous validation passed. Issue a session and apply the rest in
	// the background; the client polls /_/identity and the progress route
	// from the /restoring page.
	login_issue(c, uid)
	restore_progress(uid, "validated", 5, "")
	// secrets.age (authenticator secret + recovery hashes) is optional —
	// absent from pre-secrets bundles. Decrypted with the same passphrase;
	// ignore the error and restore without it when missing.
	secrets, _ := restore_decrypt_secrets(filepath.Join(bundle, "secrets.age"), passphrase)
	holding = false
	go func() {
		defer func() { <-restore_slot }()
		restore_run(uid, bundle, manifest, account, keys, secrets)
	}()

	c.JSON(http.StatusOK, gin.H{"status": "pending", "uid": uid})
}

// restore_run applies a restore on its own goroutine. The bundle is the user's
// upload, so a step it makes panic fails that restore as any other failure
// does, rather than taking the server down.
func restore_run(uid, bundle string, manifest export_manifest, account export_account, keys map[string]string, secrets *export_secrets) {
	guard("restore", func() { restore_stopped(uid) }, func() {
		restore_apply(uid, bundle, manifest, account, keys, secrets)
	})
}

// restore_stopped ends a restore a panic stopped. Before the user is active
// the restore fails and the placeholder goes (restore_fail). Once active,
// what remains is their hosted accounts' settling, marked owed (restore_owe):
// it is left for the next start (restore_resume), not the user and their
// data deleted. A status that cannot be read deletes nothing: a placeholder
// still pending goes at the next start (restore_cleanup_orphans).
func restore_stopped(uid string) {
	row, err := db_open("db/users.db").row("select status from users where uid=?", uid)
	switch {
	case err != nil:
		warn("Restore %s: stopped, its account's state not read: %v", uid, err)
	case row == nil:
	case as_string(row["status"]) == "pending-restore":
		restore_fail(uid, "panic")
	default:
		warn("Restore %s: stopped once the user was active; their accounts are settled at the next start", uid)
		restore_progress(uid, "done", 100, "")
	}
}

// restore_fail ends a restore that cannot finish: the reason is kept where the
// /restoring page can still read it once the account is gone (restore_record),
// and the placeholder is deleted (which removes users/<uid>/ entirely, its
// sessions and progress file with it).
func restore_fail(uid, reason string) {
	warn("Restore failed for user %q: %s", uid, reason)
	restore_record(uid, reason)
	restore_progress(uid, "error", 100, "")
	user_delete(uid)
}

// restore_record keeps a failed restore's reason in sessions.db for
// restore_failure_lifetime, under each session the account holds as the
// sessions table stores it - the one the upload was given - so
// web_auth_restore_progress can answer the cookie with it after the purge.
// Expired rows are swept as it writes. Nothing here may stop the purge.
func restore_record(uid, reason string) {
	db := db_open("db/sessions.db")
	moment := now()
	if err := db.exec_e("delete from restores where expires<?", moment); err != nil {
		warn("Restore %s: failure not recorded: %v", uid, err)
		return
	}
	rows, err := db.rows("select code from sessions where user=?", uid)
	if err != nil {
		warn("Restore %s: failure not recorded: %v", uid, err)
		return
	}
	for _, row := range rows {
		if session := as_string(row["code"]); session != "" {
			if err := db.exec_e("replace into restores (session, reason, expires) values (?, ?, ?)", session, reason, moment+restore_failure_lifetime); err != nil {
				warn("Restore %s: failure not recorded: %v", uid, err)
			}
		}
	}
}

// restore_failure is the reason recorded for a failed restore under the
// session a cookie names, or "".
func restore_failure(cookie string) string {
	if cookie == "" {
		return ""
	}
	row, err := db_open("db/sessions.db").row("select reason from restores where session=? and expires>=?", session_hash(cookie), now())
	if err != nil || row == nil {
		return ""
	}
	return as_string(row["reason"])
}

// restore_failure_label is the label telling the user why a restore failed.
func restore_failure_label(reason string) string {
	switch {
	case reason == "bundle_tampered":
		return "errors.bundle_tampered"
	case strings.HasPrefix(reason, "bundle_corrupt"):
		return "errors.bundle_invalid"
	}
	return "errors.restore_failed"
}

// restore_activate takes a restored account live and gives it its role, decided
// inside the update as user_create decides a signup's: administrator when the
// server has none, since the placeholder never held the role while it waited.
func restore_activate(uid string) {
	db_open("db/users.db").exec(`update users set status='active',
		role=case when exists (select 1 from users where role='administrator' and status!='pending-restore') then 'user' else 'administrator' end
		where uid=? and status='pending-restore'`, uid)
}

// restore_apply does the destructive part: verify file hashes, swap the
// staged tree into place, re-insert core rows, install entity keys, then
// flip the user to active. On any failure the placeholder is deleted
// (which removes users/<uid>/ entirely). It stops at the first step that finds
// the account gone (restore_progress), laying nothing more of its storage.
func restore_apply(uid, bundle string, manifest export_manifest, account export_account, keys map[string]string, secrets *export_secrets) {
	fail := func(reason string) {
		restore_fail(uid, reason)
	}

	// Integrity: every file the manifest names must match its hash.
	if !restore_progress(uid, "verifying", 15, "") {
		return
	}
	for rel, want := range manifest.Files {
		got, _, err := export_hash(filepath.Join(bundle, filepath.FromSlash(rel)))
		if err != nil || got != want.Hash {
			fail("bundle_tampered")
			return
		}
	}

	// The manifest file-hash is self-attested (the user signs their own bundle),
	// so it cannot prove a DB is structurally sound.
	if bad, _ := restore_integrity_guard(bundle); bad != "" {
		fail("bundle_corrupt: " + bad)
		return
	}

	// Atomic-ish swap: rename each data entry into the user's directory.
	if !restore_progress(uid, "unpacking", 45, "") {
		return
	}
	if err := restore_swap(uid, bundle); err != nil {
		fail("swap: " + err.Error())
		return
	}
	if err := restore_shape(uid); err != nil {
		warn("Restore refusing the bundle for user %q: %v", uid, err)
		fail("bundle_corrupt: " + err.Error())
		return
	}

	// Core-DB rows scoped to the user.
	if !restore_progress(uid, "linking", 75, "") {
		return
	}
	if !restore_entities(uid, account, keys) {
		fail("bundle_tampered")
		return
	}
	restore_schedule(uid, bundle)
	restore_auth(uid, account, secrets)
	// After restore_auth, which puts back each account's data the bundle
	// carried in its secrets.
	if err := restore_deactivate(uid); err != nil {
		fail("accounts: " + err.Error())
		return
	}
	restore_finish_account(uid, manifest, bundle)
	// After restore_finish_account, which reserves the bundle's handles again.
	if err := restore_addresses(uid); err != nil {
		fail("accounts: " + err.Error())
		return
	}
	// Nothing reads the bundle from here on: its archive, and what of it the
	// swap did not carry, go now, so none of it outlives the restore however
	// the settling of its accounts goes (restore_unpacked).
	restore_unpacked(uid)

	// The bundle's app.db files come from whichever version wrote them; bring
	// them to this server's before the account activates - a pre-library bundle's
	// attachment stores are exported and dropped - rather than as each is first
	// opened, since an app may already hold a handle on a file this replaced.
	db_app_system_upgrade(uid)

	// Migrations run lazily on first app access via db_open's forward
	// ladder; the schema guard already ruled out any downgrade. Flip to
	// active so the gates release and the user lands on a populated home.
	if !restore_progress(uid, "migrating", 95, "") {
		return
	}
	// The hosted accounts are owed their settling from the moment the user
	// is active, so it is marked first: a process that stops between the two
	// settles them at its next start (restore_resume).
	if err := restore_owe(uid); err != nil {
		if !errors.Is(err, error_user_absent) {
			fail("accounts: " + err.Error())
		}
		return
	}
	restore_activate(uid)
	db_purge_prefix(filepath.Join("users", uid))
	// The restore is done once its settling ends, settled or not: the mark
	// goes with the restore's directory once the settling is done with, and
	// one that failed keeps it for a later start. An activation that settled
	// the accounts first has taken the directory, and nothing is written.
	restore_conclude(uid, func() { restore_progress(uid, "done", 100, "") })
}

// restore_unpacked removes what a restore unpacked its bundle from and into
// once the bundle is read no more: the archive as uploaded and the staging
// directory, holding what the swap did not carry. The restore's directory
// keeps its progress and, while the settling of its accounts is owed, its
// mark (restore_mark).
func restore_unpacked(uid string) {
	directory := filepath.Join(data_dir, "users", uid, "restore")
	for _, name := range []string{"bundle.zip", "staging"} {
		if err := os.RemoveAll(filepath.Join(directory, name)); err != nil {
			warn("Restore %s: %s not removed: %v", uid, name, err)
		}
	}
}

// restore_mark is the file in a restoring user's directory whose presence
// says their hosted accounts are owed their settling (restore_settle). It
// holds the number of settlings begun (restore_begin).
func restore_mark(uid string) string {
	return filepath.Join(data_dir, "users", uid, "restore", "hosted")
}

// restore_attempts_maximum is how many settlings of a restored user's hosted
// accounts begin before the rest are given up: one that fails or stops every
// time would otherwise begin again at every start, for good.
const restore_attempts_maximum = 5

// restore_owed is the file in a restoring user's directory listing, by id,
// the hosted accounts their restore brought (restore_owe): the accounts their
// settling settles (restore_hosted), and the only ones giving it up may remove
// (restore_abandon). An account the user makes once active is not among them.
func restore_owed(uid string) string {
	return filepath.Join(data_dir, "users", uid, "restore", "accounts")
}

// restore_owe marks a restored user's hosted accounts owed their settling,
// on disk, before the user is made active (restore_mark), with none begun,
// once it has listed them (restore_owed): every hosted account the user.db
// holds now, before the user can make one, is the bundle's. The error is a
// list of the accounts that could not be read, or a list or mark that could
// not be made, error_user_absent where the account is gone. The accounts are
// read whatever the user's status, as a suspended user's restore still
// finishes (user_suspend).
func restore_owe(uid string) error {
	if err := storage_make(filepath.Dir(restore_mark(uid)), 0o700); err != nil {
		return err
	}
	accounts, err := accounts_network_read(&User{UID: uid})
	if err != nil {
		return err
	}
	ids := []string{}
	for _, row := range accounts {
		if account_hosted_flag(row) {
			ids = append(ids, row_string(row, "id"))
		}
	}
	if err := restore_write(restore_owed(uid), json_encode(ids)); err != nil {
		return err
	}
	return restore_mark_write(uid, 0)
}

// restore_owed_read reads the hosted accounts a restore brought, as its list
// holds them (restore_owed), or nil for a restore marked owed by a core that
// listed none. The error is a list that could not be read.
func restore_owed_read(uid string) (map[string]bool, error) {
	text, err := os.ReadFile(restore_owed(uid))
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ids []string
	if err := json.Unmarshal(text, &ids); err != nil {
		return nil, err
	}
	owed := map[string]bool{}
	for _, id := range ids {
		owed[id] = true
	}
	return owed, nil
}

// restore_mark_write writes the number of settlings begun into a restored
// user's mark (restore_write).
func restore_mark_write(uid string, begun int) error {
	return restore_write(restore_mark(uid), strconv.Itoa(begun))
}

// restore_write writes a file of a restore's directory whole, and flushes it
// and the directory's entry for it to disk.
func restore_write(path string, text string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, err = file.WriteString(text)
	if err == nil {
		err = file.Sync()
	}
	if closed := file.Close(); err == nil {
		err = closed
	}
	if err != nil {
		return err
	}
	restore_flush(filepath.Dir(path))
	return nil
}

// restore_flush flushes a directory's entries to disk. A system that will not
// flush a directory (Windows opens none for it) is passed over.
func restore_flush(path string) {
	if directory, err := os.Open(path); err == nil {
		_ = directory.Sync()
		directory.Close()
	}
}

// restore_begin counts one more settling of a restored user's hosted
// accounts begun, in their mark, and answers how many have begun with it. A
// mark from before marks counted, or one that does not read as a number,
// counts as none begun. The error is a count that could not be written.
func restore_begin(uid string) (int, error) {
	text, err := os.ReadFile(restore_mark(uid))
	if err != nil {
		return 1, err
	}
	begun, _ := strconv.Atoi(strings.TrimSpace(string(text)))
	begun = max(begun, 0) + 1
	return begun, restore_mark_write(uid, begun)
}

// restore_settling holds a user's settlings to one at a time, from the
// reading of their mark to its removal (restore_conclude): their restore's,
// the one at start and the one their activation begins may meet. Not
// restore_lock, which a settling takes for each Bluesky move.
func restore_settling(uid string) func() {
	l := lock("restore settling " + uid)
	l.Lock()
	return l.Unlock
}

// restore_conclude settles a restored user's hosted accounts their restore
// marked owed (restore_mark), under restore_settling: a settling begins
// (restore_attempt), ended is called, if given, as it ends, and the mark goes,
// if the end of the settling has not taken it (restore_complete), with the
// restore's directory once the settling is done with (restore_settled), one
// that failed or waits for a suspended user's activation keeping it for a
// later settling. It says whether the mark was there: none is where another
// settling took it first, and nothing is done.
func restore_conclude(uid string, ended func()) bool {
	unlock := restore_settling(uid)
	defer unlock()
	if !file_exists(restore_mark(uid)) {
		return false
	}
	done := restore_attempt(uid)
	if ended != nil {
		ended()
	}
	if done {
		restore_settled(uid)
	}
	return true
}

// restore_attempt begins a settling of a restored user's hosted accounts
// (restore_settle), counted in their mark (restore_begin), and says whether
// the mark is done with: the accounts are settled, or restore_attempts_maximum
// settlings have begun already, each failing or stopped, and the accounts
// still not settled are given up (restore_abandon). A suspended user's
// settling waits for their activation (user_activate), and begins and counts
// nothing meanwhile, or a suspension over as many starts would give it up;
// one suspended once it has begun stops before its next account
// (restore_hosted), or is not given up (restore_abandon), and the mark is kept
// for the activation.
func restore_attempt(uid string) bool {
	if user_suspended(uid) {
		return false
	}
	begun, err := restore_begin(uid)
	if err != nil {
		warn("Restore %s: the settling of its hosted accounts not counted: %v", uid, err)
	}
	if begun > restore_attempts_maximum {
		return restore_abandon(uid)
	}
	return restore_settle(uid)
}

// restore_abandon gives up the settling of a restored user's hosted accounts
// once restore_attempts_maximum settlings have begun, each failing or
// stopped, settling none of them again, as one may stop every settling: a
// Bluesky account not moved, or a fediverse one waiting (restore_addresses),
// stays inactive, as the account list shows it, for its user to move, and an
// account of another network the restore brought
// (restore_owed) and did not carry over - no live actor of the user's holds
// its id - is dropped (restore_drop). An account the user made since, which
// may not be registered yet, is not the restore's to drop, nor is any where
// the restore listed none, or its list could not be read; nor one whose actor
// could not be read, which may be live. Each is logged with the user and the
// account. The people the server blocks and the linked accounts' sessions
// are then as a settled restore leaves them (restore_complete). It says
// whether the mark is done with: not for a user it cannot load, as one
// suspended since the settling began, whose activation gives it up
// (user_activate).
func restore_abandon(uid string) bool {
	user := user_by_uid(uid)
	if user == nil {
		warn("Restore %s: the user not loaded, so the settling of its hosted accounts, past %d attempts, is given up later", uid, restore_attempts_maximum)
		return false
	}
	warn("Restore %s: the settling of its hosted accounts given up after %d attempts", uid, restore_attempts_maximum)
	accounts, err := accounts_network_read(user)
	if err != nil {
		warn("Restore %s: the hosted accounts given up not read: %v", uid, err)
	}
	owed, err := restore_owed_read(uid)
	if err != nil {
		warn("Restore %s: the hosted accounts it brought not read, so none given up is removed: %v", uid, err)
	} else if owed == nil {
		warn("Restore %s: the hosted accounts it brought not listed, so none given up is removed", uid)
	}
	db := db_user(user, "user")
	defer db.close()
	for _, row := range accounts {
		if !account_hosted_flag(row) {
			continue
		}
		id, network := row_string(row, "id"), row_string(row, "type")
		if network == "bluesky" || atproto_restoring(row) {
			if atproto_restoring(row) {
				warn("Restore %s: %s account %s given up, inactive for the user to move", uid, network, id)
			}
			continue
		}
		if !owed[id] {
			continue
		}
		if live, err := actor_live(user, id); err != nil {
			warn("Restore %s: hosted %s account %s given up, and kept, its actor not read: %v", uid, network, id, err)
			continue
		} else if live {
			continue
		}
		failure := fmt.Errorf("its removal stopped")
		guard("restore of account "+id, nil, func() { failure = restore_drop(user, db, id) })
		if failure != nil {
			warn("Restore %s: hosted %s account %s given up, and not removed: %v", uid, network, id, failure)
			continue
		}
		warn("Restore %s: hosted %s account %s given up and removed", uid, network, id)
	}
	restore_complete(user)
	return true
}

// restore_complete is what the end of a restored user's settling leaves them,
// whether their accounts settled or were given up: the people the server
// blocks are no longer followed by or following their accounts, which are
// this server's by now, so those people's servers are told the follows have
// ended, and the index of follows learns what the restored user.db brought
// (server_blocked_apply); and their linked accounts' sessions start, as an
// active user's do at start. The mark goes as the blocks are applied
// (restore_unmark), under restore_blocking: a block made while the user was
// restoring, or while the mark was there, passed them over (restore_owing),
// and now any later block reaches them itself (server_blocked_add). A user
// suspended since the settling began is left both, as a suspension leaves
// them; their activation applies the blocks and starts the sessions
// (user_resume), and linked_start refuses a suspended user's.
func restore_complete(user *User) {
	func() {
		unlock := restore_blocking(user.UID)
		defer unlock()
		if !user_suspended(user.UID) {
			guard("restore blocks", nil, func() { server_blocked_apply(user, true) })
		}
		restore_unmark(user.UID)
	}()
	// The devices signed out while the user was suspended mid-restore, which
	// an activation leaves for the settling (user_activate), go now their
	// accounts are settled; a user suspended again keeps them for the next
	// activation. The closure is held across the reading of the suspension
	// and the settling, as an activation holds it, so a suspension cannot
	// land between them and have keys deleted, and told of, while it holds.
	func() {
		unlock := closure_holding(user.UID)
		defer unlock()
		restore_reading()
		if !user_suspended(user.UID) {
			guard("restore departed devices", nil, func() { clients_departed(user) })
		}
	}()
	guard("restore linked accounts", nil, func() { linked_resume_user(user) })
}

// restore_reading runs as a restore's settling is about to read whether its
// user is suspended before taking the devices signed out meanwhile; tests
// suspend the user there.
var restore_reading = func() {}

// restore_blocking holds a user's settling's application of the blocks and
// removal of their mark (restore_complete) apart from a server block's
// reading of the mark (restore_owing), so that a block either reaches the
// user itself or is read by the settling.
func restore_blocking(uid string) func() {
	l := lock("restore blocking " + uid)
	l.Lock()
	return l.Unlock
}

// restore_owing reports whether a user's restore still owes their hosted
// accounts their settling (restore_mark), for a server block written before
// it is asked to pass them over: the settling, as it ends, applies the
// blocks (restore_complete). It is read under restore_blocking, so a mark
// there now goes only after a later reading of the blocks.
func restore_owing(uid string) bool {
	if !file_exists(restore_mark(uid)) {
		return false
	}
	unlock := restore_blocking(uid)
	defer unlock()
	return file_exists(restore_mark(uid))
}

// restore_remove removes a restore's directory once its settling is done
// with; a test replaces it to see what is left when the removal begins.
var restore_remove = os.RemoveAll

// restore_unmark removes a restored user's mark and flushes its going to
// disk, so a process that stops after does not begin the settling again at
// its next start.
func restore_unmark(uid string) {
	path := restore_mark(uid)
	if err := os.Remove(path); err != nil && !errors.Is(err, fs.ErrNotExist) {
		warn("Restore %s: mark not removed: %v", uid, err)
	}
	restore_flush(filepath.Dir(path))
}

// restore_settled ends a restore whose settling is done with: the mark goes
// first, if it is still there (restore_unmark), before the rest of the
// restore's directory goes, so a process that stops part way through the
// removal does not begin the settling again at its next start.
func restore_settled(uid string) {
	restore_unmark(uid)
	if err := restore_remove(filepath.Dir(restore_mark(uid))); err != nil {
		warn("Restore %s: directory not removed: %v", uid, err)
	}
}

// restore_settle settles a restored user's hosted accounts once the user is
// active, and says whether they are settled: false for a user not there to
// settle, whose accounts could not be read, one of whose accounts did not
// settle, or who was suspended before the last of them (restore_hosted). Only
// now are the hosted accounts moved here and registered, so a restore that
// failed or stopped before the user was active has registered and moved
// nothing; one stopped part way through leaves each Bluesky account not moved
// yet inactive, for the user to move. Settled, the user is as the end of a
// settling leaves them (restore_complete).
func restore_settle(uid string) bool {
	user := user_by_uid(uid)
	if user == nil {
		return false
	}
	if err := restore_hosted(user); err != nil {
		warn("Restore %s: hosted accounts not all settled: %v", uid, err)
		return false
	}
	restore_complete(user)
	return true
}

// restore_resume settles, at start, the hosted accounts of each active user
// whose restore marked them owed (restore_owe) and did not settle them: the
// process stopped between the user's activation and the end of the restore,
// or the settling failed or panicked. The mark goes, with the rest of the
// restore's directory, once the settling is done with (restore_conclude); a
// user who cannot be loaded, or whose accounts could not be read, keeps it
// for a later start, and one suspended meanwhile for their activation
// (user_activate).
func restore_resume() {
	rows, err := db_open("db/users.db").rows("select uid from users where status='active'")
	if err != nil {
		warn("Restore: the users whose restores stopped once active not read: %v", err)
		return
	}
	for _, row := range rows {
		uid := as_string(row["uid"])
		if uid == "" || !file_exists(restore_mark(uid)) {
			continue
		}
		info("Restore %s: settling the hosted accounts of a restore that stopped once the user was active", uid)
		guard("restore resume", nil, func() { restore_conclude(uid, nil) })
	}
}

// restore_carried reports whether a top-level entry of a bundle is one restore
// puts in the account's directory: the account's user.db and networks.db, and
// a directory of each app's data. Nothing else is an export's: the metadata
// files are consumed, not stored, and anything more - another of core's files,
// a sidecar, a name core's own work uses (export, restore) - stays in the
// staging directory and goes with it.
func restore_carried(entry fs.DirEntry) bool {
	name := entry.Name()
	if entry.Type().IsRegular() {
		return name == "user.db" || name == "networks.db"
	}
	if !entry.IsDir() || strings.HasPrefix(name, ".") {
		return false
	}
	return name != "export" && name != "restore" && valid(name, "constant")
}

// restore_swap renames each top-level data entry from the staged bundle
// into the user's data directory, replacing the fresh placeholder files.
func restore_swap(uid, bundle string) error {
	dest := filepath.Join(data_dir, "users", uid)
	db_purge_prefix(filepath.Join("users", uid))

	entries, err := os.ReadDir(bundle)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !restore_carried(e) {
			switch e.Name() {
			case "manifest.json", "user.json", "schedule.json", "linked.json", "handles.json", "keys.age", "secrets.age":
			default:
				info("Restore %s: leaving %q out, as no export carries it", uid, e.Name())
			}
			continue
		}
		dst := filepath.Join(dest, e.Name())
		_ = os.RemoveAll(dst)
		if err := os.Rename(filepath.Join(bundle, e.Name()), dst); err != nil {
			return fmt.Errorf("rename %s: %w", e.Name(), err)
		}
	}
	db_purge_prefix(filepath.Join("users", uid))
	return nil
}

// restore_entities inserts the bundle's entities under the destination uid and
// republishes public ones. An entity whose key is absent is skipped: a keyless
// row looks locally owned, so the host would answer streams it cannot prove.
// Every entity is checked before any is written, and one that fails refuses
// the whole bundle.
func restore_entities(uid string, account export_account, keys map[string]string) bool {
	primary := restore_primary_entity(account)
	if primary == "" {
		warn("Restore refusing the bundle for user %q: it holds no single person entity", uid)
		return false
	}
	for i, e := range account.Entities {
		private := keys[e.ID]
		if private == "" {
			continue
		}
		// A name is held to what entity_create writes ("display"), less the
		// format characters a name kept before they were refused may hold,
		// which are taken out rather than refusing the restore.
		e.Name = display_strip(e.Name)
		account.Entities[i].Name = e.Name
		// Derive the identity from the key rather than believing the bundle. Only
		// the primary is covered by the manifest signature, and the signing key is
		// itself in the bundle, so a user editing their own user.json could
		// otherwise plant any id or fingerprint here - entity_create is the only
		// other writer and always derives both from a freshly generated key.
		// entity_by_any resolves local rows first, so a planted id would make this
		// server serve the attacker's copy of a remote feed or wiki at that id.
		if !entity_key_matches(e.ID, private) {
			warn("Restore refusing entity %q for user %q: the bundle's id is not the public half of its key", e.ID, uid)
			return false
		}
		if reason := restore_entity_invalid(e, primary); reason != "" {
			warn("Restore refusing entity %q for user %q: %s", e.ID, uid, reason)
			return false
		}
	}

	udb := db_open("db/users.db")
	for _, e := range account.Entities {
		private := keys[e.ID]
		if private == "" {
			warn("Restore skipping entity %q for user %q: no private key in bundle", e.ID, uid)
			continue
		}
		mark := fingerprint(e.ID)
		udb.exec("replace into entities (id, private, fingerprint, user, parent, class, name, privacy, data, published) values (?, ?, ?, ?, ?, ?, ?, ?, ?, 0)",
			e.ID, private, mark, uid, e.Parent, e.Class, e.Name, e.Privacy, e.Data)
		if e.Privacy == "public" {
			ent := Entity{ID: e.ID, Private: private, Fingerprint: mark, User: uid, Parent: e.Parent, Class: e.Class, Name: e.Name, Privacy: e.Privacy, Data: e.Data}
			directory_create(&ent)
			directory_publish(&ent, true)
		}
	}
	return true
}

// restore_entity_invalid says what is wrong with an entity's fields, or "":
// the checks entity_create, the only other writer, makes of a name, a class
// and a privacy, the bound api_entity_update holds data to, and the parent
// entity_create sets - none for the person, the person for every other.
func restore_entity_invalid(e export_entity, primary string) string {
	switch {
	case !valid(e.Name, "display"):
		return "invalid name"
	case !valid(e.Class, "constant"):
		return "invalid class"
	case !valid(e.Privacy, "privacy"):
		return "invalid privacy"
	case !valid(e.Data, "text"):
		return "invalid data"
	case e.Parent != "" && e.Parent != primary:
		return "its parent is not the account's person"
	}
	return ""
}

// entity_key_matches reports whether id is the base58 public half of private.
// The pairing is what makes an entity id self-authenticating: every signature
// this server later makes for the entity is verified against the id.
func entity_key_matches(id string, private string) bool {
	key := base58_decode(private, "")
	if len(key) != ed25519.PrivateKeySize {
		return false
	}
	public, ok := ed25519.PrivateKey(key).Public().(ed25519.PublicKey)
	if !ok {
		return false
	}
	return base58_encode(public) == id
}

// restore_schedule_maximum caps the scheduled events one bundle restores. The
// schedule table is server-wide and outside every quota, and the uploader is
// unauthenticated, so without it one restore could fill the table with jobs
// that sort ahead of every user's.
const restore_schedule_maximum = 100_000

// restore_schedule re-inserts the bundle's durable scheduled events under
// the destination uid. Absolute due times are preserved. Each goes through
// schedule_create, which holds it to the repeat's floor, after the payload
// size test schedule_data_encode applies; an event for an app not installed
// here, one past a bound, and every one past restore_schedule_maximum are
// skipped.
func restore_schedule(uid, bundle string) {
	var events []export_schedule
	if err := restore_read_json(filepath.Join(bundle, "schedule.json"), &events); err != nil {
		return
	}
	total := len(events)
	skipped := 0
	if total > restore_schedule_maximum {
		skipped = len(events) - restore_schedule_maximum
		events = events[:restore_schedule_maximum]
	}
	for _, s := range events {
		if s.Event == "" || app_by_id(s.App) == nil || len(s.Data) > schedule_data_maximum || !json.Valid([]byte(s.Data)) {
			skipped++
			continue
		}
		if _, err := schedule_create(uid, s.App, s.Due, s.Event, s.Data, s.Interval); err != nil {
			skipped++
		}
	}
	if skipped > 0 {
		info("Restore %s: %d of %d scheduled events not restored", uid, skipped, total)
	}
}

// restore_source_origin reduces a bundle's claimed source server to a bare
// https origin, or "" for anything else. The value is attacker-controlled and
// lands in an anchor href on the destination; "" just drops the link.
func restore_source_origin(source string) string {
	u, err := url.Parse(strings.TrimSpace(source))
	if err != nil || u.Scheme != "https" || u.User != nil || u.Opaque != "" || u.Hostname() == "" {
		return ""
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
		return ""
	}
	return "https://" + strings.ToLower(u.Host)
}

// restore_finish_account records the source server (drives the cleanup
// banner) and the pending re-links from linked.json.
func restore_finish_account(uid string, manifest export_manifest, bundle string) {
	udb := db_open("db/users.db")
	udb.exec("update users set restore_source=? where uid=?", restore_source_origin(manifest.Source), uid)

	var links []export_link
	if err := restore_read_json(filepath.Join(bundle, "linked.json"), &links); err == nil {
		for _, l := range links {
			udb.exec("replace into relinks (user, service, identifier, linked) values (?, ?, ?, ?)",
				uid, l.Service, l.Identifier, l.Linked)
		}
	}
	// The people this server blocks leave what the user brought before
	// anything is sent to those it holds: restore_hosted, once the account
	// is active, follows again whoever the restored accounts follow. Their
	// servers are not told: the follows are still the old server's
	// accounts'. A suspended user's too: their activation leaves a restoring
	// user's blocks to the restore (user_activate).
	if user := user_held(uid); user != nil {
		server_blocked_apply(user, false)
	}
	restore_handles(uid, bundle)
}

// restore_hosted settles the restored user's hosted accounts once the user is
// active, as "Export, restore and deletion" in the federation plan has it.
// A Bluesky account, kept inactive since the swap (restore_deactivate), moves
// here at once onto its own name on its own domain where that is held again
// here and restore_carry's checks hold, and otherwise stays inactive,
// registered nowhere, for the user to move onto a handle they choose
// (restore_ask), no domain being the server's own; one moved here already, by
// an earlier settling of the same restore or by its user since, is this
// server's and left as it is. Another network's account on a handle held
// again here carries over with its keys and followers, at the address that
// handle makes (network_address), its network's registry naming it this
// user's; a fediverse account whose handle stayed behind stays inactive, as
// a Bluesky account with no domain to move onto does, for its user to move
// onto a handle they hold here (restore_ask), its followers then sent a Move
// from the old address, while the old server still serves it.
// The rest, whose addresses stay with the domain they were on, are dropped
// with their follows, for the user to make new ones on the Networks page; so
// is an account of any network whose id another user's actor holds, as a
// bundle may name: the id is theirs, and removing the account as this user's
// would end it as theirs. Only the accounts the restore brought are settled
// (restore_owed): one the user made since is theirs as they made it, though
// it is on a name reserved after the settling read the names the user holds;
// every hosted account is, where the restore listed none. Each account is
// settled on its own: one that fails or panics is tried again at the next
// settling, while the rest are settled now. A user suspended since the
// settling loaded them (restore_settle) has none settled after: their
// accounts' rows of the queue wait for the activation (delivery_attempt), and
// the activation settles the rest (user_activate). The error is the list of
// the accounts, or of those the restore brought, that could not be read, the
// accounts not settled, each named with why, or the suspension, for the
// settling to log and be tried again.
func restore_hosted(user *User) error {
	uid := user.UID
	accounts, err := accounts_network_read(user)
	if err != nil {
		return err
	}
	owed, err := restore_owed_read(uid)
	if err != nil {
		return err
	}
	held := restore_held(uid)
	db := db_user(user, "user")
	defer db.close()
	var failed []error
	for _, row := range accounts {
		id := row_string(row, "id")
		if !account_hosted_flag(row) || owed != nil && !owed[id] {
			continue
		}
		if user_suspended(uid) {
			failed = append(failed, fmt.Errorf("the user was suspended, so the rest wait for their activation"))
			break
		}
		failure := fmt.Errorf("its settling stopped")
		guard("restore of account "+id, nil, func() { failure = restore_account(user, db, held, row) })
		if failure != nil {
			failed = append(failed, fmt.Errorf("%s account %s: %w", row_string(row, "type"), id, failure))
		}
	}
	return errors.Join(failed...)
}

// restore_held is the names a user holds, each its domain and name joined by
// a zero byte.
func restore_held(uid string) map[string]bool {
	held := map[string]bool{}
	for _, h := range handles_user(uid) {
		held[h.Domain+"\x00"+h.Name] = true
	}
	return held
}

// restore_account settles one hosted account of a restored user, as
// restore_hosted describes, held being the names the user holds
// (restore_held). The error is an account that could not be dropped.
func restore_account(user *User, db *DB, held map[string]bool, row map[string]any) error {
	uid := user.UID
	data := account_data(row)
	domain, _ := data["domain"].(string)
	name, _ := data["handle"].(string)
	id, network := row_string(row, "id"), row_string(row, "type")
	if network == "bluesky" {
		if !atproto_restoring(row) {
			return nil
		}
		foreign, err := actor_foreign(user, id)
		if err != nil {
			info("Restore %s: Bluesky account %s stays inactive, its id's actor not read: %v", uid, atproto_did(row), err)
			return nil
		}
		if foreign {
			info("Restore %s: Bluesky account %s dropped, its id another user's", uid, atproto_did(row))
			repository_delete(user, id)
			return restore_drop(user, db, id)
		}
		// Onto the domain it waits to move onto (restore_target): one an
		// earlier settling recorded, or its own where its handle there is
		// held again here; otherwise it waits for its user to choose a handle
		// they hold (restore_ask), no domain being the server's own.
		target := restore_target(user, row)
		if target == "" {
			info("Restore %s: Bluesky account %s stays inactive, for the user to move onto a handle", uid, atproto_did(row))
			return nil
		}
		if target != domain {
			if restoring, _ := data["restoring"].(map[string]any); restoring != nil {
				name, _ = restoring["name"].(string)
			}
		}
		if err := restore_carry(user, id, target, name); err != nil {
			info("Restore %s: Bluesky account %s stays inactive, for the user to move here: %v", uid, atproto_did(row), err)
		}
		return nil
	}
	// An account whose id another user's actor holds is dropped with the
	// rest: a bundle names its own ids, and the address is theirs. The
	// address it carries over at is its handle's, whatever the bundle's row
	// names, which may be another's: its network knows it as that, and its
	// removal ends what is kept under it.
	if held[domain+"\x00"+name] {
		address := network_address(network, name, domain)
		err := db.exec_e("update accounts set identifier=? where id=?", address, id)
		if err == nil && atproto_restoring(row) {
			err = db.account_data_set(id, map[string]any{"restoring": nil})
		}
		if err == nil {
			err = actor_register(user, id, network, domain, name)
		}
		if err == nil {
			if network == "matrix" {
				pushers_restored(user, address)
			}
			return nil
		}
		info("Restore %s: hosted %s account %s@%s not carried over: %v", uid, network, name, domain, err)
	} else if network == "fediverse" && atproto_restoring(row) {
		info("Restore %s: fediverse account %s stays inactive, for the user to move onto a handle", uid, id)
		return nil
	} else {
		info("Restore %s: hosted %s account %s@%s stays with its domain", uid, network, name, domain)
	}
	return restore_drop(user, db, id)
}

// restore_drop removes a restored account not carried over: its keys, its
// follows and followers, its row, and its rows in the index of follows
// (follows_index), which the restore's first pass over the blocked people
// made (server_blocked_apply). A keys table that cannot hold keys, as a
// crafted bundle may bring, holds none to remove (keypairs_unusable). The
// error is the keys or the row that could not be removed.
func restore_drop(user *User, db *DB, id string) error {
	if err := db.exec_e("delete from keys where account=?", id); err != nil && !keypairs_unusable(db, user, err) {
		return err
	}
	for _, table := range []string{"followers", "following"} {
		if err := db.exec_e("delete from "+table+" where account=?", id); err != nil {
			warn("Restore %s: %s of the dropped account %s not removed: %v", user.UID, table, id, err)
		}
	}
	if err := db.exec_e("delete from accounts where id=?", id); err != nil {
		return err
	}
	follows_index(user, id, "")
	return nil
}

// restore_addresses rewrites or drops each hosted account of another network
// than Bluesky a restore brings, before the user is active, as the bundle
// writes each row's identifier and its handle and domain and may name
// another's address with them. One on a name the user holds again here takes
// the address that name makes (network_address); a fediverse account on
// another server's domain takes the address it has there, and waits for its
// user to move it here onto a handle they hold (restore_ask,
// restore_fediverse), marked restoring as a Bluesky account is; and the rest
// are dropped
// (restore_drop), staying with the domains they were on, as restore_hosted
// would drop them. One that cannot be rewritten or dropped, or a list of the
// accounts that cannot be read, fails the restore. The user's status is not
// asked, as a suspended user's restore still finishes (user_suspend).
func restore_addresses(uid string) error {
	user := &User{UID: uid}
	accounts, err := accounts_network_read(user)
	if err != nil {
		return err
	}
	held := restore_held(uid)
	db := db_user(user, "user")
	defer db.close()
	for _, row := range accounts {
		network := row_string(row, "type")
		if !account_hosted_flag(row) || network == "bluesky" {
			continue
		}
		data := account_data(row)
		domain, _ := data["domain"].(string)
		name, _ := data["handle"].(string)
		id := row_string(row, "id")
		elsewhere := network == "fediverse" && name != "" && domain != "" && !domain_ours(domain)
		if held[domain+"\x00"+name] || elsewhere {
			if err := db.exec_e("update accounts set identifier=? where id=?", network_address(network, name, domain), id); err != nil {
				return err
			}
			// One whose handle stayed with another server waits, as a
			// Bluesky account does, for its user to move it onto a handle
			// they hold here (restore_ask), with the name it would take.
			if elsewhere && !held[domain+"\x00"+name] {
				if err := db.account_data_set(id, map[string]any{"restoring": map[string]any{"name": name}}); err != nil {
					return err
				}
			}
			continue
		}
		info("Restore %s: hosted %s account %s@%s stays with its domain", uid, network, name, domain)
		if err := restore_drop(user, db, id); err != nil {
			return err
		}
	}
	return nil
}

// restore_deactivate keeps every hosted Bluesky account a restore brings
// inactive from the moment its user.db is in place, before the user is: each
// is deactivated, with the name it would take here - its handle, or the name
// a restore before this one left it waiting for - and no
// domain of the bundle's, the one it moves onto being recorded once the user
// is active (restore_carry), and nothing of it is registered, so a restore
// that fails or stops before the user is active has registered and moved
// nothing, and one stopped after leaves each account not moved yet for the
// user to move (restore_ask). An account not marked would be ended as this
// server's on its removal, so one that cannot be marked, or a list of the
// accounts that cannot be read, fails the restore. The user's status is not
// asked, as a suspended user's restore still finishes (user_suspend).
func restore_deactivate(uid string) error {
	user := &User{UID: uid}
	accounts, err := accounts_network_read(user, "bluesky")
	if err != nil {
		return err
	}
	db := db_user(user, "user")
	defer db.close()
	for _, row := range accounts {
		if !account_hosted_flag(row) {
			continue
		}
		data := account_data(row)
		name, _ := data["handle"].(string)
		if restoring, _ := data["restoring"].(map[string]any); restoring != nil {
			if waiting, _ := restoring["name"].(string); waiting != "" {
				name = waiting
			}
		}
		if err := db.account_data_set(row_string(row, "id"), map[string]any{"deactivated": true, "restoring": map[string]any{"name": name}}); err != nil {
			return err
		}
	}
	return nil
}

// restore_lock holds a user's moves of restored Bluesky accounts to one at a
// time, from the checks of a name to the account's arriving on it, so two are
// not moved onto one name, nor a name reserved for one released under
// another. Taken before an identity's hold (plc_hold).
func restore_lock(user *User) func() {
	l := lock("restore " + user.UID)
	l.Lock()
	return l.Unlock
}

// restore_carry moves a hosted Bluesky account restored here and not moved
// yet onto a name on domain at the restore (restore_hosted), domain recorded
// first as the one it waits to move onto (restore_target), while it still
// waits, read under the holds its move takes: an account moved meanwhile, by
// its user or an earlier settling, is refused as not waiting and left as it
// is. The move is restore_moving's.
func restore_carry(user *User, id string, domain string, name string) error {
	unlock := restore_lock(user)
	defer unlock()
	release := plc_hold(user, id)
	defer release()
	row, err := restore_waiting(user, id)
	if err != nil {
		return err
	}
	if err := restore_note(user, id, "domain", domain); err != nil {
		info("Restore %s: Bluesky account %s's move onto %s not recorded: %v", user.UID, atproto_did(row), domain, err)
	}
	return restore_moving(user, row, domain, name)
}

// restore_ask moves a hosted Bluesky account restored here and not moved
// yet onto a name when its user asks (mochi.account.update(id, handle=...,
// domain=...)), as restore_carry moves it, onto the domain it waits to move
// onto (restore_target) - only where that is the domain its user was shown:
// shown, the domain the caller says it showed, and otherwise the one last
// recorded (restore_recorded), as a caller from before shown was passed reads
// it. One that differs, its own domain's handle released since, is recorded
// in its place and the move refused, for the user to see where it would go
// and ask again; a caller passing shown is refused for as long as it shows
// the old one. Where no domain waits for it, shown is the user's choice. A
// hosted fediverse account restored here and waiting moves the same way onto
// the name on the domain its user chooses (restore_fediverse_ask).
func restore_ask(user *User, id string, name string, shown string) error {
	unlock := restore_lock(user)
	defer unlock()
	// A fediverse account waits for no domain: shown is its user's choice.
	if row := account_hosted_get(user, id); row != nil && row_string(row, "type") == "fediverse" && atproto_restoring(row) {
		return restore_fediverse_ask(user, row, name, shown)
	}
	release := plc_hold(user, id)
	defer release()
	row, err := restore_waiting(user, id)
	if err != nil {
		return err
	}
	domain, recorded := restore_target(user, row), restore_recorded(row)
	shown = strings.ToLower(strings.TrimSpace(shown))
	if shown == "" {
		shown = recorded
	}
	if domain == "" {
		// No domain waits for it: the user chooses the one their handle is
		// on, which restore_moving holds to a handle that is theirs, or one
		// free for them to reserve. A move naming none is refused.
		if shown == "" {
			return refuse(http.StatusBadRequest, "errors.invalid_request", nil)
		}
		return restore_moving(user, row, shown, name)
	}
	if domain != shown {
		if domain != recorded {
			if err := restore_note(user, id, "domain", domain); err != nil {
				warn("Restore %s: Bluesky account %s's move onto %s not recorded: %v", user.UID, atproto_did(row), domain, err)
				return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
			}
		}
		return refuse(http.StatusConflict, "errors.account_target_changed", nil)
	}
	return restore_moving(user, row, domain, name)
}

// restore_waiting reads a hosted Bluesky account restored here and not moved
// yet (atproto_restoring), or refuses one that is not waiting. The caller
// holds the holds a move takes (restore_lock, plc_hold).
func restore_waiting(user *User, id string) (map[string]any, error) {
	row := account_hosted_get(user, id)
	if row == nil || row_string(row, "type") != "bluesky" || !atproto_restoring(row) {
		return nil, refuse(http.StatusConflict, "errors.account_not_waiting", nil)
	}
	return row, nil
}

// restore_note records a value in a restored Bluesky account's restoring
// entry beside the name it waits for - the domain it moves onto - where the
// account still waits to be moved: one moved meanwhile is left as it is.
func restore_note(user *User, id string, key string, value string) error {
	db := db_user(user, "user")
	defer db.close()
	return db.exec_e("update accounts set data=json_set(data, ?, ?) where id=? and case when json_valid(data) then json_type(data, '$.restoring') end='object'", "$.restoring."+key, value, id)
}

// restore_sent records an operation this server sent the directory to move a
// restored Bluesky account's identity here, among those sent before it, in
// its restoring entry, where the account still waits to be moved, as
// restore_note records a value.
func restore_sent(user *User, id string, operation string) error {
	db := db_user(user, "user")
	defer db.close()
	return db.exec_e("update accounts set data=json_set(data, '$.restoring.operations', json_insert(case when json_type(data, '$.restoring.operations')='array' then json_extract(data, '$.restoring.operations') else '[]' end, '$[#]', ?)) where id=? and case when json_valid(data) then json_type(data, '$.restoring') end='object'", operation, id)
}

// restore_recorded is the domain last recorded as the one a restored
// Bluesky account not moved yet moves onto (restore_note), as its user is
// shown it, or "" for one recorded by no restore and no move.
func restore_recorded(row map[string]any) string {
	restoring, _ := account_data(row)["restoring"].(map[string]any)
	domain, _ := restoring["domain"].(string)
	return domain
}

// restore_operations are the content ids of every operation this server sent
// the directory to move a restored Bluesky account's identity here
// (restore_move), each recorded before it went (restore_sent), in the order
// sent.
func restore_operations(row map[string]any) []string {
	restoring, _ := account_data(row)["restoring"].(map[string]any)
	return object_strings(restoring["operations"])
}

// restore_moving is the move restore_carry and restore_ask make, of an
// account restore_waiting read under their holds onto a name on domain. It
// is made only if each of these holds, checked in this order: the domain is
// one the server serves by a row of its own (domain_hosted); the identity
// directory, read now, lists among the identity's rotation keys the one
// whose private half the account holds (restore_identity); no other user or
// account here holds the identity (restore_taken); and the name is the
// user's own handle, or free and reserved for them as mochi.handle.reserve
// would reserve it, with no other Bluesky account of theirs on it. The
// identity is then changed to name the account's address and this server,
// unless it names them already (restore_move), and the account made this
// server's (restore_arrived). Otherwise nothing changes - a name reserved for
// the move is released again - and the refusal says why, in the user's
// language.
func restore_moving(user *User, row map[string]any, domain string, name string) error {
	id := row_string(row, "id")
	did := atproto_did(row)
	// An identity names this server's data server on the domain, which must
	// answer for it: an administrator may reserve on a domain not served.
	if !domain_hosted(domain) {
		return refuse(http.StatusBadRequest, "errors.domain_unavailable", map[string]any{"domain": domain})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*plc_timeout)
	defer cancel()
	last, key, err := restore_identity(ctx, user, id, did)
	if err != nil {
		return err
	}
	if taken, err := restore_taken(user, id, did); err != nil {
		warn("Restore %s: Bluesky account %s not moved, its registrations not read: %v", user.UID, did, err)
		return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
	} else if taken {
		return refuse(http.StatusConflict, "errors.identity_taken", nil)
	}
	name = handle_normalise(name)
	h := handle_get(domain, name)
	if (h != nil && (h.User != user.UID || h.Kind != "handle")) || handle_releasing(domain, name) {
		return refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain})
	}
	if restore_other(user, id, domain, name) {
		return refuse(http.StatusConflict, "errors.account_exists", nil).named("network", "account.display.bluesky")
	}
	reserved := false
	if h == nil {
		if _, err := handle_reserve(user, domain, name, "handle"); err != nil {
			if err.Error() == "limit" {
				return refuse(http.StatusForbidden, "errors.handle_limit", nil)
			}
			return refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain})
		}
		reserved = true
	}
	// An account staying on its own domain keeps its address there: the
	// domain itself, where it took that and may take it here as an account
	// made here may (atproto_apex_allowed).
	data := account_data(row)
	own, _ := data["domain"].(string)
	apex, _ := data["apex"].(bool)
	apex = apex && domain == own && atproto_apex_allowed(user, domain, id)
	address := network_address("bluesky", name, domain)
	if apex {
		address = domain
	}
	if err := restore_move(ctx, user, id, did, last, key, own, domain, restore_recorded(row), address); err != nil {
		if reserved {
			restore_release(user, domain, name)
		}
		return err
	}
	// The name may have been released, or another account put on it, while
	// the directory was asked: the account is then left as it is, its
	// identity naming this server, for its user to move onto another name.
	// The name is read again, and the account put on it, under the handle's
	// lock (handle_hold), taken after the identity's hold as a reservation
	// takes it here, so no release frees the name between the two; and one
	// being freed (handle_releasing), whose release let the lock go to remove
	// the accounts its look found, takes none meanwhile.
	if err := restore_onto(domain, name, func() error {
		if h := handle_get(domain, name); h == nil || h.User != user.UID || h.Kind != "handle" || handle_releasing(domain, name) {
			return refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain})
		}
		if restore_other(user, id, domain, name) {
			return refuse(http.StatusConflict, "errors.account_exists", nil).named("network", "account.display.bluesky")
		}
		restore_checked()
		if err := restore_arrived(user, id, did, domain, name, address, apex); err != nil {
			warn("Restore %s: Bluesky account %s moved here, not recorded: %v", user.UID, did, err)
			return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
		}
		return nil
	}); err != nil {
		return err
	}
	if err := atproto_key_settle(ctx, user, id); err != nil {
		debug("Restore %s: Bluesky account %s's pending signing key not settled: %v", user.UID, did, err)
		atproto_key_later(user, account_hosted_get(user, id))
	}
	info("Restore %s: Bluesky account %s moved here as %s", user.UID, did, address)
	return nil
}

// restore_identity reads a restored Bluesky account's identity from the
// directory now, and answers its last operation and the account's rotation
// key (restore_key) where the identity lists that key among those that may
// change it; a tombstone lists none. The refusal says why not: the directory
// not reached, failing or refusing the read; a key that could not be read;
// or an identity the directory does not have, or that does not list the
// account's key.
func restore_identity(ctx context.Context, user *User, id string, did string) (map[string]any, string, error) {
	if did == "" {
		return nil, "", refuse(http.StatusForbidden, "errors.identity_not_held", nil)
	}
	last, _, _, status, err := plc_read(ctx, did)
	switch {
	case err == nil:
	case plc_absent(status):
		return nil, "", refuse(http.StatusForbidden, "errors.identity_not_held", nil)
	case plc_unread(status):
		return nil, "", refuse(http.StatusBadGateway, "errors.directory_unreachable", map[string]any{"reason": err.Error()})
	default:
		return nil, "", refuse(http.StatusBadGateway, "errors.directory_refused", map[string]any{"reason": err.Error()})
	}
	key, err := restore_key(user, id)
	if err != nil {
		warn("Restore %s: Bluesky account %s not moved, its rotation key not read: %v", user.UID, did, err)
		return nil, "", refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
	}
	if key == "" || !slices.Contains(object_strings(last["rotationKeys"]), key) {
		return nil, "", refuse(http.StatusForbidden, "errors.identity_not_held", nil)
	}
	return last, key, nil
}

// restore_key is the rotation key a restored account holds: the did:key of
// its private half, which must be the public half kept beside it; empty for
// an account with none, or whose kept public half is another key's. The
// error is a key that could not be read.
func restore_key(user *User, id string) (string, error) {
	rotation, err := keypair_read(user, id, key_rotation)
	if err != nil || rotation == nil {
		return "", err
	}
	key := key_p256_did(rotation.Private)
	if key == "" || key != rotation.Public {
		return "", nil
	}
	return key, nil
}

// restore_taken says whether another user, or another account of the user's,
// holds an identity here: registered for it (atproto_register), or holding
// the account's id as its actor (actor_register).
func restore_taken(user *User, id string, did string) (bool, error) {
	if taken, err := networks_database().exists("select 1 from identities where did=? and (user!=? or account!=?)", did, user.UID, id); err != nil || taken {
		return taken, err
	}
	return actor_foreign(user, id)
}

// restore_other says whether another of the user's Bluesky accounts than id
// is on a name on a domain, moved here or not.
func restore_other(user *User, id string, domain string, name string) bool {
	for _, row := range accounts_hosted(user, "bluesky") {
		data := account_data(row)
		handle, _ := data["handle"].(string)
		if row_string(row, "id") != id && data["domain"] == domain && handle_normalise(handle) == name {
			return true
		}
	}
	return false
}

// restore_onto runs a restore's move's last look at the name an account
// moves onto, and the account's arriving on it, under the handle's lock
// (handle_hold): restore_moving's under the identity's hold (plc_hold), which
// is taken first, and restore_fediverse's.
func restore_onto(domain string, name string, move func() error) error {
	release := handle_hold(strings.ToLower(strings.TrimSpace(domain)), handle_normalise(name))
	defer release()
	return move()
}

// restore_checked runs between a restore's move's last look at the name an
// account moves onto and the account's arriving on it, holding the handle's
// lock; tests hold one there.
var restore_checked = func() {}

// restore_release releases a name restore_carry reserved for a move that then
// failed, unless an account of the user's - the one that failed to move
// included - is on it, or a name sits under it, by now: releasing a name
// removes those with it (handle_delete). Only the user's own handle is
// released: the name may have been released meanwhile, by an administrator,
// and reserved by someone else, whose name and accounts are not this move's
// to end. With no account and no name under it, releasing it is removing its
// row alone, which is done in one statement holding it to the user and the
// kind, under the handle's lock, so no name is reserved under it meanwhile
// (handle_hold).
func restore_release(user *User, domain string, name string) {
	release := handle_hold(strings.ToLower(strings.TrimSpace(domain)), handle_normalise(name))
	defer release()
	for _, row := range accounts_hosted(user, "") {
		data := account_data(row)
		if handle, _ := data["handle"].(string); data["domain"] == domain && handle_normalise(handle) == name {
			return
		}
	}
	if err := db_open("db/users.db").exec_e("delete from handles where domain=? and name=? and user=? and kind='handle' and not exists (select 1 from handles where domain=? and parent=?)", domain, name, user.UID, domain, name); err != nil {
		warn("Restore %s: name %s on %s reserved for a move that failed not released: %v", user.UID, name, domain, err)
	}
}

// restore_here says, for a restored Bluesky account not moved yet, on which
// domain its identity names this server and the account's rotation key
// (restore_key) already, as a move the directory took leaves it when the
// account did not then arrive here, or "" for neither; the operation that
// confirmed it, which a tombstone must follow, or "" for none needed; and
// whether that is certain: the directory read, or answering that it has no
// such identity. On the domain recorded as the one it moves onto, other than
// its own (restore_recorded, noted before any operation naming it is sent),
// the identity naming it is this server's. On the account's own domain its
// old server's identity names the same endpoint with the same key, so there
// the identity is this server's only while its last operation is one this
// server sent to move it (restore_operations), which is answered. An identity
// another user or account here holds is certainly not this account's to end.
// A directory not reached, busy, failing or refusing the read, or a key or a
// registration that could not be read, says nothing.
func restore_here(ctx context.Context, user *User, row map[string]any, did string) (string, string, bool) {
	id := row_string(row, "id")
	if taken, err := restore_taken(user, id, did); err != nil {
		return "", "", false
	} else if taken {
		return "", "", true
	}
	last, current, _, status, err := plc_read(ctx, did)
	if err != nil {
		return "", "", plc_absent(status)
	}
	key, err := restore_key(user, id)
	if err != nil {
		return "", "", false
	}
	if key == "" {
		return "", "", true
	}
	own, _ := account_data(row)["domain"].(string)
	if here := restore_named_here(last, key, own); here != "" {
		return here, "", true
	}
	if own != "" && current != "" && slices.Contains(restore_operations(row), current) && plc_holds(last, key, atproto_endpoint(own)) {
		return own, current, true
	}
	return "", "", true
}

// restore_named_here is the domain an identity's last operation, listing key,
// names this server's data server on: one the server serves by a row of its
// own (domain_hosted, not a name a wildcard row matches), other than the
// account's own, whose old server may have served it there too
// (restore_here). Only a move from here leaves it so, onto whichever domain
// that move was begun on, so such an identity is this server's. "" for any
// other.
func restore_named_here(last map[string]any, key string, own string) string {
	services, _ := last["services"].(map[string]any)
	pds, _ := services["atproto_pds"].(map[string]any)
	endpoint, _ := pds["endpoint"].(string)
	address, err := url.Parse(endpoint)
	if err != nil || address.Hostname() == "" {
		return ""
	}
	host := url_host(address.Hostname())
	if host == "" || host == url_host(own) || !domain_hosted(host) || !plc_holds(last, key, atproto_endpoint(host)) {
		return ""
	}
	return host
}

// restore_own says whether a restored Bluesky account's own domain is one
// this server serves it on: its handle there held again here as the user's
// own (restore_hosted moves it there).
func restore_own(user *User, row map[string]any) bool {
	data := account_data(row)
	own, _ := data["domain"].(string)
	name, _ := data["handle"].(string)
	if own == "" {
		return false
	}
	h := handle_get(own, handle_normalise(name))
	return h != nil && h.User == user.UID && h.Kind == "handle"
}

// restore_target is the domain a restored Bluesky account not moved yet moves
// onto when its user moves it (restore_ask), or its settling does: its own
// where its handle there is held again here (restore_own), else the one
// recorded for it where that is another (restore_recorded), as a move begun
// there left it, else "": none, the user choosing the domain of a handle they
// hold, there being no default one.
func restore_target(user *User, row map[string]any) string {
	own, _ := account_data(row)["domain"].(string)
	if restore_own(user, row) {
		return own
	}
	if recorded := restore_recorded(row); recorded != "" && recorded != own {
		return recorded
	}
	return ""
}

// restore_move asks the directory to move a restored Bluesky account's
// identity here, from last, its last operation as just read, which lists key,
// the account's rotation key: the address goes first and replaces the old
// at:// ones, and this server, on domain, becomes the data server; the
// identity's other aliases and services are its own and stay. Nothing is
// asked of an identity that names both already, as a move the directory took
// leaves it when the account did not then arrive here; and nil follows an
// answer lost on its way back where the identity names both once read again.
// An identity naming neither the account's own server, on own, nor this one,
// on domain, on recorded, the domain an earlier move of it here was begun
// onto (restore_recorded), or on any other domain it serves
// (restore_named_here), has moved on since the bundle was made, and is not
// taken back. The operation sent is recorded on the account before it goes
// (restore_sent), as what tells the identity's naming this server apart from
// its old server's naming the same address with the same key, where the
// account stays on its own domain (restore_here); one that cannot be recorded
// is not sent. The refusal says why, in the user's language. The caller holds
// plc_hold, until restore_arrived has made the account this server's.
func restore_move(ctx context.Context, user *User, id string, did string, last map[string]any, key string, own string, domain string, recorded string, address string) error {
	moved := func(op map[string]any) bool {
		return plc_holds(op, key, atproto_endpoint(domain)) && slices.Contains(object_strings(op["alsoKnownAs"]), "at://"+address)
	}
	if moved(last) {
		return nil
	}
	ours := plc_holds(last, key, atproto_endpoint(own)) || plc_holds(last, key, atproto_endpoint(domain)) || restore_named_here(last, key, own) != ""
	if recorded != "" && plc_holds(last, key, atproto_endpoint(recorded)) {
		ours = true
	}
	if !ours {
		return refuse(http.StatusConflict, "errors.account_elsewhere", nil)
	}
	var unrecorded error
	noted := false
	err := plc_amend(ctx, user, id, did, func(op map[string]any) {
		aliases := []any{"at://" + address}
		for _, alias := range object_strings(op["alsoKnownAs"]) {
			if !strings.HasPrefix(alias, "at://") {
				aliases = append(aliases, alias)
			}
		}
		op["alsoKnownAs"] = aliases
		services := map[string]any{}
		if last, ok := op["services"].(map[string]any); ok {
			for name, service := range last {
				services[name] = service
			}
		}
		services["atproto_pds"] = map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": atproto_endpoint(domain)}
		op["services"] = services
	}, func(operation string) error {
		// The domain first, as restore_carry notes it: once an operation
		// naming it may have gone, it is the one the account moves onto
		// (restore_target), and the one its identity names this server on
		// (restore_here).
		if unrecorded = restore_note(user, id, "domain", domain); unrecorded != nil {
			return unrecorded
		}
		noted = true
		unrecorded = restore_sent(user, id, operation)
		return unrecorded
	})
	if err == nil {
		return nil
	}
	// An operation that certainly did not go, or that the directory refused
	// for good, leaves no identity naming domain: the domain recorded before
	// it is recorded again, or the account would wait to move onto domain
	// for ever (restore_target). One the directory may still take keeps it.
	unsent := func() {
		if noted {
			if failed := restore_note(user, id, "domain", recorded); failed != nil {
				warn("Restore %s: Bluesky account %s's move onto %s, refused, not cleared: %v", user.UID, did, domain, failed)
			}
		}
	}
	if unrecorded != nil {
		unsent()
		warn("Restore %s: Bluesky account %s not moved, the operation for its move not recorded: %v", user.UID, did, unrecorded)
		return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
	}
	if latest, _, unread := plc_fresh(ctx, did); unread == nil && moved(latest) {
		return nil
	}
	if plc_settled(err) {
		unsent()
	}
	var refusal *Refusal
	switch {
	case errors.As(err, &refusal):
		return refusal
	case !plc_settled(err):
		return refuse(http.StatusBadGateway, "errors.directory_unreachable", map[string]any{"reason": err.Error()})
	}
	return refuse(http.StatusBadGateway, "errors.directory_refused", map[string]any{"reason": err.Error()})
}

// restore_arrived makes a restored Bluesky account whose identity now names
// this server its account here (restore_carry): on its name and address on
// domain, the domain itself where apex says the account took that, no longer
// inactive, registered, and the relays told, under the repository's writer,
// as a takedown is. Its actor is registered before it is marked moved, so an
// id that cannot be registered leaves it waiting to be moved. The error is an
// account that could not be registered or recorded as moved, left inactive
// with its identity naming this server, for its user to move again.
func restore_arrived(user *User, id string, did string, domain string, name string, address string, apex bool) error {
	release := repository_lock(user, id)
	defer release()
	if err := actor_register(user, id, "bluesky", domain, name); err != nil {
		return err
	}
	db := db_user(user, "user")
	defer db.close()
	changes := map[string]any{"domain": domain, "handle": name, "apex": nil, "restoring": nil, "deactivated": nil}
	if apex {
		changes["apex"] = true
	}
	if err := db.account_data_set(id, changes); err != nil {
		// Not moved after all: the actor goes again, as an account waiting
		// to be moved has none (restore_deactivate).
		if failed := networks_database().exec_e("delete from actors where id=? and user=?", id, user.UID); failed != nil {
			warn("Restore %s: actor of Bluesky account %s, not moved, not removed: %v", user.UID, did, failed)
		}
		return err
	}
	db.account_set(id, map[string]any{"identifier": address})
	atproto_register(did, id, user)
	stream_append(did, domain, "#identity", map[string]any{"did": did, "handle": address})
	stream_append(did, domain, "#account", map[string]any{"did": did, "active": true})
	atproto_crawl_later(domain)
	return nil
}

// restore_fediverse_ask moves a hosted fediverse account restored here and
// waiting (restore_addresses) onto a name on the domain its user chooses
// (restore_ask), as restore_moving moves a Bluesky account: the domain is one
// the server serves by a row of its own (domain_hosted), the name is the
// user's own handle, or free and reserved for them as mochi.handle.reserve
// would reserve it, with no other fediverse account of theirs on it; and the
// move is restore_fediverse's. Otherwise nothing changes - a name reserved
// for the move is released again - and the refusal says why, in the user's
// language. The caller holds restore_lock.
func restore_fediverse_ask(user *User, row map[string]any, name string, domain string) error {
	domain = strings.ToLower(strings.TrimSpace(domain))
	name = handle_normalise(name)
	if domain == "" || name == "" {
		return refuse(http.StatusBadRequest, "errors.invalid_request", nil)
	}
	// The followers are sent to the account's address on the domain, which
	// must answer for it: an administrator may reserve on a domain not
	// served.
	if !domain_hosted(domain) {
		return refuse(http.StatusBadRequest, "errors.domain_unavailable", map[string]any{"domain": domain})
	}
	h := handle_get(domain, name)
	if (h != nil && (h.User != user.UID || h.Kind != "handle")) || handle_releasing(domain, name) {
		return refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain})
	}
	if account_hosted(user, "fediverse", domain, name) != nil {
		return refuse(http.StatusConflict, "errors.account_exists", nil).named("network", "account.display.fediverse")
	}
	reserved := false
	if h == nil {
		if _, err := handle_reserve(user, domain, name, "handle"); err != nil {
			if err.Error() == "limit" {
				return refuse(http.StatusForbidden, "errors.handle_limit", nil)
			}
			return refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain})
		}
		reserved = true
	}
	if err := restore_fediverse(user, row, name, domain); err != nil {
		if reserved {
			restore_release(user, domain, name)
		}
		return err
	}
	return nil
}

// restore_fediverse moves a fediverse account whose handle stayed behind onto
// a name on domain, a handle the user holds here, while the old server still
// serves the old address with the key the bundle holds: the account keeps its
// id and key under the new address, which names the old one among its own;
// the old address's followers are sent a Move, signed as the old address, so
// their servers follow the new one; and the people it followed are followed
// again from the new one. The refusal says why it was not moved, in the
// user's language.
func restore_fediverse(user *User, row map[string]any, name string, domain string) error {
	id := row_string(row, "id")
	data := account_data(row)
	old, _ := data["domain"].(string)
	if domain == "" || name == "" || old == "" || old == domain {
		return refuse(http.StatusBadRequest, "errors.invalid_request", nil)
	}
	key := keypair_get(user, id, key_signing)
	if key == nil {
		return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
	}
	// The id is another user's here: the address is theirs (actor_register).
	if foreign, err := actor_foreign(user, id); err != nil {
		info("Restore %s: fediverse account %s not moved here, its id's actor not read: %v", user.UID, id, err)
		return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
	} else if foreign {
		info("Restore %s: fediverse account %s not moved here, its id another's", user.UID, id)
		return refuse(http.StatusConflict, "errors.identity_taken", nil)
	}
	// The bundle must hold the private half of the key the old server
	// serves, not only a copy of its public half.
	public := key_rsa_public_of(key.Private)
	former := account_url(old, id)
	ctx, cancel := context.WithTimeout(context.Background(), network_timeout)
	defer cancel()
	served, err := signature_key_document(ctx, former+"#main-key")
	if err != nil || public == "" || !key_same(fmt.Sprint(served["publicKeyPem"]), public) {
		info("Restore %s: fediverse account %s not moved here, its old server not serving it: %v", user.UID, former, err)
		return refuse(http.StatusConflict, "errors.account_elsewhere", nil)
	}
	db := db_user(user, "user")
	defer db.close()
	inboxes := []string{}
	seen := map[string]bool{}
	// A person the server blocked after the restore last removed them is still
	// held here: told nothing and followed by no one (server_blocked_apply).
	followers, _ := db.rows("select actor, inbox, shared from followers where account=?", id)
	for _, follower := range followers {
		if server_blocked(row_string(follower, "actor")) {
			continue
		}
		inbox := row_string(follower, "shared")
		if inbox == "" {
			inbox = row_string(follower, "inbox")
		}
		if inbox != "" && !seen[inbox] {
			seen[inbox] = true
			inboxes = append(inboxes, inbox)
		}
	}
	aliases := []any{}
	for _, alias := range object_strings(account_data(account_hosted_get(user, id))["aliases"]) {
		if alias != former {
			aliases = append(aliases, alias)
		}
	}
	// The name is read, and the account put on it, under the handle's lock
	// (restore_onto), so no release frees it between the two, and none being
	// freed (handle_releasing) takes it: the old server was asked with the
	// lock let go, so a fediverse account of the user's made on the name
	// meanwhile refuses it too.
	if err := restore_onto(domain, name, func() error {
		if h := handle_get(domain, handle_normalise(name)); h == nil || h.User != user.UID || h.Kind != "handle" || handle_releasing(domain, handle_normalise(name)) {
			return refuse(http.StatusForbidden, "errors.handle_not_held", map[string]any{"handle": name, "domain": domain})
		}
		if account_hosted(user, "fediverse", domain, name) != nil {
			return refuse(http.StatusConflict, "errors.account_exists", nil).named("network", "account.display.fediverse")
		}
		restore_checked()
		// Its actor is registered before it is marked moved, so one that
		// cannot be registered, or recorded, leaves it waiting as it was.
		if err := actor_register(user, id, "fediverse", domain, name); err != nil {
			info("Restore %s: fediverse account %s not moved here: %v", user.UID, former, err)
			return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
		}
		if err := db.account_data_set(id, map[string]any{"domain": domain, "handle": name, "former": former, "aliases": append(aliases, former), "apex": nil, "moved": nil, "restoring": nil}); err != nil {
			info("Restore %s: fediverse account %s not moved here: %v", user.UID, former, err)
			if failed := networks_database().exec_e("delete from actors where id=? and user=?", id, user.UID); failed != nil {
				warn("Restore %s: actor of fediverse account %s, not moved, not removed: %v", user.UID, id, failed)
			}
			return refuse(http.StatusInternalServerError, "errors.account_unreadable", nil)
		}
		db.account_set(id, map[string]any{"identifier": network_address("fediverse", name, domain)})
		return nil
	}); err != nil {
		return err
	}
	actor := account_url(domain, id)

	// The followers follow the new address once their servers take the
	// Move, and are recorded again as their Follows arrive.
	db.exec("delete from followers where account=?", id)
	if len(inboxes) > 0 {
		move := map[string]any{"@context": activitystreams, "id": former + "#moves/" + uid(), "type": "Move", "actor": former, "object": former, "target": actor, "to": []string{former + "/followers"}}
		deliver(user, id, "fediverse", inboxes, []byte(json_encode(move)))
	}
	following, _ := db.rows("select actor, inbox from following where account=?", id)
	for _, f := range following {
		if server_blocked(row_string(f, "actor")) {
			db.exec("delete from following where account=? and actor=?", id, row_string(f, "actor"))
			continue
		}
		activity := actor + "/follows/" + uid()
		db.exec("update following set activity=?, accepted=0 where account=? and actor=?", activity, id, row_string(f, "actor"))
		if inbox := row_string(f, "inbox"); inbox != "" {
			follow := map[string]any{"@context": activitystreams, "id": activity, "type": "Follow", "actor": actor, "object": row_string(f, "actor")}
			deliver(user, id, "fediverse", []string{inbox}, []byte(json_encode(follow)))
		}
	}
	follows_index(user, id, "")
	info("Restore %s: fediverse account %s moved here as %s, %d follower servers told, %d follows sent again", user.UID, former, actor, len(inboxes), len(following))
	return nil
}

// restore_handles reserves the bundle's handles again, as the restored user,
// through handle_reserve: under every rule a reservation made on the Networks
// page meets (the domains the user may reserve on, the names closed to
// everyone or kept for administrators, the user's limit, a free name, a suffix
// name only under a handle of the user's), bare names before the names under
// them. The file gives the domain, the name and the kind and nothing more: the
// parent comes from the name and the time from now. What handle_reserve
// refuses is skipped and logged, for the user to pick a new one on the
// Networks page, as "Export, restore and deletion" in the federation plan
// describes. A suspended user's are reserved too, as their restore still
// finishes (user_suspend).
func restore_handles(uid string, bundle string) {
	var handles []export_handle
	if err := restore_read_json(filepath.Join(bundle, "handles.json"), &handles); err != nil {
		return
	}
	user := user_held(uid)
	if user == nil {
		return
	}
	for _, bare := range []bool{true, false} {
		for _, h := range handles {
			name := handle_normalise(h.Name)
			if (handle_parent(name) == "") != bare {
				continue
			}
			kind := h.Kind
			if kind != "community" {
				kind = "handle"
			}
			if _, err := handle_reserve(user, h.Domain, name, kind); err != nil {
				info("Restore %s: handle %q on %q not reserved again: %v", uid, name, h.Domain, err)
			}
		}
	}
}

// restore_entries_maximum caps the bundle's file count; maximum_bytes caps
// total decompressed size. The uploader is unauthenticated, so without both a
// zip-bomb could exhaust the disk. The byte cap is the caller's storage quota;
// empty files and directories cost no bytes but an inode each, which no quota
// counts, so the entry cap is what bounds those.
const restore_entries_maximum = 100_000

// restore_metadata_maximum bounds each metadata file at a bundle's root (its
// *.json and *.age), which restore reads whole into memory (restore_read_json,
// restore_decrypt): an export's are kilobytes. The manifest names every file
// in the bundle, up to restore_entries_maximum of them, so it has
// restore_manifest_maximum, room for over 300 bytes a file.
const (
	restore_metadata_maximum int64 = 8 << 20
	restore_manifest_maximum int64 = 32 << 20
)

// restore_metadata_limit is the most a metadata file at a bundle's root,
// named name, may hold.
func restore_metadata_limit(name string) int64 {
	if name == "manifest.json" {
		return restore_manifest_maximum
	}
	return restore_metadata_maximum
}

// restore_directory_maximum bounds a bundle's zip central directory, which
// zip.OpenReader holds whole in memory: room for restore_entries_maximum
// entries with names of over 600 bytes.
const restore_directory_maximum = 64 << 20

// restore_directory_scan reads a zip's central directory as archive/zip's
// reader will (Reader.init: the end record, the zip64 one it points to, then
// header after header from the directory's start until one is not a header),
// keeping nothing, and refuses it past restore_entries_maximum entries or
// restore_directory_maximum bytes. zip.OpenReader builds a File for every
// record before it returns, so a count tested after it bounds nothing: the
// 2 GiB a bundle may be holds some 45 million empty 46-byte records, about
// 10 GB of heap. A directory that is not where its end record says (an
// archive behind a prefix, which the reader would go looking for) is
// refused, as no export writes one.
func restore_directory_scan(path string) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	information, err := file.Stat()
	if err != nil {
		return err
	}
	size := information.Size()
	malformed := fmt.Errorf("bundle is not a zip archive")

	// The end record: the last signature in the final kilobyte, else in the
	// final 65 KiB, whose comment fits (archive/zip findSignatureInBlock).
	end := int64(-1)
	var block []byte
	for _, length := range []int64{1024, 65 * 1024} {
		length = min(length, size)
		block = make([]byte, length)
		if _, err := file.ReadAt(block, size-length); err != nil && err != io.EOF {
			return err
		}
		found := -1
		for i := len(block) - 22; i >= 0; i-- {
			if binary.LittleEndian.Uint32(block[i:]) == 0x06054b50 {
				if i+22+int(binary.LittleEndian.Uint16(block[i+20:])) <= len(block) {
					found = i
				}
				break
			}
		}
		if found >= 0 {
			end = size - length + int64(found)
			block = block[found:]
			break
		}
		if length == size {
			break
		}
	}
	if end < 0 {
		return malformed
	}
	records := uint64(binary.LittleEndian.Uint16(block[10:]))
	length := uint64(binary.LittleEndian.Uint32(block[12:]))
	offset := uint64(binary.LittleEndian.Uint32(block[16:]))

	// The zip64 end record, where the locator before the end record names
	// one (archive/zip findDirectory64End and readDirectory64End).
	if records == 0xffff || length == 0xffff || offset == 0xffffffff {
		if locator := end - 20; locator >= 0 {
			buffer := make([]byte, 20)
			if _, err := file.ReadAt(buffer, locator); err != nil {
				return err
			}
			position := binary.LittleEndian.Uint64(buffer[8:])
			if binary.LittleEndian.Uint32(buffer) == 0x07064b50 && binary.LittleEndian.Uint32(buffer[4:]) == 0 && binary.LittleEndian.Uint32(buffer[16:]) == 1 {
				if position > 1<<63-1 {
					return malformed
				}
				buffer = make([]byte, 56)
				if _, err := file.ReadAt(buffer, int64(position)); err != nil {
					return err
				}
				if binary.LittleEndian.Uint32(buffer) != 0x06064b50 {
					return malformed
				}
				end = int64(position)
				records = binary.LittleEndian.Uint64(buffer[32:])
				length = binary.LittleEndian.Uint64(buffer[40:])
				offset = binary.LittleEndian.Uint64(buffer[48:])
			}
		}
	}
	// The reader makes room for the count the end record declares before it
	// reads a record.
	if records > restore_entries_maximum {
		return fmt.Errorf("bundle has too many entries in its zip directory (limit %d)", restore_entries_maximum)
	}
	if length > restore_directory_maximum {
		return fmt.Errorf("bundle's zip directory exceeds %d bytes", restore_directory_maximum)
	}
	if offset > 1<<63-1 || int64(offset) >= size || end-int64(length)-int64(offset) != 0 {
		return malformed
	}

	// Each header as the reader takes it: 46 bytes, then a name, an extra
	// field and a comment of the lengths it gives. The reader goes on past the
	// declared size and count, to the first that is not a header.
	reader := bufio.NewReader(io.NewSectionReader(file, int64(offset), size-int64(offset)))
	header := make([]byte, 46)
	count, total := 0, int64(0)
	for {
		if _, err := io.ReadFull(reader, header); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return nil
			}
			return err
		}
		if binary.LittleEndian.Uint32(header) != 0x02014b50 {
			return nil
		}
		rest := int64(binary.LittleEndian.Uint16(header[28:])) + int64(binary.LittleEndian.Uint16(header[30:])) + int64(binary.LittleEndian.Uint16(header[32:]))
		if copied, err := io.CopyN(io.Discard, reader, rest); copied < rest {
			if err == nil || err == io.EOF {
				return nil
			}
			return err
		}
		count++
		total += 46 + rest
		if count > restore_entries_maximum {
			return fmt.Errorf("bundle has too many entries in its zip directory (limit %d)", restore_entries_maximum)
		}
		if total > restore_directory_maximum {
			return fmt.Errorf("bundle's zip directory exceeds %d bytes", restore_directory_maximum)
		}
	}
}

// restore_unzip extracts zip_path into dest and returns the bundle root
// (the single top-level directory inside the archive). Guards against path
// traversal in entry names and against decompression-bomb exhaustion (total
// decompressed bytes capped at maximum_bytes, entry count at restore_entries_maximum,
// each metadata file at restore_metadata_limit).
func restore_unzip(zip_path, dest string, maximum_bytes int64) (string, error) {
	if err := restore_directory_scan(zip_path); err != nil {
		return "", err
	}
	r, err := zip.OpenReader(zip_path)
	if err != nil {
		return "", err
	}
	defer r.Close()

	clean := filepath.Clean(dest) + string(os.PathSeparator)
	var top string
	var total int64
	for i, f := range r.File {
		if i >= restore_entries_maximum {
			return "", fmt.Errorf("bundle has too many entries (limit %d)", restore_entries_maximum)
		}
		target := filepath.Join(dest, f.Name)
		if !strings.HasPrefix(filepath.Clean(target)+string(os.PathSeparator), clean) &&
			filepath.Clean(target) != filepath.Clean(dest) {
			return "", fmt.Errorf("unsafe path %q in bundle", f.Name)
		}
		if first := strings.SplitN(filepath.ToSlash(f.Name), "/", 2)[0]; first != "" && top == "" {
			top = first
		}
		// In the user's storage (storage_make), so a purge of the account
		// as it unpacks is not undone by the rest of the bundle.
		if f.FileInfo().IsDir() {
			if err := storage_make(target, 0o700); err != nil {
				return "", err
			}
			continue
		}
		if err := storage_make(filepath.Dir(target), 0o700); err != nil {
			return "", err
		}
		in, err := f.Open()
		if err != nil {
			return "", err
		}
		out, err := os.OpenFile(target, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
		if err != nil {
			in.Close()
			return "", err
		}
		// Cap each copy at the remaining budget (+1 to detect overflow): a
		// zip-bomb declaring a small compressed size can still decompress to
		// petabytes, so bound the running total rather than trust the header.
		// A metadata file at a root is read whole later, so it is held to its
		// own maximum here and never written past it.
		budget := maximum_bytes - total
		relative, _ := filepath.Rel(dest, target)
		parts := strings.Split(filepath.ToSlash(relative), "/")
		metadata := int64(-1)
		if extension := strings.ToLower(filepath.Ext(target)); len(parts) == 2 && (extension == ".json" || extension == ".age") {
			metadata = restore_metadata_limit(parts[1])
			budget = min(budget, metadata)
		}
		n, copy_error := io.Copy(out, io.LimitReader(in, budget+1))
		in.Close()
		out.Close()
		if copy_error != nil {
			return "", copy_error
		}
		if metadata >= 0 && n > metadata {
			return "", fmt.Errorf("bundle's %s exceeds %d bytes", f.Name, metadata)
		}
		total += n
		if total > maximum_bytes {
			return "", fmt.Errorf("bundle exceeds the %d-byte decompressed limit", maximum_bytes)
		}
	}
	if top == "" {
		return "", fmt.Errorf("empty bundle")
	}
	return filepath.Join(dest, top), nil
}

// restore_decrypt reads a file the export encrypted under the passphrase. The
// scrypt work factor is read from the file before the passphrase is tried, so
// one above export_work_factor, the factor exports are written at, is refused
// before any of that work is done: at the library's own limit a crafted file
// costs 4 GiB of memory per request.
func restore_decrypt(path, passphrase string) ([]byte, error) {
	if passphrase == "" {
		return nil, fmt.Errorf("passphrase required")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	identity, err := age.NewScryptIdentity(passphrase)
	if err != nil {
		return nil, err
	}
	identity.SetMaxWorkFactor(export_work_factor)
	reader, err := age.Decrypt(f, identity)
	if err != nil {
		return nil, err
	}
	plain, err := io.ReadAll(io.LimitReader(reader, restore_metadata_maximum+1))
	if err != nil {
		return nil, err
	}
	if int64(len(plain)) > restore_metadata_maximum {
		return nil, fmt.Errorf("%s exceeds %d bytes", filepath.Base(path), restore_metadata_maximum)
	}
	return plain, nil
}

// restore_decrypt_keys decrypts keys.age with the passphrase and returns
// the entity-id -> base58-private-key map.
func restore_decrypt_keys(path, passphrase string) (map[string]string, error) {
	plain, err := restore_decrypt(path, passphrase)
	if err != nil {
		return nil, err
	}
	keys := map[string]string{}
	if err := json.Unmarshal(plain, &keys); err != nil {
		return nil, err
	}
	return keys, nil
}

// restore_decrypt_secrets decrypts secrets.age with the passphrase. Returns
// (nil, err) when the file is absent (pre-secrets bundle) — the caller treats
// that as "no restorable auth credentials" and restores without them.
func restore_decrypt_secrets(path, passphrase string) (*export_secrets, error) {
	plain, err := restore_decrypt(path, passphrase)
	if err != nil {
		return nil, err
	}
	var secrets export_secrets
	if err := json.Unmarshal(plain, &secrets); err != nil {
		return nil, err
	}
	return &secrets, nil
}

// restore_auth re-establishes the device-independent credentials (authenticator
// secret, recovery-code hashes) and restores the login-requirement config
// filtered to usable factors, so a lost passkey can never lock the user out.
func restore_auth(uid string, account export_account, secrets *export_secrets) {
	udb := db_open("db/users.db")
	totp_restored := false
	recovery_restored := false

	if secrets != nil {
		if t := secrets.Totp; t != nil && t.Secret != "" {
			udb.exec("replace into totp (user, secret, verified, created) values (?, ?, ?, ?)",
				uid, t.Secret, t.Verified, t.Created)
			totp_restored = t.Verified == 1
		}
		// A recovery code is checked against every hash the account holds, at
		// the cost each hash names: Go accepts up to 31, a day of a core per
		// comparison. Only hashes this server would have made are taken, and no
		// more than a set of codes.
		restored := 0
		for _, r := range secrets.Recovery {
			if restored >= recovery_code_count {
				break
			}
			if cost, err := bcrypt.Cost([]byte(r.Hash)); err != nil || cost != bcrypt.DefaultCost {
				continue
			}
			udb.exec("insert into recovery (user, hash, created) values (?, ?, ?)", uid, r.Hash, r.Created)
			restored++
			recovery_restored = true
		}
		if restored < len(secrets.Recovery) {
			info("Restore %s: %d of %d recovery codes restored", uid, restored, len(secrets.Recovery))
		}
		// Connected-account credentials travel in secrets.age rather than in the
		// bundle's plain user.db; put them back on the rows the copy restored.
		// A bundle written before that change carries them in user.db already and
		// simply has no accounts here. Whatever the user's status, as a
		// suspended user's restore still finishes (user_suspend).
		if len(secrets.Accounts) > 0 || len(secrets.Keys) > 0 {
			if db := db_user(&User{UID: uid}, "user"); db != nil {
				defer db.close()
				for _, a := range secrets.Accounts {
					if a.Id == "" {
						continue
					}
					db.exec("update accounts set data=? where id=?", a.Data, a.Id)
				}
				// Hosted account keys travel the same way (keys.go).
				for _, k := range secrets.Keys {
					if k.Account == "" || k.Kind == "" {
						continue
					}
					db.exec("update keys set private=? where account=? and kind=?", k.Private, k.Account, k.Kind)
				}
			}
		}
		restore_network_secrets(uid, secrets)
	}

	methods, disabled := restore_safe_methods(account.Methods, account.Disabled, totp_restored, recovery_restored)
	// Record that the source had passkeys so the post-restore banner can
	// prompt re-registration — passkeys are bound to the source origin and
	// can't be restored.
	passkeys := 0
	if account.Passkeys {
		passkeys = 1
	}
	udb.exec("update users set methods=?, disabled=?, restore_passkeys=? where uid=?", methods, disabled, passkeys, uid)
}

// restore_network_secrets puts the push secrets export_networks_extract lifted
// into secrets.age back on the rows of the restored networks.db: a
// subscription's Web Push keys by its token, a pusher's key and body on the
// row shipped under its placeholder key, a push registration's options by its
// primary key. A bundle written before they travelled this way carries them
// in networks.db already and has none here. Whatever the user's status, as a
// suspended user's restore still finishes (user_suspend).
func restore_network_secrets(uid string, secrets *export_secrets) {
	if len(secrets.Subscriptions)+len(secrets.Pushers)+len(secrets.Pushes) == 0 {
		return
	}
	db := db_user(&User{UID: uid}, "networks")
	if db == nil {
		return
	}
	defer db.close()
	for _, s := range secrets.Subscriptions {
		db.exec("update subscriptions set auth=?, key=? where token=?", s.Auth, s.Key, s.Token)
	}
	for _, p := range secrets.Pushers {
		if p.Placeholder == "" {
			continue
		}
		db.exec("update pushers set key=?, body=? where app=? and key=? and user=?", p.Key, p.Body, p.App, p.Placeholder, p.User)
	}
	for _, p := range secrets.Pushes {
		db.exec("update pushes set options=? where account=? and service=? and node=?", p.Options, p.Account, p.Service, p.Node)
	}
}

// restore_safe_methods filters a bundle's required and disabled sets to what is
// usable on the destination: no required factor without a credential, always at
// least one usable login path, never a required-and-disabled factor.
func restore_safe_methods(methods_csv, disabled_csv string, totp_restored, recovery_restored bool) (string, string) {
	required := methods_parse(methods_csv)
	disabled := methods_parse(disabled_csv)
	available := map[string]bool{
		"email":    true,
		"totp":     totp_restored,
		"recovery": recovery_restored,
		// passkey and oauth are re-established by the user, not restored.
	}

	// Drop required factors we can't satisfy yet.
	for m := range required {
		if !available[m] {
			delete(required, m)
		}
	}
	// Guarantee a usable login path: if every available login factor is
	// disabled, restore email as the fallback.
	usable := false
	for _, m := range []string{"email", "totp", "recovery"} {
		if available[m] && !disabled[m] {
			usable = true
			break
		}
	}
	if !usable {
		delete(disabled, "email")
	}
	// A factor can't be both required and disabled.
	for m := range required {
		if disabled[m] {
			delete(required, m)
		}
	}
	return methods_join(required), methods_join(disabled)
}

// restore_primary_entity returns the id of the account's person-class
// entity (the one that signs the manifest), or "" unless there is exactly
// one: an account has one person, and with several User.identity() would pick
// by id order, the case web_login_identity refuses.
func restore_primary_entity(account export_account) string {
	primary := ""
	for _, e := range account.Entities {
		if e.Class == "person" {
			if primary != "" {
				return ""
			}
			primary = e.ID
		}
	}
	return primary
}

// restore_schema_guard reports the first installed app whose staged DB is
// newer than this server supports (bundle user_version > app.json.schema),
// or "" if every app is restorable. Reads user_version without db_open so
// no migration — and crucially no auto-downgrade — fires.
//
// A database is judged by the app whose directory holds it, <app>/db/<file>:
// a development app and its published twin share a file name but not a
// schema. One in a directory no installed app has is judged by its file
// name, against the lowest schema of the apps using that name.
func restore_schema_guard(bundle string) (string, error) {
	type limit struct {
		name   string
		schema int
	}
	by_app := map[string]limit{}
	by_file := map[string]limit{}
	apps_lock.Lock()
	for _, a := range apps {
		av := a.active_locked(nil)
		if av != nil && av.Database.File != "" {
			// Human app name (e.g. "Chess"), not the raw entity id, for
			// the user-facing schema-mismatch error.
			l := limit{a.label(nil, av, av.Label), av.Database.Schema}
			by_app[a.id+"/"+av.Database.File] = l
			if current, ok := by_file[av.Database.File]; !ok || l.schema < current.schema {
				by_file[av.Database.File] = l
			}
		}
	}
	apps_lock.Unlock()

	var newer string
	err := filepath.WalkDir(bundle, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		// Only an app's own database, in its db directory: core's files in
		// the bundle (user.db, notifications.db, app.db) keep versions of
		// their own and may share a name with an app's.
		if filepath.Base(filepath.Dir(path)) != "db" {
			return nil
		}
		l, ok := by_app[filepath.Base(filepath.Dir(filepath.Dir(path)))+"/"+d.Name()]
		if !ok {
			l, ok = by_file[d.Name()]
		}
		if !ok {
			return nil
		}
		version, verr := restore_db_version(path)
		if verr != nil {
			return nil
		}
		if version > l.schema {
			newer = l.name
			return io.EOF
		}
		return nil
	})
	if err == io.EOF {
		err = nil
	}
	return newer, err
}

// restore_integrity_guard returns the name of the first database in the bundle
// that holds a schema object beyond tables and indexes (database_schema_plain)
// or fails quick_check (restore_database_refused), or "". The manifest file-hash is self-attested, so
// it cannot prove a DB is sound. A database is any *.db, or any file that is
// SQLite by its header, where databases live (database_user_directory: the
// bundle's root, an app's directory, an app's db/); a file anywhere else is a
// user's file under its own name. Sidecars there are removed before anything
// is checked: an export never carries one, and a log or journal would change
// the database after it was checked.
func restore_integrity_guard(bundle string) (string, error) {
	held := func(path string) bool {
		directory, _ := filepath.Rel(bundle, filepath.Dir(path))
		return database_user_directory(directory)
	}
	err := filepath.WalkDir(bundle, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !held(path) || !database_sidecar(d.Name()) {
			return err
		}
		return os.Remove(path)
	})
	if err != nil {
		return "", err
	}
	var bad string
	err = filepath.WalkDir(bundle, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !held(path) {
			return err
		}
		if filepath.Ext(d.Name()) != ".db" && !database_magic(path) {
			return nil
		}
		if err := restore_database_refused(path); err != nil {
			warn("Restore refusing %s: %v", d.Name(), err)
			bad = d.Name()
			return io.EOF
		}
		return nil
	})
	if err == io.EOF {
		err = nil
	}
	return bad, err
}

// restore_database_refused answers why restore_integrity_guard refuses one
// bundled database, or nil. The schema is judged first, from its SQL text
// (database_schema_plain); only a file it passed is quick-checked, which reads
// every row and would compute whatever the schema has it compute, and then
// as a file from outside (db_quick_check_foreign).
func restore_database_refused(path string) error {
	if err := database_schema_plain(path); err != nil {
		return err
	}
	if result, ran := db_quick_check_foreign(path); !ran || result != "ok" {
		return fmt.Errorf("quick_check failed: %q", result)
	}
	return nil
}

// A restore_column is a column of a table restore_shape holds a restored
// user.db to: its name, its declared type, whether it is NOT NULL, its
// default as the schema writes it, and its place in the primary key.
type restore_column struct {
	name     string
	kind     string
	required bool
	fallback string
	key      int64
}

// restore_tables are the tables of a restored user.db that deleting the user
// reads and removes rows of, as user_upgrade_1 and keys_table lay them.
var restore_tables = map[string][]restore_column{
	"accounts": {
		{"id", "text", true, "", 1},
		{"type", "text", true, "", 0},
		{"label", "text", true, "''", 0},
		{"identifier", "text", true, "''", 0},
		{"data", "text", true, "''", 0},
		{"created", "integer", true, "", 0},
		{"verified", "integer", true, "0", 0},
		{"enabled", "integer", true, "1", 0},
		{"default", "text", true, "''", 0},
		{"last_delivered", "integer", true, "0", 0},
		{"device", "text", true, "''", 0},
		{"failures", "integer", true, "0", 0},
		{"login", "text", true, "''", 0},
	},
	"keys": {
		{"account", "text", true, "", 1},
		{"kind", "text", true, "", 2},
		{"algorithm", "text", true, "", 0},
		{"public", "text", true, "", 0},
		{"private", "text", true, "''", 0},
		{"created", "integer", true, "", 0},
	},
}

// restore_shape refuses a restored account whose user.db's accounts or keys
// table is not as this server lays it (restore_tables) - other columns, or
// one of another type, NOT NULL, default or place in the primary key - or
// holds a value of another type than its column's; or whose user.db or
// networks.db has a foreign key in any table, which every connection
// enforces, so that one naming an account would refuse the account's
// removal. Deleting the user reads and removes these rows, and a bundle that
// broke them would keep the user from being deleted. An account whose id
// holds a ':' is refused too: no id this server makes (uid) holds one, and
// the delivery queue names the server's own account in that form
// (activitypub_server_account), which signs with the server's key. The files
// are read where the swap put them, once their steps have run (db_user), so
// a bundle from before a step is judged as the step leaves it. The account
// has no identity yet (restore_entities), so it is named by its uid alone.
func restore_shape(uid string) error {
	user := &User{UID: uid}
	for _, name := range []string{"user", "networks"} {
		db := db_user(user, name)
		if db == nil {
			return fmt.Errorf("%s.db could not be opened", name)
		}
		err := restore_shape_file(db, name == "user")
		db.close()
		if err != nil {
			return fmt.Errorf("%s.db: %w", name, err)
		}
	}
	return nil
}

// restore_shape_file is restore_shape for one database: its tables, where
// tables is set, and its foreign keys.
func restore_shape_file(db *DB, tables bool) error {
	if tables {
		for _, table := range []string{"accounts", "keys"} {
			if err := restore_table(db, table, restore_tables[table]); err != nil {
				return err
			}
		}
		if found, err := db.exists("select 1 from accounts where instr(id, ':')>0"); err != nil {
			return err
		} else if found {
			return fmt.Errorf("table accounts holds an id with a ':'")
		}
	}
	row, err := db.row("select m.name as name from sqlite_master m join pragma_foreign_key_list(m.name) where m.type='table' limit 1")
	if err != nil {
		return err
	}
	if row != nil {
		return fmt.Errorf("table %s has a foreign key", row_string(row, "name"))
	}
	return nil
}

// restore_table checks one table of a restored user.db against its columns
// as this server lays them (restore_shape).
func restore_table(db *DB, table string, columns []restore_column) error {
	rows, err := db.rows("select lower(name) as name, lower(type) as type, \"notnull\" as required, coalesce(dflt_value, '') as fallback, pk as key, hidden from pragma_table_xinfo(?)", table)
	if err != nil {
		return err
	}
	if len(rows) != len(columns) {
		return fmt.Errorf("table %s has %d columns, not %d", table, len(rows), len(columns))
	}
	found := map[string]map[string]any{}
	for _, row := range rows {
		found[row_string(row, "name")] = row
	}
	var wrong []string
	for _, column := range columns {
		row := found[column.name]
		if row == nil || row_string(row, "type") != column.kind || (row_int(row, "required") == 1) != column.required || strings.TrimSpace(row_string(row, "fallback")) != column.fallback || row_int(row, "key") != column.key || row_int(row, "hidden") != 0 {
			return fmt.Errorf("column %s.%s is not as this server lays it", table, column.name)
		}
		wrong = append(wrong, "typeof("+q(column.name)+")!='"+column.kind+"'")
	}
	if mixed, err := db.exists("select 1 from " + q(table) + " where " + strings.Join(wrong, " or ")); err != nil {
		return err
	} else if mixed {
		return fmt.Errorf("table %s holds a value of another type than its column's", table)
	}
	return nil
}

// restore_db_version reads a SQLite DB's pragma user_version read-only,
// without the db_open migration wrapper.
func restore_db_version(path string) (int, error) {
	d, err := sql.Open("sqlite3", db_source_read(path)+"&_pragma=trusted_schema(0)")
	if err != nil {
		return 0, err
	}
	defer d.Close()
	var version int
	if err := d.QueryRow("pragma user_version").Scan(&version); err != nil {
		return 0, err
	}
	return version, nil
}

// restore_read_json decodes a metadata file at a bundle's root into value. It
// is read whole, so one past its restore_metadata_limit is refused unread.
func restore_read_json(path string, value any) error {
	file, err := os.Open(path)
	if err != nil {
		return err
	}
	defer file.Close()
	maximum := restore_metadata_limit(filepath.Base(path))
	data, err := io.ReadAll(io.LimitReader(file, maximum+1))
	if err != nil {
		return err
	}
	if int64(len(data)) > maximum {
		return fmt.Errorf("%s exceeds %d bytes", filepath.Base(path), maximum)
	}
	return json.Unmarshal(data, value)
}

// restore_progress writes the latest step snapshot for the /restoring
// page to poll via /_/auth/restore/progress. Its folder is made in the user's
// storage (storage_make), so it answers false, writing nothing, once the
// account is gone (user_absent): restore_apply stops there.
func restore_progress(uid, step string, percent int, detail string) bool {
	dir := filepath.Join(data_dir, "users", uid, "restore")
	if err := storage_make(dir, 0o700); err != nil {
		return !errors.Is(err, error_user_absent)
	}
	data, _ := json.Marshal(gin.H{"step": step, "percent": percent, "detail": detail})
	_ = os.WriteFile(filepath.Join(dir, "progress.json"), data, 0o600)
	return true
}

// web_auth_restore_progress is GET /_/auth/restore/progress — the latest
// progress snapshot for the authenticated (pending-restore) user. Once a
// failed restore has removed the account, the cookie's session has no user,
// and the answer says why it failed (restore_record) for as long as that is
// kept.
func web_auth_restore_progress(c *gin.Context) {
	u := web_auth(c)
	if u == nil {
		if reason := restore_failure(web_cookie_get(c, "session", "")); reason != "" {
			respond_error(c, http.StatusUnauthorized, "restore_failed", restore_failure_label(reason), nil)
			return
		}
		respond_error(c, http.StatusUnauthorized, "authentication_required", "errors.authentication_required", nil)
		return
	}
	data, err := os.ReadFile(filepath.Join(data_dir, "users", u.UID, "restore", "progress.json"))
	if err != nil {
		c.JSON(http.StatusOK, gin.H{"step": "", "percent": 0})
		return
	}
	c.Data(http.StatusOK, "application/json", data)
}
