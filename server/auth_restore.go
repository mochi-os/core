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
	"context"
	"crypto/ed25519"
	"database/sql"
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
	session := login_create(uid, c.ClientIP(), c.Request.UserAgent())
	web_cookie_set(c, "session", session)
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
	guard("restore", func() { restore_fail(uid, "panic") }, func() {
		restore_apply(uid, bundle, manifest, account, keys, secrets)
	})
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
	restore_finish_account(uid, manifest, bundle)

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
	restore_activate(uid)
	db_purge_prefix(filepath.Join("users", uid))
	// A block made while the user was restoring passed them over; now active,
	// any later block reaches them itself (server_blocked_add). Their accounts
	// are this server's by now, so the blocked people's servers are told the
	// follows have ended. Their linked accounts' sessions start, as an active
	// user's do at start.
	if user := user_by_uid(uid); user != nil {
		server_blocked_apply(user, true)
		linked_resume_user(user)
	}

	restore_progress(uid, "done", 100, "")
	_ = os.RemoveAll(filepath.Join(data_dir, "users", uid, "restore"))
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
	for _, e := range account.Entities {
		private := keys[e.ID]
		if private == "" {
			continue
		}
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
	case !valid(e.Name, "name"):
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
	// anything is sent to those it holds: restore_hosted follows again
	// whoever the restored accounts follow. Their servers are not told: the
	// follows are still the old server's accounts'.
	if user := user_by_uid(uid); user != nil {
		server_blocked_apply(user, false)
	}
	restore_handles(uid, bundle)
	restore_hosted(uid)
	// The restored user.db brought its own follows, which the index learns.
	if user := user_by_uid(uid); user != nil {
		follows_index(user, "", "")
	}
}

// restore_hosted settles the restored user's hosted accounts, as "Export,
// restore and deletion" in the federation plan has it. One on a handle held
// again here carries over with its address, keys and followers, its
// network's registry naming it this user's. A Bluesky account whose handle
// stayed behind carries over by its identifier, moved to the same name on
// this server's domain where that is free; a fediverse account takes that
// name too, its followers sent a Move from the old address, while the old
// server still serves it. The rest, whose addresses stay with the domain
// they were on, are dropped, for the user to make new ones on the Networks
// page.
func restore_hosted(uid string) {
	user := user_by_uid(uid)
	if user == nil {
		return
	}
	held := map[string]bool{}
	for _, h := range handles_user(uid) {
		held[h.Domain+"\x00"+h.Name] = true
	}
	db := db_user(user, "user")
	defer db.close()
	for _, row := range accounts_hosted(user, "") {
		data, _ := row["data"].(map[string]any)
		domain, _ := data["domain"].(string)
		name, _ := data["handle"].(string)
		id, network := row_string(row, "id"), row_string(row, "type")
		if held[domain+"\x00"+name] {
			actor_register(user, id, network, domain, name)
			if did := atproto_did(row); network == "bluesky" && did != "" {
				atproto_register(did, id, user)
			}
			if network == "matrix" {
				pushers_restored(user, "@"+name+":"+domain)
			}
			continue
		}
		if network == "bluesky" && restore_bluesky(user, row, name) {
			continue
		}
		if network == "fediverse" && restore_fediverse(user, row, name) {
			continue
		}
		info("Restore %s: hosted %s account %s@%s stays with its domain", uid, network, name, domain)
		keypairs_delete(db, id)
		db.row_remove(reg_accounts, map[string]any{"id": id})
		if network == "bluesky" {
			repository_delete(user, id)
		}
	}
}

// restore_bluesky carries a Bluesky account over by its identifier onto a
// name on this server's domain: the name reserved, the identity's server and
// handle moved here, and the relays told. A directory that cannot settle the
// move now - not reached, busy or failing - leaves the account waiting for it,
// deactivated with its keys, and the move is tried again (restore_wait); only
// a refusal for good gives the account up, since the rotation key goes with
// it. It says whether the account stays: carried, or waiting to be.
func restore_bluesky(user *User, row map[string]any, name string) bool {
	domain, did := server_domain(), atproto_did(row)
	if domain == "" || did == "" || name == "" {
		return false
	}
	// A name not to be had is decided by restore_carry, which keeps waiting
	// an account whose identity names this server already.
	reserved, _ := restore_name(user, domain, name)
	if restore_carry(user, row, name, reserved) {
		return true
	}
	// Freed only once the identity's hold is given back: freeing a name
	// removes the accounts on it, which takes the hold of each.
	if reserved {
		restore_name_free(user, name)
	}
	return false
}

// restore_carry moves a restored Bluesky account here onto a name of the
// user's (restore_move, restore_moved), or keeps it waiting for the move
// (restore_wait), as one change of the identity (plc_hold), which a removal
// of the account takes too. A name no longer the user's is not moved onto,
// and the account is given up - unless its identity names this server
// already (restore_unnamed), when it waits too. Says whether the account
// stays.
func restore_carry(user *User, row map[string]any, name string, reserved bool) bool {
	did, id := atproto_did(row), row_string(row, "id")
	ctx, cancel := context.WithTimeout(context.Background(), plc_timeout)
	defer cancel()
	unlock := plc_hold(user, id)
	defer unlock()
	if !restore_named(user, name) {
		if restore_unnamed(ctx, user, id, did) {
			return restore_wait(user, row, name, reserved)
		}
		info("Restore %s: Bluesky account %s not moved here, its name %s no longer the user's", user.UID, did, name)
		return false
	}
	err := restore_move(ctx, user, id, did, name)
	if err == nil {
		if restore_moved(ctx, user, id, did, name) {
			return true
		}
		return restore_wait(user, row, name, reserved)
	}
	if !plc_settled(err) && restore_wait(user, row, name, reserved) {
		info("Restore %s: Bluesky account %s waits to move here: %v", user.UID, did, err)
		return true
	}
	info("Restore %s: Bluesky account %s not moved here: %v", user.UID, did, err)
	return false
}

// restore_named says whether a name on this server's domain is the user's.
func restore_named(user *User, name string) bool {
	h := handle_get(server_domain(), handle_normalise(name))
	return h != nil && h.User == user.UID
}

// restore_unnamed says whether a restored account whose name is no longer
// the user's must still wait rather than be given up: its identity names
// this server already, as a move the directory took, its answer lost, leaves
// it - giving it up would take the keys it needs and leave it dark - or the
// directory cannot be read to say it does not. False is an identity still
// the old server's, safe to give up.
func restore_unnamed(ctx context.Context, user *User, id string, did string) bool {
	here, read := restore_here(ctx, user, id, did)
	if here {
		info("Restore %s: Bluesky account %s waits for a name, its identity naming this server already", user.UID, did)
	}
	return here || !read
}

// restore_here says whether a restored account's identity names this server
// and the account's rotation key already, and whether the directory could be
// read to say.
func restore_here(ctx context.Context, user *User, id string, did string) (bool, bool) {
	rotation := keypair_get(user, id, key_rotation)
	last, _, _, status, err := plc_read(ctx, did)
	if err != nil {
		return false, !plc_unread(status)
	}
	return rotation != nil && plc_holds(last, rotation.Public, atproto_endpoint(server_domain())), true
}

// restore_move asks the directory to move a restored Bluesky account's
// identity here: the handle on this server's domain goes first and replaces
// the old at:// ones, and this server becomes the data server; the identity's
// other aliases and services are its own and stay. Nil once the identity
// names this server for the account, as it does after an answer lost on its
// way back, or a move an earlier try made. The caller holds plc_hold, until
// restore_moved has made the account this server's.
func restore_move(ctx context.Context, user *User, id string, did string, name string) error {
	domain := server_domain()
	address := network_address("bluesky", name, domain)
	err := plc_update(ctx, user, id, did, func(op map[string]any) {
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
	})
	if err == nil {
		return nil
	}
	rotation := keypair_get(user, id, key_rotation)
	last, _, unread := plc_fresh(ctx, did)
	if unread == nil && rotation != nil && plc_holds(last, rotation.Public, atproto_endpoint(domain)) && slices.Contains(object_strings(last["alsoKnownAs"]), "at://"+address) {
		return nil
	}
	return err
}

// restore_moved makes a restored Bluesky account whose identity now names
// this server its account here: on the name here, out of waiting for the
// move (restore_wait), registered, and the relays told, under the
// repository's writer, as a takedown is; then a signing key a replacement on
// the old server left pending is settled (atproto_key_settle). A name no
// longer the user's - released, and perhaps another's by now - is not taken:
// the account is left as it was, and false says so; the caller keeps it
// waiting, keys and all, since its identity names this server now. The caller
// holds plc_hold.
func restore_moved(ctx context.Context, user *User, id string, did string, name string) bool {
	if !restore_named(user, name) {
		warn("Restore %s: Bluesky account %s moved, but its name %s is no longer the user's; it waits for one", user.UID, did, name)
		return false
	}
	restore_arrived(user, id, did, name)
	if err := atproto_key_settle(ctx, user, id); err != nil {
		debug("Restore %s: Bluesky account %s's pending signing key not settled: %v", user.UID, did, err)
		atproto_key_later(user, account_hosted_get(user, id))
	}
	return true
}

// restore_arrived records a restored Bluesky account as moved here
// (restore_moved), under the repository's writer.
func restore_arrived(user *User, id string, did string, name string) {
	domain := server_domain()
	address := network_address("bluesky", name, domain)
	release := repository_lock(user, id)
	defer release()
	db := db_user(user, "user")
	defer db.close()
	changes := map[string]any{"domain": domain, "handle": name, "apex": nil}
	if _, waited := account_data(account_hosted_get(user, id))["restoring"].(map[string]any); waited {
		changes["restoring"], changes["deactivated"] = nil, nil
	}
	if err := db.account_data_set(id, changes); err != nil {
		warn("Restore %s: Bluesky account %s moved here, not recorded: %v", user.UID, did, err)
		return
	}
	db.account_set(id, map[string]any{"identifier": address})
	actor_register(user, id, "bluesky", domain, name)
	atproto_register(did, id, user)
	stream_append(did, "#identity", map[string]any{"did": did, "handle": address})
	stream_append(did, "#account", map[string]any{"did": did, "active": true})
	atproto_crawl_later(domain)
}

// restore_wait keeps a restored Bluesky account whose move the directory did
// not settle: deactivated, with its keys, the name it moves onto and whether
// the restore reserved that name, and the move kept among the directory's
// operations, which plc_resend tries again as it falls due (restore_retry).
// False when the account cannot wait: it is not held, or has no rotation key.
func restore_wait(user *User, row map[string]any, name string, reserved bool) bool {
	id, did := row_string(row, "id"), atproto_did(row)
	rotation := keypair_get(user, id, key_rotation)
	if rotation == nil || account_hosted_get(user, id) == nil {
		return false
	}
	if err := db_user_brief(user, "user").account_data_set(id, map[string]any{"deactivated": true, "restoring": map[string]any{"name": name, "reserved": reserved}}); err != nil {
		return false
	}
	domain, _ := account_data(row)["domain"].(string)
	plc_keep(did, map[string]any{"type": "plc_restore", "user": user.UID, "account": id}, rotation.Public, atproto_endpoint(domain))
	return true
}

// restore_retry tries again the move of a restored Bluesky account waiting
// for it (restore_wait). True once done with: moved, refused for good - the
// account then given up, as a restore gives up one it cannot carry - or no
// account waiting any more; false is a directory to try again. The account is
// read and moved under the identity's hold, which a removal takes too: one
// removed meanwhile is not moved, and one moved is removed as this server's.
func restore_retry(ctx context.Context, did string, op map[string]any) bool {
	uid, _ := op["user"].(string)
	id, _ := op["account"].(string)
	user := user_by_uid(uid)
	if user == nil {
		return true
	}
	unlock := plc_hold(user, id)
	defer unlock()
	row := account_hosted_get(user, id)
	restoring, _ := account_data(row)["restoring"].(map[string]any)
	if row == nil || restoring == nil || atproto_did(row) != did {
		return true
	}
	name, _ := restoring["name"].(string)
	// A name released since the restore, and perhaps another's by now, is
	// not moved onto: the account is given up - unless its identity names
	// this server already, when it waits, keys and all, and is tried again.
	if !restore_named(user, name) {
		if restore_unnamed(ctx, user, id, did) {
			return false
		}
		info("Restore %s: Bluesky account %s not moved here, its name %s no longer the user's", user.UID, did, name)
		restore_abandon(user, row)
		return true
	}
	err := restore_move(ctx, user, id, did, name)
	if err == nil {
		if !restore_moved(ctx, user, id, did, name) {
			// Moved, but its name lost meanwhile: it waits as above.
			return false
		}
		info("Restore %s: Bluesky account %s moved here", user.UID, did)
		return true
	}
	if !plc_settled(err) {
		return false
	}
	info("Restore %s: Bluesky account %s not moved here: %v", user.UID, did, err)
	restore_abandon(user, row)
	return true
}

// restore_abandon gives up a restored Bluesky account still waiting to move
// here (restore_wait), whose identity stays the old server's, ending nothing
// of it: the move kept for the directory goes, with the account's
// registration, keys, row and repository, and the name the restore reserved
// for it is freed (restore_name_free). The caller holds plc_hold.
func restore_abandon(user *User, row map[string]any) {
	id, did := row_string(row, "id"), atproto_did(row)
	restoring, _ := account_data(row)["restoring"].(map[string]any)
	networks := networks_database()
	networks.exec("delete from operations where did=? and json_extract(operation, '$.type')='plc_restore' and json_extract(operation, '$.user')=? and json_extract(operation, '$.account')=?", did, user.UID, id)
	networks.exec("delete from identities where did=? and user=? and account=?", did, user.UID, id)
	db := db_user(user, "user")
	keypairs_delete(db, id)
	db.row_remove(reg_accounts, map[string]any{"id": id})
	db.close()
	repository_delete(user, id)
	if reserved, _ := restoring["reserved"].(bool); reserved {
		name, _ := restoring["name"].(string)
		restore_name_free(user, name)
	}
}

// restore_name_free frees a name on this server's domain that a restore
// reserved for an account it then gave up - unless it is no longer the
// user's, one of the user's hosted accounts is on it now, or a name sits
// under it, as when a fediverse account
// was restored onto the same name: freeing a name removes the accounts on it
// and under it (handle_delete).
func restore_name_free(user *User, name string) {
	domain := server_domain()
	normal := handle_normalise(name)
	// A name released since, and perhaps another's by now, is not freed:
	// an administrator's release would take theirs.
	if !restore_named(user, name) {
		return
	}
	for _, row := range accounts_hosted(user, "") {
		data := account_data(row)
		if handle, _ := data["handle"].(string); data["domain"] == domain && handle_normalise(handle) == normal {
			return
		}
	}
	if under, _ := db_open("db/users.db").exists("select 1 from handles where domain=? and parent=?", domain, normal); under {
		return
	}
	handle_release(user, domain, name)
}

// restore_name reserves a name on this server's domain for a restored
// account, or finds it already the user's, as when another of their accounts
// took it first. Says whether this call reserved it, and whether it is theirs.
func restore_name(user *User, domain string, name string) (bool, bool) {
	if h := handle_get(domain, handle_normalise(name)); h != nil {
		return false, h.User == user.UID
	}
	if _, err := handle_reserve(user, domain, name, "handle"); err != nil {
		return false, false
	}
	return true, true
}

// restore_fediverse moves a fediverse account whose handle stayed behind onto
// the same name on this server's domain, while the old server still serves
// the old address with the key the bundle holds: the account keeps its id and
// key under the new address, which names the old one among its own; the old
// address's followers are sent a Move, signed as the old address, so their
// servers follow the new one; and the people it followed are followed again
// from the new one. It says whether it moved the account.
func restore_fediverse(user *User, row map[string]any, name string) bool {
	domain, id := server_domain(), row_string(row, "id")
	data := account_data(row)
	old, _ := data["domain"].(string)
	if domain == "" || name == "" || old == "" || old == domain {
		return false
	}
	key := keypair_get(user, id, key_signing)
	if key == nil {
		return false
	}
	former := account_url(old, id)
	ctx, cancel := context.WithTimeout(context.Background(), network_timeout)
	defer cancel()
	served, err := signature_key_document(ctx, former+"#main-key")
	if err != nil || strings.TrimSpace(fmt.Sprint(served["publicKeyPem"])) != strings.TrimSpace(key.Public) {
		info("Restore %s: fediverse account %s not moved here, its old server not serving it: %v", user.UID, former, err)
		return false
	}
	if _, held := restore_name(user, domain, name); !held {
		return false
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
	if err := db.account_data_set(id, map[string]any{"domain": domain, "handle": name, "former": former, "aliases": append(aliases, former), "apex": nil, "moved": nil}); err != nil {
		info("Restore %s: fediverse account %s not moved here: %v", user.UID, former, err)
		return false
	}
	db.account_set(id, map[string]any{"identifier": network_address("fediverse", name, domain)})
	actor_register(user, id, "fediverse", domain, name)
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
	return true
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
// describes.
func restore_handles(uid string, bundle string) {
	var handles []export_handle
	if err := restore_read_json(filepath.Join(bundle, "handles.json"), &handles); err != nil {
		return
	}
	user := user_by_uid(uid)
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

// restore_unzip extracts zip_path into dest and returns the bundle root
// (the single top-level directory inside the archive). Guards against path
// traversal in entry names and against decompression-bomb exhaustion (total
// decompressed bytes capped at maximum_bytes, entry count at restore_entries_maximum).
func restore_unzip(zip_path, dest string, maximum_bytes int64) (string, error) {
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
		n, copy_error := io.Copy(out, io.LimitReader(in, maximum_bytes-total+1))
		in.Close()
		out.Close()
		if copy_error != nil {
			return "", copy_error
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
	return io.ReadAll(reader)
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
		// simply has no accounts here.
		if len(secrets.Accounts) > 0 || len(secrets.Keys) > 0 {
			user := user_by_uid(uid)
			if user != nil {
				if db := db_user(user, "user"); db != nil {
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
// in networks.db already and has none here.
func restore_network_secrets(uid string, secrets *export_secrets) {
	if len(secrets.Subscriptions)+len(secrets.Pushers)+len(secrets.Pushes) == 0 {
		return
	}
	user := user_by_uid(uid)
	if user == nil {
		return
	}
	db := db_user(user, "networks")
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
// that fails quick_check or holds a schema object beyond tables and indexes
// (database_schema_plain), or "". The manifest file-hash is self-attested, so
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
		if !snapshot_integrity_ok(path) {
			bad = d.Name()
			return io.EOF
		}
		if err := database_schema_plain(path); err != nil {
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

func restore_read_json(path string, value any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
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
