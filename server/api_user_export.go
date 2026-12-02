// Mochi server: user data export (GDPR download + server-move bundle)
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// mochi.user.export(passphrase) -> path builds a .zip of everything the server
// holds about the calling user. Every export is restorable: data files are
// plaintext, keys.age holds the entity private keys under the passphrase, so
// the calling action must gate on step-up re-authentication. manifest.json
// carries a per-file sha256 signed with the primary entity key, which restore
// verifies. A sizeable account takes longer than an action may run, so
// mochi.user.export.start builds the same bundle in the background and
// mochi.user.export.status reports on it.

package main

import (
	"archive/zip"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"filippo.io/age"
	sl "go.starlark.net/starlark"
)

const export_manifest_version = 1

// export_work_factor is the scrypt work factor, as a power of two, that keys.age
// and secrets.age are written with, and the most restore accepts: the factor
// is read from the uploaded file before the passphrase is tried, and each step
// above it doubles the memory one decrypt takes (2^18 is 256 MiB).
const export_work_factor = 18

// export_lifetime is how long a built bundle is kept, in seconds from when it
// was built: a download leaves it in place, so an interrupted one can resume,
// and the bundle goes once it is a day old - when its download is next asked
// for, or at the user's next export.
const export_lifetime = 24 * 3600

// export_file is one entry in the manifest's integrity map.
type export_file struct {
	Hash  string `json:"sha256"`
	Bytes int64  `json:"bytes"`
}

// export_entity is one of the user's entities, sans private key (the
// private keys travel only in keys.age).
type export_entity struct {
	ID          string `json:"id"`
	Fingerprint string `json:"fingerprint"`
	Parent      string `json:"parent"`
	Class       string `json:"class"`
	Name        string `json:"name"`
	Privacy     string `json:"privacy"`
	Data        string `json:"data"`
}

// export_account is the user's users.db row plus entity records. username and
// role are for the user's own reference and are never imported on restore;
// methods/disabled are, filtered by restore_safe_methods.
type export_account struct {
	UID      string          `json:"uid"`
	Username string          `json:"username"`
	Role     string          `json:"role"`
	Methods  string          `json:"methods"`
	Disabled string          `json:"disabled"`
	Status   string          `json:"status"`
	Entities []export_entity `json:"entities"`
	// Passkeys can't be restored (they're bound to the source origin), so
	// they don't travel in the bundle. Recording that the account HAD them
	// lets the destination prompt the user to re-register on the new host.
	Passkeys bool `json:"passkeys"`
}

// export_totp is the user's authenticator secret. The secret is device
// independent (unlike a passkey, which is bound to its origin), so it can be
// restored and the user's existing authenticator entries keep working.
type export_totp struct {
	Secret   string `json:"secret"`
	Verified int64  `json:"verified"`
	Created  int64  `json:"created"`
}

// export_recovery is one stored recovery-code hash. Restoring the hashes
// means the user's already-saved codes keep working on the destination.
type export_recovery struct {
	Hash    string `json:"hash"`
	Created int64  `json:"created"`
}

// export_secrets is the passphrase-encrypted secrets.age payload: authenticator
// secret and recovery-code hashes. Passkeys are excluded - they are bound to
// the source origin and will not authenticate after a move.
type export_secrets struct {
	Totp     *export_totp      `json:"totp"`
	Recovery []export_recovery `json:"recovery"`
	// Connected-account credentials: API keys, bearer tokens, webhook HMAC
	// secrets, Web Push auth keys. accounts.go says these are never exposed to
	// apps, and the export must honour that - the bundle's user.db is plain, and
	// the zip is written into the calling app's own files/ tree.
	Accounts []export_account_secret `json:"accounts"`
	// Private keys of hosted accounts on other networks (keys.go), moved out of
	// the bundle's plain user.db for the same reason.
	Keys []export_key_secret `json:"keys"`
	// The push secrets of the user's networks.db, moved out of its plain copy
	// the same way: each Mastodon client's Web Push keys, each Matrix pusher's
	// key and gateway, each XMPP push registration's options.
	Subscriptions []export_subscription_secret `json:"subscriptions"`
	Pushers       []export_pusher_secret       `json:"pushers"`
	Pushes        []export_push_secret         `json:"pushes"`
}

// export_subscription_secret carries one Mastodon client's Web Push keys, by
// the subscription's token. The row ships in networks.db with both blanked.
type export_subscription_secret struct {
	Token string `json:"token"`
	Auth  string `json:"auth"`
	Key   string `json:"key"`
}

// export_pusher_secret carries one Matrix pusher's key and body. The key is
// part of the row's primary key, so the row ships under a placeholder key of
// its own, unique to it, which is how restore finds it again.
type export_pusher_secret struct {
	App         string `json:"app"`
	User        string `json:"user"`
	Placeholder string `json:"placeholder"`
	Key         string `json:"key"`
	Body        string `json:"body"`
}

// export_push_secret carries one XMPP push registration's publish options, by
// the row's primary key. The row ships in networks.db with them blanked.
type export_push_secret struct {
	Account string `json:"account"`
	Service string `json:"service"`
	Node    string `json:"node"`
	Options string `json:"options"`
}

// export_key_secret carries one hosted account key's private half under the
// passphrase. The row ships in user.db with its private column blanked.
type export_key_secret struct {
	Account string `json:"account"`
	Kind    string `json:"kind"`
	Private string `json:"private"`
}

// export_account_secret carries one accounts row's data blob under the
// passphrase. The row itself still ships in user.db; only `data` moves here.
type export_account_secret struct {
	Id   string `json:"id"`
	Data string `json:"data"`
}

// export_schedule is one durable scheduled event from core schedule.db.
type export_schedule struct {
	App      string `json:"app"`
	Due      int64  `json:"due"`
	Event    string `json:"event"`
	Data     string `json:"data"`
	Interval int64  `json:"interval"`
	Created  int64  `json:"created"`
}

// export_link is a reference (no credential) to a linked third-party
// service, driving the re-link banner on the destination.
type export_link struct {
	Service    string `json:"service"`
	Identifier string `json:"identifier"`
	Linked     int64  `json:"linked_at"`
}

// export_handle is one handle the user holds (handles.go), so a restore onto a
// server that serves the same domain can reserve it again.
type export_handle struct {
	Domain  string `json:"domain"`
	Name    string `json:"name"`
	Parent  string `json:"parent"`
	Kind    string `json:"kind"`
	Created int64  `json:"created"`
}

// export_manifest is the top-level bundle descriptor. Signature is the
// last field and omitempty so the signing payload is the manifest with
// the signature absent; restore recomputes the identical bytes.
type export_manifest struct {
	Version     int                    `json:"version"`
	Source      string                 `json:"source_server"`
	Exported    string                 `json:"exported_at"`
	Fingerprint string                 `json:"user_fingerprint"`
	Files       map[string]export_file `json:"files"`
	Signature   string                 `json:"signature,omitempty"`
}

// user_export_module is mochi.user.export: called, it builds the bundle before
// it returns, as it always has; .start builds it in the background and .status
// says how that build stands.
type user_export_module struct{}

func (m *user_export_module) String() string        { return "mochi.user.export" }
func (m *user_export_module) Type() string          { return "module" }
func (m *user_export_module) Freeze()               {}
func (m *user_export_module) Truth() sl.Bool        { return sl.True }
func (m *user_export_module) Hash() (uint32, error) { return 0, fmt.Errorf("unhashable type: module") }
func (m *user_export_module) AttrNames() []string   { return []string{"start", "status"} }
func (m *user_export_module) Name() string          { return "mochi.user.export" }

func (m *user_export_module) Attr(name string) (sl.Value, error) {
	switch name {
	case "start":
		return sl.NewBuiltin("mochi.user.export.start", api_user_export_start), nil
	case "status":
		return sl.NewBuiltin("mochi.user.export.status", api_user_export_status), nil
	}
	return nil, nil
}

// Passed through so an error still names "mochi.user.export()", as it did when
// export was a plain builtin.
var user_export_builtin = sl.NewBuiltin("mochi.user.export", api_user_export)

func (m *user_export_module) CallInternal(thread *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	return api_user_export(thread, user_export_builtin, args, kwargs)
}

// export_caller is who an export is for and where it was asked from: the
// domain the user reached the web interface through is recorded as the source
// server, and the client IP is the audit trail for a key-bearing operation.
type export_caller struct {
	user *User
	app  string
	host string
	ip   string
}

func export_caller_get(t *sl.Thread, fn *sl.Builtin) (*export_caller, error) {
	if err := require_permission(t, fn, "user/export"); err != nil {
		return nil, err
	}
	user := principal_caller(t)
	app := principal_app(t)
	if user == nil || app == nil {
		return nil, fmt.Errorf("no user")
	}
	caller := &export_caller{user: user, app: app.id}
	if action, ok := t.Local("action").(*Action); ok && action.web != nil {
		caller.host = action.web.Request.Host
		caller.ip = rate_limit_client_ip(action.web)
	}
	return caller, nil
}

// api_user_export is mochi.user.export(passphrase).
func api_user_export(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	caller, err := export_caller_get(t, fn)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	var passphrase string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "passphrase", &passphrase); err != nil {
		return sl_error(fn, "%v", err)
	}
	if passphrase == "" {
		return sl_error(fn, "passphrase required")
	}

	// A build already under way has the user's staging directory, so this one
	// is refused rather than queued behind it past the action's time limit.
	job, claimed := export_claim(caller.user.UID, caller.app, "")
	if !claimed {
		return sl_error(fn, "%v", export_building)
	}
	path, err := export_direct(job, caller, passphrase)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	audit_export(caller.user.Username, caller.ip)

	return sl.String(path), nil
}

// export_wait_maximum bounds how long mochi.user.export.start waits for the
// build, well inside the action's own time limit.
const export_wait_maximum = 60

// export_error_maximum bounds the reason carried in the schedule row, which
// has a payload cap of its own.
const export_error_maximum = 1024

// An export_job is one user's export while it is built, and its failure until
// the next export starts. A built bundle is not held here: it is the file in
// the calling app's files, which outlasts a restart and goes once it is
// export_lifetime old.
type export_job struct {
	app   string
	event string
	state string // "building" or "failed"
	error string
	done  chan struct{}
	// waiting counts the start calls waiting on the build. One still waiting
	// when it ends answers the outcome itself, so the event is not queued.
	waiting int
}

var (
	export_jobs      = map[string]*export_job{}
	export_jobs_lock sync.Mutex
)

// export_build is the build an export runs; a test puts a controllable one in
// its place.
var export_build = user_export

// export_building refuses an export while the user's last one is still being
// built. The user is told to wait rather than joined to that build, which
// would seal the bundle with its passphrase and not the one they just gave.
var export_building = refuse(http.StatusConflict, "errors.export_building", nil)

// export_claim takes the user's export for a new build. It answers false when
// one is already being built: one build at a time per user, whether it was
// started in the background or called directly.
func export_claim(uid, app, event string) (*export_job, bool) {
	export_jobs_lock.Lock()
	defer export_jobs_lock.Unlock()
	if job := export_jobs[uid]; job != nil && job.state == "building" {
		return nil, false
	}
	job := &export_job{app: app, event: event, state: "building", done: make(chan struct{})}
	export_jobs[uid] = job
	return job, true
}

// export_direct runs a build its caller waits for. The caller gets the outcome
// itself, so nothing is held once it ends, a panic included, or every later
// export would be refused.
func export_direct(job *export_job, caller *export_caller, passphrase string) (string, error) {
	defer func() {
		export_jobs_lock.Lock()
		defer export_jobs_lock.Unlock()
		if export_jobs[caller.user.UID] == job {
			delete(export_jobs, caller.user.UID)
		}
		close(job.done)
	}()
	return export_build(caller.user.UID, caller.app, passphrase, caller.host)
}

// export_run builds a background export. A panic is the build failing, not the
// server: it runs outside every recover the Starlark call has.
func export_run(job *export_job, caller *export_caller, passphrase string) {
	path, err := "", error(nil)
	defer func() {
		if r := recover(); r != nil {
			warn("export: the build for user %s panicked: %v", caller.user.UID, r)
			path, err = "", fmt.Errorf("the export stopped unexpectedly: %v", r)
		}
		export_finish(job, caller, path, err)
	}()
	path, err = export_build(caller.user.UID, caller.app, passphrase, caller.host)
}

// export_finish records how a background build ended, and queues the calling
// app's handler when it named one and no caller is still waiting to answer the
// outcome: a small export answered ready at once needs no notice after it. The
// decision, the queueing and the job's end are one step under the lock, so a
// waiter that gives up just then still finds the outcome, or the notice queued.
func export_finish(job *export_job, caller *export_caller, path string, err error) {
	uid := caller.user.UID
	state, file, reason := "ready", "", ""
	if err != nil {
		state = "failed"
		reason = path_scrub(err.Error())
		if reason == "" {
			reason = "the export failed"
		}
	} else {
		file = filepath.Base(filepath.FromSlash(path))
		export_supersede(uid, caller.app, file)
		audit_export(caller.user.Username, caller.ip)
	}

	export_jobs_lock.Lock()
	defer export_jobs_lock.Unlock()
	if job.event != "" && job.waiting == 0 {
		export_queue(uid, caller.app, job.event, map[string]any{"state": state, "file": file, "error": export_truncate(reason)})
	}
	if state == "failed" {
		job.state = "failed"
		job.error = reason
	} else if export_jobs[uid] == job {
		delete(export_jobs, uid)
	}
	close(job.done)
}

// export_queue queues the app's handler, due now, with how the build ended.
// It runs after the build's own recover, where a panic would end the server.
func export_queue(uid, app, event string, outcome map[string]any) {
	defer func() {
		if r := recover(); r != nil {
			warn("export: the notice for user %s was not queued: %v", uid, r)
		}
	}()
	data, err := schedule_data_encode(outcome)
	if err == nil {
		_, err = schedule_create(uid, app, now(), event, data, 0)
	}
	if err != nil {
		warn("export: the notice for user %s was not queued: %v", uid, err)
	}
}

// export_truncate cuts a reason to export_error_maximum bytes on a rune
// boundary.
func export_truncate(reason string) string {
	if len(reason) <= export_error_maximum {
		return reason
	}
	cut := export_error_maximum
	for cut > 0 && !utf8.RuneStart(reason[cut]) {
		cut--
	}
	return reason[:cut]
}

// export_directory is where an app's built bundles are.
func export_directory(uid, app string) string {
	return filepath.Join(data_dir, "users", uid, app, "files", "mochi-export")
}

// export_bundle_named reports whether a file name is a built bundle's.
func export_bundle_named(name string) bool {
	return strings.HasPrefix(name, "mochi-export-") && strings.HasSuffix(name, ".zip")
}

// export_bundle is the newest built bundle in the app's files, or "". One past
// export_lifetime is not offered: its download answers that it is gone.
func export_bundle(uid, app string) string {
	entries, err := os.ReadDir(export_directory(uid, app))
	if err != nil {
		return ""
	}
	newest, at := "", int64(0)
	cutoff := now() - export_lifetime
	for _, e := range entries {
		if !e.Type().IsRegular() || !export_bundle_named(e.Name()) {
			continue
		}
		stat, err := e.Info()
		if err != nil || stat.ModTime().Unix() < cutoff {
			continue
		}
		if modified := stat.ModTime().UnixNano(); newest == "" || modified > at || (modified == at && e.Name() > newest) {
			newest, at = e.Name(), modified
		}
	}
	return newest
}

// export_supersede removes the bundles a new one replaces, so the status names
// the one just built and no older one surfaces once it is downloaded.
func export_supersede(uid, app, keep string) {
	directory := export_directory(uid, app)
	entries, err := os.ReadDir(directory)
	if err != nil {
		return
	}
	for _, e := range entries {
		if e.Name() != keep && e.Type().IsRegular() && export_bundle_named(e.Name()) {
			_ = os.Remove(filepath.Join(directory, e.Name()))
		}
	}
}

// export_status is how the user's export stands for the calling app.
func export_status(uid, app string) map[string]any {
	export_jobs_lock.Lock()
	state, reason := export_standing(uid, app)
	export_jobs_lock.Unlock()
	return export_answer(uid, app, state, reason)
}

// export_standing is the user's job as the calling app sees it: "building"
// whichever app started it, "failed" with why for the app whose build failed,
// or "" when the app's files decide. The caller holds export_jobs_lock.
func export_standing(uid, app string) (string, string) {
	if job := export_jobs[uid]; job != nil && (job.state == "building" || job.app == app) {
		return job.state, job.error
	}
	return "", ""
}

// export_answer is the status for how the job stands, the app's newest bundle
// deciding when no job does.
func export_answer(uid, app, state, reason string) map[string]any {
	switch state {
	case "building":
		return map[string]any{"state": "building", "file": "", "error": ""}
	case "failed":
		return map[string]any{"state": "failed", "file": "", "error": reason}
	}
	if file := export_bundle(uid, app); file != "" {
		return map[string]any{"state": "ready", "file": file, "error": ""}
	}
	return map[string]any{"state": "none", "file": "", "error": ""}
}

// mochi.user.export.start(passphrase, event="", wait=0) -> dict: Start building
// the calling user's bundle in the background, and answer its status after
// waiting up to wait seconds for it; refused (409) while a build is under way
func api_user_export_start(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	caller, err := export_caller_get(t, fn)
	if err != nil {
		return sl_error(fn, "%v", err)
	}

	var passphrase, event string
	wait := 0
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "passphrase", &passphrase, "event?", &event, "wait?", &wait); err != nil {
		return sl_error(fn, "%v", err)
	}
	if passphrase == "" {
		return sl_error(fn, "passphrase required")
	}
	wait = max(0, min(wait, export_wait_maximum))

	job, claimed := export_claim(caller.user.UID, caller.app, event)
	if !claimed {
		return sl_error(fn, "%v", export_building)
	}
	// Counted before the build starts, so one that ends at once is still seen
	// to have a caller waiting for it.
	if wait > 0 {
		export_jobs_lock.Lock()
		job.waiting++
		export_jobs_lock.Unlock()
	}
	go export_run(job, caller, passphrase)

	if wait > 0 {
		timer := time.NewTimer(time.Duration(wait) * time.Second)
		select {
		case <-job.done:
		case <-timer.C:
		case <-starlark_context(t).Done():
		}
		timer.Stop()
		// Stopping waiting and reading the job are one step, so a build that
		// ends just then either still sees this caller waiting, and queues no
		// notice of the outcome answered here, or finds it gone and queues
		// one for a start that answered "building".
		export_jobs_lock.Lock()
		job.waiting--
		export_unwaited()
		state, reason := export_standing(caller.user.UID, caller.app)
		export_jobs_lock.Unlock()
		return sl_encode(export_answer(caller.user.UID, caller.app, state, reason)), nil
	}

	return sl_encode(export_status(caller.user.UID, caller.app)), nil
}

// export_unwaited runs as a start stops waiting for its build, under
// export_jobs_lock; a test puts a build's end there.
var export_unwaited = func() {}

// mochi.user.export.status() -> dict: How the calling user's export stands:
// state "building", "ready" (file names the bundle), "failed" (error says why)
// or "none"
func api_user_export_status(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	caller, err := export_caller_get(t, fn)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if err := sl.UnpackArgs(fn.Name(), args, kwargs); err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(export_status(caller.user.UID, caller.app)), nil
}

// user_export builds the bundle under users/<uid>/export/, then zips it into
// the calling app's files directory under mochi-export/ and returns the
// app-relative path for a.write.file.
func user_export(uid, app, passphrase, host string) (string, error) {
	if passphrase == "" {
		return "", fmt.Errorf("passphrase required")
	}

	root := filepath.Join(data_dir, "users", uid)
	export_cleanup_orphans(uid, app)
	udb := db_open("db/users.db")

	// Primary (person-class) entity signs the manifest and names the
	// bundle. Every user has exactly one at signup.
	var primary Entity
	if !udb.scan(&primary, "select * from entities where user=? and class='person' limit 1", uid) {
		return "", fmt.Errorf("no primary entity for user")
	}

	stamp := time.Unix(now(), 0).UTC()
	bundle := fmt.Sprintf("mochi-export-%s-%s-%s", stamp.Format("20060102-150405"), primary.Fingerprint, export_suffix())
	staging := filepath.Join(root, "export", "staging")
	tree := filepath.Join(staging, bundle)
	if err := storage_make(tree, 0o700); err != nil {
		return "", fmt.Errorf("create staging: %w", err)
	}
	// Remove only this export's own tree (its name carries a random
	// suffix), never the shared staging directory — a concurrent export
	// for the same user has its own tree under staging/ and must not be
	// wiped. Empty staging/ is reaped by export_cleanup_orphans.
	defer os.RemoveAll(tree)

	// Wholesale per-user data: top-level user.db, then every app/entity
	// subtree. The walk is opaque to what an app stores there.
	secrets := export_secrets{}
	if file_exists(filepath.Join(root, "user.db")) {
		if _, err := snapshot_copy_db(filepath.Join(root, "user.db"), filepath.Join(tree, "user.db")); err != nil {
			return "", fmt.Errorf("copy user.db: %w", err)
		}
		// Lift the connected-account credentials out of the staged copy and into
		// secrets.age. Done on the copy, never the live database.
		staged, _, reused := db_open_work(filepath.Join("users", uid, "export", "staging", bundle, "user.db"))
		if staged == nil {
			return "", fmt.Errorf("open the copy of user.db")
		}
		var err error
		if secrets.Accounts, err = export_accounts_extract(staged); err == nil {
			secrets.Keys, err = export_keys_extract(staged)
		}
		if err != nil {
			db_discard(staged, reused)
			return "", fmt.Errorf("take the credentials and keys out of the copy of user.db: %w", err)
		}
		// The blanking sits in the copy's log until its last connection
		// closes, and the old values stay in freed space until the file is
		// rewritten: rewrite it, and close it, before the tree is read.
		err = staged.exec_e("vacuum")
		db_discard(staged, reused)
		if err != nil {
			return "", fmt.Errorf("rewrite the copy of user.db: %w", err)
		}
	}
	// What is the user's on the other networks - their client interfaces'
	// filters, push subscriptions and the ids their clients were given, their
	// XMPP accounts' rosters and rooms - goes with the user, for a restore to
	// put back. Its push secrets go in secrets.age, lifted from the copy as
	// user.db's credentials are.
	if file_exists(filepath.Join(root, "networks.db")) {
		if _, err := snapshot_copy_db(filepath.Join(root, "networks.db"), filepath.Join(tree, "networks.db")); err != nil {
			return "", fmt.Errorf("copy networks.db: %w", err)
		}
		staged, _, reused := db_open_work(filepath.Join("users", uid, "export", "staging", bundle, "networks.db"))
		if staged == nil {
			return "", fmt.Errorf("open the copy of networks.db")
		}
		if err := export_networks_extract(staged, &secrets); err != nil {
			db_discard(staged, reused)
			return "", fmt.Errorf("take the push secrets out of the copy of networks.db: %w", err)
		}
		err := staged.exec_e("vacuum")
		db_discard(staged, reused)
		if err != nil {
			return "", fmt.Errorf("rewrite the copy of networks.db: %w", err)
		}
	}
	entries, err := os.ReadDir(root)
	if err != nil && !os.IsNotExist(err) {
		return "", fmt.Errorf("read user directory: %w", err)
	}
	for _, e := range entries {
		name := e.Name()
		if !e.IsDir() || name == "export" || name == "restore" {
			continue
		}
		if err := export_copy_subtree(filepath.Join(root, name), filepath.Join(tree, name)); err != nil {
			return "", err
		}
	}

	// Core-DB rows scoped to this user, extracted to JSON.
	if err := export_account_json(udb, uid, &primary, filepath.Join(tree, "user.json")); err != nil {
		return "", err
	}
	if err := export_schedule_json(uid, filepath.Join(tree, "schedule.json")); err != nil {
		return "", err
	}
	if err := export_linked_json(udb, uid, filepath.Join(tree, "linked.json")); err != nil {
		return "", err
	}
	if err := export_handles_json(uid, filepath.Join(tree, "handles.json")); err != nil {
		return "", err
	}

	if err := export_keys_age(udb, uid, passphrase, filepath.Join(tree, "keys.age")); err != nil {
		return "", err
	}
	if err := export_secrets_age(udb, uid, passphrase, filepath.Join(tree, "secrets.age"), secrets); err != nil {
		return "", err
	}

	// Manifest: hash every staged file, then sign the lot with the
	// primary entity key.
	manifest := export_manifest{
		Version:     export_manifest_version,
		Source:      export_source_server(host),
		Exported:    stamp.Format(time.RFC3339),
		Fingerprint: primary.Fingerprint,
		Files:       map[string]export_file{},
	}
	if err := filepath.WalkDir(tree, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		hash, bytes, herr := export_hash(path)
		if herr != nil {
			return herr
		}
		rel, _ := filepath.Rel(tree, path)
		manifest.Files[filepath.ToSlash(rel)] = export_file{Hash: hash, Bytes: bytes}
		return nil
	}); err != nil {
		return "", fmt.Errorf("hash bundle: %w", err)
	}

	payload, err := json.Marshal(manifest)
	if err != nil {
		return "", err
	}
	signature := entity_sign(primary.ID, string(payload))
	if signature == "" {
		return "", fmt.Errorf("sign manifest: empty signature")
	}
	manifest.Signature = signature
	final, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", err
	}
	if err := os.WriteFile(filepath.Join(tree, "manifest.json"), final, 0o600); err != nil {
		return "", err
	}

	relative := filepath.ToSlash(filepath.Join("mochi-export", bundle+".zip"))
	zip_path := filepath.Join(root, app, "files", filepath.FromSlash(relative))
	if err := storage_make(filepath.Dir(zip_path), 0o700); err != nil {
		return "", fmt.Errorf("create download directory: %w", err)
	}
	// Written under another name and renamed when whole: the status reports
	// any bundle in this directory as ready, so a half-written one left by a
	// restart must never carry the bundle's name.
	partial := zip_path + ".partial"
	if err := export_zip(tree, bundle, partial, stamp); err != nil {
		_ = os.Remove(partial)
		return "", fmt.Errorf("zip bundle: %w", err)
	}
	if err := os.Rename(partial, zip_path); err != nil {
		_ = os.Remove(partial)
		return "", fmt.Errorf("zip bundle: %w", err)
	}
	return relative, nil
}

// export_copy_subtree mirrors src, one app's directory in the user's, into
// dst. Where databases live (database_user_directory: the app's directory and
// its db/), *.db files are snapshot-copied (online backup, safe against
// concurrent writers) and their sidecars and snapshot siblings left out, the
// copy being a self-contained database. Everywhere else - every files tree -
// each file is copied byte for byte under its own name, whatever it ends in:
// an attachment called Thumbs.db is the user's file, not a database. Generated
// thumbnails are skipped.
func export_copy_subtree(src, dst string) error {
	user := filepath.Dir(src)
	return filepath.WalkDir(src, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(src, path)
		target := filepath.Join(dst, rel)
		if d.IsDir() {
			// Generated thumbnails are a cache, never user content. The
			// mochi-export staging area holds prior bundles — never recurse
			// into it.
			if filepath.Base(filepath.Dir(path)) == "files" && (d.Name() == "thumbnails" || d.Name() == "mochi-export") {
				return filepath.SkipDir
			}
			return storage_make(target, 0o700)
		}
		name := d.Name()
		directory, _ := filepath.Rel(user, filepath.Dir(path))
		if database_user_directory(directory) {
			if database_sidecar(name) || strings.HasSuffix(name, ".db.snap") || strings.HasSuffix(name, ".db.backup") ||
				strings.HasSuffix(name, ".db.snap.tmp") || strings.HasSuffix(name, ".db.backup.tmp") {
				return nil
			}
			if strings.HasSuffix(name, ".db") {
				if err := storage_make(filepath.Dir(target), 0o700); err != nil {
					return err
				}
				_, err := snapshot_copy_db(path, target)
				return err
			}
		}
		return export_copy_file(path, target)
	})
}

func export_copy_file(src, dst string) error {
	if err := storage_make(filepath.Dir(dst), 0o700); err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

func export_hash(path string) (string, int64, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", 0, err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), n, nil
}

// export_account_json writes the user's core users.db row and entity
// records to user.json. Credentials are never included.
func export_account_json(udb *DB, uid string, primary *Entity, path string) error {
	account := export_account{UID: uid, Username: primary.User, Entities: []export_entity{}}
	if row, _ := udb.row("select username, role, methods, disabled, status from users where uid=?", uid); row != nil {
		account.Username, _ = row["username"].(string)
		account.Role, _ = row["role"].(string)
		account.Methods, _ = row["methods"].(string)
		account.Disabled, _ = row["disabled"].(string)
		account.Status, _ = row["status"].(string)
	}
	if row, _ := udb.row("select count(*) as count from credentials where user=?", uid); row != nil {
		account.Passkeys = as_int64(row["count"]) > 0
	}
	var entities []Entity
	if err := udb.scans(&entities, "select * from entities where user=?", uid); err != nil {
		return fmt.Errorf("read entities: %w", err)
	}
	for _, e := range entities {
		account.Entities = append(account.Entities, export_entity{
			ID: e.ID, Fingerprint: e.Fingerprint, Parent: e.Parent,
			Class: e.Class, Name: e.Name, Privacy: e.Privacy, Data: e.Data,
		})
	}
	return export_write_json(path, account)
}

// export_schedule_json writes the user's durable scheduled events.
func export_schedule_json(uid, path string) error {
	db := db_open("db/schedule.db")
	rows, err := db.rows("select app, due, event, data, interval, created from schedule where user=?", uid)
	if err != nil {
		return fmt.Errorf("read schedule: %w", err)
	}
	out := []export_schedule{}
	for _, r := range rows {
		out = append(out, export_schedule{
			App:      as_string(r["app"]),
			Due:      as_int64(r["due"]),
			Event:    as_string(r["event"]),
			Data:     as_string(r["data"]),
			Interval: as_int64(r["interval"]),
			Created:  as_int64(r["created"]),
		})
	}
	return export_write_json(path, out)
}

// export_linked_json writes references (no credentials) to the user's
// linked OAuth services.
func export_linked_json(udb *DB, uid, path string) error {
	rows, err := udb.rows("select provider, email, name, created from oauth where user=?", uid)
	if err != nil {
		// oauth table absent on a never-linked server: empty list.
		return export_write_json(path, []export_link{})
	}
	out := []export_link{}
	for _, r := range rows {
		identifier := as_string(r["email"])
		if identifier == "" {
			identifier = as_string(r["name"])
		}
		out = append(out, export_link{
			Service:    as_string(r["provider"]),
			Identifier: identifier,
			Linked:     as_int64(r["created"]),
		})
	}
	return export_write_json(path, out)
}

// export_handles_json writes the handles the user holds, so a restore onto a
// server serving the same domain reserves them again (restore_handles).
func export_handles_json(uid, path string) error {
	out := []export_handle{}
	for _, h := range handles_user(uid) {
		out = append(out, export_handle{Domain: h.Domain, Name: h.Name, Parent: h.Parent, Kind: h.Kind, Created: h.Created})
	}
	return export_write_json(path, out)
}

// export_keys_age writes the user's entity private keys to keys.age,
// passphrase-encrypted with age (scrypt). Contents: a JSON map of
// entity id -> base58 private key.
func export_keys_age(udb *DB, uid, passphrase, path string) error {
	var entities []Entity
	if err := udb.scans(&entities, "select * from entities where user=?", uid); err != nil {
		return fmt.Errorf("read entity keys: %w", err)
	}
	keys := map[string]string{}
	for _, e := range entities {
		keys[e.ID] = e.Private
	}
	plain, err := json.Marshal(keys)
	if err != nil {
		return err
	}
	return export_encrypt(passphrase, path, plain)
}

// export_encrypt writes plain to path under the passphrase with age (scrypt),
// at export_work_factor.
func export_encrypt(passphrase, path string, plain []byte) error {
	recipient, err := age.NewScryptRecipient(passphrase)
	if err != nil {
		return fmt.Errorf("passphrase recipient: %w", err)
	}
	recipient.SetWorkFactor(export_work_factor)
	out, err := os.OpenFile(path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()
	w, err := age.Encrypt(out, recipient)
	if err != nil {
		return err
	}
	if _, err := w.Write(plain); err != nil {
		w.Close()
		return err
	}
	if err := w.Close(); err != nil {
		return err
	}
	return out.Close()
}

// export_accounts_extract reads every accounts row's data blob from the staged
// user.db and blanks the column there, so the plain copy in the bundle carries
// no credentials. Returns what was taken, for secrets.age; the error is a copy
// that could not be read through, whose credentials are still in it.
func export_accounts_extract(staged *DB) ([]export_account_secret, error) {
	out := []export_account_secret{}
	if staged == nil {
		return out, nil
	}
	rows, err := staged.rows("select id, data from accounts where data!=''")
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		out = append(out, export_account_secret{Id: as_string(r["id"]), Data: as_string(r["data"])})
	}
	return out, staged.exec_e("update accounts set data=''")
}

// export_keys_extract reads every hosted account key's private half from the
// staged user.db and blanks it there, for secrets.age. A bundle from a server
// without the table has none. A key kept for a tombstone this server owes
// (plc_owe) is under the identity rather than an account, and is this server's
// to use, not the next one's: it goes from the copy.
func export_keys_extract(staged *DB) ([]export_key_secret, error) {
	out := []export_key_secret{}
	if staged == nil {
		return out, nil
	}
	if present, err := staged.exists("select 1 from sqlite_master where type='table' and name='keys'"); !present {
		return out, err
	}
	if err := staged.exec_e("delete from keys where account like 'did:%'"); err != nil {
		return nil, err
	}
	rows, err := staged.rows("select account, kind, private from keys where private!=''")
	if err != nil {
		return nil, err
	}
	for _, r := range rows {
		out = append(out, export_key_secret{Account: as_string(r["account"]), Kind: as_string(r["kind"]), Private: as_string(r["private"])})
	}
	return out, staged.exec_e("update keys set private=''")
}

// export_networks_extract lifts the push secrets out of the staged copy of
// networks.db into secrets, blanking them there: each subscription's Web Push
// auth and key, each pusher's key and body, each push registration's options,
// keyed by the rows' primary keys. A pusher's key is part of its primary key,
// so it is replaced by a placeholder unique to the row rather than blanked. A
// copy from before a table was laid has none of its rows.
func export_networks_extract(staged *DB, secrets *export_secrets) error {
	present := func(table string) bool {
		found, _ := staged.exists("select 1 from sqlite_master where type='table' and name=?", table)
		return found
	}
	secrets.Subscriptions = []export_subscription_secret{}
	secrets.Pushers = []export_pusher_secret{}
	secrets.Pushes = []export_push_secret{}
	if present("subscriptions") {
		rows, err := staged.rows("select token, auth, key from subscriptions")
		if err != nil {
			return err
		}
		for _, r := range rows {
			secrets.Subscriptions = append(secrets.Subscriptions, export_subscription_secret{Token: as_string(r["token"]), Auth: as_string(r["auth"]), Key: as_string(r["key"])})
		}
		if err := staged.exec_e("update subscriptions set auth='', key=''"); err != nil {
			return err
		}
	}
	if present("pushers") {
		rows, err := staged.rows("select app, key, user, body from pushers")
		if err != nil {
			return err
		}
		for _, r := range rows {
			pusher := export_pusher_secret{App: as_string(r["app"]), User: as_string(r["user"]), Placeholder: "removed-" + uid(), Key: as_string(r["key"]), Body: as_string(r["body"])}
			if err := staged.exec_e("update pushers set key=?, body='' where app=? and key=? and user=?", pusher.Placeholder, pusher.App, pusher.Key, pusher.User); err != nil {
				return err
			}
			secrets.Pushers = append(secrets.Pushers, pusher)
		}
	}
	if present("pushes") {
		rows, err := staged.rows("select account, service, node, options from pushes")
		if err != nil {
			return err
		}
		for _, r := range rows {
			secrets.Pushes = append(secrets.Pushes, export_push_secret{Account: as_string(r["account"]), Service: as_string(r["service"]), Node: as_string(r["node"]), Options: as_string(r["options"])})
		}
		if err := staged.exec_e("update pushes set options=''"); err != nil {
			return err
		}
	}
	return nil
}

// export_secrets_age writes the restorable credentials (authenticator secret,
// recovery-code hashes, and what the caller lifted from the copies of user.db
// and networks.db) to secrets.age, passphrase-encrypted with age. Always
// written, even when empty, so restore is uniform.
func export_secrets_age(udb *DB, uid, passphrase, path string, secrets export_secrets) error {
	secrets.Recovery = []export_recovery{}
	if row, _ := udb.row("select secret, verified, created from totp where user=?", uid); row != nil {
		if secret := as_string(row["secret"]); secret != "" {
			secrets.Totp = &export_totp{
				Secret:   secret,
				Verified: as_int64(row["verified"]),
				Created:  as_int64(row["created"]),
			}
		}
	}
	if rows, _ := udb.rows("select hash, created from recovery where user=?", uid); rows != nil {
		for _, r := range rows {
			secrets.Recovery = append(secrets.Recovery, export_recovery{
				Hash:    as_string(r["hash"]),
				Created: as_int64(r["created"]),
			})
		}
	}

	plain, err := json.Marshal(secrets)
	if err != nil {
		return err
	}
	return export_encrypt(passphrase, path, plain)
}

func export_write_json(path string, value any) error {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o600)
}

// export_zip writes the staged tree into a .zip whose top-level entry
// is the bundle directory. DBs and JSON deflate well; already-compressed
// media under */files/ is stored. Entries are sorted with a fixed
// timestamp for reproducible output.
func export_zip(tree, bundle, zip_path string, stamp time.Time) error {
	var files []string
	if err := filepath.WalkDir(tree, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		files = append(files, path)
		return nil
	}); err != nil {
		return err
	}
	sort.Strings(files)

	out, err := os.OpenFile(zip_path, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()
	zw := zip.NewWriter(out)

	for _, path := range files {
		rel, _ := filepath.Rel(tree, path)
		header := &zip.FileHeader{
			Name:     bundle + "/" + filepath.ToSlash(rel),
			Method:   zip.Deflate,
			Modified: stamp,
		}
		if export_store_uncompressed(rel) {
			header.Method = zip.Store
		}
		header.SetMode(0o600)
		w, err := zw.CreateHeader(header)
		if err != nil {
			zw.Close()
			return err
		}
		in, err := os.Open(path)
		if err != nil {
			zw.Close()
			return err
		}
		if _, err := io.Copy(w, in); err != nil {
			in.Close()
			zw.Close()
			return err
		}
		in.Close()
	}
	if err := zw.Close(); err != nil {
		return err
	}
	return out.Close()
}

// export_store_uncompressed reports whether a bundle-relative path is
// already-compressed media that gains nothing from deflate. DBs and
// JSON always deflate; attachment payloads under */files/ are stored.
func export_store_uncompressed(rel string) bool {
	if strings.HasSuffix(rel, ".db") || strings.HasSuffix(rel, ".json") {
		return false
	}
	return strings.Contains(filepath.ToSlash(rel), "/files/")
}

// export_source_server returns this server's public https URL for the manifest.
// Prefers the domain the user actually reached, so a multi-domain server
// records the right one; else the first configured domain, the email-from
// domain, or "".
func export_source_server(host string) string {
	db := db_open("db/domains.db")

	// Strip any port and match the request host against the configured
	// domains. Only a domain this server actually serves is trusted, so a
	// spoofed Host header cannot inject an arbitrary value.
	host = strings.ToLower(strings.TrimSpace(host))
	if colon := strings.IndexByte(host, ':'); colon >= 0 {
		host = host[:colon]
	}
	if host != "" {
		if row, _ := db.row("select domain from domains where domain=?", host); row != nil {
			return "https://" + host
		}
	}

	if row, _ := db.row("select domain from domains order by domain limit 1"); row != nil {
		if domain := as_string(row["domain"]); domain != "" {
			return "https://" + domain
		}
	}
	// Deliberately not setting_effective: the registered email_from default
	// (mochi-server@localhost) would fabricate https://localhost here; only
	// an explicitly configured address yields a usable public domain.
	if from := setting_get("email_from", ""); strings.Contains(from, "@") {
		return "https://" + from[strings.LastIndex(from, "@")+1:]
	}
	return ""
}

// as_string and as_int64 coerce a database row value (the driver yields
// int64 for integer columns, string for text) into a concrete type.
func as_string(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case []byte:
		return string(t)
	}
	return ""
}

func as_int64(v any) int64 {
	switch t := v.(type) {
	case int64:
		return t
	case int:
		return int64(t)
	case float64:
		return int64(t)
	}
	return 0
}

// export_cleanup_orphans removes staging trees older than an hour, left by a
// crash (no build of the user's is running when it is called), and finished
// bundles past export_lifetime, downloaded or not. Piggybacks on the next
// export rather than a periodic per-user sweep.
func export_cleanup_orphans(uid, app string) {
	for dir, cutoff := range map[string]int64{
		filepath.Join(data_dir, "users", uid, "export"):                     now() - 3600,
		filepath.Join(data_dir, "users", uid, app, "files", "mochi-export"): now() - export_lifetime,
	} {
		entries, err := os.ReadDir(dir)
		if err != nil {
			continue
		}
		for _, e := range entries {
			stat, err := e.Info()
			if err != nil {
				continue
			}
			if stat.ModTime().Unix() < cutoff {
				_ = os.RemoveAll(filepath.Join(dir, e.Name()))
			}
		}
	}
}

// export_suffix is a short random tail so repeated exports within the
// same second don't collide on the bundle name.
func export_suffix() string {
	buf := make([]byte, 3)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}

// export_manifest_signed_by verifies a manifest's signature against the
// public key of the given entity id (the id is the base58 ed25519 public
// key). Used by restore.
func export_manifest_signed_by(m export_manifest, entity string) bool {
	signature := m.Signature
	if signature == "" {
		return false
	}
	m.Signature = ""
	payload, err := json.Marshal(m)
	if err != nil {
		return false
	}
	public := base58_decode(entity, "")
	if len(public) != ed25519.PublicKeySize {
		return false
	}
	return ed25519.Verify(ed25519.PublicKey(public), payload, base58_decode(signature, ""))
}
