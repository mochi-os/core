// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Decryption in core (the federation plan, phase 27): one encryption device
// for each of the user's Matrix and XMPP accounts, held here. An encrypted
// message is decrypted as it arrives and handed to the apps as the message it
// carries; what an app sends to an encrypted conversation is encrypted. The
// apps see plaintext conversations and never a key.
//
// Matrix: Olm and Megolm through mautrix-go's crypto package. A hosted
// account's device is one of the engine's own key store (keyring.go), its
// requests answered in process; a linked account's is the device of the
// session core signs in, its requests sent to the account's server. Its
// store is the user's encryption.db. OMEMO is omemo.go's.

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/matrix-org/gomatrixserverlib/spec"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/crypto/backup"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/crypto/signatures"
	"maunium.net/go/mautrix/crypto/ssss"
	"maunium.net/go/mautrix/crypto/verificationhelper"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// An encryption_matrix is the device of one of a user's Matrix accounts.
type encryption_matrix struct {
	user    *User
	account string
	address string
	device  string
	hosted  *matrix_hosted
	linked  *linked
	client  *mautrix.Client
	machine *crypto.OlmMachine
	rooms   *encryption_rooms
	syncer  *mautrix.DefaultSyncer
	helper  *verificationhelper.VerificationHelper

	// lock holds the device while it takes what was sent to it, so a hosted
	// device's deliveries are read once. Every sync the machine processes
	// (ProcessSyncResponse, through the syncer) is processed under it, by
	// poll and sync, and the machine saves its account there unguarded:
	// after taking an Olm session's first message, and in sharing new
	// one-time keys. So what else saves the account holds it too
	// (backup_version_set).
	lock sync.Mutex
	// replaying is set, under lock, while a backlog is handed to the machine
	// (missed, process).
	replaying bool
	// versioning holds the version of the account's key backup the machine
	// keeps in a field of its own, unguarded: a restore and a recovery set
	// it on an app's action while the backup of new room keys reads it on
	// another (backup_version).
	versioning sync.Mutex
	// The verifications under way, as the apps are shown them, and those in
	// rooms this device takes part in: one it asked for or accepted. guard
	// holds a verification's fields while one is changed or read: the
	// library's callbacks change them on the step worker and the sync's
	// goroutine, and an app's action on its own.
	verifying sync.Map
	taking    sync.Map
	guard     sync.Mutex
	// news are the changes to the verifications the apps are yet to be told,
	// in the order they came, those they did not take among them, and
	// heralding whether they are being told (announce).
	herald    sync.Mutex
	news      []encryption_verification
	heralding bool
	// The other side's MAC in a room's verification, held until the user
	// confirms the emoji, and the flows confirmed. The library's confirm,
	// taken after the MAC came, checks the other person's master key
	// against this account's own and fails; the MAC taken after the
	// confirm checks it against the key the MAC names.
	held      sync.Map
	confirmed sync.Map
	// The steps of verifications in rooms and the user's own, taken one at
	// a time in the order they came, away from what read them: a hosted
	// room's events are read with the room held, and answering a step sends
	// to it; and a step of the user's finishes before the other side's
	// answer to it is taken.
	steps   chan func(context.Context)
	stepped sync.Mutex
	ended   bool
	// pending holds the events that waited for a session's key while one
	// reading of them (reread) reads, tells and lets them go, so each is
	// told once: a restore's keys each start one, and its retry another of
	// each session. Striped by session (pending_lock), so one
	// session's reading, which may ask the network for a sender's device,
	// holds up no other's.
	pending [16]sync.Mutex
}

// pending_lock is the hold on a session's waiting events (pending), one of
// a few the device's sessions share.
func (d *encryption_matrix) pending_lock(session id.SessionID) *sync.Mutex {
	hash := fnv.New32a()
	hash.Write([]byte(session))
	return &d.pending[hash.Sum32()%uint32(len(d.pending))]
}

var (
	encryption_lock     sync.Mutex
	encryption_matrices = map[string]*encryption_matrix{}
	encryption_stores   = map[string]*dbutil.Database{}
	// encryption_failures are the linked accounts' devices whose opening
	// failed lately, by user and account, answered from here until the
	// failure's time is up rather than asked of the account's server again
	// by every request that wants the device.
	encryption_failures = map[string]encryption_failure{}
	// encryption_retrying are the linked accounts whose device an opening
	// begun by encryption_matrix_retry is opening, by user and account.
	encryption_retrying = map[string]bool{}
	// encryption_openings cancel the devices' openings under way, by user
	// and account, for an account going (encryption_forget).
	encryption_openings = map[string]context.CancelFunc{}
	// encryption_forgotten are the accounts gone, by user and account, whose
	// devices are not opened again; an account's id is never another's.
	encryption_forgotten = map[string]bool{}
	// encryption_running counts the devices' work under way away from what
	// asked for it.
	encryption_running sync.WaitGroup
)

// encryption_backlog_maximum bounds what an account's backlog holds of the
// messages and device changes its closed device missed, in bytes. What a
// sync brings past it while the device stays closed is lost.
const encryption_backlog_maximum = 1 << 20

// An encryption_failure is a device's opening that failed, and until when it
// is answered so.
type encryption_failure struct {
	err   error
	until int64
}

// encryption_gone is the opening of a device of an account that went.
var encryption_gone = errors.New("the account is gone")

// encryption_gone_of says whether an account, by user and account, went.
func encryption_gone_of(key string) bool {
	encryption_lock.Lock()
	defer encryption_lock.Unlock()
	return encryption_forgotten[key]
}

// encryption_opening_deadline bounds the opening of a device, whose requests
// to a linked account's server each wait for its answer and for the
// account's budget there.
var encryption_opening_deadline = 2 * time.Minute

// encryption_failure_seconds is how long a linked account's device that
// failed to open is answered as failed.
const encryption_failure_seconds = 60

// encryption_log is where the crypto library's warnings go: core's log.
type encryption_log struct{}

func (encryption_log) Write(p []byte) (int, error) {
	var line struct {
		Message string `json:"message"`
		Error   string `json:"error"`
	}
	json.Unmarshal(p, &line)
	// Each of the library's messages its own, so one repeating does not
	// hide the others.
	debug("Encryption: "+strings.ReplaceAll(line.Message, "%", "%%")+" %s", line.Error)
	return len(p), nil
}

var encryption_logger = zerolog.New(encryption_log{}).Level(zerolog.WarnLevel)

// encryption_store is the user's encryption database, where each of their
// accounts' devices keeps its keys and sessions.
func encryption_store(user *User) (*dbutil.Database, error) {
	encryption_lock.Lock()
	defer encryption_lock.Unlock()
	if store := encryption_stores[user.UID]; store != nil {
		return store, nil
	}
	db := encryption_database(user)
	if db == nil {
		return nil, fmt.Errorf("the encryption database cannot be opened")
	}
	// A removed user's handle (db_absent) refuses every connection; a store
	// built on it would be cached for the uid and fail for as long as the
	// process runs, even should the uid come back.
	if db.absent {
		return nil, error_user_absent
	}
	store, err := dbutil.NewWithDB(db.internal.DB, "sqlite3")
	if err != nil {
		return nil, err
	}
	encryption_stores[user.UID] = store
	return store, nil
}

// encryption_database is the user's encryption database as core's own,
// brought to its current version (encryption_steps): the Matrix devices, the
// events waiting for their keys, what the devices missed while closed, the
// rooms found encrypted and the keys of files sent encrypted here, and the
// OMEMO devices' (omemo.go). The crypto library's own are its to make.
func encryption_database(user *User) *DB {
	path := fmt.Sprintf("users/%s/encryption.db", user.UID)
	db := db_open(path)
	db_upgrade_file(db, path, encryption_steps)
	return db
}

// encryption_steps are encryption.db's versioned steps (db_upgrade_file).
var encryption_steps = []func(*DB) error{encryption_upgrade_1, encryption_upgrade_2, encryption_upgrade_3, encryption_upgrade_4}

// encryption_upgrade_1 lays encryption.db's own tables as they were when it
// gained a version.
func encryption_upgrade_1(db *DB) error {
	db.exec("create table if not exists devices (account text not null primary key, device text not null, since text not null default '', created integer not null)")
	db.exec("create table if not exists pending (account text not null, room text not null, session text not null, event text not null, created integer not null)")
	db.exec("create index if not exists pending_session on pending(account, room, session)")
	db.exec("create table if not exists files (account text not null, url text not null, file text not null, created integer not null, primary key (account, url))")
	omemo_tables(db)
	return nil
}

// encryption_upgrade_2 gives each event waiting for its key its id, one row
// an event, so an event that waits again is not kept twice and its row goes
// only once it is read; binds the key of a file to the event that carried
// it, by the event's id ("" where it is bound to none: the user's own upload
// until its message is sent, and the keys kept before this step); keeps the
// rooms each account found encrypted, whose encryption cannot be turned off;
// and lays the backlog of what each account's device missed while it could
// not be opened (encryption_miss).
func encryption_upgrade_2(db *DB) error {
	column := func(table string, name string) (bool, error) {
		return db.exists("select 1 from pragma_table_info(?) where name=?", table, name)
	}
	table := func(name string) (bool, error) {
		return db.exists("select 1 from sqlite_master where type='table' and name=?", name)
	}
	found, err := column("pending", "id")
	if err != nil {
		return err
	}
	if !found {
		if err := db.exec_e("alter table pending add column id text not null default ''"); err != nil {
			return err
		}
	}
	for _, statement := range []string{
		"update pending set id=coalesce(json_extract(event, '$.event_id'), '') where id=''",
		// An event without an id is never handed to the apps once read.
		"delete from pending where id=''",
		"delete from pending where rowid not in (select max(rowid) from pending group by account, room, id)",
		"create unique index if not exists pending_event on pending(account, room, id)",
	} {
		if err := db.exec_e(statement); err != nil {
			return err
		}
	}
	// files' key becomes (account, url, event): the table is laid again,
	// its rows copied from the one before, which is put aside under another
	// name first so a step cut short is finished when tried again.
	bound, err := column("files", "event")
	if err != nil {
		return err
	}
	former, err := table("former")
	if err != nil {
		return err
	}
	if !bound && !former {
		if err := db.exec_e("alter table files rename to former"); err != nil {
			return err
		}
		former = true
	}
	if former {
		for _, statement := range []string{
			"create table if not exists files (account text not null, url text not null, event text not null default '', file text not null, created integer not null, primary key (account, url, event))",
			"insert or ignore into files (account, url, event, file, created) select account, url, '', file, created from former",
			"drop table former",
		} {
			if err := db.exec_e(statement); err != nil {
				return err
			}
		}
	}
	for _, statement := range []string{
		"create table if not exists rooms (account text not null, room text not null, content text not null, created integer not null, primary key (account, room))",
		"create table if not exists backlog (account text not null, event text not null default '', person text not null default '', created integer not null)",
		"create index if not exists backlog_account on backlog(account)",
	} {
		if err := db.exec_e(statement); err != nil {
			return err
		}
	}
	return nil
}

// encryption_upgrade_3 keys each OMEMO identity by its key as well as its
// device, so a device that presents another key is another identity, on
// which the user has said nothing, and the user's word on the key it had
// stays; and binds each message an OMEMO device read to the id of the
// message it came as, so what was read is given again only for that
// message. What was read before this step is bound to none and goes.
func encryption_upgrade_3(db *DB) error {
	keyed, err := db.exists("select 1 from pragma_table_info('identities') where name='key' and pk>0")
	if err != nil {
		return err
	}
	// The table is laid again, its rows copied from the one before, which is
	// put aside under another name first so a step cut short is finished
	// when tried again.
	former, err := db.exists("select 1 from sqlite_master where type='table' and name='former'")
	if err != nil {
		return err
	}
	if !keyed && !former {
		if err := db.exec_e("alter table identities rename to former"); err != nil {
			return err
		}
		former = true
	}
	if former {
		for _, statement := range []string{
			"create table if not exists identities (account text not null, person text not null, device integer not null, key text not null, trust text not null default '', created integer not null, primary key (account, person, device, key))",
			"insert or ignore into identities (account, person, device, key, trust, created) select account, person, device, key, trust, created from former",
			"drop table former",
		} {
			if err := db.exec_e(statement); err != nil {
				return err
			}
		}
	}
	bound, err := db.exists("select 1 from pragma_table_info('opened') where name='message'")
	if err != nil {
		return err
	}
	if !bound {
		if err := db.exec_e("alter table opened add column message text not null default ''"); err != nil {
			return err
		}
	}
	for _, statement := range []string{
		"delete from opened where message=''",
		"create index if not exists opened_message on opened(account, message)",
		"create index if not exists opened_created on opened(account, created)",
	} {
		if err := db.exec_e(statement); err != nil {
			return err
		}
	}
	return nil
}

// encryption_pickle is the key a device's pickled keys are kept under. It is
// derived from the user's id, so it protects nothing on its own: the
// server's files are the trust boundary, as they are for the user's other
// keys. encryption.db is not in a user's export, and a copy of the server's
// files already holds the entity and account private keys in plaintext, so a
// copy of encryption.db is never safe to hand around.
func encryption_pickle(user *User) []byte {
	sum := sha256.Sum256([]byte("mochi encryption " + user.UID))
	return sum[:]
}

// encryption_matrix_of is the device of a user's Matrix account, opened the
// first time: made on the account's server, its keys uploaded.
func encryption_matrix_of(user *User, account string) (*encryption_matrix, error) {
	key := user.UID + "|" + account
	if d, err := encryption_held(key); d != nil || err != nil {
		return d, err
	}
	// An account's device is opened one opening at a time: two machines
	// would each make and upload keys. No other account's opening waits on
	// this one, whose server may be slow to answer: not another user's, nor
	// another of this user's, whose hosted account's events are read with
	// their room held. The store the user's accounts share is laid under the
	// user's own lock (encryption_open).
	l := lock("encryption " + key)
	l.Lock()
	defer l.Unlock()
	if d, err := encryption_held(key); d != nil || err != nil {
		return d, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), encryption_opening_deadline)
	defer cancel()
	// An account going cancels the opening under way and waits for it, and
	// none begins after (encryption_forget).
	encryption_lock.Lock()
	if encryption_forgotten[key] {
		encryption_lock.Unlock()
		return nil, encryption_gone
	}
	encryption_openings[key] = cancel
	encryption_lock.Unlock()
	d, err := encryption_open(ctx, user, account)
	encryption_lock.Lock()
	delete(encryption_openings, key)
	if err == nil && encryption_forgotten[key] {
		d.end()
		err = encryption_gone
	}
	if err != nil {
		// A hosted account's device is opened here, in process: a failure
		// passes and is tried again at once.
		if d != nil && d.linked != nil && !encryption_forgotten[key] {
			encryption_failures[key] = encryption_failure{err: err, until: now() + encryption_failure_seconds}
		}
		encryption_lock.Unlock()
		return nil, err
	}
	delete(encryption_failures, key)
	encryption_matrices[key] = d
	encryption_lock.Unlock()
	if d.hosted != nil {
		// What was sent to it waited in the key store; the events that came
		// while it could not be opened waited for it (encryption_closed).
		d.poll(ctx)
		d.missed(ctx, "")
	}
	// Every event that waited is read again: its key may have been held all
	// along or come among what was missed, or the apps not have taken it
	// when it was read (received).
	d.retry()
	return d, nil
}

// encryption_matrix_retry is the device of a linked account whose session
// began without it, once it is open. Where it is neither open nor failed
// lately (encryption_failures), it is opened away from the caller, one
// opening at a time, for the caller to take on a later call; so a session
// tries it at most once a sync, and once a failure's time is up.
func encryption_matrix_retry(user *User, account string) *encryption_matrix {
	key := user.UID + "|" + account
	if d, err := encryption_held(key); d != nil || err != nil {
		return d
	}
	encryption_lock.Lock()
	defer encryption_lock.Unlock()
	if encryption_retrying[key] || encryption_forgotten[key] {
		return nil
	}
	encryption_retrying[key] = true
	encryption_running.Go(func() {
		// An opening that panics, as a failed database's must() raises,
		// failed: it is answered so until its time is up, as a failure is.
		guard("encryption opening", func() {
			encryption_lock.Lock()
			if encryption_matrices[key] == nil && !encryption_forgotten[key] {
				encryption_failures[key] = encryption_failure{err: fmt.Errorf("the device's opening failed"), until: now() + encryption_failure_seconds}
			}
			encryption_lock.Unlock()
		}, func() {
			if _, err := encryption_matrix_of(user, account); err != nil {
				debug("Encryption: account %s: device not opened: %v", account, err)
			}
		})
		encryption_lock.Lock()
		delete(encryption_retrying, key)
		encryption_lock.Unlock()
	})
	return nil
}

// encryption_relinked hands the open device of a linked Matrix account
// linked again what the link wrote to the account's row, where the link
// signed in as that device (matrix_link): the device's copy of the account
// would otherwise go on with the token the sign-in ended until refused. A
// device acting as another than the link's keeps its own, and its renewal
// takes nothing of the row either (matrix_adopt): the account's page asks for
// it to be linked again (accounts_matrix_split). One still opening read the
// row before the link, and takes up the new token as its old one is refused
// (matrix_renew).
func encryption_relinked(user *User, account string, data map[string]any) {
	encryption_lock.Lock()
	d := encryption_matrices[user.UID+"|"+account]
	encryption_lock.Unlock()
	if d == nil || d.linked == nil {
		return
	}
	if device, _ := data["device"].(string); device == "" || device != d.device {
		return
	}
	// Only a sign-in at the interface the device has been using: what another
	// server answered is not handed to it.
	if base, _ := data["base"].(string); base == "" || base != d.linked.get("base") {
		return
	}
	d.linked.replace(data)
}

// encryption_miss keeps in the account's backlog what a sync brought a
// linked account's device that could not be opened, for it to take once it
// opens (missed), a restart of the server between: the messages sent to it,
// the room keys among them, which their senders never send again; and whose
// devices changed. A sync that brought neither, and an event of a hosted
// account's read while its device could not be opened (raw nil), still mark
// the device as having missed one with a row holding neither, so it reads
// again what waited for it. The backlog holds encryption_backlog_maximum
// bytes at most; only the account's own sync adds to what it holds.
func encryption_miss(user *User, account string, raw []byte) {
	var brought struct {
		Device struct {
			Events []json.RawMessage `json:"events"`
		} `json:"to_device"`
		Lists struct {
			Changed []string `json:"changed"`
		} `json:"device_lists"`
	}
	json.Unmarshal(raw, &brought)
	// A session that outlived its account's going keeps nothing for it,
	// what it keeps as the account goes going too (encryption_strays).
	db := encryption_database(user)
	if db == nil || encryption_gone_of(user.UID+"|"+account) {
		return
	}
	encryption_keeping(user, account)
	defer encryption_strays(user, account, "backlog")
	failed := func(err error) {
		debug("Encryption: account %s: what its closed device missed not kept: %v", account, err)
	}
	size := db.integer64("select coalesce(sum(length(cast(event as blob))+length(cast(person as blob))), 0) from backlog where account=?", account)
	tx, err := db.internal.Begin()
	if err != nil {
		failed(err)
		return
	}
	defer tx.Rollback()
	for _, e := range brought.Device.Events {
		if size+int64(len(e)) > encryption_backlog_maximum {
			debug("Encryption: account %s: a message to its closed device lost, over %d bytes kept", account, encryption_backlog_maximum)
			continue
		}
		if _, err := tx.Exec("insert into backlog (account, event, created) values (?, ?, ?)", account, string(e), now()); err != nil {
			failed(err)
			return
		}
		size += int64(len(e))
	}
	for _, person := range brought.Lists.Changed {
		if person == "" || size+int64(len(person)) > encryption_backlog_maximum {
			continue
		}
		added, err := tx.Exec("insert into backlog (account, person, created) select ?, ?, ? where not exists (select 1 from backlog where account=? and person=?)", account, person, now(), account, person)
		if err != nil {
			failed(err)
			return
		}
		if n, _ := added.RowsAffected(); n > 0 {
			size += int64(len(person))
		}
	}
	if _, err := tx.Exec("insert into backlog (account, created) select ?, ? where not exists (select 1 from backlog where account=?)", account, now(), account); err != nil {
		failed(err)
		return
	}
	if err := tx.Commit(); err != nil {
		failed(err)
	}
}

// missed hands the device what its account's backlog holds, as the syncs
// brought it while the device could not be opened; its opening then reads
// again every event that waited (encryption_matrix_of). The backlog goes
// once handed over, so a server stopped part way through hands it over
// again.
func (d *encryption_matrix) missed(ctx context.Context, since string) {
	db := encryption_database(d.user)
	if db == nil {
		return
	}
	rows, err := db.rows("select rowid, event, person from backlog where account=? order by rowid", d.account)
	if err != nil || len(rows) == 0 {
		return
	}
	events, changed := []json.RawMessage{}, []string{}
	for _, row := range rows {
		if e := row_string(row, "event"); e != "" {
			events = append(events, json.RawMessage(e))
		}
		if person := row_string(row, "person"); person != "" {
			changed = append(changed, person)
		}
	}
	if len(events) > 0 || len(changed) > 0 {
		var resp mautrix.RespSync
		if json.Unmarshal([]byte(json_encode(map[string]any{"to_device": map[string]any{"events": events}, "device_lists": map[string]any{"changed": changed}})), &resp) == nil {
			func() {
				d.lock.Lock()
				defer d.lock.Unlock()
				d.replaying = true
				defer func() { d.replaying = false }()
				d.syncer.ProcessResponse(ctx, &resp, since)
			}()
		}
	}
	db.exec_bg("encryption backlog", "delete from backlog where account=? and rowid<=?", d.account, row_int(rows[len(rows)-1], "rowid"))
}

// process is the machine's reading of a sync the syncer hands on. A backlog
// handed over (missed) carries no count of the device's one-time keys, which
// the machine would read as none left and publish fifty more for, dropping,
// after a few, the private halves of keys still published: so it is read
// without one, and the next sync tells the count. The caller holds the lock.
func (d *encryption_matrix) process(ctx context.Context, resp *mautrix.RespSync, since string) bool {
	if !d.replaying {
		return d.machine.ProcessSyncResponse(ctx, resp, since)
	}
	d.machine.HandleDeviceLists(ctx, &resp.DeviceLists, since)
	for _, evt := range resp.ToDevice.Events {
		evt.Type.Class = event.ToDeviceEventType
		if evt.Content.ParseRaw(evt.Type) != nil {
			continue
		}
		d.machine.HandleToDeviceEvent(ctx, evt)
	}
	d.machine.MarkOlmHashSavePoint(ctx)
	return true
}

// encryption_held is a device already open, or the failure of its opening
// while that is still answered; neither where it is to be opened.
func encryption_held(key string) (*encryption_matrix, error) {
	encryption_lock.Lock()
	defer encryption_lock.Unlock()
	if d := encryption_matrices[key]; d != nil {
		return d, nil
	}
	if failed, found := encryption_failures[key]; found && now() < failed.until {
		return nil, failed.err
	}
	return nil, nil
}

// encryption_open opens the device of a user's Matrix account: made on the
// account's server where it is new, its keys uploaded. A failure answers the
// device as far as it was made, nil where the account is none.
func encryption_open(ctx context.Context, user *User, account string) (*encryption_matrix, error) {
	row, _ := db_user_brief(user, "user").row("select * from accounts where id=?", account)
	d := &encryption_matrix{user: user, account: account}
	if h := matrix_hosted_of(user, row); h != nil {
		d.hosted, d.address = h, h.address
	} else if l := linked_from(user, row); l != nil && l.kind == "matrix" {
		d.linked, d.address = l, l.get("id")
	} else {
		return nil, fmt.Errorf("not a Matrix account")
	}
	store, err := encryption_store(user)
	if err != nil {
		return d, err
	}
	db := encryption_database(user)
	if found, _ := db.row("select device, since from devices where account=?", account); found != nil {
		d.device = row_string(found, "device")
	}
	switch {
	case d.device != "":
	case d.hosted != nil:
		device, err := keyring_device(d.address, "Mochi")
		if err != nil {
			return d, err
		}
		d.device = device
		if err := db.exec_e("insert or replace into devices (account, device, created) values (?, ?, ?)", account, d.device, now()); err != nil {
			// The key store's device goes too, so an opening tried again
			// leaves none behind.
			if failed := keyring_delete(d.address, d.device); failed != nil {
				warn("Encryption device %s of %s could not be removed after a failed opening: %v", d.device, d.address, failed)
			}
			return d, err
		}
	default:
		d.device = d.linked.get("device")
		if d.device == "" {
			return d, fmt.Errorf("the account's session has no device")
		}
		if err := db.exec_e("insert or replace into devices (account, device, created) values (?, ?, ?)", account, d.device, now()); err != nil {
			return d, err
		}
	}
	base := "https://mochi.invalid"
	if d.linked != nil {
		base = d.linked.get("base")
	}
	client, err := mautrix.NewClient(base, id.UserID(d.address), "")
	if err != nil {
		return d, err
	}
	client.DeviceID = id.DeviceID(d.device)
	// No bound on the whole call: request bounds each attempt, and waits
	// between them for the account's budget.
	client.Client = &http.Client{Transport: &encryption_transport{d: d}}
	client.Log = encryption_logger
	d.client = client

	cryptostore := crypto.NewSQLCryptoStore(store, dbutil.NoopLogger, account, id.DeviceID(d.device), encryption_pickle(user))
	// The store the user's accounts share is laid by one opening at a time;
	// nothing under this lock asks another server. It is let go of however
	// the laying ends, a panic too.
	shared := lock("encryption " + user.UID)
	err = func() error {
		shared.Lock()
		defer shared.Unlock()
		return cryptostore.DB.Upgrade(ctx)
	}()
	if err != nil {
		return d, err
	}
	memory, _ := mautrix.NewMemoryStateStore().(*mautrix.MemoryStateStore)
	d.rooms = &encryption_rooms{MemoryStateStore: memory, d: d}
	client.StateStore = d.rooms
	d.machine = crypto.NewOlmMachine(client, &encryption_logger, cryptostore, d.rooms)
	// Keys go to every device of a room's people the user has not
	// distrusted, as other clients share them.
	d.machine.ShareKeysMinTrust = id.TrustStateUnset
	d.machine.SessionReceived = d.received
	if err := d.machine.Load(ctx); err != nil {
		return d, err
	}
	client.Crypto = &encryption_crypto{d: d}
	d.syncer = mautrix.NewDefaultSyncer()
	d.syncer.ParseEventContent = true
	d.syncer.OnSync(d.process)
	client.Syncer = d.syncer
	d.helper = verificationhelper.NewVerificationHelper(client, d.machine, nil, d, false, false, true)
	if err := d.helper.Init(ctx); err != nil {
		return d, err
	}
	if err := encryption_published(ctx, d); err != nil {
		return d, err
	}
	if err := d.machine.ShareKeys(ctx, -1); err != nil {
		return d, fmt.Errorf("the device's keys were not uploaded: %w", err)
	}
	d.restore(ctx)
	return d, nil
}

// encryption_published makes sure the homeserver still lists the device's
// keys. A device signed out in another client or deleted on the homeserver
// loses its keys there, but keeps its id when the account is linked again
// (matrix_device), and the store still marks its keys shared, so ShareKeys
// would put up nothing and no one could encrypt to it. Where the homeserver
// lists none for the device, or others, the account is marked unshared and
// ShareKeys puts its keys up again. A query that fails changes nothing: the
// next opening asks again.
func encryption_published(ctx context.Context, d *encryption_matrix) error {
	account := d.machine.GetAccount()
	if account == nil || !account.Shared {
		return nil
	}
	user, device := d.client.UserID, d.client.DeviceID
	answer, err := d.client.QueryKeys(ctx, &mautrix.ReqQueryKeys{DeviceKeys: mautrix.DeviceKeysRequest{user: mautrix.DeviceIDList{device}}})
	if err != nil {
		info("Matrix %s could not check that %s's keys are published: %v", user, device, err)
		return nil
	}
	if held, ok := answer.DeviceKeys[user][device]; ok && held.Keys.GetEd25519(device) == account.SigningKey() && held.Keys.GetCurve25519(device) == account.IdentityKey() {
		return nil
	}
	info("Matrix %s's device %s has no keys of its own on its server; putting them up again", user, device)
	account.Shared = false
	return d.machine.CryptoStore.PutAccount(ctx, account)
}

// encryption_unquiet reads again, on each of a user's devices open, every
// event that waited, and tells the changes to its verifications kept, as the
// user is shown again (user_unquiet): the apps took none of those read or
// told while the user was quiet (linked_inbound). Nothing is
// read for a user something still keeps quiet, a closing the lifting of their
// suspension leaves, say, and the reading is away from the caller, which
// holds the user's closure (retry).
func encryption_unquiet(uid string) {
	encryption_lock.Lock()
	var devices []*encryption_matrix
	for key, d := range encryption_matrices {
		if strings.HasPrefix(key, uid+"|") {
			devices = append(devices, d)
		}
	}
	encryption_lock.Unlock()
	for _, d := range devices {
		d.retry()
	}
}

// encryption_drop_user forgets the devices held for a user, as the user
// goes with their databases.
func encryption_drop_user(uid string) {
	encryption_lock.Lock()
	for key, d := range encryption_matrices {
		if strings.HasPrefix(key, uid+"|") {
			d.end()
			delete(encryption_matrices, key)
		}
	}
	for key := range encryption_failures {
		if strings.HasPrefix(key, uid+"|") {
			delete(encryption_failures, key)
		}
	}
	for key := range encryption_forgotten {
		if strings.HasPrefix(key, uid+"|") {
			delete(encryption_forgotten, key)
		}
	}
	delete(encryption_stores, uid)
	encryption_lock.Unlock()
	omemo_lock.Lock()
	for key := range omemo_devices {
		if strings.HasPrefix(key, uid+"|") {
			delete(omemo_devices, key)
		}
	}
	omemo_lock.Unlock()
}

// encryption_forget forgets the encryption device of an account as it goes:
// its keys, its sessions, what waited for it, what its syncs brought it
// while closed and the rooms it found encrypted, and a hosted Matrix
// account's device in the key store, of which the account's rooms are told.
// The account is marked gone first, so no opening of its device begins after,
// and one under way - its session's, or one encryption_matrix_retry began
// apart from any session - is cancelled and waited for, so none puts its
// device back, or writes its rows, after they go.
func encryption_forget(user *User, row map[string]any) {
	account := row_string(row, "id")
	key := user.UID + "|" + account
	encryption_lock.Lock()
	encryption_forgotten[key] = true
	if cancel := encryption_openings[key]; cancel != nil {
		cancel()
	}
	encryption_lock.Unlock()
	l := lock("encryption " + key)
	l.Lock()
	defer l.Unlock()
	encryption_lock.Lock()
	if d := encryption_matrices[key]; d != nil {
		d.end()
	}
	delete(encryption_matrices, key)
	delete(encryption_failures, key)
	encryption_lock.Unlock()
	omemo_device_close(user, account)
	db := encryption_database(user)
	if db == nil {
		return
	}
	if h := matrix_hosted_of(user, row); h != nil {
		if found, _ := db.row("select device from devices where account=?", account); found != nil {
			must(keyring_delete(h.address, row_string(found, "device")))
		}
	}
	for _, table := range []string{"devices", "pending", "backlog", "files", "rooms"} {
		db.exec("delete from "+table+" where account=?", account)
	}
	tables, _ := db.rows("select name from sqlite_master where type='table' and name like 'crypto_%'")
	for _, table := range tables {
		name := row_string(table, "name")
		if has, _ := db.exists("select 1 from pragma_table_info(?) where name='account_id'", name); has {
			db.exec("delete from "+name+" where account_id=?", account)
		}
	}
}

// === Requests ===

// An encryption_transport carries a device's requests: a hosted account's to
// the key store in process, a linked account's to its server with its
// session's credential.
type encryption_transport struct {
	d *encryption_matrix
}

func (t *encryption_transport) RoundTrip(r *http.Request) (*http.Response, error) {
	var body []byte
	if r.Body != nil {
		body, _ = io.ReadAll(io.LimitReader(r.Body, keyring_body_maximum+1))
		r.Body.Close()
	}
	status, answer, err := t.d.request(r.Context(), r.Method, r.URL, body)
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: status, Status: http.StatusText(status), Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(bytes.NewReader(answer)), Request: r}, nil
}

// request sends one request of the device's, by its address on the client
// interface. A linked account's request over the account's budget on its
// server waits for the next window rather than failing: setting up recovery
// and a verification each take a burst of requests, and a step that failed
// would leave the other side waiting.
func (d *encryption_matrix) request(ctx context.Context, method string, address *url.URL, body []byte) (int, []byte, error) {
	if d.linked != nil {
		target := d.linked.get("base") + url_escaped(address)
		if address.RawQuery != "" {
			target += "?" + address.RawQuery
		}
		headers := map[string]string{}
		if len(body) > 0 {
			headers["Content-Type"] = "application/json"
		}
		for {
			status, data, _, err := d.linked.request(ctx, method, target, headers, body)
			var limited *RateLimitError
			if !errors.As(err, &limited) {
				return status, data, err
			}
			select {
			case <-ctx.Done():
				return 0, nil, err
			case <-time.After(time.Duration(max(limited.Retry, 1)) * time.Second):
			}
		}
	}
	path := strings.TrimPrefix(url_escaped(address), "/_matrix/client/v3/")
	parts := strings.Split(path, "/")
	for i, part := range parts {
		if unescaped, err := url.PathUnescape(part); err == nil {
			parts[i] = unescaped
		}
	}
	// A room's members and state, which the engine holds.
	if len(parts) >= 3 && parts[0] == "rooms" && method == "GET" {
		switch {
		case parts[2] == "joined_members" || parts[2] == "members":
			members := map[string]any{}
			state, _ := rooms_current(parts[1])
			for member, membership := range rooms_members(state) {
				if membership == spec.Join || (parts[2] == "members" && membership == spec.Invite) {
					members[member] = map[string]any{}
				}
			}
			return 200, []byte(json_encode(map[string]any{"joined": members})), nil
		case len(parts) == 5 && parts[2] == "state":
			if content := encryption_room_state(parts[1], parts[3]); content != nil {
				return 200, []byte(json_encode(content)), nil
			}
			return 404, []byte(`{"errcode":"M_NOT_FOUND","error":"No such state"}`), nil
		}
	}
	if address.RawQuery != "" {
		path += "?" + address.RawQuery
	}
	// Core's own device is not asked for the account's password: it asks
	// in process, for what core decided.
	answer := keyring_request(ctx, d.account, d.address, d.device, method, path, body, true)
	return answer.status, []byte(json_encode(answer.body)), nil
}

// encryption_room_state is the content of a hosted room's state event of a
// type, or nil.
func encryption_room_state(room string, kind string) map[string]any {
	state, _ := rooms_current(room)
	event := state[rooms_key(kind, "")]
	if event == "" {
		return nil
	}
	pdu := rooms_events([]string{event})[event]
	if pdu == nil {
		return nil
	}
	var content map[string]any
	json.Unmarshal(pdu.Content(), &content)
	return content
}

// === Rooms ===

// encryption_rooms is what the device knows of rooms: whether each is
// encrypted and who is in it, from the engine's state for a hosted account
// and the account's server for a linked one.
type encryption_rooms struct {
	*mautrix.MemoryStateStore
	d *encryption_matrix
}

func (r *encryption_rooms) IsEncrypted(ctx context.Context, room id.RoomID) (bool, error) {
	content, err := r.GetEncryptionEvent(ctx, room)
	return content != nil, err
}

// GetEncryptionEvent is a room's encryption, nil where it has none; an error
// where that cannot be read, which fails what would be sent, never sends it
// in the clear.
func (r *encryption_rooms) GetEncryptionEvent(ctx context.Context, room id.RoomID) (*event.EncryptionEventContent, error) {
	if content, _ := r.MemoryStateStore.GetEncryptionEvent(ctx, room); content != nil {
		return content, nil
	}
	content, err := encryption_state(ctx, r.d.user, r.d.account, room.String(), func(ctx context.Context) (*event.EncryptionEventContent, error) {
		if r.d.hosted != nil {
			return encryption_engine(room.String())
		}
		code, body, err := r.d.request(ctx, "GET", &url.URL{Path: "/_matrix/client/v3/rooms/" + room.String() + "/state/m.room.encryption/"}, nil)
		if err != nil {
			return nil, err
		}
		return encryption_answered(code, body)
	})
	if content != nil {
		r.MemoryStateStore.SetEncryptionEvent(ctx, room, content)
	}
	return content, err
}

// SetEncryptionEvent takes a room's encryption from its state as a sync
// carries it, kept for the account.
func (r *encryption_rooms) SetEncryptionEvent(ctx context.Context, room id.RoomID, content *event.EncryptionEventContent) error {
	if content == nil || content.Algorithm == "" {
		return nil
	}
	encryption_record(r.d.user, r.d.account, room.String(), content)
	return r.MemoryStateStore.SetEncryptionEvent(ctx, room, content)
}

// encryption_state is a room's encryption: as kept for the account, else as
// read, and then kept. Encryption cannot be turned off in a Matrix room, so
// a room found encrypted stays so whatever its server answers later; and a
// lookup that fails is an error, never a room without encryption, since the
// server answering it is the party encryption keeps out.
func encryption_state(ctx context.Context, user *User, account string, room string, read func(context.Context) (*event.EncryptionEventContent, error)) (*event.EncryptionEventContent, error) {
	if content := encryption_recorded(user, account, room); content != nil {
		return content, nil
	}
	content, err := read(ctx)
	if err != nil || content == nil {
		return nil, err
	}
	encryption_record(user, account, room, content)
	return content, nil
}

// encryption_recorded is the encryption kept for a room of an account, or
// nil.
func encryption_recorded(user *User, account string, room string) *event.EncryptionEventContent {
	row, _ := encryption_database(user).row("select content from rooms where account=? and room=?", account, room)
	if row == nil {
		return nil
	}
	var content event.EncryptionEventContent
	if json.Unmarshal([]byte(row_string(row, "content")), &content) != nil || content.Algorithm == "" {
		// Kept, so encrypted: its settings are the library's defaults.
		return &event.EncryptionEventContent{Algorithm: id.AlgorithmMegolmV1}
	}
	return &content
}

// encryption_record keeps a room of an account found encrypted, with its
// encryption's settings as last seen; nothing for an account gone, a sync
// outliving its going (encryption_strays).
func encryption_record(user *User, account string, room string, content *event.EncryptionEventContent) {
	if content == nil || content.Algorithm == "" || encryption_gone_of(user.UID+"|"+account) {
		return
	}
	encryption_keeping(user, account)
	encryption_database(user).exec_bg("encryption rooms", "insert into rooms (account, room, content, created) values (?, ?, ?, ?) on conflict(account, room) do update set content=excluded.content", account, room, json_encode(content), now())
	encryption_strays(user, account, "rooms")
}

// encryption_answered is a room's encryption as its server answered the
// lookup of its m.room.encryption state: the state with an algorithm is
// encrypted, 404 M_NOT_FOUND has none, and anything else - a failure, a
// limit, a proxy's page, state without an algorithm - is an error.
func encryption_answered(status int, body []byte) (*event.EncryptionEventContent, error) {
	switch status {
	case http.StatusOK:
		var content event.EncryptionEventContent
		if json.Unmarshal(body, &content) != nil || content.Algorithm == "" {
			return nil, fmt.Errorf("the room's encryption names no algorithm")
		}
		return &content, nil
	case http.StatusNotFound:
		var answer struct {
			Code string `json:"errcode"`
		}
		if json.Unmarshal(body, &answer) == nil && answer.Code == "M_NOT_FOUND" {
			return nil, nil
		}
	}
	return nil, fmt.Errorf("the room's encryption could not be read: %w", linked_failure(status, body))
}

// encryption_engine is a hosted room's encryption, from the engine's own
// state: an error where its state names no algorithm.
func encryption_engine(room string) (*event.EncryptionEventContent, error) {
	raw := encryption_room_state(room, "m.room.encryption")
	if raw == nil {
		return nil, nil
	}
	var content event.EncryptionEventContent
	if json.Unmarshal([]byte(json_encode(raw)), &content) != nil || content.Algorithm == "" {
		return nil, fmt.Errorf("the room's encryption names no algorithm")
	}
	return &content, nil
}

func (r *encryption_rooms) GetRoomJoinedOrInvitedMembers(ctx context.Context, room id.RoomID) ([]id.UserID, error) {
	code, body, err := r.d.request(ctx, "GET", &url.URL{Path: "/_matrix/client/v3/rooms/" + room.String() + "/joined_members"}, nil)
	if err != nil {
		return nil, err
	}
	if code != 200 {
		return nil, fmt.Errorf("the room's members could not be read: %d", code)
	}
	var answer struct {
		Joined map[id.UserID]any `json:"joined"`
	}
	json.Unmarshal(body, &answer)
	members := make([]id.UserID, 0, len(answer.Joined))
	for member := range answer.Joined {
		members = append(members, member)
	}
	slices.Sort(members)
	return members, nil
}

// === What is sent to the device ===

// poll takes what was sent to a hosted account's device since it last
// looked: messages to it, whose devices changed, its key counts.
func (d *encryption_matrix) poll(ctx context.Context) {
	if d.hosted == nil {
		return
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	db := encryption_database(d.user)
	row, _ := db.row("select since from devices where account=?", d.account)
	since := row_string(row, "since")
	for range 10 {
		synced := keyring_sync(d.address, d.device, since)
		next, _ := synced["next"].(string)
		resp := &mautrix.RespSync{NextBatch: next}
		events, _ := synced["events"].([]map[string]any)
		for _, e := range events {
			kind, _ := e["type"].(string)
			sender, _ := e["sender"].(string)
			evt := &event.Event{Sender: id.UserID(sender), Type: event.Type{Type: kind, Class: event.ToDeviceEventType}}
			evt.Content.VeryRaw = json.RawMessage(json_encode(e["content"]))
			resp.ToDevice.Events = append(resp.ToDevice.Events, evt)
		}
		changed, _ := synced["changed"].([]string)
		for _, user := range changed {
			resp.DeviceLists.Changed = append(resp.DeviceLists.Changed, id.UserID(user))
		}
		counts, _ := synced["counts"].(map[string]any)
		resp.DeviceOTKCount.SignedCurve25519 = int(as_int64(counts["signed_curve25519"]))
		fallback, _ := synced["fallback"].([]string)
		for _, algorithm := range fallback {
			resp.FallbackKeys = append(resp.FallbackKeys, id.KeyAlgorithm(algorithm))
		}
		d.syncer.ProcessResponse(ctx, resp, since)
		db.exec_bg("encryption devices", "update devices set since=? where account=?", next, d.account)
		if next == since || (len(events) == 0 && len(changed) == 0) {
			return
		}
		since = next
	}
}

// encryption_delivered tells a hosted account's device here that something
// was sent to it, which it takes at once.
func encryption_delivered(address string, device string) {
	user, account := federation_user(address)
	if user == nil {
		return
	}
	row, _ := encryption_database(user).row("select device from devices where account=?", account)
	if row_string(row, "device") != device {
		return
	}
	// A poll that panics leaves what was sent waiting, for the next to take.
	encryption_running.Go(func() {
		guard("encryption delivery", nil, func() {
			if d, err := encryption_matrix_of(user, account); err == nil {
				d.poll(context.Background())
			}
		})
	})
}

// sync takes what a linked account's sync brought for its device.
func (d *encryption_matrix) sync(ctx context.Context, raw []byte, since string) {
	var resp mautrix.RespSync
	if json.Unmarshal(raw, &resp) != nil {
		return
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	// Rooms' state, which tells the device which are encrypted, kept for
	// the account (SetEncryptionEvent), and who is in them; the timeline is
	// the account's sync loop's to read. The store takes an event by its
	// content as parsed.
	update := func(room id.RoomID, e *event.Event) {
		e.RoomID = room
		e.Type.Class = event.StateEventType
		e.Content.ParseRaw(e.Type)
		mautrix.UpdateStateStore(ctx, d.rooms, e)
	}
	for room, joined := range resp.Rooms.Join {
		for _, e := range joined.State.Events {
			update(room, e)
		}
		for _, e := range joined.Timeline.Events {
			if e.StateKey != nil {
				update(room, e)
			}
		}
		joined.Timeline.Events = nil
	}
	d.syncer.ProcessResponse(ctx, &resp, since)
}

// === Decrypting ===

// decrypt reads an encrypted event of a room: the event it carries, or nil
// where its key has not come, the event then kept until it does.
func (d *encryption_matrix) decrypt(ctx context.Context, room string, e *matrix_event) *matrix_event {
	out, awaited := d.decipher(ctx, room, e)
	if awaited {
		encryption_wait(d.user, d.account, room, e)
	}
	return out
}

// decipher reads an encrypted event of a room: the event it carries, or nil;
// and whether it is nil as it waits for its key: the key not come, one come
// from later in its session than the event, as a device that has just joined
// is given, or the session withheld, which the whole session may yet undo.
func (d *encryption_matrix) decipher(ctx context.Context, room string, e *matrix_event) (*matrix_event, bool) {
	if d.hosted != nil {
		d.poll(ctx)
	}
	evt := d.parse(room, e)
	if evt == nil {
		return nil, false
	}
	decrypted, err := d.machine.DecryptMegolmEvent(ctx, evt)
	if err != nil {
		if encryption_awaited(err) {
			return nil, true
		}
		debug("Encryption: account %s: event %s in %s not decrypted: %v", d.account, e.ID, room, err)
		return nil, false
	}
	out := *e
	out.Type = decrypted.Type.Type
	out.Content = decrypted.Content.Raw
	if out.Content == nil {
		json.Unmarshal(decrypted.Content.VeryRaw, &out.Content)
	}
	out.Warning = encryption_warning(decrypted.Mautrix.TrustState)
	return &out, false
}

// encryption_keeping runs as rows of an account's are about to be kept: an
// event waiting (encryption_wait), what its closed device missed
// (encryption_miss), a room found encrypted (encryption_record), a file's
// key (encryption_remember, encryption_bound). Tests place the account's
// going there.
var encryption_keeping = func(user *User, account string) {}

// encryption_strays lets go of an account's rows of a table kept as the
// account went: its rows go with it (encryption_forget), which marks it gone
// before they go, so a write made as they went finds the mark once made, and
// what it kept goes too rather than wait for ever for a device that never
// opens again. The account's going deletes its rows from the same file
// meanwhile, which may find the file locked to this delete: it is tried
// encryption_stray_attempts times, encryption_stray_pause apart, before what
// failed is logged.
func encryption_strays(user *User, account string, table string) {
	if !encryption_gone_of(user.UID + "|" + account) {
		return
	}
	db := encryption_database(user)
	if db == nil || db.absent || db_quarantined(db.path) {
		return
	}
	var err error
	for attempt := range encryption_stray_attempts {
		if attempt > 0 {
			time.Sleep(encryption_stray_pause)
		}
		if err = db.exec_e("delete from "+table+" where account=?", account); err == nil {
			return
		}
	}
	warn("Encryption: account %s: its rows of %s kept as it went not let go: %v", account, table, err)
}

// The tries at letting go of an account's rows kept as it went
// (encryption_strays), and the pause between them.
const (
	encryption_stray_attempts = 5
	encryption_stray_pause    = 100 * time.Millisecond
)

// encryption_wait keeps an encrypted event of a room until its key comes,
// once, for thirty days at most from when it first came to wait: received
// reads it again then. An event that comes to wait again keeps its first
// time, and goes once its thirty days from then are up. An event without an
// id or a session is never read again, so it is not kept; nor is one of an
// account gone, whose rows go with it, one kept as they go too
// (encryption_strays).
func encryption_wait(user *User, account string, room string, e *matrix_event) {
	session, _ := e.Content["session_id"].(string)
	if e.ID == "" || session == "" || encryption_gone_of(user.UID+"|"+account) {
		return
	}
	db := encryption_database(user)
	encryption_keeping(user, account)
	db.exec_bg("encryption pending", "insert into pending (account, room, session, id, event, created) values (?, ?, ?, ?, ?, ?) on conflict(account, room, id) do nothing", account, room, session, e.ID, json_encode(e), now())
	encryption_strays(user, account, "pending")
	encryption_expire(db, account)
}

// encryption_wait_seconds is how long an event waits for its key at most:
// thirty days.
const encryption_wait_seconds = 30 * 86400

// encryption_expire lets go of an account's events that have waited thirty
// days, as one comes to wait (encryption_wait) and as they are all read again
// (retry): one whose key never comes, or that the apps never take, is read
// no more.
func encryption_expire(db *DB, account string) {
	db.exec_bg("encryption pending", "delete from pending where account=? and created<?", account, now()-encryption_wait_seconds)
}

// encryption_closed keeps an encrypted event of a hosted account's room that
// came while the account's device could not be opened: it waits for its key,
// and the device is marked as having missed an event (encryption_miss), so
// that once open it reads again every event that waited, its key held or
// not. A device opened meanwhile is answered instead, keeping nothing, for
// the caller to read the event with. Kept under the lock the account's device
// opens under, an opening either came first or finds the mark; an account
// gone keeps nothing.
func encryption_closed(user *User, account string, room string, e *matrix_event) *encryption_matrix {
	key := user.UID + "|" + account
	l := lock("encryption " + key)
	l.Lock()
	defer l.Unlock()
	if d, _ := encryption_held(key); d != nil {
		return d
	}
	if encryption_gone_of(key) {
		return nil
	}
	encryption_wait(user, account, room, e)
	encryption_miss(user, account, nil)
	return nil
}

// encryption_awaited reports whether an event that failed to decrypt waits
// for a key still to come.
func encryption_awaited(err error) bool {
	return errors.Is(err, crypto.ErrNoSessionFound) || errors.Is(err, olm.ErrUnknownMessageIndex) || errors.Is(err, crypto.ErrGroupSessionWithheld)
}

// encryption_warning is what the apps are told of the device a message was
// decrypted from, where it is one to warn of: "distrusted" for a device the
// user distrusted, "mismatched" for one whose keys are not those the message
// was sent with, "unknown" for a session made by no device of the message's
// sender, and "forwarded" for one passed on by no device of theirs. A
// device the lookup failed to find for a passing reason, its server not
// answering, reads as unknown too. Each is shown with the warning, not
// hidden; any other is shown as normal, a key restored from the key backup
// among them, which every message read through recovery has.
func encryption_warning(trust id.TrustState) string {
	switch trust {
	case id.TrustStateBlacklisted:
		return "distrusted"
	case id.TrustStateDeviceKeyMismatch:
		return "mismatched"
	case id.TrustStateUnknownDevice:
		return "unknown"
	case id.TrustStateForwarded:
		return "forwarded"
	}
	return ""
}

// parse is a room's event as the library reads it.
func (d *encryption_matrix) parse(room string, e *matrix_event) *event.Event {
	evt := &event.Event{Sender: id.UserID(e.Sender), ID: id.EventID(e.ID), Timestamp: e.Time, RoomID: id.RoomID(room), Type: event.Type{Type: e.Type, Class: event.MessageEventType}}
	evt.Content.VeryRaw = json.RawMessage(json_encode(e.Content))
	if err := evt.Content.ParseRaw(evt.Type); err != nil {
		return nil
	}
	return evt
}

// dispatch hands a room's verification event to the device.
func (d *encryption_matrix) dispatch(ctx context.Context, room string, e *matrix_event) {
	// A step after the request names its verification by the request it
	// relates to. It is this device's only where the device asked for it
	// or accepted it: one another device of the user's accepted is shown
	// taken there, and its steps left to that device.
	var request string
	if strings.HasPrefix(e.Type, "m.key.verification.") {
		relates, _ := e.Content["m.relates_to"].(map[string]any)
		request, _ = relates["event_id"].(string)
		if request == "" {
			return
		}
		if _, mine := d.taking.Load(request); !mine {
			if e.Sender == d.address && e.Type == "m.key.verification.ready" {
				if _, shown := d.verifying.Load(request); shown {
					d.verification(id.VerificationTransactionID(request), func(v *encryption_verification) {
						v.Phase, v.Reason = "cancelled", string(event.VerificationCancelCodeAccepted)
					})
				}
			}
			return
		}
	}
	if e.Sender == d.address {
		return
	}
	evt := d.parse(room, e)
	if evt == nil {
		return
	}
	// The library looks a step up by the request's id as the event's.
	if request != "" {
		evt.ID = id.EventID(request)
	}
	if !d.step(func(ctx context.Context) {
		if e.Type == "m.key.verification.mac" {
			if _, confirmed := d.confirmed.Load(request); !confirmed {
				d.held.Store(request, evt)
				return
			}
		}
		d.syncer.Dispatch(ctx, evt)
	}) {
		debug("Encryption: account %s: verification step %s dropped", d.account, e.ID)
	}
}

// step queues a step of a verification for the device's worker, reporting
// whether it was taken.
func (d *encryption_matrix) step(work func(context.Context)) bool {
	d.stepped.Lock()
	defer d.stepped.Unlock()
	if d.ended {
		return false
	}
	if d.steps == nil {
		d.steps = make(chan func(context.Context), 64)
		go func(steps chan func(context.Context)) {
			// The library's warnings go to core's log. A step that panics
			// ends, and the next is taken.
			ctx := encryption_logger.WithContext(context.Background())
			for work := range steps {
				guard("verification step", nil, func() { work(ctx) })
			}
		}(d.steps)
	}
	select {
	case d.steps <- work:
		return true
	default:
		return false
	}
}

// end ends the device's work, as its account goes.
func (d *encryption_matrix) end() {
	d.stepped.Lock()
	defer d.stepped.Unlock()
	d.ended = true
	if d.steps != nil {
		close(d.steps)
	}
}

// received reads again the events of a room that waited for a key now come,
// and hands them to the apps. An event leaves its wait only once read and
// taken by the apps: the key that came may be from later in its session than
// the event, and an earlier one, from the key backup say, is still to come;
// and an app not told is told at the next reading. Every event of the
// session is tried whatever index the key begins at, since the store may
// hold an earlier copy than the one that came.
func (d *encryption_matrix) received(ctx context.Context, room id.RoomID, session id.SessionID, first uint32) {
	encryption_running.Go(func() {
		guard("key backup", nil, func() { d.backup(context.Background(), room, session) })
	})
	db := encryption_database(d.user)
	if waiting, _ := db.exists("select 1 from pending where account=? and room=? and session=?", d.account, room.String(), session.String()); !waiting {
		return
	}
	encryption_running.Go(func() { d.reread(room, session) })
}

// encryption_rereading runs as a reading of a session's waiting events
// begins (reread); tests watch the readings there.
var encryption_rereading = func(session id.SessionID) {}

// reread reads again the events of a room's session that waited, and hands
// those read to the apps. The events read leave their wait once the apps
// take them, so a reading that panics, as a failed database's must() raises,
// ends alone and leaves each waiting, read again the next time. They are read
// under the session's hold of them (pending_lock), so a reading beside this
// one finds those this one let go gone. Those that have waited their thirty
// days are not read, for the next expiry to let go (encryption_expire); and
// what is read is not kept again (conversation), so one that goes as it is
// read, its days up or its account gone, stays gone.
func (d *encryption_matrix) reread(room id.RoomID, session id.SessionID) {
	encryption_rereading(session)
	guard("encryption pending", nil, func() {
		db := encryption_database(d.user)
		hold := d.pending_lock(session)
		hold.Lock()
		defer hold.Unlock()
		rows, _ := db.rows("select id, event from pending where account=? and room=? and session=? and created>=?", d.account, room.String(), session.String(), now()-encryption_wait_seconds)
		var events []map[string]any
		var taken []string
		for _, row := range rows {
			var e matrix_event
			if json.Unmarshal([]byte(row_string(row, "event")), &e) != nil {
				db.exec_bg("encryption pending", "delete from pending where account=? and room=? and id=?", d.account, room.String(), row_string(row, "id"))
				continue
			}
			message, read := d.conversation(context.Background(), room.String(), &e)
			if !read {
				continue
			}
			taken = append(taken, row_string(row, "id"))
			events = append(events, message...)
		}
		// Those the apps did not take, as for a user closing their account
		// or being restored, or in a call that failed, wait still, until the
		// next reading or their thirty days are up (encryption_expire).
		if len(events) > 0 && !linked_inbound(d.user, d.account, "matrix", events) {
			return
		}
		for _, identifier := range taken {
			db.exec_bg("encryption pending", "delete from pending where account=? and room=? and id=?", d.account, room.String(), identifier)
		}
	})
}

// conversation is what an event that waited for its key is to the apps once
// decrypted late: a message that was shown waiting is filled in, anything
// else comes as itself; and whether it was decrypted, nothing coming where it
// was not. One still waiting is left as it waits, never kept again
// (encryption_wait): its row is the caller's.
func (d *encryption_matrix) conversation(ctx context.Context, room string, e *matrix_event) ([]map[string]any, bool) {
	reader := &matrix_state{user: d.address, typing: map[string][]string{}, direct: map[string]bool{}, names: map[string]string{}, download: content_address}
	if d.linked != nil {
		reader.download = func(mxc string) string { return matrix_download(d.linked, mxc) }
	} else {
		state, _ := rooms_current(room)
		reader.direct[room] = rooms_direct(d.address, room)
		reader.names = rooms_names(room, state)
	}
	read := false
	reader.decrypt = func(ctx context.Context, room string, e *matrix_event) *matrix_event {
		decrypted, _ := d.decipher(ctx, room, e)
		read = decrypted != nil
		return decrypted
	}
	reader.remember, reader.verify = d.remember, d.dispatch
	message := reader.timeline(room, e)
	if !read {
		return nil, false
	}
	if message == nil {
		return nil, true
	}
	// The message was shown waiting when it came: now it is filled in.
	if message["kind"] == "message" {
		message["kind"] = "decrypted"
	}
	return []map[string]any{message}, true
}

// === Encrypting ===

// encrypt is the content an event of a room's is sent as: encrypted for its
// members' devices where the room is encrypted, else nil.
func (d *encryption_matrix) encrypt(ctx context.Context, room string, kind string, content map[string]any) (map[string]any, error) {
	encrypted, err := d.rooms.IsEncrypted(ctx, id.RoomID(room))
	if err != nil || !encrypted {
		return nil, err
	}
	sealed, err := d.client.Crypto.Encrypt(ctx, id.RoomID(room), event.Type{Type: kind, Class: event.MessageEventType}, content)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	json.Unmarshal([]byte(json_encode(sealed)), &out)
	return out, nil
}

// encryption_crypto is the device as the library's client uses it.
type encryption_crypto struct {
	d *encryption_matrix
}

func (c *encryption_crypto) Encrypt(ctx context.Context, room id.RoomID, kind event.Type, content any) (*event.EncryptedEventContent, error) {
	// Content already encrypted goes as it is: the library's verification
	// encrypts a request in a room and then sends it to be encrypted again.
	if sealed, ok := content.(*event.EncryptedEventContent); ok {
		return sealed, nil
	}
	sealed, err := c.d.machine.EncryptMegolmEvent(ctx, room, kind, content)
	if errors.Is(err, crypto.ErrSessionExpired) || errors.Is(err, crypto.ErrNoGroupSession) || errors.Is(err, crypto.ErrSessionNotShared) {
		members, err := c.d.rooms.GetRoomJoinedOrInvitedMembers(ctx, room)
		if err != nil {
			return nil, err
		}
		if err := c.d.machine.ShareGroupSession(ctx, room, members); err != nil {
			return nil, err
		}
		sealed, err = c.d.machine.EncryptMegolmEvent(ctx, room, kind, content)
		return sealed, err
	}
	return sealed, err
}

func (c *encryption_crypto) Decrypt(ctx context.Context, evt *event.Event) (*event.Event, error) {
	return c.d.machine.DecryptMegolmEvent(ctx, evt)
}

func (c *encryption_crypto) WaitForSession(ctx context.Context, room id.RoomID, sender id.SenderKey, session id.SessionID, timeout time.Duration) bool {
	return c.d.machine.WaitForSession(ctx, room, sender, session, timeout)
}

func (c *encryption_crypto) RequestSession(ctx context.Context, room id.RoomID, sender id.SenderKey, session id.SessionID, user id.UserID, device id.DeviceID) {
	c.d.machine.SendRoomKeyRequest(ctx, room, sender, session, "", map[id.UserID][]id.DeviceID{user: {device}})
}

func (c *encryption_crypto) Init(ctx context.Context) error {
	return nil
}

// === The key backup ===

// encryption_unbase64 reads base64 with or without its padding.
func encryption_unbase64(text string) []byte {
	if out, err := base64.RawStdEncoding.DecodeString(strings.TrimRight(text, "=")); err == nil {
		return out
	}
	return nil
}

// backup puts a room key in the account's key backup, where one is set up
// and its key known here.
func (d *encryption_matrix) backup(ctx context.Context, room id.RoomID, session id.SessionID) {
	d.backup_put(ctx, map[id.RoomID][]id.SessionID{room: {session}})
}

// === Files ===

// A file's key is kept by the address the apps fetch it at and the event
// that carried it, so a message can open only its own file: another message
// naming the same address with a key of its own, which anyone who can put a
// message in front of the account could send, binds that key to itself
// alone. encryption_unsent is the event of a key bound to none: the user's
// own upload, on Matrix until the message naming it is sent
// (encryption_bound) and on XMPP for every message that names it, whose
// address carries the key (omemo_seal_outgoing); and the keys kept before
// keys were bound to events.
const encryption_unsent = ""

// remember keeps the key of an encrypted file a message carries, bound to
// the message, so the fetch the apps make naming it is decrypted. The
// timeline calls it only for a message that came encrypted.
func (d *encryption_matrix) remember(event string, address string, file map[string]any) {
	encryption_remember(d.user, d.account, event, address, file)
}

// encryption_remember keeps the key of a file a message carried encrypted,
// on Matrix or XMPP, bound to the message by the id the apps know it by. A
// message with no id binds nothing, since no fetch can name it. The first
// message with an id keeps its key: an XMPP message's id is its sender's to
// choose, and another sending one under an id already seen is not the
// message the apps keep by it. Nothing is kept for an account gone, a
// session outliving its going (encryption_strays).
func encryption_remember(user *User, account string, event string, address string, file any) {
	if event == encryption_unsent || encryption_gone_of(user.UID+"|"+account) {
		return
	}
	encryption_keeping(user, account)
	encryption_database(user).exec_bg("encryption files", "insert into files (account, url, event, file, created) values (?, ?, ?, ?, ?) on conflict(account, url, event) do nothing", account, address, event, json_encode(file), now())
	encryption_strays(user, account, "files")
}

// encryption_bound binds the key of a file the user uploaded to the message
// that carried it, once that is sent. A key kept for an account that went as
// the file was sent goes (encryption_strays).
func encryption_bound(user *User, account string, address string, event string) {
	encryption_keeping(user, account)
	encryption_database(user).exec("update files set event=? where account=? and url=? and event=?", event, account, address, encryption_unsent)
	encryption_strays(user, account, "files")
}

// encryption_kept is the key kept for a file at an address by the event that
// carried it, as it is stored, or "".
func encryption_kept(user *User, account string, address string, event string) string {
	row, _ := encryption_database(user).row("select file from files where account=? and url=? and event=?", account, address, event)
	return row_string(row, "file")
}

// encryption_carried is the key of a file an app fetches, as the message it
// names carried it. An app that names no message is given the key the latest
// message naming the address carried: drop that once chat names the message,
// a release on.
func encryption_carried(user *User, account string, address string, message string) string {
	if message != "" {
		return encryption_kept(user, account, address, message)
	}
	row, _ := encryption_database(user).row("select file from files where account=? and url=? order by created desc, rowid desc limit 1", account, address)
	return row_string(row, "file")
}

// encryption_file is the key of a file sent encrypted to a Matrix room at an
// address by an event, or nil.
func encryption_file(user *User, account string, address string, event string) *event.EncryptedFileInfo {
	return encryption_file_of(encryption_kept(user, account, address, event))
}

// encryption_media is the key of a Matrix file an app fetches, as the
// message it names carried it (encryption_carried).
func encryption_media(user *User, account string, address string, message string) *event.EncryptedFileInfo {
	return encryption_file_of(encryption_carried(user, account, address, message))
}

// encryption_file_of is a kept Matrix file's key, or nil where it is none.
func encryption_file_of(kept string) *event.EncryptedFileInfo {
	var file event.EncryptedFileInfo
	if kept == "" || json.Unmarshal([]byte(kept), &file) != nil || file.Key.Key == "" {
		return nil
	}
	return &file
}

// encryption_aesgcm is a kept XMPP file's key, as its aesgcm address names
// it, or "".
func encryption_aesgcm(kept string) string {
	var file struct {
		Key string `json:"aesgcm"`
	}
	if kept == "" || json.Unmarshal([]byte(kept), &file) != nil {
		return ""
	}
	return file.Key
}

// encryption_shared is the key of a file shared encrypted on XMPP that an app
// fetches, as the message it names carried it (encryption_carried), or "".
func encryption_shared(user *User, account string, address string, message string) string {
	return encryption_aesgcm(encryption_carried(user, account, address, message))
}

// encryption_opened is a fetched file shared on XMPP as the apps are given
// it: decrypted where the message an app names shared it encrypted.
func encryption_opened(user *User, account string, address string, message string, data []byte) ([]byte, error) {
	if key := encryption_shared(user, account, address, message); key != "" {
		return omemo_file_open(key, data)
	}
	return data, nil
}

// encryption_unsealed is a fetched Matrix file opened with its key.
func encryption_unsealed(file *event.EncryptedFileInfo, data []byte) ([]byte, error) {
	if err := file.PrepareForDecryption(); err != nil {
		return nil, err
	}
	plain := slices.Clone(data)
	if err := file.DecryptInPlace(plain); err != nil {
		return nil, err
	}
	return plain, nil
}

// encryption_sealed is a file to upload for an encrypted Matrix room:
// encrypted with a key of its own, answered with the key to keep once its
// address is known.
func encryption_sealed(data []byte) ([]byte, *event.EncryptedFileInfo) {
	file := &event.EncryptedFileInfo{EncryptedFile: *attachment.NewEncryptedFile()}
	return file.Encrypt(data), file
}

// === Sending ===

// encryption_seal is an event of a room as it is sent: encrypted for its
// members' devices where the room is encrypted, a file it names by an
// address uploaded encrypted named with its key; and, where it names one,
// what binds that key to the event once it is sent, given its id, else nil.
// Where whether the room is encrypted cannot be read the event is not sent.
func encryption_seal(ctx context.Context, user *User, account string, room string, kind string, content map[string]any) (string, map[string]any, func(string), error) {
	d, err := encryption_matrix_of(user, account)
	if err != nil {
		encrypted, failure := encryption_room_encrypted(ctx, user, account, room)
		if failure != nil {
			return "", nil, nil, failure
		}
		if encrypted {
			return "", nil, nil, fmt.Errorf("the room is encrypted and the account's device is unavailable: %w", err)
		}
		return kind, content, nil, nil
	}
	var sent func(string)
	if mxc, _ := content["url"].(string); mxc != "" {
		if file := encryption_file(user, account, mxc, encryption_unsent); file != nil {
			file.URL = id.ContentURIString(mxc)
			var described map[string]any
			json.Unmarshal([]byte(json_encode(file)), &described)
			content = maps.Clone(content)
			delete(content, "url")
			content["file"] = described
			sent = func(event string) { encryption_bound(user, account, mxc, event) }
		}
	}
	sealed, err := d.encrypt(ctx, room, kind, content)
	if err != nil {
		return "", nil, nil, err
	}
	if sealed == nil {
		return kind, content, sent, nil
	}
	return "m.room.encrypted", sealed, sent, nil
}

// encryption_room_encrypted reports whether a room of an account is
// encrypted, without its device: as kept for the account, else from the
// engine's state or the account's server; an error where that cannot be
// read.
func encryption_room_encrypted(ctx context.Context, user *User, account string, room string) (bool, error) {
	row, _ := db_user_brief(user, "user").row("select * from accounts where id=?", account)
	var read func(context.Context) (*event.EncryptionEventContent, error)
	if matrix_hosted_of(user, row) != nil {
		read = func(context.Context) (*event.EncryptionEventContent, error) { return encryption_engine(room) }
	} else if l := linked_from(user, row); l != nil && l.kind == "matrix" {
		read = func(ctx context.Context) (*event.EncryptionEventContent, error) {
			code, body, err := matrix_request(ctx, l, "GET", "client/v3/rooms/"+url.PathEscape(room)+"/state/m.room.encryption/", nil, nil)
			if err != nil {
				return nil, err
			}
			return encryption_answered(code, body)
		}
	} else {
		return false, nil
	}
	content, err := encryption_state(ctx, user, account, room, read)
	return content != nil, err
}

// === Verification ===

// An encryption_verification is a verification under way as the apps are
// shown it.
type encryption_verification struct {
	Flow    string   `json:"flow"`
	Person  string   `json:"person"`
	Device  string   `json:"device"`
	Room    string   `json:"room,omitempty"`
	Phase   string   `json:"phase"`
	Started bool     `json:"started"`
	Emoji   []string `json:"emoji,omitempty"`
	Names   []string `json:"names,omitempty"`
	Reason  string   `json:"reason,omitempty"`
	Updated int64    `json:"updated"`
}

// verification changes a verification as the apps are shown it, and answers
// it as changed, a copy of its own; the apps are told of the change.
func (d *encryption_matrix) verification(flow id.VerificationTransactionID, change func(v *encryption_verification)) *encryption_verification {
	d.guard.Lock()
	value, _ := d.verifying.LoadOrStore(flow.String(), &encryption_verification{Flow: flow.String()})
	v := value.(*encryption_verification)
	change(v)
	v.Updated = now()
	changed := v.copy()
	d.guard.Unlock()
	d.tell(changed)
	return changed
}

// copy is a verification apart from the one the device changes.
func (v *encryption_verification) copy() *encryption_verification {
	out := *v
	out.Emoji, out.Names = slices.Clone(v.Emoji), slices.Clone(v.Names)
	return &out
}

// tell hands the apps the changes to the device's verifications, in the
// order they came, as events of the account's conversations (kind
// "verification", with the verification's fields as verifications lists
// them): the app shows what changed without asking again and again. The
// telling is the device's own work: a change is made on its step worker, on
// its sync and as a hosted room's events are read, none of which waits on an
// app.
func (d *encryption_matrix) tell(v *encryption_verification) {
	if d.user == nil {
		return
	}
	d.herald.Lock()
	d.news = append(d.news, *v)
	d.herald.Unlock()
	d.announce()
}

// announce tells the apps the changes to the device's verifications yet to
// be told (news), on a goroutine of its own where none is telling them
// already. Those the apps do not take - for a user closing their account or
// being restored, or in a call that failed (linked_inbound) - are kept, each
// verification's latest change (encryption_latest), and told with the next
// change or as the events that waited for their keys are read again (retry).
// A telling that panics, as a failed database's must() raises, ends and lets
// go of what it was telling: the next change starts another, which tells
// what waits.
func (d *encryption_matrix) announce() {
	d.herald.Lock()
	if d.heralding || len(d.news) == 0 {
		d.herald.Unlock()
		return
	}
	d.heralding = true
	d.herald.Unlock()
	encryption_running.Go(func() {
		guard("verification telling", func() {
			d.herald.Lock()
			d.heralding = false
			d.herald.Unlock()
		}, func() {
			for {
				d.herald.Lock()
				news := d.news
				d.news = nil
				if len(news) == 0 {
					d.heralding = false
					d.herald.Unlock()
					return
				}
				d.herald.Unlock()
				events := make([]map[string]any, 0, len(news))
				for _, v := range news {
					told, _ := encryption_plain(v).(map[string]any)
					if told == nil {
						continue
					}
					told["kind"] = "verification"
					events = append(events, told)
				}
				if !linked_inbound(d.user, d.account, "matrix", events) {
					d.herald.Lock()
					d.news = encryption_latest(append(news, d.news...))
					d.heralding = false
					d.herald.Unlock()
					return
				}
			}
		})
	})
}

// encryption_verification_shown is how long a verification that ended is
// still shown, in seconds.
const encryption_verification_shown = 300

// encryption_latest is each verification's latest change among those given,
// in the order they came, less those of a verification that ended longer ago
// than it is shown (verifications): a change carries the whole of its
// verification, so one before it tells nothing the latest does not.
func encryption_latest(news []encryption_verification) []encryption_verification {
	latest := map[string]int{}
	for i, v := range news {
		latest[v.Flow] = i
	}
	var out []encryption_verification
	for i, v := range news {
		if latest[v.Flow] != i || ((v.Phase == "done" || v.Phase == "cancelled") && now()-v.Updated > encryption_verification_shown) {
			continue
		}
		out = append(out, v)
	}
	return out
}

func (d *encryption_matrix) VerificationRequested(ctx context.Context, flow id.VerificationTransactionID, from id.UserID, device id.DeviceID) {
	d.verification(flow, func(v *encryption_verification) {
		v.Person, v.Device, v.Phase = from.String(), device.String(), "requested"
	})
}

func (d *encryption_matrix) VerificationReady(ctx context.Context, flow id.VerificationTransactionID, device id.DeviceID, sas bool, scan bool, code *verificationhelper.QRCode) {
	d.verification(flow, func(v *encryption_verification) {
		v.Phase = "ready"
		if device != "" {
			v.Device = device.String()
		}
	})
}

func (d *encryption_matrix) ShowSAS(ctx context.Context, flow id.VerificationTransactionID, emoji []rune, names []string, decimals []int) {
	d.verification(flow, func(v *encryption_verification) {
		v.Phase, v.Emoji, v.Names = "compare", nil, names
		for _, r := range emoji {
			v.Emoji = append(v.Emoji, string(r))
		}
	})
}

func (d *encryption_matrix) VerificationCancelled(ctx context.Context, flow id.VerificationTransactionID, code event.VerificationCancelCode, reason string) {
	debug("Encryption: account %s: verification %s cancelled: %s %s", d.account, flow, code, reason)
	d.held.Delete(string(flow))
	d.confirmed.Delete(string(flow))
	d.verification(flow, func(v *encryption_verification) {
		v.Phase, v.Reason, v.Emoji, v.Names = "cancelled", string(code), nil, nil
	})
}

func (d *encryption_matrix) VerificationDone(ctx context.Context, flow id.VerificationTransactionID, method event.VerificationMethod) {
	d.held.Delete(string(flow))
	d.confirmed.Delete(string(flow))
	d.verification(flow, func(v *encryption_verification) {
		v.Phase, v.Emoji, v.Names = "done", nil, nil
	})
}

// verifications are those under way, and those ended in the last minutes.
func (d *encryption_matrix) verifications() []*encryption_verification {
	var out []*encryption_verification
	d.guard.Lock()
	d.verifying.Range(func(key, value any) bool {
		v := value.(*encryption_verification)
		if (v.Phase == "done" || v.Phase == "cancelled") && now()-v.Updated > encryption_verification_shown {
			d.verifying.Delete(key)
			return true
		}
		out = append(out, v.copy())
		return true
	})
	d.guard.Unlock()
	slices.SortFunc(out, func(a, b *encryption_verification) int { return int(a.Updated - b.Updated) })
	return out
}

// encryption_signing_needed is a verification asked of a device without the
// account's cross-signing keys, with which a verification ends by signing
// the other side's: recovery is set up, or its key entered, first.
var encryption_signing_needed = errors.New("the account's cross-signing keys are needed")

// verify asks one of the user's other devices, or another person in a room
// the two share, to verify.
func (d *encryption_matrix) verify(ctx context.Context, person string, room string) (*encryption_verification, error) {
	if d.machine.CrossSigningKeys == nil {
		return nil, encryption_signing_needed
	}
	var flow id.VerificationTransactionID
	var err error
	if person == d.address || room == "" {
		flow, err = d.helper.StartVerification(ctx, id.UserID(d.address))
	} else {
		flow, err = d.helper.StartInRoomVerification(ctx, id.RoomID(room), id.UserID(person))
	}
	if err != nil {
		return nil, err
	}
	d.taking.Store(flow.String(), true)
	return d.verification(flow, func(v *encryption_verification) {
		v.Person, v.Room, v.Phase, v.Started = person, room, "requested", true
	}), nil
}

// act takes a step of a verification: accepting it, starting the emoji
// comparison, confirming they match, saying they do not, or cancelling.
func (d *encryption_matrix) act(ctx context.Context, flow string, action string) error {
	txn := id.VerificationTransactionID(flow)
	var work func(context.Context) error
	switch action {
	case "accept":
		if d.machine.CrossSigningKeys == nil {
			return encryption_signing_needed
		}
		d.taking.Store(flow, true)
		work = func(ctx context.Context) error { return d.helper.AcceptVerification(ctx, txn) }
	case "start":
		work = func(ctx context.Context) error { return d.helper.StartSAS(ctx, txn) }
	case "confirm":
		work = func(ctx context.Context) error {
			if err := d.helper.ConfirmSAS(ctx, txn); err != nil {
				return err
			}
			d.confirmed.Store(flow, true)
			// The apps stop offering the emoji, and the mismatch that would
			// cancel what was just confirmed, while the other side has yet to
			// confirm. Set before its held answer is passed on, which ends
			// the verification at once where it has already confirmed; and
			// only while still comparing, since a verification between the
			// account's own devices, whose answers arrive outside this
			// worker, can already be done.
			d.verification(txn, func(v *encryption_verification) {
				if v.Phase == "compare" {
					v.Phase, v.Emoji, v.Names = "confirmed", nil, nil
				}
			})
			if mac, held := d.held.LoadAndDelete(flow); held {
				d.syncer.Dispatch(ctx, mac.(*event.Event))
			}
			return nil
		}
	case "mismatch":
		work = func(ctx context.Context) error {
			return d.helper.CancelVerification(ctx, txn, event.VerificationCancelCodeSASMismatch, "The emoji do not match")
		}
	case "cancel":
		work = func(ctx context.Context) error {
			return d.helper.CancelVerification(ctx, txn, event.VerificationCancelCodeUser, "Cancelled")
		}
	default:
		return fmt.Errorf("unknown action")
	}
	// The step is the worker's, so the other side's answer to it waits for
	// it to finish. One that panics is answered as failed.
	done := make(chan error, 1)
	if !d.step(func(ctx context.Context) {
		err := fmt.Errorf("the step failed")
		defer func() { done <- err }()
		err = work(ctx)
	}) {
		return fmt.Errorf("the device is busy")
	}
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// === Cross-signing, the key backup and recovery ===

// encryption_authenticate reports whether a request failed for want of the
// account's password: its server answered 401, which mautrix gives as a
// value, wrapped.
func encryption_authenticate(err error) bool {
	var http mautrix.HTTPError
	return errors.As(err, &http) && http.IsStatus(401)
}

// setup makes the account's cross-signing keys, its secret storage and its
// key backup, signs the device, and answers the recovery key, shown to the
// user once. A linked account's server may want the account's password to
// take new cross-signing keys; it is used and not kept.
func (d *encryption_matrix) setup(ctx context.Context, password string) (string, error) {
	var uia mautrix.UIACallback
	if password != "" {
		uia = func(answer *mautrix.RespUserInteractive) any {
			return &mautrix.ReqUIAuthLogin{
				BaseAuthData: mautrix.BaseAuthData{Type: mautrix.AuthTypePassword, Session: answer.Session},
				User:         d.address,
				Password:     password,
			}
		}
	}
	recovery, keys, err := d.machine.GenerateAndUploadCrossSigningKeys(ctx, uia, "")
	if encryption_authenticate(err) {
		return "", encryption_password_needed
	}
	if err != nil {
		return "", err
	}
	if err := d.keep(ctx, keys); err != nil {
		return "", err
	}
	if err := d.machine.SignOwnDevice(ctx, d.machine.OwnIdentity()); err != nil {
		return "", err
	}
	if err := d.machine.SignOwnMasterKey(ctx); err != nil {
		return "", err
	}
	// The key backup, its key kept in secret storage under the recovery
	// key and here.
	key, err := d.ssss(ctx, recovery)
	if err != nil {
		return "", err
	}
	backed, err := backup.NewMegolmBackupKey()
	if err != nil {
		return "", err
	}
	auth := backup.MegolmAuthData{PublicKey: id.Ed25519(base64.RawStdEncoding.EncodeToString(backed.PublicKey().Bytes()))}
	signature, err := d.machine.GetAccount().SignJSON(map[string]any{"public_key": auth.PublicKey})
	if err != nil {
		return "", err
	}
	auth.Signatures = signatures.NewSingleSignature(id.UserID(d.address), id.KeyAlgorithmEd25519, d.device, signature)
	made, err := d.client.CreateKeyBackupVersion(ctx, &mautrix.ReqRoomKeysVersionCreate[backup.MegolmAuthData]{Algorithm: id.KeyBackupAlgorithmMegolmBackupV1, AuthData: auth})
	if err != nil {
		return "", err
	}
	if err := d.machine.SSSS.SetEncryptedAccountData(ctx, event.AccountDataMegolmBackupKey, backed.Bytes(), key); err != nil {
		return "", err
	}
	d.machine.CryptoStore.PutSecret(ctx, id.SecretMegolmBackupV1, base64.RawStdEncoding.EncodeToString(backed.Bytes()))
	d.backup_version_set(ctx, made.Version)
	d.backup_all(ctx)
	return recovery, nil
}

// encryption_password_needed is a setup the account's server wants its
// password for.
var encryption_password_needed = errors.New("the account's password is needed")

// keep keeps the account's cross-signing private keys among the device's
// secrets, so they sign the user's other devices after a restart.
func (d *encryption_matrix) keep(ctx context.Context, keys *crypto.CrossSigningKeysCache) error {
	if keys == nil {
		return nil
	}
	seeds := map[id.Secret][]byte{id.SecretXSMaster: keys.MasterKey.Seed(), id.SecretXSSelfSigning: keys.SelfSigningKey.Seed(), id.SecretXSUserSigning: keys.UserSigningKey.Seed()}
	for name, seed := range seeds {
		if err := d.machine.CryptoStore.PutSecret(ctx, name, base64.RawStdEncoding.EncodeToString(seed)); err != nil {
			return err
		}
	}
	return nil
}

// restore takes the cross-signing private keys and the key backup's
// version from the device's secrets, where it has them.
func (d *encryption_matrix) restore(ctx context.Context) {
	master, _ := d.machine.CryptoStore.GetSecret(ctx, id.SecretXSMaster)
	self, _ := d.machine.CryptoStore.GetSecret(ctx, id.SecretXSSelfSigning)
	user, _ := d.machine.CryptoStore.GetSecret(ctx, id.SecretXSUserSigning)
	if master != "" && self != "" && user != "" {
		d.machine.ImportCrossSigningKeys(crypto.CrossSigningSeeds{MasterKey: encryption_unbase64(master), SelfSigningKey: encryption_unbase64(self), UserSigningKey: encryption_unbase64(user)})
	}
	if secret, _ := d.machine.CryptoStore.GetSecret(ctx, id.SecretMegolmBackupV1); secret != "" {
		if key, err := backup.MegolmBackupKeyFromBytes(encryption_unbase64(secret)); err == nil {
			if version, err := d.machine.GetAndVerifyLatestKeyBackupVersion(ctx, key); err == nil && version != nil {
				d.backup_version_set(ctx, version.Version)
			}
		}
	}
}

// ssss is the secret storage key a recovery key unlocks.
func (d *encryption_matrix) ssss(ctx context.Context, recovery string) (*ssss.Key, error) {
	identifier, data, err := d.machine.SSSS.GetDefaultKeyData(ctx)
	if err != nil {
		return nil, err
	}
	key, err := data.VerifyRecoveryKey(identifier, recovery)
	if err != nil && !errors.Is(err, ssss.ErrUnverifiableKey) {
		return nil, err
	}
	return key, nil
}

// encryption_recovery_refused is a recovery key that is not the account's,
// and encryption_recovery_missing an account with no secret storage to take
// one against.
var (
	encryption_recovery_refused = errors.New("that is not the account's recovery key")
	encryption_recovery_missing = errors.New("the account has no recovery set up")
)

// recover takes a recovery key the user set up on another client: the
// account's cross-signing keys, which sign this device, and the history's
// keys from the key backup, with which the messages that waited are read. A
// key is refused only where it is not the account's; a failure of anything
// else - the account's server, secret storage without a key in it - is
// answered as itself.
func (d *encryption_matrix) recover(ctx context.Context, recovery string) (int, error) {
	_, data, err := d.machine.SSSS.GetDefaultKeyData(ctx)
	if errors.Is(err, ssss.ErrNoDefaultKeyID) || errors.Is(err, mautrix.MNotFound) {
		return 0, encryption_recovery_missing
	}
	if err != nil {
		return 0, err
	}
	if err := d.machine.VerifyWithRecoveryKey(ctx, recovery); err != nil {
		// A key secret storage cannot check is told wrong only by what it
		// fails to open.
		unverifiable := data.MAC == "" || data.IV == ""
		if errors.Is(err, ssss.ErrIncorrectSSSSKey) || errors.Is(err, ssss.ErrInvalidRecoveryKey) || (unverifiable && errors.Is(err, ssss.ErrKeyDataMACMismatch)) {
			return 0, encryption_recovery_refused
		}
		return 0, err
	}
	key, err := d.ssss(ctx, recovery)
	if err != nil {
		return 0, err
	}
	if d.machine.CrossSigningKeys != nil {
		d.keep(ctx, d.machine.CrossSigningKeys)
	}
	restored := 0
	if secret, err := d.machine.SSSS.GetDecryptedAccountData(ctx, event.AccountDataMegolmBackupKey, key); err == nil {
		if backed, err := backup.MegolmBackupKeyFromBytes(secret); err == nil {
			d.machine.CryptoStore.PutSecret(ctx, id.SecretMegolmBackupV1, base64.RawStdEncoding.EncodeToString(backed.Bytes()))
			before := d.count(ctx)
			if version, err := d.machine.DownloadAndStoreLatestKeyBackup(ctx, backed); err == nil {
				d.backup_version_set(ctx, version)
			}
			restored = d.count(ctx) - before
		}
	}
	d.retry()
	return max(restored, 0), nil
}

// count is how many room keys the device holds.
func (d *encryption_matrix) count(ctx context.Context) int {
	row, _ := encryption_database(d.user).row("select count(*) as n from crypto_megolm_inbound_session where account_id=?", d.account)
	return int(row_int(row, "n"))
}

// retry reads again every event that waited for a key (reread), as its key
// may have come unseen, or the apps not have taken it when it was read
// (received). It reads away from the caller, which may hold the user's
// closure (encryption_unquiet), and one session after another on one
// goroutine, as anyone who can send to the account can add sessions to wait.
// Those that have waited their thirty days go first, unread
// (encryption_expire). The changes to its verifications the apps did not
// take are told after (announce). For a user closing or being restored it
// reads nothing, as the apps would take none of it (linked_inbound, by
// user_quiet_status: a suspension alone leaves it theirs): the rows and the
// changes wait for the user to be shown again (encryption_unquiet).
func (d *encryption_matrix) retry() {
	encryption_running.Go(func() {
		guard("encryption retry", nil, func() {
			db := encryption_database(d.user)
			encryption_expire(db, d.account)
			if user_quiet_status(d.user.UID) {
				return
			}
			rows, _ := db.rows("select distinct room, session from pending where account=?", d.account)
			for _, row := range rows {
				d.reread(id.RoomID(row_string(row, "room")), id.SessionID(row_string(row, "session")))
			}
			d.announce()
		})
	})
}

// backup_all puts every room key the device holds in the account's backup,
// in one request.
func (d *encryption_matrix) backup_all(ctx context.Context) {
	rows, _ := encryption_database(d.user).rows("select room_id, session_id from crypto_megolm_inbound_session where account_id=?", d.account)
	sessions := map[id.RoomID][]id.SessionID{}
	for _, row := range rows {
		room := id.RoomID(row_string(row, "room_id"))
		sessions[room] = append(sessions[room], id.SessionID(row_string(row, "session_id")))
	}
	if len(sessions) > 0 {
		d.backup_put(ctx, sessions)
	}
}

// backup_version is the version of the account's key backup the device puts
// room keys in, "" for none, read under versioning.
func (d *encryption_matrix) backup_version() id.KeyBackupVersion {
	d.versioning.Lock()
	defer d.versioning.Unlock()
	return d.machine.KeyBackupVersion()
}

// backup_version_set records the version of the account's key backup the
// device puts room keys in, under versioning, and saves the account with it
// under lock, where the syncs save it: one saving it beside a sync would
// pickle the Olm account while the sync changes it, and the sync's save,
// having read the version before, could land after this one and keep none.
func (d *encryption_matrix) backup_version_set(ctx context.Context, version id.KeyBackupVersion) {
	d.lock.Lock()
	defer d.lock.Unlock()
	d.versioning.Lock()
	defer d.versioning.Unlock()
	d.machine.SetKeyBackupVersion(ctx, version)
}

// backup_put seals room keys under the backup's key and puts them in the
// account's backup.
func (d *encryption_matrix) backup_put(ctx context.Context, sessions map[id.RoomID][]id.SessionID) {
	version := d.backup_version()
	if version == "" {
		return
	}
	failed := func(err error) {
		debug("Encryption: account %s: room keys not backed up: %v", d.account, err)
	}
	secret, err := d.machine.CryptoStore.GetSecret(ctx, id.SecretMegolmBackupV1)
	if err != nil || secret == "" {
		failed(fmt.Errorf("no backup key: %v", err))
		return
	}
	key, err := backup.MegolmBackupKeyFromBytes(encryption_unbase64(secret))
	if err != nil {
		failed(err)
		return
	}
	request := &mautrix.ReqKeyBackup{Rooms: map[id.RoomID]mautrix.ReqRoomKeyBackup{}}
	for room, ids := range sessions {
		for _, session := range ids {
			igs, err := d.machine.CryptoStore.GetGroupSession(ctx, room, session)
			if err != nil || igs == nil {
				failed(fmt.Errorf("no session %s: %v", session, err))
				continue
			}
			first := igs.Internal.FirstKnownIndex()
			exported, err := igs.Internal.Export(first)
			if err != nil {
				failed(err)
				continue
			}
			sealed, err := backup.EncryptSessionData(key, backup.MegolmSessionData{
				Algorithm:          id.AlgorithmMegolmV1,
				ForwardingKeyChain: igs.ForwardingChains,
				SenderClaimedKeys:  backup.SenderClaimedKeys{Ed25519: igs.SigningKey},
				SenderKey:          igs.SenderKey,
				SessionKey:         string(exported),
			})
			if err != nil {
				failed(err)
				continue
			}
			if request.Rooms[room].Sessions == nil {
				request.Rooms[room] = mautrix.ReqRoomKeyBackup{Sessions: map[id.SessionID]mautrix.ReqKeyBackupData{}}
			}
			request.Rooms[room].Sessions[session] = mautrix.ReqKeyBackupData{
				FirstMessageIndex: int(first),
				ForwardedCount:    len(igs.ForwardingChains),
				IsVerified:        false,
				SessionData:       json.RawMessage(json_encode(sealed)),
			}
		}
	}
	if len(request.Rooms) == 0 {
		return
	}
	if _, err := d.client.PutKeysInBackup(ctx, version, request); err != nil {
		failed(err)
	}
}

// status is the device as the apps show it.
func (d *encryption_matrix) status(ctx context.Context) map[string]any {
	identity := d.machine.OwnIdentity()
	keys, _ := d.machine.GetOwnCrossSigningPublicKeys(ctx)
	_, verified, _ := d.machine.GetOwnVerificationStatus(ctx)
	_, data, _ := d.machine.SSSS.GetDefaultKeyData(ctx)
	return map[string]any{
		"network":     "matrix",
		"address":     d.address,
		"device":      d.device,
		"fingerprint": identity.SigningKey.Fingerprint(),
		"signing":     keys != nil,
		"keys":        d.machine.CrossSigningKeys != nil,
		"verified":    verified,
		"recovery":    data != nil,
		"backup":      d.backup_version() != "",
	}
}

// devices are a person's devices, the user's own among them.
func (d *encryption_matrix) devices(ctx context.Context, person string) []map[string]any {
	found, err := d.machine.FetchKeys(ctx, []id.UserID{id.UserID(person)}, true)
	if err != nil {
		return nil
	}
	var out []map[string]any
	for device, info := range found[id.UserID(person)] {
		out = append(out, map[string]any{
			"id":          device.String(),
			"name":        info.Name,
			"fingerprint": info.SigningKey.Fingerprint(),
			"verified":    d.machine.IsDeviceTrusted(ctx, info),
			"own":         person == d.address && device.String() == d.device,
		})
	}
	slices.SortFunc(out, func(a, b map[string]any) int { return strings.Compare(a["id"].(string), b["id"].(string)) })
	return out
}

// === The apps' functions ===

var api_account_encryption = sls.FromStringDict(sl.String("mochi.account.encryption"), sl.StringDict{
	"act":           sl.NewBuiltin("mochi.account.encryption.act", api_account_encryption_act),
	"devices":       sl.NewBuiltin("mochi.account.encryption.devices", api_account_encryption_devices),
	"recover":       sl.NewBuiltin("mochi.account.encryption.recover", api_account_encryption_recover),
	"setup":         sl.NewBuiltin("mochi.account.encryption.setup", api_account_encryption_setup),
	"status":        sl.NewBuiltin("mochi.account.encryption.status", api_account_encryption_status),
	"trust":         sl.NewBuiltin("mochi.account.encryption.trust", api_account_encryption_trust),
	"verifications": sl.NewBuiltin("mochi.account.encryption.verifications", api_account_encryption_verifications),
	"verify":        sl.NewBuiltin("mochi.account.encryption.verify", api_account_encryption_verify),
})

// encryption_device is the encryption device of a Matrix or XMPP account the
// app acts on: one of the two.
func encryption_device(t *sl.Thread, fn *sl.Builtin, account string) (*encryption_matrix, *omemo_device, error) {
	user, row, _, err := account_acting_on(t, fn, account, "matrix", "xmpp")
	if err != nil {
		return nil, nil, err
	}
	switch row_string(row, "type") {
	case "matrix":
		d, err := encryption_matrix_of(user, account)
		return d, nil, err
	case "xmpp":
		d, err := omemo_device_of(user, account)
		if err == nil && !d.published.Load() {
			omemo_start(user, account)
		}
		return nil, d, err
	}
	return nil, nil, fmt.Errorf("the account has no encryption device")
}

// encryption_matrix_only is the Matrix device of an account, for what only
// Matrix has.
func encryption_matrix_only(t *sl.Thread, fn *sl.Builtin, account string) (*encryption_matrix, error) {
	m, _, err := encryption_device(t, fn, account)
	if err != nil {
		return nil, err
	}
	if m == nil {
		return nil, fmt.Errorf("only a Matrix account has this")
	}
	return m, nil
}

// mochi.account.encryption.status(account) -> dict: The encryption device of a Matrix or XMPP account, which core holds and which decrypts the account's messages before the app hears them: {network, address, device, ...}; on Matrix its fingerprint and whether the account has cross-signing keys (signing) and this device holds them (keys), whether this device is verified, whether secret storage holds a recovery key (recovery) and whether its room keys are backed up (backup); on XMPP its OMEMO fingerprints, one for each version (fingerprints: [{version, fingerprint}]). Requires the account's permission
func api_account_encryption_status(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account); err != nil {
		return nil, err
	}
	m, o, err := encryption_device(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if m != nil {
		return sl_encode(m.status(thread_context(t))), nil
	}
	return sl_encode(o.status()), nil
}

// mochi.account.encryption.devices(account, person) -> list: A person's devices on a Matrix or XMPP account's network, the user's own address naming theirs, someone in an XMPP room named as the room shows them (room@service/nick) being the person it shows them to be: [{id, name, fingerprint, verified, own}] on Matrix, [{id, version, fingerprint, trust, own}] on XMPP, trust being verified, distrusted or undecided. Requires the account's permission
func api_account_encryption_devices(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, person string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "person", &person); err != nil {
		return nil, err
	}
	m, o, err := encryption_device(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if m != nil {
		return sl_encode(m.devices(thread_context(t), person)), nil
	}
	address, ok := o.person(person)
	if !ok {
		return sl_error(fn, "invalid person")
	}
	found, err := o.devices(thread_context(t), address)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(found), nil
}

// mochi.account.encryption.trust(account, person, device, trust, fingerprint="") -> None or dict: Record the user's word on a device of a person's, having compared its fingerprint: "verified", "distrusted", or "undecided" to take it back. On XMPP a distrust is on every identity the device has presented, and "undecided" with no fingerprint takes the word back on all of them; any other word is on the identity whose fingerprint is given, the one the user compared, or with none on the identity the device last presented: where the device has presented no identity with the fingerprint given nothing is recorded and {refused: "changed"} answered. An XMPP person's devices are trusted blindly until one is verified, after which only those verified are encrypted to; a distrusted device is neither encrypted to nor read; and a device presenting an identity other than the one the user verified or distrusted for it is refused until the user decides on the new one. Requires the account's permission
func api_account_encryption_trust(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, person, device, trust, fingerprint string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "person", &person, "device", &device, "trust", &trust, "fingerprint?", &fingerprint); err != nil {
		return nil, err
	}
	if trust != "verified" && trust != "distrusted" && trust != "undecided" {
		return sl_error(fn, "invalid trust")
	}
	m, o, err := encryption_device(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if m != nil {
		if err := m.trust(thread_context(t), person, device, trust); err != nil {
			return sl_error(fn, "%v", err)
		}
		return sl.None, nil
	}
	address, ok := o.person(person)
	id, failure := strconv.ParseUint(device, 10, 32)
	if !ok || failure != nil {
		return sl_error(fn, "invalid device")
	}
	if err := o.trust(address, uint32(id), trust, fingerprint); errors.Is(err, omemo_uncompared) {
		return sl_encode(map[string]any{"refused": "changed"}), nil
	} else if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl.None, nil
}

// mochi.account.encryption.verify(account, person, room="") -> dict: Ask to verify a Matrix account's other devices, the user's own address naming them, or a person in a room the two share, by comparing emoji: the verification as encryption.verifications lists it, or {recovery: True} where core's device does not yet hold the account's cross-signing keys, which a verification ends by signing with: recovery is set up, or its key entered, first. Requires the account's permission
func api_account_encryption_verify(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, person, room string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "person", &person, "room?", &room); err != nil {
		return nil, err
	}
	m, err := encryption_matrix_only(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	v, err := m.verify(thread_context(t), person, room)
	if errors.Is(err, encryption_signing_needed) {
		return sl_encode(map[string]any{"recovery": true}), nil
	}
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(encryption_plain(v)), nil
}

// mochi.account.encryption.verifications(account) -> list: A Matrix account's verifications under way and those ended in the last minutes, oldest first: [{flow, person, device, room, phase, started, emoji, names, reason, updated}], phase being requested, ready, compare (emoji and their names given), confirmed (this side confirmed the emoji, the other has yet to), done or cancelled, started whether this side asked. Each change to one is also handed to the user's chat app by linked/receive as an event of kind "verification" with these fields. An XMPP account has none. Requires the account's permission
func api_account_encryption_verifications(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account); err != nil {
		return nil, err
	}
	m, _, err := encryption_device(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	if m == nil {
		return sl.NewList(nil), nil
	}
	return sl_encode(encryption_plain(m.verifications())), nil
}

// encryption_plain is a value as the apps are given it: its JSON's maps and
// lists.
func encryption_plain(v any) any {
	var out any
	json.Unmarshal([]byte(json_encode(v)), &out)
	if out == nil {
		return []any{}
	}
	return out
}

// mochi.account.encryption.act(account, flow, action) -> dict: Take a step of a Matrix account's verification: "accept" one asked of the user, "start" comparing emoji, "confirm" they match, "mismatch" when they do not, or "cancel". Answers {} or, accepting before core's device holds the account's cross-signing keys, {recovery: True}. Requires the account's permission
func api_account_encryption_act(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, flow, action string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "flow", &flow, "action", &action); err != nil {
		return nil, err
	}
	m, err := encryption_matrix_only(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	err = m.act(thread_context(t), flow, action)
	if errors.Is(err, encryption_signing_needed) {
		return sl_encode(map[string]any{"recovery": true}), nil
	}
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(map[string]any{}), nil
}

// mochi.account.encryption.setup(account, password="") -> dict: Make a Matrix account's cross-signing keys, its secret storage and its key backup, and sign its device: {recovery} with the recovery key, shown to the user once for their other clients. A linked account's server may want the account's password first, when the answer is {password: True}; the password is used and not kept. Requires the account's permission
func api_account_encryption_setup(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, password string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "password?", &password); err != nil {
		return nil, err
	}
	m, err := encryption_matrix_only(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	recovery, err := m.setup(thread_context(t), password)
	if errors.Is(err, encryption_password_needed) {
		return sl_encode(map[string]any{"password": true}), nil
	}
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	return sl_encode(map[string]any{"recovery": recovery}), nil
}

// mochi.account.encryption.recover(account, key) -> dict: Take a Matrix account's recovery key set up on another client: the account's cross-signing keys, which sign core's device, and the room keys of its history from the key backup, with which the messages that waited are read. Answers {restored} with how many room keys came; {refused: True} where the key is not the account's; {missing: True} where the account has no recovery set up to take a key against; or {failed} with why where anything else failed, the account's server not answering say. For one release missing and failed also carry refused: True, for apps that read only refused. Requires the account's permission
func api_account_encryption_recover(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var account, key string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "account", &account, "key", &key); err != nil {
		return nil, err
	}
	m, err := encryption_matrix_only(t, fn, account)
	if err != nil {
		return sl_error(fn, "%v", err)
	}
	restored, err := m.recover(thread_context(t), strings.TrimSpace(key))
	// refused beside missing and failed is for apps that read only refused,
	// which this release keeps answering: drop it once chat reads them.
	switch {
	case errors.Is(err, encryption_recovery_refused):
		return sl_encode(map[string]any{"refused": true}), nil
	case errors.Is(err, encryption_recovery_missing):
		return sl_encode(map[string]any{"missing": true, "refused": true}), nil
	case err != nil:
		return sl_encode(map[string]any{"failed": err.Error(), "refused": true}), nil
	}
	return sl_encode(map[string]any{"restored": restored}), nil
}

// trust records the user's word on a Matrix device of someone's, compared by
// its fingerprint.
func (d *encryption_matrix) trust(ctx context.Context, person string, device string, trust string) error {
	found, err := d.machine.GetOrFetchDevice(ctx, id.UserID(person), id.DeviceID(device))
	if err != nil || found == nil {
		return fmt.Errorf("unknown device")
	}
	switch trust {
	case "verified":
		found.Trust = id.TrustStateVerified
	case "distrusted":
		found.Trust = id.TrustStateBlacklisted
	default:
		found.Trust = id.TrustStateUnset
	}
	return d.machine.CryptoStore.PutDevice(ctx, id.UserID(person), found)
}
