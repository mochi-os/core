// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Mochi server: OMEMO devices
//
// Each of a user's XMPP accounts, hosted or linked, has one OMEMO device here
// (the federation plan, phase 27), in both versions: one identity and one set
// of one-time pre-keys serve both, each version with its own device list,
// bundle and sessions (ratchet.go). The device is published in the account's
// device lists on its own server, open to anyone, and a hosted account's
// device lists are its own publishing service's (bookmarks.go).
//
// A message to the account is decrypted as it comes, before the apps hear it;
// one that cannot be is handed on as encrypted and unread. A message of a
// conversation goes encrypted while its person has devices: to every usable
// device of theirs and of the account's own, in the version each speaks, its
// file shared encrypted (an aesgcm address). A room's message goes encrypted
// where the room shows who its people are and each of them has devices. Once
// a conversation has been encrypted it stays so: a person the account had a
// session or an identity for who lists no devices, or someone in a room that
// went encrypted shown only by their nick or with none, is an error, and the
// message goes in the clear only where the user chooses so.
//
// An identity is a device's key, not its id: a device that presents another
// key is another identity. A person's devices are trusted blindly until the
// user verifies one of them, after which a new one waits for the user; a
// device the user distrusts is neither encrypted to nor read; and a device
// that presents a key other than the one the user verified or distrusted for
// it is refused, its session kept, and the apps told its identity changed.

package main

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	mathrand "math/rand/v2"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mellium.im/xmpp/jid"
)

// The device's nodes in each version, and the namespaces of what goes with
// its messages.
const (
	omemo_legacy_list   = omemo_legacy + ".devicelist"
	omemo_legacy_bundle = omemo_legacy + ".bundles:"
	omemo_current_list  = omemo_current + ":devices"
	omemo_current_nodes = omemo_current + ":bundles"
	omemo_ns_envelope   = "urn:xmpp:sce:1"
	omemo_ns_hints      = "urn:xmpp:hints"
	omemo_ns_eme        = "urn:xmpp:eme:0"
)

// How many one-time pre-keys the device publishes, how long a signed pre-key
// is used and then kept, how long a person's device lists are read again
// after, how long a message the device read is kept to be given again as an
// archive gives it back, and how often what is older goes.
var (
	omemo_prekeys  = 100
	omemo_rotation = int64(30 * 86400)
	omemo_fresh    = int64(300)
	omemo_kept     = int64(30 * 86400)
	omemo_pruning  = int64(3600)
)

// Why a device's message or bundle is refused: a key the user distrusts, or a
// key other than the one the user verified or distrusted for the device.
var (
	omemo_distrusted = errors.New("the user distrusts the sending device")
	omemo_changed    = errors.New("the device presents an identity other than the one the user decided on")
)

// omemo_uncompared is the user's word on a device given with a fingerprint
// that is no longer the device's: its identity changed since they compared.
var omemo_uncompared = errors.New("the device's identity is no longer the one compared")

// omemo_downgrade is a message that would go in the clear in a conversation
// that was encrypted: a person who had devices lists none, or someone in a
// room that went encrypted is shown only by their nick or has none.
var omemo_downgrade = errors.New("the conversation was encrypted and can no longer be encrypted to everyone in it")

// omemo_unreachable is a message none of whose recipients' listed devices
// could be encrypted to: none had a session or a bundle, or the user trusts
// none of them.
var omemo_unreachable = errors.New("no device of theirs can be encrypted to")

// omemo_fallback is the text clients that cannot read OMEMO show for an
// encrypted message, the protocol's own.
const omemo_fallback = "I sent you an OMEMO encrypted message but your client doesn't seem to support that." // i18n-ok: protocol text other clients show, not Mochi's

// An omemo_device is the OMEMO device of one of a user's XMPP accounts.
type omemo_device struct {
	user     *User
	account  string
	address  jid.JID
	id       uint32
	identity omemo_pair
	hosted   *xmpp_account
	linked   *linked

	// lock holds the device while a message is sealed or opened, its
	// sessions changing as it is. It is never held across a request: a
	// linked account's answers are read by the session's handler, which
	// takes it to open what arrives.
	lock sync.Mutex
	// announcing holds the device while it is published, one publication
	// at a time.
	announcing sync.Mutex
	// published records that the device's bundles and lists went to the
	// account's server since it was opened.
	published atomic.Bool
	// pruned is when the messages the device read last went once they
	// were older than omemo_kept.
	pruned atomic.Int64
	// withdrawn records that the device took itself out of the account's
	// lists as the account goes, which a change its server tells of then
	// does not undo.
	withdrawn atomic.Bool

	// listing orders the device lists kept for someone in a version: writes
	// counts the lists kept, and touches every change, a list kept or one
	// told of without the list, both of which a read takes before it asks,
	// so that an answer a publication or a told list overtook is not kept
	// over it, and one a change told of without the list overtook is asked
	// again; reading are the reads asked and not yet answered, which another
	// read of the same list waits on rather than asking again. It is never
	// held across a request.
	listing sync.Mutex
	writes  map[string]uint64
	touches map[string]uint64
	reading map[string]*omemo_reading
	// relisting are the lists being read again for a change told of without
	// the list (heard), one read at a time each: true where another such
	// change came meanwhile, which has the list read once more. It is held
	// under listing.
	relisting map[string]bool
}

// An omemo_reading is a read of someone's device list from their server,
// which other reads of the list wait on.
type omemo_reading struct {
	done    chan struct{}
	devices []uint32
	err     error
}

var (
	omemo_lock    sync.Mutex
	omemo_devices = map[string]*omemo_device{}
	// omemo_opening makes devices one at a time: a session's first message
	// and its publication open the same new device together.
	omemo_opening sync.Mutex
)

// An omemo_item is an item of a node as read.
type omemo_item struct {
	ID    string `xml:"id,attr"`
	Inner string `xml:",innerxml"`
}

// omemo_tables makes the device's tables in the user's encryption database.
func omemo_tables(db *DB) {
	db.exec("create table if not exists omemo (account text not null primary key, device integer not null, identity text not null, next integer not null, created integer not null)")
	db.exec("create table if not exists signed (account text not null, id integer not null, key text not null, legacy text not null, current text not null, created integer not null, primary key (account, id))")
	db.exec("create table if not exists prekeys (account text not null, id integer not null, key text not null, primary key (account, id))")
	db.exec("create table if not exists sessions (account text not null, version text not null, person text not null, device integer not null, state text not null, updated integer not null, primary key (account, version, person, device))")
	db.exec("create table if not exists identities (account text not null, person text not null, device integer not null, key text not null, trust text not null default '', created integer not null, primary key (account, person, device))")
	db.exec("create table if not exists lists (account text not null, person text not null, version text not null, devices text not null, fetched integer not null, primary key (account, person, version))")
	db.exec("create table if not exists opened (account text not null, digest text not null, body text not null, created integer not null, primary key (account, digest))")
}

// encryption_upgrade_4 records when each OMEMO identity was last presented, in
// a bundle, a key exchange or a session's message, so the key a device uses is
// told from one presented once and refused; and keeps with each message an
// OMEMO device read whom it was from, the room or none, whom it was for and
// whether it was the account's own, so what was read is given again only for
// a message come as it came, and let go only on a withdrawal by its sender or
// its room. What was read before this step holds none of that and goes.
func encryption_upgrade_4(db *DB) error {
	for _, c := range []struct{ table, name, statement string }{
		{"identities", "presented", "alter table identities add column presented integer not null default 0"},
		{"opened", "sender", "alter table opened add column sender text not null default ''"},
		{"opened", "room", "alter table opened add column room text not null default ''"},
		{"opened", "recipient", "alter table opened add column recipient text not null default ''"},
		{"opened", "own", "alter table opened add column own integer not null default 0"},
	} {
		found, err := db.exists("select 1 from pragma_table_info(?) where name=?", c.table, c.name)
		if err != nil {
			return err
		}
		if !found {
			if err := db.exec_e(c.statement); err != nil {
				return err
			}
		}
	}
	for _, statement := range []string{
		"update identities set presented=created where presented=0",
		"delete from opened where sender=''",
	} {
		if err := db.exec_e(statement); err != nil {
			return err
		}
	}
	return nil
}

// omemo_database is the user's encryption database, where the devices keep
// their keys and sessions.
func omemo_database(user *User) *DB {
	return encryption_database(user)
}

// omemo_not_xmpp is omemo_device_of's answer for an account that is not an
// XMPP account, which has no device: the one failure that says a message is
// not one to encrypt.
var omemo_not_xmpp = errors.New("not an XMPP account")

// omemo_device_of is the device of a user's XMPP account, made the first
// time: its id, not one the account's lists hold, its identity, its signed
// pre-key and its one-time pre-keys, kept together or, where a write fails,
// not at all, the failure answered.
func omemo_device_of(user *User, account string) (*omemo_device, error) {
	key := user.UID + "|" + account
	omemo_lock.Lock()
	d := omemo_devices[key]
	omemo_lock.Unlock()
	if d != nil {
		return d, nil
	}
	omemo_opening.Lock()
	defer omemo_opening.Unlock()
	omemo_lock.Lock()
	d = omemo_devices[key]
	omemo_lock.Unlock()
	if d != nil {
		return d, nil
	}
	row, _ := db_user_brief(user, "user").row("select * from accounts where id=?", account)
	d = &omemo_device{user: user, account: account}
	if a := xmpp_hosted_of(user, row); a != nil {
		d.hosted, d.address = a, a.address
	} else if l := linked_from(user, row); l != nil && l.kind == "xmpp" {
		address, err := xmpp_address(l.get("address"))
		if err != nil {
			return nil, err
		}
		d.linked, d.address = l, address.Bare()
	} else {
		return nil, omemo_not_xmpp
	}
	db := omemo_database(user)
	if db == nil {
		return nil, omemo_unopened
	}
	found, err := db.row("select device, identity from omemo where account=?", account)
	if err != nil {
		return nil, fmt.Errorf("the device could not be read: %w", err)
	}
	if found != nil {
		d.id = uint32(row_int(found, "device"))
		json.Unmarshal([]byte(row_string(found, "identity")), &d.identity)
	} else {
		var buffer [4]byte
		for d.id == 0 {
			rand.Read(buffer[:])
			d.id = binary.BigEndian.Uint32(buffer[:]) & 0x7fffffff
		}
		d.identity = omemo_generate()
		if err := omemo_atomic(db, d.create); err != nil {
			return nil, fmt.Errorf("the device was not made: %w", err)
		}
	}
	omemo_lock.Lock()
	if existing := omemo_devices[key]; existing != nil {
		d = existing
	} else {
		omemo_devices[key] = d
	}
	omemo_lock.Unlock()
	return d, nil
}

// omemo_device_close forgets a device, as its account goes.
func omemo_device_close(user *User, account string) {
	omemo_lock.Lock()
	delete(omemo_devices, user.UID+"|"+account)
	omemo_lock.Unlock()
	if db := omemo_database(user); db != nil {
		for _, table := range []string{"omemo", "signed", "prekeys", "sessions", "identities", "lists", "opened", "rooms"} {
			db.exec("delete from "+table+" where account=?", account)
		}
	}
}

// create keeps a new device: its id and identity, its signed pre-key and its
// one-time pre-keys.
func (d *omemo_device) create(tx *sql.Tx) error {
	if _, err := tx.Exec("insert into omemo (account, device, identity, next, created) values (?, ?, ?, ?, ?)", d.account, d.id, json_encode(d.identity), omemo_prekeys+1, now()); err != nil {
		return err
	}
	if err := d.rotate(tx); err != nil {
		return err
	}
	for i := 1; i <= omemo_prekeys; i++ {
		if _, err := tx.Exec("insert into prekeys (account, id, key) values (?, ?, ?)", d.account, i, json_encode(omemo_generate())); err != nil {
			return err
		}
	}
	return nil
}

// omemo_atomic makes a device's writes in one transaction, all of them or,
// where one fails, none: a device is never left half made, nor its pre-keys
// half replaced.
func omemo_atomic(db *DB, work func(*sql.Tx) error) error {
	tx, err := db.internal.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := work(tx); err != nil {
		return err
	}
	return tx.Commit()
}

// rotate makes a new signed pre-key, signed for each version, keeping the one
// before it for key exchanges made with it. Its first statement writes, so
// the transaction it runs in takes the database's write lock before reading.
func (d *omemo_device) rotate(tx *sql.Tx) error {
	key := omemo_generate()
	legacy := omemo_sign(d.identity.Private, omemo_typed(key.Public))
	current := omemo_sign(d.identity.Private, key.Public)
	if _, err := tx.Exec("insert into signed (account, id, key, legacy, current, created) select ?, coalesce(max(id), 0)+1, ?, ?, ?, ? from signed where account=?", d.account, json_encode(key), base64.StdEncoding.EncodeToString(legacy), base64.StdEncoding.EncodeToString(current), now(), d.account); err != nil {
		return err
	}
	_, err := tx.Exec("delete from signed where account=? and id<(select max(id) from signed where account=?)-1", d.account, d.account)
	return err
}

// === The network ===

// request sends a request of the device's to an address and reads the
// answer into into: from Mochi's own sessions on a hosted account, through
// the session of a linked one.
func (d *omemo_device) request(ctx context.Context, to jid.JID, kind string, inner string, into any) error {
	if d.hosted != nil {
		answer, err := xmpp_ask(ctx, d.hosted, to, kind, inner)
		if err != nil {
			return err
		}
		if into != nil {
			return answer.decode(into)
		}
		return nil
	}
	c, err := linked_client(d.linked)
	if err != nil {
		return err
	}
	address := ""
	if !to.Equal(d.address) {
		address = ` to="` + xmpp_escape(to.String()) + `"`
	}
	var head xmpp_head
	if into == nil {
		into = &head
	}
	headed, ok := into.(xmpp_headed)
	if !ok {
		return fmt.Errorf("an answer must read its head")
	}
	return c.query(ctx, `<iq xmlns="jabber:client" type="`+kind+`"`+address+`>`+inner+`</iq>`, headed)
}

// send sends a message of the device's: a key exchange's answer.
func (d *omemo_device) send(ctx context.Context, to jid.JID, inner string) error {
	if d.hosted != nil {
		xmpp_route(xmpp_make("message", inner, "type", "chat", "id", uid()), d.hosted.mochi(), to)
		return nil
	}
	c, err := linked_client(d.linked)
	if err != nil {
		return err
	}
	return c.send(ctx, `<message xmlns="jabber:client" to="`+xmpp_escape(to.String())+`" type="chat" id="`+uid()+`">`+inner+`</message>`)
}

// publish publishes an item of a node of the account's, open to anyone. A
// server whose node is set up otherwise is asked to open it first.
func (d *omemo_device) publish(ctx context.Context, node string, item string, payload string, many bool) error {
	maximum := "1"
	if many {
		maximum = "max"
	}
	if d.hosted != nil {
		xmpp_pep_publish(d.hosted, node, item, payload, map[string]string{"pubsub#access_model": "open", "pubsub#max_items": maximum})
		return nil
	}
	options := `<x xmlns="jabber:x:data" type="submit"><field var="FORM_TYPE" type="hidden"><value>http://jabber.org/protocol/pubsub#publish-options</value></field><field var="pubsub#access_model"><value>open</value></field><field var="pubsub#max_items"><value>` + maximum + `</value></field></x>`
	text := `<pubsub xmlns="` + xmpp_ns_pubsub + `"><publish node="` + xmpp_escape(node) + `"><item id="` + xmpp_escape(item) + `">` + payload + `</item></publish><publish-options>` + options + `</publish-options></pubsub>`
	err := d.request(ctx, d.address, "set", text, nil)
	if err != nil && strings.Contains(err.Error(), "precondition-not-met") {
		configure := strings.Replace(options, "pubsub#publish-options", "pubsub#node_config", 1)
		d.request(ctx, d.address, "set", `<pubsub xmlns="`+xmpp_ns_pubsub_owner+`"><configure node="`+xmpp_escape(node)+`">`+configure+`</configure></pubsub>`, nil)
		err = d.request(ctx, d.address, "set", text, nil)
	}
	return err
}

// fetch reads a node of someone's: its items, or those named.
func (d *omemo_device) fetch(ctx context.Context, owner jid.JID, node string, item string) ([]omemo_item, error) {
	named := ""
	if item != "" {
		named = `<item id="` + xmpp_escape(item) + `"/>`
	}
	var answer struct {
		xmpp_head
		Pubsub struct {
			Items struct {
				Item []omemo_item `xml:"item"`
			} `xml:"items"`
		} `xml:"http://jabber.org/protocol/pubsub pubsub"`
	}
	if err := d.request(ctx, owner, "get", `<pubsub xmlns="`+xmpp_ns_pubsub+`"><items node="`+xmpp_escape(node)+`">`+named+`</items></pubsub>`, &answer); err != nil {
		return nil, err
	}
	return answer.Pubsub.Items.Item, nil
}

// === Publishing ===

// announce publishes the device: its bundle in each version, and its id in
// the account's device lists where they do not hold it. It runs once each
// time the device is opened, and again when its keys change.
func (d *omemo_device) announce(ctx context.Context, force bool) error {
	d.announcing.Lock()
	defer d.announcing.Unlock()
	if d.published.Load() && !force {
		return nil
	}
	original, latest, err := d.bundles()
	if err != nil {
		return err
	}
	device := strconv.FormatUint(uint64(d.id), 10)
	if err := d.publish(ctx, omemo_legacy_bundle+device, "current", original, false); err != nil {
		return err
	}
	if err := d.publish(ctx, omemo_current_nodes, device, latest, true); err != nil {
		return err
	}
	for _, version := range []string{omemo_legacy, omemo_current} {
		listed, err := d.listed(ctx, d.address, version, true)
		if err != nil {
			return err
		}
		if slices.Contains(listed, d.id) {
			continue
		}
		if err := d.list_publish(ctx, version, append(listed, d.id)); err != nil {
			return fmt.Errorf("the device list was not published: %w", err)
		}
	}
	d.published.Store(true)
	return nil
}

// omemo_unopened is the error of a device whose user's encryption database
// cannot be opened.
var omemo_unopened = errors.New("the encryption database cannot be opened")

// bundles are the device's bundles in each version, built with the device
// held, its signed pre-key renewed first where it is due.
func (d *omemo_device) bundles() (string, string, error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	db := omemo_database(d.user)
	if db == nil {
		return "", "", omemo_unopened
	}
	signed, _ := db.row("select * from signed where account=? order by id desc limit 1", d.account)
	if signed == nil || row_int(signed, "created") < now()-omemo_rotation {
		if err := omemo_atomic(db, d.rotate); err != nil {
			return "", "", fmt.Errorf("the signed pre-key was not renewed: %w", err)
		}
		signed, _ = db.row("select * from signed where account=? order by id desc limit 1", d.account)
	}
	var key omemo_pair
	json.Unmarshal([]byte(row_string(signed, "key")), &key)
	id := strconv.FormatInt(row_int(signed, "id"), 10)
	prekeys, _ := db.rows("select id, key from prekeys where account=? order by id", d.account)
	var legacy, current strings.Builder
	for _, row := range prekeys {
		var pair omemo_pair
		json.Unmarshal([]byte(row_string(row, "key")), &pair)
		n := strconv.FormatInt(row_int(row, "id"), 10)
		legacy.WriteString(`<preKeyPublic preKeyId="` + n + `">` + base64.StdEncoding.EncodeToString(omemo_typed(pair.Public)) + `</preKeyPublic>`)
		current.WriteString(`<pk id="` + n + `">` + base64.StdEncoding.EncodeToString(pair.Public) + `</pk>`)
	}
	original := `<bundle xmlns="` + omemo_legacy + `"><signedPreKeyPublic signedPreKeyId="` + id + `">` + base64.StdEncoding.EncodeToString(omemo_typed(key.Public)) + `</signedPreKeyPublic><signedPreKeySignature>` + row_string(signed, "legacy") + `</signedPreKeySignature><identityKey>` + base64.StdEncoding.EncodeToString(omemo_typed(d.identity.Public)) + `</identityKey><prekeys>` + legacy.String() + `</prekeys></bundle>`
	latest := `<bundle xmlns="` + omemo_current + `"><spk id="` + id + `">` + base64.StdEncoding.EncodeToString(key.Public) + `</spk><spks>` + row_string(signed, "current") + `</spks><ik>` + base64.StdEncoding.EncodeToString(omemo_identity(d.identity.Public)) + `</ik><prekeys>` + current.String() + `</prekeys></bundle>`
	return original, latest, nil
}

// list_publish publishes the account's device list in a version.
func (d *omemo_device) list_publish(ctx context.Context, version string, devices []uint32) error {
	var b strings.Builder
	for _, id := range devices {
		if version == omemo_current && id == d.id {
			b.WriteString(`<device id="` + strconv.FormatUint(uint64(id), 10) + `" label="Mochi"/>`)
		} else {
			b.WriteString(`<device id="` + strconv.FormatUint(uint64(id), 10) + `"/>`)
		}
	}
	node, payload := omemo_legacy_list, `<list xmlns="`+omemo_legacy+`">`+b.String()+`</list>`
	if version == omemo_current {
		node, payload = omemo_current_list, `<devices xmlns="`+omemo_current+`">`+b.String()+`</devices>`
	}
	err := d.publish(ctx, node, "current", payload, false)
	if err == nil {
		d.list_keep(d.address, version, devices)
	}
	return err
}

// list_key names someone's list in a version in the device's maps.
func omemo_list_key(person jid.JID, version string) string {
	return version + " " + person.String()
}

// list_keep keeps a list of someone's devices that is newer than any read
// asked before it - one published, or a change their server told of - so
// that the reads it overtook keep nothing, and reads asked after it ask
// anew rather than waiting on them.
func (d *omemo_device) list_keep(person jid.JID, version string, devices []uint32) {
	d.listing.Lock()
	defer d.listing.Unlock()
	d.list_write(person, version, devices)
}

// list_write writes a list of someone's devices, the listing lock held.
func (d *omemo_device) list_write(person jid.JID, version string, devices []uint32) {
	key := omemo_list_key(person, version)
	if d.writes == nil {
		d.writes = map[string]uint64{}
	}
	d.writes[key]++
	d.list_touch(person, version)
	omemo_database(d.user).exec_bg("omemo lists", "insert or replace into lists (account, person, version, devices, fetched) values (?, ?, ?, ?, ?)", d.account, person.String(), version, json_encode(devices), now())
}

// list_touch marks someone's list in a version changed, the listing lock
// held: what a read asked before it answers is not kept, and the next read
// asks again.
func (d *omemo_device) list_touch(person jid.JID, version string) {
	key := omemo_list_key(person, version)
	if d.touches == nil {
		d.touches = map[string]uint64{}
	}
	d.touches[key]++
	delete(d.reading, key)
}

// An omemo_mark is how many lists of someone's in a version had been kept,
// and how many changes told of, as a read of it was asked.
type omemo_mark struct {
	writes  uint64
	touches uint64
}

// list_kept is the list of someone's devices kept in a version, nil where
// none is.
func (d *omemo_device) list_kept(person jid.JID, version string) []uint32 {
	row, _ := omemo_database(d.user).row("select devices from lists where account=? and person=? and version=?", d.account, person.String(), version)
	if row == nil {
		return nil
	}
	out := []uint32{}
	json.Unmarshal([]byte(row_string(row, "devices")), &out)
	return out
}

// omemo_unlisted reports whether a failure to read someone's device list is
// an answer that there is nothing to encrypt to: no such list, no such
// account, no publishing service, or a list not shown to the account. A
// server not reached, or not answering, says nothing either way.
func omemo_unlisted(err error) bool {
	for _, condition := range []string{"item-not-found", "forbidden", "service-unavailable", "feature-not-implemented", "not-allowed"} {
		if strings.Contains(err.Error(), condition) {
			return true
		}
	}
	return false
}

// omemo_list_parse is the device ids a device list item holds, and whether
// it holds a list at all: an item can come without its payload.
func omemo_list_parse(payload string) ([]uint32, bool) {
	var list struct {
		XMLName xml.Name
		Devices []struct {
			ID string `xml:"id,attr"`
		} `xml:"device"`
	}
	out := []uint32{}
	if xml.Unmarshal([]byte(payload), &list) != nil || (list.XMLName.Local != "list" && list.XMLName.Local != "devices") {
		return out, false
	}
	for _, device := range list.Devices {
		if n, err := strconv.ParseUint(device.ID, 10, 32); err == nil && n > 0 && n < 1<<31 && !slices.Contains(out, uint32(n)) {
			out = append(out, uint32(n))
		}
	}
	return out, true
}

// listed is someone's devices in a version: the list kept while it is
// fresh and the account is told of changes to it, else one read from their
// server, or read now where fresh is asked for.
func (d *omemo_device) listed(ctx context.Context, person jid.JID, version string, fresh bool) ([]uint32, error) {
	if person.String() == "" {
		return nil, nil
	}
	row, _ := omemo_database(d.user).row("select devices, fetched from lists where account=? and person=? and version=?", d.account, person.String(), version)
	kept := func() []uint32 {
		out := []uint32{}
		json.Unmarshal([]byte(row_string(row, "devices")), &out)
		return out
	}
	if row != nil && !fresh && d.hearing() && row_int(row, "fetched") > now()-omemo_fresh {
		return kept(), nil
	}
	devices, err := d.read(ctx, person, version)
	// Any failure but an answer that lists nothing says nothing of the
	// list: the one last read stands in, unless one read now is asked for.
	if err != nil && row != nil && !fresh {
		return kept(), nil
	}
	return devices, err
}

// hearing is whether the account is told when the device lists it keeps
// change. A linked account's session always announces the notifications it
// wants; a hosted account sends presence, and with it that announcement, only
// while its user shows one, so a list it keeps while they do not may have
// changed unseen.
func (d *omemo_device) hearing() bool {
	if d.hosted == nil {
		return true
	}
	_, _, shown := xmpp_mochi_shown(d.hosted)
	return shown
}

// read asks someone's server for their device list in a version and keeps
// what it answers, unless a newer list was kept while it was asked, which
// it then answers instead. A read of a list already being asked for waits
// on that one.
func (d *omemo_device) read(ctx context.Context, person jid.JID, version string) ([]uint32, error) {
	key := omemo_list_key(person, version)
	d.listing.Lock()
	if r := d.reading[key]; r != nil {
		d.listing.Unlock()
		select {
		case <-r.done:
			return slices.Clone(r.devices), r.err
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	r := &omemo_reading{done: make(chan struct{})}
	if d.reading == nil {
		d.reading = map[string]*omemo_reading{}
	}
	d.reading[key] = r
	mark := omemo_mark{writes: d.writes[key], touches: d.touches[key]}
	d.listing.Unlock()
	defer close(r.done)
	r.devices, r.err = d.ask(ctx, person, version, r, mark)
	return slices.Clone(r.devices), r.err
}

// ask reads someone's device list in a version from their server for read
// r, which took mark before it asked: once, and once more where a change
// was told of without the list while it asked.
func (d *omemo_device) ask(ctx context.Context, person jid.JID, version string, r *omemo_reading, mark omemo_mark) ([]uint32, error) {
	node := omemo_legacy_list
	if version == omemo_current {
		node = omemo_current_list
	}
	for again := true; ; again = false {
		items, err := d.fetch(ctx, person, node, "")
		if devices, settled, err := d.answered(person, version, r, &mark, items, err, again); settled {
			return devices, err
		}
	}
}

// answered is what a read of someone's device list in a version answers from
// what their server answered it, the listing lock taken, and whether that
// settles it. A list kept since the read was asked is newer than its answer,
// and is answered instead. A change told of without the list since then, with
// no list kept, may have come after the answer was given: the list is asked
// for once more, where again, and that answer kept; asked again and changed
// again, the answer is given, the read the change began keeping its own.
func (d *omemo_device) answered(person jid.JID, version string, r *omemo_reading, mark *omemo_mark, items []omemo_item, err error, again bool) ([]uint32, bool, error) {
	key := omemo_list_key(person, version)
	d.listing.Lock()
	defer d.listing.Unlock()
	if d.reading[key] == r {
		delete(d.reading, key)
	}
	if err != nil && !omemo_unlisted(err) {
		return nil, true, err
	}
	if d.writes[key] != mark.writes {
		return d.list_kept(person, version), true, nil
	}
	moved := d.touches[key] != mark.touches
	if moved && again {
		mark.touches = d.touches[key]
		return nil, false, nil
	}
	// A refusal to show it is the person's server's word, the party
	// encryption keeps out, so it does not take away devices once listed:
	// the last list that named any stands.
	if err != nil {
		if kept := d.list_kept(person, version); len(kept) > 0 {
			if !moved {
				omemo_database(d.user).exec_bg("omemo lists", "update lists set fetched=? where account=? and person=? and version=?", now(), d.account, person.String(), version)
			}
			return kept, true, nil
		}
	}
	out := []uint32{}
	if len(items) > 0 {
		out, _ = omemo_list_parse(items[0].Inner)
	}
	if !moved {
		d.list_write(person, version, out)
	}
	return out, true, nil
}

// heard keeps a device list someone's server told of as it changed: the
// account's own, published again where it no longer holds this device. An
// event that does not carry the list says only that it changed, and has
// the list read again: once, however many such events come while it is
// read, and once more after. A list the account does not keep is passed
// over (heeds).
func (d *omemo_device) heard(ctx context.Context, person jid.JID, node string, payload string) {
	version := omemo_legacy
	switch node {
	case omemo_legacy_list:
	case omemo_current_list:
		version = omemo_current
	default:
		return
	}
	// An event the server sends with no sender is of the account's own
	// lists.
	person = person.Bare()
	if person.String() == "" {
		person = d.address
	}
	if !d.heeds(person, version) {
		return
	}
	devices, held := omemo_list_parse(payload)
	if !held {
		key := omemo_list_key(person, version)
		d.listing.Lock()
		if _, running := d.relisting[key]; running {
			d.relisting[key] = true
			d.listing.Unlock()
			return
		}
		if d.relisting == nil {
			d.relisting = map[string]bool{}
		}
		d.relisting[key] = false
		d.list_touch(person, version)
		d.listing.Unlock()
		encryption_running.Go(func() {
			for {
				guard("OMEMO list", nil, func() {
					ctx, cancel := context.WithTimeout(context.Background(), xmpp_query_timeout)
					defer cancel()
					if devices, err := d.listed(ctx, person, version, true); err == nil {
						d.relist(ctx, person, version, devices)
					}
				})
				d.listing.Lock()
				again := d.relisting[key]
				if again {
					// What a read under way answers may be from before the
					// change: the list is asked for anew.
					d.relisting[key] = false
					d.list_touch(person, version)
				} else {
					delete(d.relisting, key)
				}
				d.listing.Unlock()
				if !again {
					return
				}
			}
		})
		return
	}
	d.list_keep(person, version, devices)
	encryption_running.Go(func() {
		guard("OMEMO list", nil, func() {
			ctx, cancel := context.WithTimeout(context.Background(), xmpp_query_timeout)
			defer cancel()
			d.relist(ctx, person, version, devices)
		})
	})
}

// heeds says whether a change someone's server tells of to their device list
// in a version is the account's to heed: the account's own list, one being
// read, one it keeps, or a hosted account's contact's whose presence it
// sees, as their server tells it of their list. Anyone may tell the account
// of a list, before the acceptance rule is asked: anyone else's is passed
// over before anything is kept or asked, so that no one has lists read or
// kept here only by telling of them.
func (d *omemo_device) heeds(person jid.JID, version string) bool {
	if person.Equal(d.address) {
		return true
	}
	key := omemo_list_key(person, version)
	d.listing.Lock()
	_, relisting := d.relisting[key]
	reading := d.reading[key] != nil || relisting
	d.listing.Unlock()
	if reading {
		return true
	}
	if kept, _ := omemo_database(d.user).exists("select 1 from lists where account=? and person=?", d.account, person.String()); kept {
		return true
	}
	if d.hosted != nil {
		if item := xmpp_roster_item(d.hosted, person.String()); item != nil && (item.subscription == "to" || item.subscription == "both") {
			return true
		}
	}
	return false
}

// relist publishes the account's own list in a version again where it no
// longer holds this device, unless the device took itself out as the
// account goes.
func (d *omemo_device) relist(ctx context.Context, person jid.JID, version string, devices []uint32) {
	if !person.Equal(d.address) || slices.Contains(devices, d.id) || d.withdrawn.Load() {
		return
	}
	if err := d.list_publish(ctx, version, append(devices, d.id)); err != nil {
		debug("OMEMO %s: the %s device list was not published again: %v", d.address, version, err)
	}
}

// === Devices and trust ===

// An omemo_target is a device a message may go to.
type omemo_target struct {
	person  jid.JID
	id      uint32
	version string
}

// key names a target in a map.
func (t omemo_target) key() string {
	return t.version + " " + t.person.String() + " " + strconv.FormatUint(uint64(t.id), 10)
}

// targets are someone's devices, each in the version it speaks: OMEMO 2
// where it is listed there.
func (d *omemo_device) targets(ctx context.Context, person jid.JID, fresh bool) ([]omemo_target, error) {
	current, err := d.listed(ctx, person, omemo_current, fresh)
	if err != nil {
		return nil, err
	}
	legacy, err := d.listed(ctx, person, omemo_legacy, fresh)
	if err != nil {
		return nil, err
	}
	var out []omemo_target
	for _, id := range current {
		out = append(out, omemo_target{person: person, id: id, version: omemo_current})
	}
	for _, id := range legacy {
		if !slices.Contains(current, id) {
			out = append(out, omemo_target{person: person, id: id, version: omemo_legacy})
		}
	}
	return out, nil
}

// trusted is the user's word on a key of a device of someone's: verified,
// distrusted, or nothing yet.
func (d *omemo_device) trusted(person jid.JID, id uint32, key []byte) string {
	row, _ := omemo_database(d.user).row("select trust from identities where account=? and person=? and device=? and key=?", d.account, person.String(), id, base64.StdEncoding.EncodeToString(key))
	return row_string(row, "trust")
}

// admitted answers why a key a device of someone's presents is refused, or
// nil: a key the user distrusts, or one other than the key the user verified
// or distrusted for the device, which whoever delivers the device's messages
// could present as its own.
func (d *omemo_device) admitted(person jid.JID, id uint32, key []byte) error {
	switch d.trusted(person, id, key) {
	case "verified":
		return nil
	case "distrusted":
		return omemo_distrusted
	}
	if decided, _ := omemo_database(d.user).exists("select 1 from identities where account=? and person=? and device=? and key!=? and trust in ('verified', 'distrusted')", d.account, person.String(), id, base64.StdEncoding.EncodeToString(key)); decided {
		return omemo_changed
	}
	return nil
}

// usable reports whether a message goes to a key of a device: one admitted,
// and once a key of one of the person's devices is verified, only one
// verified. A verified key is never replaced, so a device presenting another
// key leaves the person verified.
func (d *omemo_device) usable(person jid.JID, id uint32, key []byte) bool {
	if d.admitted(person, id, key) != nil {
		return false
	}
	verified, _ := omemo_database(d.user).exists("select 1 from identities where account=? and person=? and trust='verified'", d.account, person.String())
	return !verified || d.trusted(person, id, key) == "verified"
}

// remember keeps a key a device of someone's presents in a version. A key
// not seen for the device before is a new identity, undecided, beside those
// it had, and where it had one the apps are told its identity changed.
func (d *omemo_device) remember(person jid.JID, id uint32, key []byte, version string) {
	db := omemo_database(d.user)
	encoded := base64.StdEncoding.EncodeToString(key)
	if known, _ := db.exists("select 1 from identities where account=? and person=? and device=? and key=?", d.account, person.String(), id, encoded); known {
		d.presented(person, id, key)
		return
	}
	before, _ := db.exists("select 1 from identities where account=? and person=? and device=?", d.account, person.String(), id)
	db.exec_bg("omemo identities", "insert or ignore into identities (account, person, device, key, trust, created, presented) values (?, ?, ?, ?, '', ?, ?)", d.account, person.String(), id, encoded, now(), now())
	if before {
		d.tell([]map[string]any{{"kind": "identity", "person": "xmpp:" + person.String(), "device": strconv.FormatUint(uint64(id), 10), "version": version, "fingerprint": omemo_fingerprint(key, version)}})
	}
}

// presented records that a device of someone's presented a key it is known
// by, now: in a bundle, a key exchange, or a message its session read.
func (d *omemo_device) presented(person jid.JID, id uint32, key []byte) {
	moment := now()
	omemo_database(d.user).exec_bg("omemo identities", "update identities set presented=? where account=? and person=? and device=? and key=? and presented<?", moment, d.account, person.String(), id, base64.StdEncoding.EncodeToString(key), moment)
}

// tell hands the apps events of the device's, away from whatever is under
// way. Each goroutine of a device's own is guarded, as nothing above it would
// recover a panic, which would end the server.
func (d *omemo_device) tell(events []map[string]any) {
	encryption_running.Go(func() {
		guard("OMEMO telling", nil, func() { linked_inbound(d.user, d.account, "xmpp", events) })
	})
}

// trust records the user's word on a device of someone's. A distrust is on
// every key the device has presented, so whichever it holds is refused, and
// "undecided" with no fingerprint takes the word back on all of them. Any
// other word is on the key whose fingerprint the user compared, where the
// device has presented one with it, else on the key it last presented.
func (d *omemo_device) trust(person jid.JID, id uint32, trust string, fingerprint string) error {
	db := omemo_database(d.user)
	key := d.identity_of(person, id)
	if key == nil {
		return fmt.Errorf("unknown device")
	}
	if fingerprint != "" {
		key = nil
		rows, _ := db.rows("select key from identities where account=? and person=? and device=?", d.account, person.String(), id)
		for _, row := range rows {
			if presented, err := base64.StdEncoding.DecodeString(row_string(row, "key")); err == nil && omemo_fingerprinted(presented, fingerprint) {
				key = presented
				break
			}
		}
		if key == nil {
			return omemo_uncompared
		}
	}
	if trust == "undecided" {
		trust = ""
	}
	if trust == "distrusted" || (trust == "" && fingerprint == "") {
		db.exec("update identities set trust=? where account=? and person=? and device=?", trust, d.account, person.String(), id)
		return nil
	}
	db.exec("update identities set trust=? where account=? and person=? and device=? and key=?", trust, d.account, person.String(), id, base64.StdEncoding.EncodeToString(key))
	return nil
}

// omemo_fingerprint is an identity as people compare it: its Curve25519 key
// in the original version, its Ed25519 form in OMEMO 2, in hex.
func omemo_fingerprint(key []byte, version string) string {
	if version == omemo_current {
		return hex.EncodeToString(omemo_identity(key))
	}
	return hex.EncodeToString(key)
}

// omemo_fingerprinted reports whether a fingerprint as an app shows it,
// grouped or not, is an identity's in either version.
func omemo_fingerprinted(key []byte, fingerprint string) bool {
	shown := strings.ToLower(strings.Map(func(r rune) rune {
		if r == ' ' || r == ':' || r == '-' {
			return -1
		}
		return r
	}, fingerprint))
	return shown == omemo_fingerprint(key, omemo_legacy) || shown == omemo_fingerprint(key, omemo_current)
}

// devices are someone's devices: each with its version, its fingerprint
// where its identity is known, and the user's word on it.
func (d *omemo_device) devices(ctx context.Context, person jid.JID) ([]map[string]any, error) {
	targets, err := d.targets(ctx, person, true)
	if err != nil {
		return nil, err
	}
	var out []map[string]any
	for _, t := range targets {
		own := person.Equal(d.address) && t.id == d.id
		key := d.identity_of(person, t.id)
		if key == nil && !own {
			if b, err := d.bundle(ctx, t); err == nil {
				d.remember(person, t.id, b.identity, t.version)
				key = b.identity
			}
		}
		if own {
			key = d.identity.Public
		}
		fingerprint, trust := "", ""
		if key != nil {
			fingerprint, trust = omemo_fingerprint(key, t.version), d.trusted(person, t.id, key)
		}
		if trust == "" {
			trust = "undecided"
		}
		out = append(out, map[string]any{"id": strconv.FormatUint(uint64(t.id), 10), "version": t.version, "fingerprint": fingerprint, "trust": trust, "own": own})
	}
	return out, nil
}

// identity_of is the identity a device last presented, as kept, or nil.
func (d *omemo_device) identity_of(person jid.JID, id uint32) []byte {
	row, _ := omemo_database(d.user).row("select key from identities where account=? and person=? and device=? order by presented desc, created desc, rowid desc limit 1", d.account, person.String(), id)
	if row == nil {
		return nil
	}
	key, _ := base64.StdEncoding.DecodeString(row_string(row, "key"))
	return key
}

// status is the device as the apps show it: its id and its fingerprint in
// each version.
func (d *omemo_device) status() map[string]any {
	return map[string]any{
		"network": "xmpp",
		"address": d.address.String(),
		"device":  strconv.FormatUint(uint64(d.id), 10),
		"fingerprints": []any{
			map[string]any{"version": omemo_legacy, "fingerprint": omemo_fingerprint(d.identity.Public, omemo_legacy)},
			map[string]any{"version": omemo_current, "fingerprint": omemo_fingerprint(d.identity.Public, omemo_current)},
		},
	}
}

// === Sessions ===

// bundle reads a device's bundle and picks one of its one-time pre-keys.
func (d *omemo_device) bundle(ctx context.Context, t omemo_target) (*omemo_bundle, error) {
	device := strconv.FormatUint(uint64(t.id), 10)
	node, item := omemo_legacy_bundle+device, ""
	if t.version == omemo_current {
		node, item = omemo_current_nodes, device
	}
	items, err := d.fetch(ctx, t.person, node, item)
	if err != nil {
		return nil, err
	}
	payload := ""
	for _, i := range items {
		if item == "" || i.ID == item {
			payload = i.Inner
			break
		}
	}
	if payload == "" {
		return nil, fmt.Errorf("the device has no bundle")
	}
	return omemo_bundle_parse(t.version, payload)
}

// omemo_bundle_parse reads a bundle, with one of its one-time pre-keys
// chosen at random.
func omemo_bundle_parse(version string, payload string) (*omemo_bundle, error) {
	type key struct {
		ID   string `xml:",any,attr"`
		Text string `xml:",chardata"`
	}
	decode := func(text string) []byte {
		out, _ := base64.StdEncoding.DecodeString(strings.TrimSpace(text))
		return out
	}
	number := func(text string) uint32 {
		n, _ := strconv.ParseUint(text, 10, 32)
		return uint32(n)
	}
	b := &omemo_bundle{}
	var prekeys []key
	if version == omemo_legacy {
		var x struct {
			Signed struct {
				ID   string `xml:"signedPreKeyId,attr"`
				Text string `xml:",chardata"`
			} `xml:"signedPreKeyPublic"`
			Signature string `xml:"signedPreKeySignature"`
			Identity  string `xml:"identityKey"`
			Prekeys   []struct {
				ID   string `xml:"preKeyId,attr"`
				Text string `xml:",chardata"`
			} `xml:"prekeys>preKeyPublic"`
		}
		if xml.Unmarshal([]byte(payload), &x) != nil {
			return nil, fmt.Errorf("invalid bundle")
		}
		b.identity, b.signed, b.key, b.signature = omemo_untyped(decode(x.Identity)), number(x.Signed.ID), omemo_untyped(decode(x.Signed.Text)), decode(x.Signature)
		for _, p := range x.Prekeys {
			prekeys = append(prekeys, key{p.ID, p.Text})
		}
	} else {
		var x struct {
			Signed struct {
				ID   string `xml:"id,attr"`
				Text string `xml:",chardata"`
			} `xml:"spk"`
			Signature string `xml:"spks"`
			Identity  string `xml:"ik"`
			Prekeys   []struct {
				ID   string `xml:"id,attr"`
				Text string `xml:",chardata"`
			} `xml:"prekeys>pk"`
		}
		if xml.Unmarshal([]byte(payload), &x) != nil {
			return nil, fmt.Errorf("invalid bundle")
		}
		b.edwards = decode(x.Identity)
		b.identity, b.signed, b.key, b.signature = omemo_montgomery(b.edwards), number(x.Signed.ID), omemo_untyped(decode(x.Signed.Text)), decode(x.Signature)
		for _, p := range x.Prekeys {
			prekeys = append(prekeys, key{p.ID, p.Text})
		}
	}
	if b.identity == nil || b.key == nil || len(b.signature) != 64 {
		return nil, fmt.Errorf("invalid bundle")
	}
	mathrand.Shuffle(len(prekeys), func(i, j int) { prekeys[i], prekeys[j] = prekeys[j], prekeys[i] })
	for _, p := range prekeys {
		if once := omemo_untyped(decode(p.Text)); once != nil && number(p.ID) != 0 {
			b.prekey, b.once = number(p.ID), once
			break
		}
	}
	return b, nil
}

// session is the device's session with another in a version, or nil.
func (d *omemo_device) session(version string, person jid.JID, id uint32) *omemo_session {
	row, _ := omemo_database(d.user).row("select state from sessions where account=? and version=? and person=? and device=?", d.account, version, person.String(), id)
	if row == nil {
		return nil
	}
	var s omemo_session
	if json.Unmarshal([]byte(row_string(row, "state")), &s) != nil {
		return nil
	}
	return &s
}

// keep keeps a session as it now stands. A message sealed or opened on a
// session that was not kept is given up: the session as kept is the one the
// next message is sealed or opened on, so no key goes out twice.
func (d *omemo_device) keep(person jid.JID, id uint32, s *omemo_session) error {
	return omemo_database(d.user).exec_e("insert or replace into sessions (account, version, person, device, state, updated) values (?, ?, ?, ?, ?, ?)", d.account, s.Version, person.String(), id, json_encode(s), now())
}

// === Messages ===

// An omemo_header is a version's encrypted element as it came.
type omemo_header struct {
	SID  string `xml:"sid,attr"`
	Keys []struct {
		RID    string `xml:"rid,attr"`
		Prekey string `xml:"prekey,attr"`
		Kex    string `xml:"kex,attr"`
		Text   string `xml:",chardata"`
	} `xml:"key"`
	Groups []struct {
		JID  string `xml:"jid,attr"`
		Keys []struct {
			RID  string `xml:"rid,attr"`
			Kex  string `xml:"kex,attr"`
			Text string `xml:",chardata"`
		} `xml:"key"`
	} `xml:"keys"`
	IV string `xml:"iv"`
}

// An omemo_element is an encrypted element of a message in either version.
type omemo_element struct {
	Header  omemo_header `xml:"header"`
	Payload *string      `xml:"payload"`
}

// wanted reports whether a message to people goes encrypted: each of them
// has a device. people is nil where a room shows someone only by their nick.
// It fails where someone's devices cannot be read and never were, since
// whether they would be cannot then be told; and where the conversation was
// encrypted and someone can no longer be encrypted to - a person the account
// had a session or an identity for, or anyone in a room that went encrypted
// - unless the user chose to send in the clear.
func (d *omemo_device) wanted(ctx context.Context, people []jid.JID, room string, clear bool) (bool, error) {
	sealed := room != "" && d.encrypted(room)
	if len(people) == 0 {
		if sealed && !clear {
			return false, omemo_downgrade
		}
		return false, nil
	}
	for _, person := range people {
		targets, err := d.targets(ctx, person, false)
		if err != nil {
			debug("OMEMO %s: %s's devices not read: %v", d.address, person, err)
			return false, err
		}
		if len(targets) == 0 {
			if !clear && (sealed || (room == "" && d.held(person))) {
				return false, omemo_downgrade
			}
			return false, nil
		}
	}
	return true, nil
}

// held reports whether the account has had a session with, or kept an
// identity of, a device of someone's.
func (d *omemo_device) held(person jid.JID) bool {
	db := omemo_database(d.user)
	if found, _ := db.exists("select 1 from sessions where account=? and person=?", d.account, person.String()); found {
		return true
	}
	found, _ := db.exists("select 1 from identities where account=? and person=?", d.account, person.String())
	return found
}

// encrypted reports whether a room went encrypted for the account: a message
// of its went encrypted, or one encrypted was read. Kept among the rooms the
// account found encrypted, whose encryption cannot be turned off.
func (d *omemo_device) encrypted(room string) bool {
	found, _ := omemo_database(d.user).exists("select 1 from rooms where account=? and room=?", d.account, room)
	return found
}

// sealed keeps a room as gone encrypted.
func (d *omemo_device) sealed(room string) {
	if room != "" && !d.encrypted(room) {
		omemo_database(d.user).exec_bg("omemo rooms", "insert or ignore into rooms (account, room, content, created) values (?, ?, ?, ?)", d.account, room, json_encode(map[string]any{"algorithm": "omemo"}), now())
	}
}

// seal encrypts a message for every usable device of the people given and of
// the account's own: the encrypted elements it is sent with. The original
// version carries its text alone; OMEMO 2's envelope carries what the
// message replies to and corrects as well, and in a room names the room.
func (d *omemo_device) seal(ctx context.Context, people []jid.JID, room string, o omemo_outgoing) (string, error) {
	body := o.body
	if err := d.announce(ctx, false); err != nil {
		return "", err
	}
	// Each person once, the account itself among them: a room's people
	// include its sender.
	var everyone []jid.JID
	for _, person := range append(slices.Clone(people), d.address) {
		if !slices.ContainsFunc(everyone, func(p jid.JID) bool { return p.Equal(person) }) {
			everyone = append(everyone, person)
		}
	}
	// Their devices, and the bundles of those with no session yet, asked
	// of the network before the device is held.
	var found []omemo_target
	bundles := map[string]*omemo_bundle{}
	for _, person := range everyone {
		listed, err := d.targets(ctx, person, false)
		if err != nil {
			continue
		}
		for _, t := range listed {
			if person.Equal(d.address) && t.id == d.id {
				continue
			}
			found = append(found, t)
			if d.session(t.version, person, t.id) != nil {
				continue
			}
			b, err := d.bundle(ctx, t)
			if err != nil {
				debug("OMEMO %s: no bundle of %s's device %d: %v", d.address, person, t.id, err)
				continue
			}
			bundles[t.key()] = b
		}
	}
	d.lock.Lock()
	defer d.lock.Unlock()
	var targets []omemo_target
	// reached is a device of theirs with a session; begun one whose bundle
	// the user's trust allowed, though its session may not have been kept.
	reached, begun := false, false
	for _, t := range found {
		person := t.person
		if s := d.session(t.version, person, t.id); s != nil {
			if !d.usable(person, t.id, s.Identity) {
				continue
			}
		} else {
			b := bundles[t.key()]
			if b == nil {
				continue
			}
			// A bundle whose identity is not the one the user decided on
			// for the device begins no session.
			d.remember(person, t.id, b.identity, t.version)
			if !d.usable(person, t.id, b.identity) {
				continue
			}
			begun = begun || !person.Equal(d.address)
			s, err := omemo_begin(t.version, d.identity, b)
			if err == nil {
				err = d.keep(person, t.id, s)
			}
			if err != nil {
				debug("OMEMO %s: no session with %s's device %d: %v", d.address, person, t.id, err)
				continue
			}
		}
		targets = append(targets, t)
		if !person.Equal(d.address) {
			reached = true
		}
	}
	// None of their devices listed has a session or a bundle the user's
	// trust allows: what the conversation goes as is the caller's to judge.
	// One whose session could not be kept here is this server's failure.
	if !reached && !begun {
		return "", omemo_unreachable
	}
	if !reached {
		return "", fmt.Errorf("no session with a device of theirs could be kept")
	}
	// Whether a key went to a device of theirs: one whose session could not
	// be kept goes without, and a message no device of theirs can read is
	// not sent.
	encrypted := false
	out := ""
	legacy := slices.DeleteFunc(slices.Clone(targets), func(t omemo_target) bool { return t.version != omemo_legacy })
	if len(legacy) > 0 {
		key, iv := make([]byte, 16), make([]byte, 12)
		rand.Read(key)
		rand.Read(iv)
		block, _ := aes.NewCipher(key)
		gcm, _ := cipher.NewGCM(block)
		sealed := gcm.Seal(nil, iv, []byte(body), nil)
		material := append(slices.Clone(key), sealed[len(sealed)-16:]...)
		var keys strings.Builder
		for _, t := range legacy {
			text, kex, err := d.encrypt(t, material)
			if err != nil {
				continue
			}
			encrypted = encrypted || !t.person.Equal(d.address)
			prekey := ""
			if kex {
				prekey = ` prekey="true"`
			}
			keys.WriteString(`<key rid="` + strconv.FormatUint(uint64(t.id), 10) + `"` + prekey + `>` + text + `</key>`)
		}
		out += `<encrypted xmlns="` + omemo_legacy + `"><header sid="` + strconv.FormatUint(uint64(d.id), 10) + `">` + keys.String() + `<iv>` + base64.StdEncoding.EncodeToString(iv) + `</iv></header><payload>` + base64.StdEncoding.EncodeToString(sealed[:len(sealed)-16]) + `</payload></encrypted>`
	}
	current := slices.DeleteFunc(slices.Clone(targets), func(t omemo_target) bool { return t.version != omemo_current })
	if len(current) > 0 {
		to := room
		if to == "" && len(people) > 0 {
			to = people[0].String()
		}
		material, payload := omemo_envelope(o.content(), d.address.String(), to)
		groups := map[string]*strings.Builder{}
		var order []string
		for _, t := range current {
			text, kex, err := d.encrypt(t, material)
			if err != nil {
				continue
			}
			encrypted = encrypted || !t.person.Equal(d.address)
			group := groups[t.person.String()]
			if group == nil {
				group = &strings.Builder{}
				groups[t.person.String()] = group
				order = append(order, t.person.String())
			}
			flag := ""
			if kex {
				flag = ` kex="true"`
			}
			group.WriteString(`<key rid="` + strconv.FormatUint(uint64(t.id), 10) + `"` + flag + `>` + text + `</key>`)
		}
		var keys strings.Builder
		for _, person := range order {
			keys.WriteString(`<keys jid="` + xmpp_escape(person) + `">` + groups[person].String() + `</keys>`)
		}
		out += `<encrypted xmlns="` + omemo_current + `"><header sid="` + strconv.FormatUint(uint64(d.id), 10) + `">` + keys.String() + `</header><payload>` + payload + `</payload></encrypted>`
	}
	if !encrypted {
		return "", fmt.Errorf("no device of theirs could be encrypted to")
	}
	d.sealed(room)
	return out, nil
}

// An omemo_outgoing is a message of a conversation as it goes: its text, or
// a file by its address; the message it replies to and the one it corrects,
// which OMEMO 2's envelope carries as the stanza does, since a copy outside
// the encryption is not taken from a message that has one inside; and
// whether the user chose to send it in the clear where the conversation was
// encrypted and can no longer be.
type omemo_outgoing struct {
	body    string
	file    string
	reply   string
	correct string
	clear   bool
}

// content is what OMEMO 2's envelope carries of a message.
func (o omemo_outgoing) content() string {
	content := `<body xmlns="jabber:client">` + xmpp_escape(o.body) + `</body>`
	if o.correct != "" {
		content += `<replace xmlns="urn:xmpp:message-correct:0" id="` + xmpp_escape(o.correct) + `"/>`
	}
	if o.reply != "" {
		content += `<reply xmlns="urn:xmpp:reply:0" id="` + xmpp_escape(o.reply) + `"/>`
	}
	return content
}

// encrypt encrypts a message's key material for a device on its session.
func (d *omemo_device) encrypt(t omemo_target, material []byte) (string, bool, error) {
	s := d.session(t.version, t.person, t.id)
	if s == nil {
		return "", false, fmt.Errorf("no session")
	}
	sealed, kex, err := s.encrypt(d.identity.Public, material, d.id)
	if err != nil {
		return "", false, err
	}
	if err := d.keep(t.person, t.id, s); err != nil {
		return "", false, err
	}
	return base64.StdEncoding.EncodeToString(sealed), kex, nil
}

// An omemo_opened is a message as its device read it: its content, or that
// it carried only keys, which completes a session.
type omemo_opened struct {
	version   string
	content   string
	transport bool
}

// An omemo_arrival is where a message came from and what it came as: the
// person who sent it (in a room the person the room shows them to be), the
// room or "", whom OMEMO 2's envelope must name it for, and the id the apps
// know it by.
type omemo_arrival struct {
	sender jid.JID
	room   string
	to     string
	id     string
}

// open decrypts a message sent to the device by someone, from the encrypted
// elements it came with, in the version they hold a key for the device in.
// It asks nothing of the network, running as the message is read from it;
// what it sends afterwards goes once it returns.
func (d *omemo_device) open(a omemo_arrival, latest *omemo_element, original *omemo_element) (*omemo_opened, error) {
	opened, answer, err := d.opening(a, latest, original)
	if opened == nil {
		return nil, err
	}
	if !opened.transport {
		d.sealed(a.room)
	}
	// A session another device began is answered at once, so it stops
	// sending its key exchange; the one-time pre-key it used is replaced.
	if answer != nil {
		encryption_running.Go(func() {
			guard("OMEMO answer", nil, func() {
				ctx := context.Background()
				d.replenish(ctx)
				d.answer(ctx, *answer)
			})
		})
	}
	return opened, nil
}

// opening is open's decrypting, with the device held, released however it
// ends: the newer version's element first, then the older's.
func (d *omemo_device) opening(a omemo_arrival, latest *omemo_element, original *omemo_element) (*omemo_opened, *omemo_target, error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	var opened *omemo_opened
	var answer *omemo_target
	var err error = omemo_refused
	if latest != nil {
		opened, answer, err = d.open_version(omemo_current, a, latest)
	}
	if opened == nil && original != nil {
		opened, answer, err = d.open_version(omemo_legacy, a, original)
	}
	return opened, answer, err
}

// open_version decrypts a message's element of a version where it holds a
// key for the device, answering a device to send a key transport to where
// the message began a session.
func (d *omemo_device) open_version(version string, a omemo_arrival, e *omemo_element) (*omemo_opened, *omemo_target, error) {
	sender := a.sender
	sid64, err := strconv.ParseUint(e.Header.SID, 10, 32)
	if err != nil {
		return nil, nil, omemo_refused
	}
	sid := uint32(sid64)
	mine := strconv.FormatUint(uint64(d.id), 10)
	text, kex := "", false
	if version == omemo_legacy {
		for _, k := range e.Header.Keys {
			if k.RID == mine {
				text, kex = k.Text, k.Prekey == "true" || k.Prekey == "1"
			}
		}
	} else {
		for _, g := range e.Header.Groups {
			if bare, err := jid.Parse(g.JID); err != nil || !bare.Bare().Equal(d.address) {
				continue
			}
			for _, k := range g.Keys {
				if k.RID == mine {
					text, kex = k.Text, k.Kex == "true" || k.Kex == "1"
				}
			}
		}
	}
	if text == "" {
		return nil, nil, omemo_missed
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(text))
	if err != nil {
		return nil, nil, omemo_refused
	}
	digest := sha256.Sum256(append([]byte(version+"|"+sender.String()+"|"), raw...))
	db := omemo_database(d.user)
	if db == nil {
		return nil, nil, omemo_unopened
	}
	s := d.session(version, sender, sid)
	// A message read before, as an archive gives it again: only as the
	// message it came as, in the room or none it came in and for whom it
	// came, and not from a device distrusted since. Under another id, or
	// elsewhere, it is the same keys sent again, which the session refuses,
	// a message key being used once.
	if row, _ := db.row("select body from opened where account=? and digest=? and message=? and room=? and recipient=?", d.account, hex.EncodeToString(digest[:]), a.id, a.room, a.to); row != nil && (s == nil || d.trusted(sender, sid, s.Identity) != "distrusted") {
		return &omemo_opened{version: version, content: row_string(row, "body")}, nil, nil
	}
	var material []byte
	var answer *omemo_target
	if kex || (version == omemo_current && len(raw) > 0 && raw[0] == 0x08) {
		k, err := omemo_kex_parse(version, raw)
		if err != nil {
			if !kex {
				goto plain
			}
			return nil, nil, err
		}
		if s == nil || !slices.Equal(s.Base, k.base) {
			// A new session, from a key the user has not refused for the
			// device; one refused replaces none, and is kept for the user
			// to decide on.
			if err := d.admitted(sender, sid, k.identity); err != nil {
				d.remember(sender, sid, k.identity, version)
				return nil, nil, err
			}
			signed, _ := db.row("select key from signed where account=? and id=?", d.account, k.signed)
			if signed == nil {
				return nil, nil, fmt.Errorf("the key exchange names an unknown signed pre-key")
			}
			var signed_pair omemo_pair
			json.Unmarshal([]byte(row_string(signed, "key")), &signed_pair)
			var once *omemo_pair
			if k.prekey != 0 {
				row, _ := db.row("select key from prekeys where account=? and id=?", d.account, k.prekey)
				if row == nil {
					return nil, nil, fmt.Errorf("the key exchange names a used one-time pre-key")
				}
				once = &omemo_pair{}
				json.Unmarshal([]byte(row_string(row, "key")), once)
			}
			s, err = omemo_accept(version, d.identity, signed_pair, once, k)
			if err != nil {
				return nil, nil, err
			}
			material, err = s.decrypt(d.identity.Public, k.message)
			if err != nil {
				return nil, nil, err
			}
			// The session first: one not kept leaves the pre-key for the
			// exchange to be read again.
			if err := d.keep(sender, sid, s); err != nil {
				return nil, nil, err
			}
			d.remember(sender, sid, k.identity, version)
			if k.prekey != 0 {
				db.exec_bg("omemo prekeys", "delete from prekeys where account=? and id=?", d.account, k.prekey)
			}
			answer = &omemo_target{person: sender, id: sid, version: version}
			goto payload
		}
		raw = k.message
	}
plain:
	if s == nil {
		return nil, nil, fmt.Errorf("no session with the sending device")
	}
	if err := d.admitted(sender, sid, s.Identity); err != nil {
		return nil, nil, err
	}
	material, err = s.decrypt(d.identity.Public, raw)
	if err != nil {
		return nil, nil, err
	}
	if err := d.keep(sender, sid, s); err != nil {
		return nil, nil, err
	}
	d.presented(sender, sid, s.Identity)
payload:
	if e.Payload == nil {
		return &omemo_opened{version: version, transport: true}, answer, nil
	}
	sealed, err := base64.StdEncoding.DecodeString(strings.TrimSpace(*e.Payload))
	if err != nil {
		return nil, nil, omemo_refused
	}
	var content string
	if version == omemo_legacy {
		iv, _ := base64.StdEncoding.DecodeString(strings.TrimSpace(e.Header.IV))
		content, err = omemo_gcm_open(material, iv, sealed)
	} else {
		content, err = omemo_unenvelope(material, sealed, sender.String(), a.room, a.to)
	}
	if err != nil {
		return nil, nil, err
	}
	d.prune()
	own := 0
	if sender.Equal(d.address) {
		own = 1
	}
	db.exec_bg("omemo opened", "insert or replace into opened (account, digest, message, body, created, sender, room, recipient, own) values (?, ?, ?, ?, ?, ?, ?, ?, ?)", d.account, hex.EncodeToString(digest[:]), a.id, content, now(), sender.String(), a.room, a.to, own)
	return &omemo_opened{version: version, content: content}, answer, nil
}

// prune lets the messages the device read go once older than omemo_kept, at
// most once in omemo_pruning: by then the archive has long given them back,
// and one given again after is refused by its session, which chat has
// already, by its id.
func (d *omemo_device) prune() {
	last := d.pruned.Load()
	if last > now()-omemo_pruning || !d.pruned.CompareAndSwap(last, now()) {
		return
	}
	omemo_database(d.user).exec_bg("omemo opened", "delete from opened where account=? and created<?", d.account, now()-omemo_kept)
}

// omemo_withdrawals lets go what an account's device read of each message
// withdrawn among the events the apps are told: the apps keep a message
// withdrawn no longer, so neither does the device. Only a withdrawal the apps
// can take does so: by the message's sender, read as the device read who sent
// it, or the account's own of its own, in the conversation the message came
// in, or by the room's moderation of a message of the room. Message ids are
// the senders' to choose, so any other leaves what was read, which an archive
// giving it again cannot change, it being known by its id.
func omemo_withdrawals(user *User, account string, events []map[string]any) {
	var db *DB
	for _, event := range events {
		id, _ := event["id"].(string)
		if event["kind"] != "delete" || id == "" {
			continue
		}
		conversation, _ := event["conversation"].(string)
		from, _ := event["from"].(string)
		address, err := jid.Parse(strings.TrimPrefix(from, "xmpp:"))
		if err != nil || from == "" {
			continue
		}
		room, sender := omemo_withdrawer(account, strings.TrimPrefix(conversation, "xmpp:"), address)
		query, values := "", []any{account, id, room}
		switch {
		case event["moderated"] == true:
			// The room's own word, from its own address.
			if address.Resourcepart() != "" || address.String() != strings.TrimPrefix(conversation, "xmpp:") {
				continue
			}
			query, values = "delete from opened where account=? and message=? and room=?", []any{account, id, address.String()}
		case event["own"] == true:
			query = "delete from opened where account=? and message=? and room=? and own=1"
		case sender != "":
			query, values = "delete from opened where account=? and message=? and room=? and sender=? and own=0", append(values, sender)
		default:
			continue
		}
		if db == nil {
			if db = omemo_database(user); db == nil {
				return
			}
		}
		db.exec_bg("omemo opened", query, values...)
	}
}

// omemo_withdrawer answers where a withdrawal from an address was made and by
// whom, as the device keeps what it read: the room, for one in a room's own
// conversation, else "", and the sender, the person the room shows an
// occupant to be, or the address itself; "" for someone the room shows by
// nick alone.
func omemo_withdrawer(account string, conversation string, address jid.JID) (string, string) {
	nick := address.Resourcepart()
	if nick == "" {
		return "", address.Bare().String()
	}
	room := ""
	if address.Bare().String() == conversation {
		room = conversation
	}
	sender, shown := omemo_sender(account, address.Bare().String(), nick)
	if !shown {
		return room, ""
	}
	return room, sender.Bare().String()
}

// answer sends an empty message to a device that began a session, which
// completes it.
func (d *omemo_device) answer(ctx context.Context, t omemo_target) {
	material := make([]byte, 32)
	if t.version == omemo_current {
		material = make([]byte, 48)
	}
	rand.Read(material)
	text, err := d.sealing(t, material)
	if err != nil {
		return
	}
	device := strconv.FormatUint(uint64(d.id), 10)
	key := `<key rid="` + strconv.FormatUint(uint64(t.id), 10) + `">` + text + `</key>`
	inner := ""
	if t.version == omemo_legacy {
		iv := make([]byte, 12)
		rand.Read(iv)
		inner = `<encrypted xmlns="` + omemo_legacy + `"><header sid="` + device + `">` + key + `<iv>` + base64.StdEncoding.EncodeToString(iv) + `</iv></header></encrypted>`
	} else {
		inner = `<encrypted xmlns="` + omemo_current + `"><header sid="` + device + `"><keys jid="` + xmpp_escape(t.person.String()) + `">` + key + `</keys></header></encrypted>`
	}
	d.send(ctx, t.person, inner+`<store xmlns="`+omemo_ns_hints+`"/>`)
}

// sealing encrypts a key for a device of someone's, with the device held,
// released however it ends.
func (d *omemo_device) sealing(t omemo_target, material []byte) (string, error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	text, _, err := d.encrypt(t, material)
	return text, err
}

// replenish makes one-time pre-keys for those used, and publishes them.
func (d *omemo_device) replenish(ctx context.Context) {
	made, err := d.prekeys()
	if err != nil {
		debug("OMEMO %s: pre-keys not replaced: %v", d.address, err)
		return
	}
	if !made {
		return
	}
	d.announce(ctx, true)
}

// prekeys makes one-time pre-keys for those used, with the device held,
// released however it ends, and says whether it made any.
func (d *omemo_device) prekeys() (bool, error) {
	d.lock.Lock()
	defer d.lock.Unlock()
	db := omemo_database(d.user)
	if db == nil {
		return false, omemo_unopened
	}
	row, _ := db.row("select count(*) as n from prekeys where account=?", d.account)
	have := int(row_int(row, "n"))
	if have >= omemo_prekeys {
		return false, nil
	}
	state, _ := db.row("select next from omemo where account=?", d.account)
	next := row_int(state, "next")
	return true, omemo_atomic(db, func(tx *sql.Tx) error {
		for ; have < omemo_prekeys; have++ {
			if _, err := tx.Exec("insert into prekeys (account, id, key) values (?, ?, ?)", d.account, next, json_encode(omemo_generate())); err != nil {
				return err
			}
			next++
		}
		_, err := tx.Exec("update omemo set next=? where account=?", next, d.account)
		return err
	})
}

// === Content ===

// omemo_gcm_open decrypts the original version's payload: AES-GCM under the
// key the message's key material carries, its tag after the key or, from
// older clients, after the payload.
func omemo_gcm_open(material []byte, iv []byte, sealed []byte) (string, error) {
	var key []byte
	switch len(material) {
	case 16:
		key = material
	case 32:
		key, sealed = material[:16], append(slices.Clone(sealed), material[16:]...)
	case 48:
		key, sealed = material[:32], append(slices.Clone(sealed), material[32:]...)
	default:
		return "", omemo_refused
	}
	block, err := aes.NewCipher(key)
	if err != nil || len(iv) == 0 {
		return "", omemo_refused
	}
	gcm, err := cipher.NewGCMWithNonceSize(block, len(iv))
	if err != nil {
		return "", omemo_refused
	}
	plain, err := gcm.Open(nil, iv, sealed, nil)
	if err != nil {
		return "", omemo_refused
	}
	return string(plain), nil
}

// omemo_payload_keys are OMEMO 2's payload keys from a message's key.
func omemo_payload_keys(key []byte) ([]byte, []byte, []byte) {
	derived := omemo_derive(key, nil, "OMEMO Payload", 80)
	return derived[:32], derived[32:64], derived[64:80]
}

// omemo_envelope encrypts content in OMEMO 2's envelope (XEP-0420): the key
// material sent to each device, and the payload.
func omemo_envelope(content string, from string, to string) ([]byte, string) {
	key := make([]byte, 32)
	rand.Read(key)
	encryption, authentication, iv := omemo_payload_keys(key)
	padding := make([]byte, 1+mathrand.IntN(100))
	rand.Read(padding)
	envelope := `<envelope xmlns="` + omemo_ns_envelope + `"><content>` + content + `</content><rpad>` + base64.StdEncoding.EncodeToString(padding) + `</rpad><time stamp="` + time.Now().UTC().Format(time.RFC3339) + `"/><to jid="` + xmpp_escape(to) + `"/><from jid="` + xmpp_escape(from) + `"/></envelope>`
	sealed := omemo_cbc_seal(encryption, iv, []byte(envelope))
	mac := omemo_mac(authentication, sealed)[:16]
	return append(key, mac...), base64.StdEncoding.EncodeToString(sealed)
}

// omemo_unenvelope decrypts OMEMO 2's payload and answers what its envelope
// holds, which must name whom it came from and whom it was for (XEP-0384's
// profile of the envelope requires both): the sender, and the room for a
// room's message, else the address to given, so that what was encrypted for
// one conversation is not shown as another's.
func omemo_unenvelope(material []byte, sealed []byte, sender string, room string, to string) (string, error) {
	if len(material) != 48 {
		return "", omemo_refused
	}
	encryption, authentication, iv := omemo_payload_keys(material[:32])
	if subtle.ConstantTimeCompare(omemo_mac(authentication, sealed)[:16], material[32:]) != 1 {
		return "", omemo_refused
	}
	plain, err := omemo_cbc_open(encryption, iv, sealed)
	if err != nil {
		return "", err
	}
	var envelope struct {
		XMLName xml.Name `xml:"urn:xmpp:sce:1 envelope"`
		Content struct {
			Inner string `xml:",innerxml"`
		} `xml:"content"`
		From struct {
			JID string `xml:"jid,attr"`
		} `xml:"from"`
		To struct {
			JID string `xml:"jid,attr"`
		} `xml:"to"`
	}
	if xml.Unmarshal(plain, &envelope) != nil {
		return "", omemo_refused
	}
	if from, err := jid.Parse(envelope.From.JID); err != nil || envelope.From.JID == "" || from.Bare().String() != sender {
		return "", fmt.Errorf("the envelope names another sender")
	}
	expected := to
	if room != "" {
		expected = room
	}
	if named, err := jid.Parse(envelope.To.JID); err != nil || envelope.To.JID == "" || expected == "" || named.Bare().String() != expected {
		return "", fmt.Errorf("the envelope was for another conversation")
	}
	return envelope.Content.Inner, nil
}

// === Messages of conversations ===

// omemo_apply gives a message what its device read in a version: its body,
// and in OMEMO 2 what its envelope protected - its correction, reply,
// reactions, withdrawal, file links and fallbacks - in place of what the
// stanza carries outside the encryption, which any server on the way can
// add. The original version protects the body alone, so what the stanza
// carries stands beside it.
func omemo_apply(m *xmpp_message, version string, content string) {
	m.version = version
	if version == omemo_legacy {
		m.opened = &content
		return
	}
	var inner xmpp_message
	if xml.Unmarshal([]byte(`<message xmlns="jabber:client">`+content+`</message>`), &inner) != nil {
		inner = xmpp_message{}
	}
	body := inner.Body
	m.opened = &body
	m.Replace, m.Reply, m.Reactions, m.Retract, m.Fasten = inner.Replace, inner.Reply, inner.Reactions, inner.Retract, inner.Fasten
	m.Links, m.Fallbacks = inner.Links, inner.Fallbacks
}

// omemo_read decrypts an encrypted message of an account's as it comes, from
// the person who sent it - in a room, the person the room shows them to be -
// and gives the message what it carried. A message that cannot be read
// stays encrypted, marked with why where the user's word on the device
// refused it; one that carried only keys is marked so. archive is the id an
// archive gave the message, which names it where nothing else does. It asks
// nothing of the network.
func omemo_read(user *User, account string, m *xmpp_message, sender jid.JID, room string, archive string) {
	if m.OMEMO == nil && m.OMEMO2 == nil {
		return
	}
	d, err := omemo_device_of(user, account)
	if err != nil {
		return
	}
	// OMEMO 2's envelope names whom the message was for: the room, else the
	// account, or for a copy of what the account sent, the person it went
	// to.
	to := d.address.String()
	if sender.Bare().Equal(d.address) {
		to = ""
		if person, err := jid.Parse(m.To); err == nil {
			to = person.Bare().String()
		}
	}
	opened, err := d.open(omemo_arrival{sender: sender.Bare(), room: room, to: to, id: m.identifier(archive)}, m.OMEMO2, m.OMEMO)
	if err != nil {
		debug("OMEMO %s: message from %s not decrypted: %v", d.address, sender, err)
		switch {
		case errors.Is(err, omemo_distrusted):
			m.refused = "distrusted"
		case errors.Is(err, omemo_changed):
			m.refused = "changed"
		}
		// One sent for the account's devices of the time can be read by none
		// made since (xmpp_events).
		if errors.Is(err, omemo_missed) {
			if db := omemo_database(user); db != nil {
				row, _ := db.row("select created from omemo where account=?", account)
				m.made = row_int(row, "created")
			}
		}
		// A device not in their lists is news of the lists changed.
		encryption_running.Go(func() {
			guard("OMEMO lists", nil, func() {
				ctx, cancel := context.WithTimeout(context.Background(), xmpp_query_timeout)
				defer cancel()
				d.listed(ctx, sender.Bare(), omemo_current, true)
				d.listed(ctx, sender.Bare(), omemo_legacy, true)
			})
		})
		return
	}
	if opened.transport {
		m.transport = true
		return
	}
	omemo_apply(m, opened.version, opened.content)
	// A file shared encrypted names its key in its address, kept for this
	// message alone by the id the apps know it by (xmpp_events): another
	// message naming the same address with a key of its own binds that key
	// to itself.
	if address, key := omemo_shared(*m.opened); address != "" {
		encryption_remember(user, account, m.identifier(archive), address, map[string]string{"aesgcm": key})
		m.Links = append(m.Links[:0:0], struct {
			URL string `xml:"url"`
		}{URL: address})
		*m.opened = address
	}
}

// omemo_withdraw takes an account's device out of the account's device lists
// and its bundles off the account's server, as a linked account goes, so
// its contacts stop encrypting to it. An account that never had a device is
// left alone.
func omemo_withdraw(ctx context.Context, user *User, account string) {
	db := omemo_database(user)
	if db == nil {
		return
	}
	if made, _ := db.exists("select 1 from omemo where account=?", account); !made {
		return
	}
	d, err := omemo_device_of(user, account)
	if err != nil {
		return
	}
	d.withdrawn.Store(true)
	for _, version := range []string{omemo_legacy, omemo_current} {
		listed, err := d.listed(ctx, d.address, version, true)
		if err != nil || !slices.Contains(listed, d.id) {
			continue
		}
		d.list_publish(ctx, version, slices.DeleteFunc(listed, func(id uint32) bool { return id == d.id }))
	}
	device := strconv.FormatUint(uint64(d.id), 10)
	d.request(ctx, d.address, "set", `<pubsub xmlns="`+xmpp_ns_pubsub_owner+`"><delete node="`+xmpp_escape(omemo_legacy_bundle+device)+`"/></pubsub>`, nil)
	d.request(ctx, d.address, "set", `<pubsub xmlns="`+xmpp_ns_pubsub+`"><retract node="`+omemo_current_nodes+`" notify="true"><item id="`+device+`"/></retract></pubsub>`, nil)
}

// omemo_start opens the device of an account and publishes it, away from
// whatever asked. A device that cannot be opened now is opened by the next
// message that wants it.
func omemo_start(user *User, account string) {
	d, err := omemo_device_of(user, account)
	if err != nil {
		debug("OMEMO account %s: device not opened: %v", account, err)
		return
	}
	encryption_running.Go(func() {
		guard("OMEMO announce", nil, func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*xmpp_query_timeout)
			defer cancel()
			if err := d.announce(ctx, false); err != nil {
				debug("OMEMO %s: device not published: %v", d.address, err)
			}
		})
	})
}

// omemo_shared is the address and key of a file shared encrypted, where a
// body is one: aesgcm://host/path#key, its key the IV and the AES key in hex.
func omemo_shared(body string) (string, string) {
	body = strings.TrimSpace(body)
	if !strings.HasPrefix(body, "aesgcm://") || strings.ContainsAny(body, " \n") {
		return "", ""
	}
	u, err := url.Parse(body)
	if err != nil || u.Host == "" || (len(u.Fragment) != 88 && len(u.Fragment) != 96) {
		return "", ""
	}
	if _, err := hex.DecodeString(u.Fragment); err != nil {
		return "", ""
	}
	key := u.Fragment
	u.Scheme, u.Fragment = "https", ""
	return u.String(), key
}

// omemo_file_open decrypts a file shared encrypted.
func omemo_file_open(key string, data []byte) ([]byte, error) {
	raw, err := hex.DecodeString(key)
	if err != nil || (len(raw) != 44 && len(raw) != 48) {
		return nil, omemo_refused
	}
	iv, secret := raw[:len(raw)-32], raw[len(raw)-32:]
	block, err := aes.NewCipher(secret)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCMWithNonceSize(block, len(iv))
	if err != nil {
		return nil, err
	}
	return gcm.Open(nil, iv, data, nil)
}

// omemo_file_seal encrypts a file to share encrypted, answering the key its
// address carries.
func omemo_file_seal(data []byte) ([]byte, string) {
	iv, secret := make([]byte, 12), make([]byte, 32)
	rand.Read(iv)
	rand.Read(secret)
	block, _ := aes.NewCipher(secret)
	gcm, _ := cipher.NewGCM(block)
	return gcm.Seal(nil, iv, data, nil), hex.EncodeToString(append(iv, secret...))
}

// omemo_people are those a conversation's messages are encrypted to: the
// person, or a room's people as it shows them, nil where a room shows anyone
// only by their nick.
func omemo_people(account string, to jid.JID, room bool) []jid.JID {
	if !room {
		return []jid.JID{to.Bare()}
	}
	omemo_occupants_lock.Lock()
	defer omemo_occupants_lock.Unlock()
	occupants := omemo_occupants[account+"|"+to.Bare().String()]
	var out []jid.JID
	for _, address := range occupants {
		if address == "" {
			return nil
		}
		if person, err := jid.Parse(address); err == nil && !slices.ContainsFunc(out, func(p jid.JID) bool { return p.Equal(person) }) {
			out = append(out, person)
		}
	}
	return out
}

// The people in each room an account is in, by nick: the address the room
// shows for each, "" where it shows none.
var (
	omemo_occupants      = map[string]map[string]string{}
	omemo_occupants_lock sync.Mutex
)

// omemo_occupant keeps who is in a room, as its presence says.
func omemo_occupant(account string, room string, nick string, address string, left bool) {
	omemo_occupants_lock.Lock()
	defer omemo_occupants_lock.Unlock()
	key := account + "|" + room
	if omemo_occupants[key] == nil {
		omemo_occupants[key] = map[string]string{}
	}
	if left {
		delete(omemo_occupants[key], nick)
		return
	}
	if parsed, err := jid.Parse(address); err == nil && address != "" {
		address = parsed.Bare().String()
	}
	omemo_occupants[key][nick] = address
}

// omemo_sender is who sent a room's message: the address the room shows for
// its nick.
func omemo_sender(account string, room string, nick string) (jid.JID, bool) {
	omemo_occupants_lock.Lock()
	address := omemo_occupants[account+"|"+room][nick]
	omemo_occupants_lock.Unlock()
	if address == "" {
		return jid.JID{}, false
	}
	parsed, err := jid.Parse(address)
	return parsed, err == nil
}

// omemo_seal_outgoing encrypts a message of a conversation where it goes
// encrypted, answering its encrypted elements, or "" where it goes in the
// clear: its text, or a file shared encrypted by its address. A conversation
// that was encrypted and can no longer be encrypted to everyone in it is
// refused with omemo_downgrade, unless the user chose the clear. Only an
// account that is not an XMPP account sends in the clear for want of a
// device: one whose device cannot be opened is refused, its conversations
// perhaps encrypted.
func omemo_seal_outgoing(ctx context.Context, user *User, account string, to jid.JID, room bool, o omemo_outgoing) (string, error) {
	people := omemo_people(account, to, room)
	d, err := omemo_device_of(user, account)
	if errors.Is(err, omemo_not_xmpp) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("the encryption device could not be opened: %w", err)
	}
	destination := ""
	if room {
		destination = to.Bare().String()
	}
	// Nothing goes in the clear to someone who may read only encrypted.
	wanted, err := d.wanted(ctx, people, destination, o.clear)
	if errors.Is(err, omemo_downgrade) {
		return "", err
	}
	if err != nil {
		return "", fmt.Errorf("their encryption devices could not be read: %w", err)
	}
	if !wanted {
		return "", nil
	}
	if o.file != "" {
		key := encryption_aesgcm(encryption_kept(user, account, o.file, encryption_unsent))
		if key == "" {
			// A file the user chose to send in the clear went up so.
			if o.clear {
				return "", nil
			}
			return "", fmt.Errorf("a file for an encrypted conversation must be uploaded for it")
		}
		u, err := url.Parse(o.file)
		if err != nil {
			return "", err
		}
		u.Scheme, u.Fragment = "aesgcm", key
		o.body = u.String()
	}
	sealed, err := d.seal(ctx, people, destination, o)
	if !errors.Is(err, omemo_unreachable) {
		return sealed, err
	}
	// The lists kept may name devices since gone: they are read again, and
	// the conversation judged by what they name now.
	for _, person := range people {
		if _, err := d.targets(ctx, person, true); err != nil {
			return "", fmt.Errorf("their encryption devices could not be read: %w", err)
		}
	}
	wanted, err = d.wanted(ctx, people, destination, o.clear)
	if errors.Is(err, omemo_downgrade) {
		return "", err
	}
	if err != nil {
		return "", fmt.Errorf("their encryption devices could not be read: %w", err)
	}
	if wanted {
		sealed, err = d.seal(ctx, people, destination, o)
		if !errors.Is(err, omemo_unreachable) {
			return sealed, err
		}
	}
	if !wanted || o.clear {
		return "", nil
	}
	// Their devices are listed and none can be encrypted to: where the
	// conversation was encrypted, the message goes in the clear only by the
	// user's choice.
	if d.encrypted(destination) || slices.ContainsFunc(people, d.held) {
		return "", omemo_downgrade
	}
	return "", err
}

// omemo_encrypted reports whether a conversation's messages go encrypted:
// where that cannot be told, or it was encrypted and can no longer be, a
// file for it goes encrypted, since its message will not go in the clear -
// unless clear, the user's choice to send the message in the clear, which it
// then goes in, the file with it. A conversation that can be encrypted gets
// its files encrypted whatever the choice, as it gets its messages
// (omemo_seal_outgoing).
func omemo_encrypted(ctx context.Context, user *User, account string, to jid.JID, room bool, clear bool) bool {
	d, err := omemo_device_of(user, account)
	if errors.Is(err, omemo_not_xmpp) {
		return false
	}
	if err != nil {
		return true
	}
	destination := ""
	if room {
		destination = to.Bare().String()
	}
	wanted, err := d.wanted(ctx, omemo_people(account, to, room), destination, false)
	if clear && errors.Is(err, omemo_downgrade) {
		return false
	}
	return wanted || err != nil
}

// omemo_room reports whether an address is a room the account is in.
func omemo_room(user *User, account string, to jid.JID) bool {
	if to.Resourcepart() != "" {
		return false
	}
	row, _ := db_user_brief(user, "user").row("select * from accounts where id=?", account)
	if a := xmpp_hosted_of(user, row); a != nil {
		return xmpp_joined_of(a, to.Bare().String()) != nil
	}
	if l := linked_from(user, row); l != nil {
		if c, err := linked_client(l); err == nil {
			c.lock.Lock()
			_, in := c.rooms[to.Bare().String()]
			c.lock.Unlock()
			return in
		}
	}
	return false
}

// person is someone as an app names them: by their address, or in a room as
// the room shows them, the person it shows them to be.
func (d *omemo_device) person(name string) (jid.JID, bool) {
	address, err := jid.Parse(strings.TrimPrefix(name, "xmpp:"))
	if err != nil || address.Localpart() == "" {
		return jid.JID{}, false
	}
	if address.Resourcepart() != "" {
		return omemo_sender(d.account, address.Bare().String(), address.Resourcepart())
	}
	return address, true
}
