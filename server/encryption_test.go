// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/crypto"
	"maunium.net/go/mautrix/crypto/olm"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// encryption_pair is alice's and root's hosted Matrix accounts here in an
// encrypted room, with core's device for each opened.
func encryption_pair(t *testing.T) (alice *User, root *User, log *inbound_log, room string, ad *encryption_matrix, rd *encryption_matrix) {
	t.Helper()
	alice, log = create_matrix_test_env(t)
	root = user_by_uid("u-root")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'root', 'u-root', 'handle', 1)")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'other', 'u-root', 'handle', 1)")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m2', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "root", "domain": "example.com"}))
	actor_register(root, "m2", "matrix", "example.com", "root")
	fn := sl.NewBuiltin("test", nil)
	made := decoded(t)(api_account_room_create(linked_thread(alice), fn, sl.Tuple{sl.String("m1"), sl.NewList([]sl.Value{sl.String("@root:example.com")})}, nil))
	room = made["conversation"].(string)
	decoded(t)(api_account_room_join(linked_thread(root), fn, sl.Tuple{sl.String("m2"), sl.String(room)}, nil))
	empty := ""
	if _, err := rooms_send(context.Background(), room, "@alice:example.com", "m.room.encryption", &empty, map[string]any{"algorithm": "m.megolm.v1.aes-sha2"}); err != nil {
		t.Fatal(err)
	}
	var err error
	if ad, err = encryption_matrix_of(alice, "m1"); err != nil {
		t.Fatalf("alice's device: %v", err)
	}
	if rd, err = encryption_matrix_of(root, "m2"); err != nil {
		t.Fatalf("root's device: %v", err)
	}
	return
}

// encryption_sent sends a message of a conversation through a hosted Matrix
// account, as chat does.
func encryption_sent(t *testing.T, user *User, account string, object map[string]any, key string) map[string]any {
	t.Helper()
	return decoded(t)(api_account_object_create(linked_thread(user), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(account), sl.Value(sl_encode(object))}, []sl.Tuple{{sl.String("key"), sl.String(key)}}))
}

// encryption_heard waits for a message of a room's to reach an account's
// apps with a body, as a message or once its keys came.
func encryption_heard(t *testing.T, log *inbound_log, account string, room string, body string) map[string]any {
	t.Helper()
	var found map[string]any
	wait(t, "the message "+body, func() bool {
		log.lock.Lock()
		defer log.lock.Unlock()
		for _, e := range log.events {
			if e["account"] == account && e["conversation"] == room && (e["kind"] == "message" || e["kind"] == "decrypted") && e["body"] == body {
				found = e
				return true
			}
		}
		return false
	})
	return found
}

// TestEncryptionMatrixHosted: core's device of a hosted Matrix account is a
// device of the engine's key store, with its keys uploaded; what an app
// sends to an encrypted room goes encrypted, its relation in the clear, and
// is read by the other account's device before chat hears it: the message,
// the answer, a correction and a reaction. Chat is never handed ciphertext.
func TestEncryptionMatrixHosted(t *testing.T) {
	_, root, log, room, ad, _ := encryption_pair(t)
	if !keyring_known("@alice:example.com", ad.device) || keyring_name("@alice:example.com", ad.device) != "Mochi" {
		t.Fatalf("THE POINT: alice's device in the key store: %s", ad.device)
	}
	if keys := keyring_devices("@alice:example.com", []string{ad.device})[ad.device]; !strings.Contains(string(keys), ad.machine.OwnIdentity().SigningKey.String()) {
		t.Fatalf("THE POINT: the device's keys uploaded: %s", keys)
	}

	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Secret"}, "chat|e1")
	event := rooms_event(sent["id"].(string))
	if event == nil || event.Type() != "m.room.encrypted" || strings.Contains(string(event.Content()), "Secret") {
		t.Fatalf("THE POINT: the message sent encrypted: %v", event)
	}
	heard := encryption_heard(t, log, "m2", room, "Secret")
	if heard["from"] != "@alice:example.com" || heard["encrypted"] != true {
		t.Errorf("the message as root's apps heard it: %v", heard)
	}

	encryption_sent(t, root, "m2", map[string]any{"conversation": room, "content": "Reply"}, "chat|e2")
	encryption_heard(t, log, "m1", room, "Reply")

	// A correction, its relation in the clear for servers to follow.
	decoded(t)(api_account_object_update(linked_thread(ad.user), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(sent["id"].(string)), sl.Value(sl_encode(map[string]any{"conversation": room, "content": "Secret, corrected"}))}, nil))
	edit := log.find(t, "edit", func(e map[string]any) bool { return e["account"] == "m2" && e["body"] == "Secret, corrected" })
	if edit["id"] != sent["id"] {
		t.Errorf("THE POINT: the correction read: %v", edit)
	}
	reaction := encryption_sent(t, root, "m2", map[string]any{"conversation": room, "reaction": "👍", "message": sent["id"]}, "chat|e3")
	if e := rooms_event(reaction["id"].(string)); e == nil || e.Type() != "m.room.encrypted" || !strings.Contains(string(e.Content()), `"m.relates_to"`) {
		t.Errorf("THE POINT: the reaction encrypted, its relation in the clear: %v", e)
	}
	log.find(t, "reaction", func(e map[string]any) bool { return e["account"] == "m1" && e["reaction"] == "👍" })

	log.lock.Lock()
	for _, e := range log.events {
		if body, _ := e["body"].(string); strings.Contains(body, "m.megolm") || e["kind"] == "message" && e["encrypted"] == true && body == "" && e["account"] != "" {
			t.Errorf("THE POINT: chat handed what it cannot read: %v", e)
		}
	}
	log.lock.Unlock()
}

// TestEncryptionRedactionRefused: a redaction that came encrypted is nothing,
// to a hosted account's apps and a linked one's alike: the room's rules never
// judged its sender, and no server applied it. One in the clear is the room's
// moderation.
func TestEncryptionRedactionRefused(t *testing.T) {
	alice, root, log, room, _, rd := encryption_pair(t)
	ctx := context.Background()
	victim := encryption_sent(t, alice, "m1", map[string]any{"conversation": room, "content": "Mine"}, "chat|v1")
	encryption_heard(t, log, "m2", room, "Mine")
	sealed, err := rd.encrypt(ctx, room, "m.room.redaction", map[string]any{"redacts": victim["id"]})
	if err != nil || sealed == nil {
		t.Fatalf("CONTROL: the redaction encrypted = %v %v", sealed, err)
	}
	if _, err := rooms_send(ctx, room, "@root:example.com", "m.room.encrypted", nil, sealed); err != nil {
		t.Fatal(err)
	}
	encryption_sent(t, root, "m2", map[string]any{"conversation": room, "content": "After"}, "chat|v2")
	encryption_heard(t, log, "m1", room, "After")
	if rooms_event(victim["id"].(string)).Redacted() {
		t.Fatal("CONTROL: the server applied a redaction it cannot read")
	}
	if told := log.matching(func(e map[string]any) bool { return e["kind"] == "delete" && e["id"] == victim["id"] }); len(told) > 0 {
		t.Errorf("THE POINT: alice's apps were told of a redaction that came encrypted: %v", told)
	}

	// A linked account's sync, its encrypted event read as a redaction.
	var sync matrix_sync
	json.Unmarshal([]byte(`{"rooms":{"join":{"!r:example.org":{"timeline":{"events":[
		{"type":"m.room.encrypted","sender":"@mallory:example.org","event_id":"$sealed","content":{"algorithm":"m.megolm.v1.aes-sha2","ciphertext":"x","session_id":"s"}},
		{"type":"m.room.redaction","sender":"@mod:example.org","event_id":"$clear","redacts":"$spam","content":{}}]}}}}}`), &sync)
	state := &matrix_state{user: "@me:example.org", typing: map[string][]string{}, direct: map[string]bool{}, names: map[string]string{}, download: content_address}
	state.decrypt = func(ctx context.Context, room string, e *matrix_event) *matrix_event {
		out := *e
		out.Type, out.Content = "m.room.redaction", map[string]any{"redacts": "$mine"}
		return &out
	}
	var deleted []any
	for _, e := range state.read(&sync) {
		if e["kind"] == "delete" {
			deleted = append(deleted, e["id"])
		}
	}
	if !slices.Contains(deleted, any("$spam")) {
		t.Errorf("CONTROL: the redaction in the clear not read as one: %v", deleted)
	}
	if slices.Contains(deleted, any("$mine")) {
		t.Errorf("THE POINT: a linked account's redaction that came encrypted read as one: %v", deleted)
	}
}

// TestEncryptionMatrixLate: a message whose room key has not come is handed
// to chat as encrypted with no text, and once the key comes it is handed on
// again, read.
func TestEncryptionMatrixLate(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	// Root's device is not told the key came, which waits on its way.
	encryption_database(root).exec("delete from devices where account='m2'")
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	// The key waits on the way to root's device.
	db := networks_database()
	held, _ := db.rows("select * from messages where user='@root:example.com' and device=?", rd.device)
	if len(held) == 0 {
		t.Fatal("no room key on its way to root's device")
	}
	db.exec("delete from messages where user='@root:example.com' and device=?", rd.device)
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Late"}, "chat|l1")
	waiting := log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	if waiting["body"] != "" || waiting["encrypted"] != true {
		t.Fatalf("THE POINT: the message shown waiting for its key: %v", waiting)
	}
	for _, row := range held {
		db.exec("insert into messages (user, device, sender, type, content, created) values (?, ?, ?, ?, ?, ?)", row["user"], row["device"], row["sender"], row["type"], row["content"], row["created"])
	}
	encryption_database(root).exec("insert into devices (account, device, created) values ('m2', ?, 1)", rd.device)
	encryption_delivered("@root:example.com", rd.device)
	read := log.find(t, "decrypted", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	if read["body"] != "Late" {
		t.Errorf("THE POINT: the message read once its key came: %v", read)
	}
	if left, _ := encryption_database(root).exists("select 1 from pending where account='m2'"); left {
		t.Error("THE POINT: the message still waits once read")
	}
}

// TestEncryptionMatrixFiles: a file for an encrypted room is uploaded
// encrypted, its key going in the message and bound to it once sent; the
// other account's apps are given its address, and fetching it there for the
// message decrypts it with that message's key, whatever another message
// names; a message that came in the clear binds no key.
func TestEncryptionMatrixFiles(t *testing.T) {
	saved := cache_dir
	cache_dir = t.TempDir()
	t.Cleanup(func() { cache_dir = saved })
	_, root, log, room, ad, rd := encryption_pair(t)
	fn := sl.NewBuiltin("test", nil)
	uploaded := decoded(t)(api_account_upload(linked_thread(ad.user), fn, sl.Tuple{sl.String("m1"), sl.Bytes("a picture"), sl.String("image/png")}, []sl.Tuple{{sl.String("name"), sl.String("p.png")}, {sl.String("conversation"), sl.String(room)}}))
	stored, _ := os.ReadFile(media_path(ad.user, strings.TrimPrefix(uploaded["url"].(string), "mxc://example.com/")))
	if bytes.Contains(stored, []byte("a picture")) || uploaded["type"] != "image/png" || as_int64(uploaded["size"]) != 9 {
		t.Fatalf("THE POINT: the file uploaded encrypted: %v %q", uploaded, stored)
	}
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "file": uploaded}, "chat|f1")
	if e := rooms_event(sent["id"].(string)); e == nil || e.Type() != "m.room.encrypted" {
		t.Fatalf("the message sent encrypted: %v", e)
	}
	got := log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] && e["files"] != nil })
	file := got["files"].([]any)[0].(map[string]any)
	address := file["url"].(string)
	fetch := func(message string) map[string]any {
		t.Helper()
		var kwargs []sl.Tuple
		if message != "" {
			kwargs = []sl.Tuple{{sl.String("event"), sl.String(message)}}
		}
		return decoded(t)(api_account_media(linked_thread(root), fn, sl.Tuple{sl.String("m2"), sl.String(address)}, kwargs))
	}
	fetched := fetch(sent["id"].(string))
	if string(fetched["data"].([]byte)) != "a picture" || fetched["type"] != "" || file["type"] != "image/png" {
		t.Errorf("THE POINT: the file decrypted as fetched: %v", fetched)
	}
	// An app that names no message is given the latest message's key, for
	// one release.
	if fetched := fetch(""); string(fetched["data"].([]byte)) != "a picture" {
		t.Errorf("the file fetched naming no message: %v", fetched)
	}
	// Alice's own upload's key is bound to the message once it is sent.
	if row, _ := encryption_database(ad.user).row("select event from files where account='m1' and url=?", uploaded["url"]); row_string(row, "event") != sent["id"] {
		t.Errorf("THE POINT: the upload's key bound to the message that carried it: %v", row)
	}

	// Another message naming the same address with a key of its own binds
	// that key to itself alone: the first message's file still opens.
	_, other := encryption_sealed([]byte("noise"))
	var forged map[string]any
	json.Unmarshal([]byte(json_encode(other)), &forged)
	forged["url"] = uploaded["url"]
	rd.remember("$forged", address, forged)
	if fetched := fetch(sent["id"].(string)); string(fetched["data"].([]byte)) != "a picture" {
		t.Errorf("THE POINT: the message's file opened with its own key after another message named it: %v", fetched)
	}
	// A message that came in the clear binds no key, since anyone may write
	// one: its file comes as it is stored.
	reader := &matrix_state{user: rd.address, typing: map[string][]string{}, direct: map[string]bool{}, names: map[string]string{}, download: content_address, remember: rd.remember}
	if message := reader.timeline(room, &matrix_event{Type: "m.room.message", Sender: "@alice:example.com", ID: "$plain", Content: map[string]any{"msgtype": "m.image", "body": "p.png", "file": forged}}); message == nil {
		t.Fatal("CONTROL: the message in the clear was not read")
	}
	if kept, _ := encryption_database(root).exists("select 1 from files where account='m2' and event='$plain'"); kept {
		t.Error("THE POINT: a key kept from a message that came in the clear")
	}
	if fetched := fetch("$plain"); string(fetched["data"].([]byte)) == "a picture" || string(fetched["data"].([]byte)) == "noise" {
		t.Errorf("THE POINT: a file opened with the key of a message in the clear: %v", fetched)
	}
}

// TestEncryptionUpgradeTwo: encryption.db's second step gives each waiting
// event its id and keeps one row an event, an event without an id dropped;
// keeps each file's key, bound to no event; lays the rooms found encrypted
// and the devices' backlog; and, cut short after putting the files aside and
// laying them again, is finished when tried again.
func TestEncryptionUpgradeTwo(t *testing.T) {
	test_bare_directory(t)
	db := db_open("db/encryption-steps.db")
	if err := encryption_upgrade_1(db); err != nil {
		t.Fatal(err)
	}
	for _, e := range []string{`{"event_id":"$a","type":"m.room.encrypted"}`, `{"event_id":"$a","type":"m.room.encrypted"}`, `{"type":"m.room.encrypted"}`, `{"event_id":"$b","type":"m.room.encrypted"}`} {
		db.exec("insert into pending (account, room, session, event, created) values ('m1', '!r', 's1', ?, 1)", e)
	}
	db.exec("insert into files (account, url, file, created) values ('m1', 'https://example.com/f', '{\"key\":1}', 1)")
	// Cut short once the files were put aside and laid again, before they
	// were copied.
	db.exec("alter table files rename to former")
	db.exec("create table files (account text not null, url text not null, event text not null default '', file text not null, created integer not null, primary key (account, url, event))")
	for range 2 {
		if err := encryption_upgrade_2(db); err != nil {
			t.Fatal(err)
		}
	}
	rows, _ := db.rows("select id from pending order by id")
	var ids []string
	for _, row := range rows {
		ids = append(ids, row_string(row, "id"))
	}
	if !slices.Equal(ids, []string{"$a", "$b"}) {
		t.Errorf("THE POINT: the waiting events, one row each = %v", ids)
	}
	if err := db.exec_e("insert into pending (account, room, session, id, event, created) values ('m1', '!r', 's1', '$a', '{}', 2)"); err == nil {
		t.Error("THE POINT: an event kept waiting twice")
	}
	if row, _ := db.row("select event, file from files where account='m1' and url='https://example.com/f'"); row == nil || row_string(row, "event") != "" || row_string(row, "file") != `{"key":1}` {
		t.Errorf("THE POINT: the file's key kept, bound to no event: %v", row)
	}
	if versioning_has(db, "former") || !versioning_has(db, "rooms") || !versioning_has(db, "backlog") {
		t.Error("THE POINT: the files put aside are gone, and the rooms and the backlog laid")
	}
	db.exec("insert into files (account, url, event, file, created) values ('m1', 'https://example.com/f', '$e', '{}', 2)")
	if row, _ := db.row("select count(*) as n from files where url='https://example.com/f'"); row_int(row, "n") != 2 {
		t.Error("THE POINT: two messages' keys for one address")
	}
}

// TestEncryptionUpgradeThree: encryption.db's third step keeps each OMEMO
// identity with the user's word on it, keyed by its key, so a device's new
// key is a second identity beside the first; binds what a device read to
// the message it came as, letting go what was read before, bound to none;
// and, cut short after putting the identities aside, is finished when tried
// again.
func TestEncryptionUpgradeThree(t *testing.T) {
	test_bare_directory(t)
	db := db_open("db/encryption-steps.db")
	for _, step := range []func(*DB) error{encryption_upgrade_1, encryption_upgrade_2} {
		if err := step(db); err != nil {
			t.Fatal(err)
		}
	}
	db.exec("insert into identities (account, person, device, key, trust, created) values ('x1', 'bob@example.com', 7, 'a2V5', 'verified', 1)")
	db.exec("insert into opened (account, digest, body, created) values ('x1', 'd1', 'Secret', 1)")
	// Cut short once the identities were put aside.
	db.exec("alter table identities rename to former")
	for range 2 {
		if err := encryption_upgrade_3(db); err != nil {
			t.Fatal(err)
		}
	}
	if row, _ := db.row("select trust from identities where account='x1' and person='bob@example.com' and device=7 and key='a2V5'"); row_string(row, "trust") != "verified" {
		t.Errorf("THE POINT: the identity kept with the user's word on it: %v", row)
	}
	if err := db.exec_e("insert into identities (account, person, device, key, trust, created) values ('x1', 'bob@example.com', 7, 'b3RoZXI=', '', 2)"); err != nil {
		t.Errorf("THE POINT: a device's new key a second identity beside the first: %v", err)
	}
	if versioning_has(db, "former") || !versioning_column(db, "opened", "message") {
		t.Error("THE POINT: the identities put aside gone, and what was read bound to its message")
	}
	if n := db.integer("select count(*) from opened"); n != 0 {
		t.Errorf("THE POINT: what was read bound to no message let go: %d left", n)
	}
}

// TestEncryptionHostedKeptEncrypted: a hosted room found encrypted is kept
// so, and its messages go encrypted, after its encryption state is replaced
// by one naming no algorithm, which read afresh is an error, not a room
// without encryption.
func TestEncryptionHostedKeptEncrypted(t *testing.T) {
	alice, _, _, room, _, _ := encryption_pair(t)
	ctx := context.Background()
	if encrypted, err := encryption_room_encrypted(ctx, alice, "m1", room); err != nil || !encrypted {
		t.Fatalf("CONTROL: the room is encrypted: %v %v", encrypted, err)
	}
	empty := ""
	if _, err := rooms_send(ctx, room, "@alice:example.com", "m.room.encryption", &empty, map[string]any{}); err != nil {
		t.Fatal(err)
	}
	if content, err := encryption_engine(room); err == nil || content != nil {
		t.Errorf("THE POINT: encryption naming no algorithm read as: %v %v", content, err)
	}
	if encrypted, err := encryption_room_encrypted(ctx, alice, "m1", room); err != nil || !encrypted {
		t.Errorf("THE POINT: the room kept encrypted read as: %v %v", encrypted, err)
	}
	sent := encryption_sent(t, alice, "m1", map[string]any{"conversation": room, "content": "Still secret"}, "chat|h1")
	if e := rooms_event(sent["id"].(string)); e == nil || e.Type() != "m.room.encrypted" {
		t.Errorf("THE POINT: the message sent encrypted: %v", e)
	}
}

// TestEncryptionMatrixLaterKey: a message whose session was withheld waits
// for it; one whose session came only from later in the session than the
// message, as a device that has just joined is given, waits on, while the
// message the key opens is read, and so does the message read afresh; once
// the whole session comes, as recovery brings it from the key backup, the
// first is read too and nothing waits.
func TestEncryptionMatrixLaterKey(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	// Root's device is never sent the room key.
	encryption_database(root).exec("delete from devices where account='m2'")
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	networks_database().exec("delete from messages where user='@root:example.com' and device=?", rd.device)
	early := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Early"}, "chat|k1")
	later := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Later"}, "chat|k2")
	for _, sent := range []map[string]any{early, later} {
		log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] && e["body"] == "" })
	}
	outbound, _ := ad.machine.CryptoStore.GetOutboundGroupSession(ctx, id.RoomID(room))
	session, err := ad.machine.CryptoStore.GetGroupSession(ctx, id.RoomID(room), outbound.ID())
	if err != nil || session == nil {
		t.Fatalf("alice's session: %v", err)
	}
	give := func(index uint32) {
		t.Helper()
		exported, err := session.Internal.Export(index)
		if err != nil {
			t.Fatal(err)
		}
		internal, err := olm.InboundGroupSessionImport(exported)
		if err != nil {
			t.Fatal(err)
		}
		given := &crypto.InboundGroupSession{Internal: internal, SigningKey: session.SigningKey, SenderKey: session.SenderKey, RoomID: id.RoomID(room), KeySource: id.KeySourceImport, ReceivedAt: time.Now().UTC()}
		if err := rd.machine.StoreGroupSession(ctx, given); err != nil {
			t.Fatal(err)
		}
	}
	waiting := func() []string {
		rows, _ := encryption_database(root).rows("select id from pending where account='m2' order by id")
		var ids []string
		for _, row := range rows {
			ids = append(ids, row_string(row, "id"))
		}
		return ids
	}
	// The early message read afresh, as a page of history brings it.
	again := func(why string) {
		t.Helper()
		encryption_database(root).exec("delete from pending where account='m2' and id=?", early["id"])
		e := rooms_matrix_event(rooms_event(early["id"].(string)))
		if rd.decrypt(ctx, room, &e) != nil {
			t.Fatalf("CONTROL: the early message read %s", why)
		}
		if left := waiting(); !slices.Contains(left, early["id"].(string)) {
			t.Errorf("THE POINT: the message read %s does not wait: %v", why, left)
		}
	}
	if err := rd.machine.CryptoStore.PutWithheldGroupSession(ctx, event.RoomKeyWithheldEventContent{RoomID: id.RoomID(room), Algorithm: id.AlgorithmMegolmV1, SessionID: outbound.ID(), SenderKey: session.SenderKey, Code: event.RoomKeyWithheldUnavailable}); err != nil {
		t.Fatal(err)
	}
	again("with its session withheld")
	// It waits thirty days from when it came, not from the last key that
	// failed to open it.
	came := now() - 10*86400
	encryption_database(root).exec("update pending set created=? where account='m2' and id=?", came, early["id"])
	give(1)
	log.find(t, "decrypted", func(e map[string]any) bool {
		return e["account"] == "m2" && e["id"] == later["id"] && e["body"] == "Later"
	})
	if left := waiting(); !slices.Equal(left, []string{early["id"].(string)}) {
		t.Errorf("THE POINT: the message the later key cannot open waits on, alone: %v", left)
	}
	if row, _ := encryption_database(root).row("select created from pending where account='m2' and id=?", early["id"]); row_int(row, "created") != came {
		t.Errorf("THE POINT: the message's wait begun again by a key that did not open it: %v, want %d", row, came)
	}
	again("with only the later key")
	give(0)
	log.find(t, "decrypted", func(e map[string]any) bool {
		return e["account"] == "m2" && e["id"] == early["id"] && e["body"] == "Early"
	})
	if left := waiting(); len(left) != 0 {
		t.Errorf("THE POINT: nothing waits once read: %v", left)
	}
}

// TestEncryptionMatrixWarning: a message from a device the user distrusted,
// from one whose keys are not those the message was sent with, or from no
// device known to be its sender's, is shown with a warning naming which; one
// from any other device has none.
func TestEncryptionMatrixWarning(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	encryption_sent(t, root, "m2", map[string]any{"conversation": room, "content": "Plain"}, "chat|w0")
	if heard := encryption_heard(t, log, "m1", room, "Plain"); heard["warning"] != nil {
		t.Errorf("a warning on a message from a device not distrusted: %v", heard)
	}
	if err := ad.trust(ctx, "@root:example.com", rd.device, "distrusted"); err != nil {
		t.Fatal(err)
	}
	distrusted := encryption_sent(t, root, "m2", map[string]any{"conversation": room, "content": "Distrusted"}, "chat|w1")
	if heard := encryption_heard(t, log, "m1", room, "Distrusted"); heard["warning"] != "distrusted" {
		t.Errorf("THE POINT: the message from a distrusted device, warned of: %v", heard)
	}
	// Its correction, from the same device, is warned of too.
	decoded(t)(api_account_object_update(linked_thread(root), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m2"), sl.String(distrusted["id"].(string)), sl.Value(sl_encode(map[string]any{"conversation": room, "content": "Distrusted, corrected"}))}, nil))
	if edit := log.find(t, "edit", func(e map[string]any) bool { return e["account"] == "m1" && e["body"] == "Distrusted, corrected" }); edit["warning"] != "distrusted" {
		t.Errorf("THE POINT: the correction from a distrusted device, warned of: %v", edit)
	}
	// Alice's record of root's device names another signing key than the
	// one the session was made with; the store's own writes never change a
	// device's signing key.
	if err := ad.trust(ctx, "@root:example.com", rd.device, "undecided"); err != nil {
		t.Fatal(err)
	}
	encryption_database(ad.user).exec("update crypto_device set signing_key=? where user_id='@root:example.com' and device_id=?", strings.Repeat("A", 43), rd.device)
	if device, err := ad.machine.CryptoStore.GetDevice(ctx, "@root:example.com", id.DeviceID(rd.device)); err != nil || device == nil || device.SigningKey != id.Ed25519(strings.Repeat("A", 43)) {
		t.Fatalf("CONTROL: root's device as alice keeps it: %+v %v", device, err)
	}
	encryption_sent(t, root, "m2", map[string]any{"conversation": room, "content": "Mismatched"}, "chat|w2")
	if heard := encryption_heard(t, log, "m1", room, "Mismatched"); heard["warning"] != "mismatched" {
		t.Errorf("THE POINT: the message from a device whose keys do not match, warned of: %v", heard)
	}
	// A session made by no device alice knows of root to have, as one a
	// homeserver's own device would make under root's name: its device was
	// looked up once already, so it is not fetched again.
	encryption_database(ad.user).exec("delete from crypto_device where user_id='@root:example.com' and device_id=?", rd.device)
	if device, err := ad.machine.CryptoStore.GetDevice(ctx, "@root:example.com", id.DeviceID(rd.device)); err != nil || device != nil {
		t.Fatalf("CONTROL: root's device gone from alice's: %+v %v", device, err)
	}
	encryption_sent(t, root, "m2", map[string]any{"conversation": room, "content": "Unknown"}, "chat|w3")
	if heard := encryption_heard(t, log, "m1", room, "Unknown"); heard["warning"] != "unknown" {
		t.Errorf("THE POINT: the message from a device not known to be its sender's, warned of: %v", heard)
	}
	if encryption_warning(id.TrustStateForwarded) != "forwarded" {
		t.Error("THE POINT: a key passed on by a device not known to be its sender's, not warned of")
	}
	if encryption_warning(id.TrustStateBackup) != "" || encryption_warning(id.TrustStateCrossSignedTOFU) != "" || encryption_warning(id.TrustStateUnset) != "" {
		t.Error("THE POINT: a key from the backup, or a device not distrusted, warned of")
	}
}

// TestEncryptionVerificationsCopied: what verifications and a change answer
// are copies, which a later change, or a caller changing them, leaves apart;
// many changes and readings at once leave one verification as last changed.
func TestEncryptionVerificationsCopied(t *testing.T) {
	d := &encryption_matrix{}
	changed := d.verification("f1", func(v *encryption_verification) { v.Phase, v.Emoji = "compare", []string{"a", "b"} })
	// A caller changing its copy's emoji changes nobody else's.
	changed.Emoji[0] = "x"
	if mine := d.verifications(); mine[0].Emoji[0] != "a" {
		t.Errorf("THE POINT: the verification's emoji changed by a caller: %v", mine[0].Emoji)
	}
	listed := d.verifications()
	d.verification("f1", func(v *encryption_verification) { v.Phase, v.Emoji = "done", nil })
	if len(listed) != 1 || listed[0].Phase != "compare" || !slices.Equal(listed[0].Emoji, []string{"a", "b"}) || changed.Phase != "compare" {
		t.Errorf("THE POINT: what was answered changed with the verification: %+v %+v", listed, changed)
	}
	changed.Emoji[0], listed[0].Phase = "x", "x"
	if now := d.verifications(); now[0].Phase != "done" || len(now[0].Emoji) != 0 {
		t.Errorf("THE POINT: the verification changed by a caller: %+v", now[0])
	}
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for i := range 200 {
				d.verification("f1", func(v *encryption_verification) { v.Phase, v.Emoji = "compare", []string{fmt.Sprint(i)} })
				for _, v := range d.verifications() {
					if v.Phase == "compare" && len(v.Emoji) != 1 {
						t.Errorf("a verification read torn: %+v", v)
					}
				}
			}
		})
	}
	group.Wait()
}

// TestEncryptionVerificationsTold: each change to a verification is handed to
// the apps, in the order made, without the change waiting on them.
func TestEncryptionVerificationsTold(t *testing.T) {
	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	release := make(chan struct{})
	var lock sync.Mutex
	var told []string
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		<-release
		lock.Lock()
		defer lock.Unlock()
		for _, e := range events {
			if e["kind"] == "verification" && account == "m9" && network == "matrix" {
				told = append(told, fmt.Sprint(e["flow"], " ", e["phase"]))
			}
		}
		return true
	}
	d := &encryption_matrix{user: &User{UID: "u-told"}, account: "m9"}
	done := make(chan struct{})
	go func() {
		for _, phase := range []string{"requested", "ready", "compare"} {
			d.verification("f1", func(v *encryption_verification) { v.Phase = phase })
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("THE POINT: a change waited on the apps being told")
	}
	close(release)
	wait(t, "the changes told", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return len(told) == 3
	})
	encryption_running.Wait()
	if want := []string{"f1 requested", "f1 ready", "f1 compare"}; !slices.Equal(told, want) {
		t.Errorf("THE POINT: the changes told = %v, want %v", told, want)
	}
}

// TestEncryptionWorkContainsAPanic: what a Matrix account's device runs on
// goroutines of its own is guarded, a panic - as a failed database's must()
// raises - ending that work and not the server, and what depends on it let
// go: the telling of its verifications (a later change told), a room key's
// backup, a poll for what was sent to it, and its verification steps (the
// next taken, the one asked for answered as failed). A device with no
// machine, user or helper panics at its first use of it.
func TestEncryptionWorkContainsAPanic(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	settled := func(what string) {
		t.Helper()
		done := make(chan struct{})
		go func() {
			encryption_running.Wait()
			close(done)
		}()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Errorf("THE POINT: %s that panicked was not let go of", what)
		}
	}

	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	var lock sync.Mutex
	var told []string
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "verification" && e["flow"] == "f1" {
				panic("told")
			}
		}
		lock.Lock()
		defer lock.Unlock()
		for _, e := range events {
			if e["kind"] == "verification" {
				told = append(told, fmt.Sprint(e["flow"]))
			}
		}
		return true
	}
	d := &encryption_matrix{user: &User{UID: "u-told"}, account: "m9"}
	d.verification("f1", func(v *encryption_verification) { v.Phase = "requested" })
	settled("a verification's telling")
	d.verification("f2", func(v *encryption_verification) { v.Phase = "requested" })
	wait(t, "THE POINT: a change told after a telling that panicked", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return slices.Contains(told, "f2")
	})
	settled("a verification's telling")
	linked_inbound = saved

	bare := &encryption_matrix{user: alice, account: "m1"}
	bare.received(context.Background(), id.RoomID("!r:example.com"), id.SessionID("s1"), 0)
	settled("a room key's backup")

	key := alice.UID + "|m1"
	encryption_database(alice).exec("insert or replace into devices (account, device, created) values ('m1', 'BROKEN', 1)")
	encryption_lock.Lock()
	encryption_matrices[key] = &encryption_matrix{account: "m1", hosted: &matrix_hosted{}}
	encryption_lock.Unlock()
	encryption_delivered("@alice:example.com", "BROKEN")
	settled("a poll")
	encryption_lock.Lock()
	delete(encryption_matrices, key)
	encryption_lock.Unlock()

	steps := &encryption_matrix{}
	t.Cleanup(steps.end)
	steps.step(func(context.Context) { panic("step") })
	ran := make(chan struct{})
	steps.step(func(context.Context) { close(ran) })
	select {
	case <-ran:
	case <-time.After(5 * time.Second):
		t.Error("THE POINT: the step after one that panicked not taken")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := steps.act(ctx, "f1", "start"); err == nil || errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("THE POINT: a step that panicked answered %v, want failed", err)
	}
}

// TestEncryptionPendingContainsAPanic: a reading of the events that waited
// for a key now come, which panics as it tells the apps - as a failed
// database's must() raises - ends and not the server; the events wait still,
// as they do when the apps do not take them - a user closing their account,
// an app's call that failed - and the next reading tells them and lets them
// go.
func TestEncryptionPendingContainsAPanic(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	// Root's device is not told the key came, which waits on its way.
	encryption_database(root).exec("delete from devices where account='m2'")
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	db := networks_database()
	held, _ := db.rows("select * from messages where user='@root:example.com' and device=?", rd.device)
	if len(held) == 0 {
		t.Fatal("no room key on its way to root's device")
	}
	db.exec("delete from messages where user='@root:example.com' and device=?", rd.device)
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Late"}, "chat|p1")
	log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	waiting := func() bool {
		found, _ := encryption_database(root).exists("select 1 from pending where account='m2' and id=?", sent["id"])
		return found
	}
	if !waiting() {
		t.Fatal("CONTROL: the message does not wait for its key")
	}

	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	var panicked atomic.Bool
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "decrypted" {
				panicked.Store(true)
				panic("told")
			}
		}
		return saved(user, account, network, events)
	}
	for _, row := range held {
		db.exec("insert into messages (user, device, sender, type, content, created) values (?, ?, ?, ?, ?, ?)", row["user"], row["device"], row["sender"], row["type"], row["content"], row["created"])
	}
	encryption_database(root).exec("insert into devices (account, device, created) values ('m2', ?, 1)", rd.device)
	encryption_delivered("@root:example.com", rd.device)
	wait(t, "CONTROL: the message read once its key came", panicked.Load)
	encryption_running.Wait()
	if !waiting() {
		t.Error("THE POINT: the message no longer waits once its telling panicked")
	}

	// The apps do not take it, as they take nothing of a user closing their
	// account and nothing a call that failed brought (linked_inbound).
	var refused atomic.Bool
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "decrypted" && account == "m2" && e["id"] == sent["id"] {
				refused.Store(true)
				return false
			}
		}
		return saved(user, account, network, events)
	}
	rd.retry()
	encryption_running.Wait()
	if !refused.Load() {
		t.Fatal("CONTROL: the message was not read again")
	}
	if !waiting() {
		t.Error("THE POINT: the message no longer waits once the apps did not take it")
	}

	linked_inbound = saved
	rd.retry()
	read := log.find(t, "decrypted", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	if read["body"] != "Late" {
		t.Errorf("THE POINT: the message read by the next reading: %v", read)
	}
	encryption_running.Wait()
	if waiting() {
		t.Error("THE POINT: the message still waits once read and told")
	}
}

// TestEncryptionPendingToldOnce: two readings at once of the events that
// waited for a key now come - as a backup restore starts one for each
// session as its key comes, and another of each as it retries every one -
// tell each event once, and it waits no more.
func TestEncryptionPendingToldOnce(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	// Root's device is not told the key came, which waits on its way.
	encryption_database(root).exec("delete from devices where account='m2'")
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	db := networks_database()
	held, _ := db.rows("select * from messages where user='@root:example.com' and device=?", rd.device)
	if len(held) == 0 {
		t.Fatal("no room key on its way to root's device")
	}
	db.exec("delete from messages where user='@root:example.com' and device=?", rd.device)
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Late"}, "chat|p1")
	log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	waiting := func() bool {
		found, _ := encryption_database(root).exists("select 1 from pending where account='m2' and id=?", sent["id"])
		return found
	}
	if !waiting() {
		t.Fatal("CONTROL: the message does not wait for its key")
	}

	// The key comes, and the reading it starts panics telling the apps, so
	// the message waits still with its key held.
	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	var panicked atomic.Bool
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "decrypted" {
				panicked.Store(true)
				panic("told")
			}
		}
		return saved(user, account, network, events)
	}
	for _, row := range held {
		db.exec("insert into messages (user, device, sender, type, content, created) values (?, ?, ?, ?, ?, ?)", row["user"], row["device"], row["sender"], row["type"], row["content"], row["created"])
	}
	encryption_database(root).exec("insert into devices (account, device, created) values ('m2', ?, 1)", rd.device)
	encryption_delivered("@root:example.com", rd.device)
	wait(t, "CONTROL: the message read once its key came", panicked.Load)
	encryption_running.Wait()
	if !waiting() {
		t.Fatal("CONTROL: the message no longer waits once its telling panicked")
	}

	// Each telling takes a while, so the two readings overlap.
	var lock sync.Mutex
	told := 0
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "decrypted" && account == "m2" && e["id"] == sent["id"] {
				lock.Lock()
				told++
				lock.Unlock()
				time.Sleep(300 * time.Millisecond)
			}
		}
		return saved(user, account, network, events)
	}
	var both sync.WaitGroup
	both.Go(func() { rd.retry() })
	both.Go(func() { rd.retry() })
	both.Wait()
	encryption_running.Wait()
	lock.Lock()
	defer lock.Unlock()
	if told != 1 {
		t.Errorf("THE POINT: the message told %d times, want once", told)
	}
	if waiting() {
		t.Error("THE POINT: the message still waits once read and told")
	}
}

// TestEncryptionPendingToldAgain: an event the apps did not take once its key
// came - a call to them that failed, its user closing their account - waits,
// and is read and told again as the user is shown again, the closing
// cancelled, and as the account's device next opens, as at a restart; not as
// a suspension is lifted that leaves the user closing, and not once it has
// waited thirty days, when the next reading lets it go.
func TestEncryptionPendingToldAgain(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	// Root's device is not told the key came, which waits on its way.
	encryption_database(root).exec("delete from devices where account='m2'")
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	db := networks_database()
	held, _ := db.rows("select * from messages where user='@root:example.com' and device=?", rd.device)
	if len(held) == 0 {
		t.Fatal("no room key on its way to root's device")
	}
	db.exec("delete from messages where user='@root:example.com' and device=?", rd.device)
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Late"}, "chat|p1")
	log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	waiting := func() bool {
		found, _ := encryption_database(root).exists("select 1 from pending where account='m2' and id=?", sent["id"])
		return found
	}
	kept, _ := encryption_database(root).row("select * from pending where account='m2' and id=?", sent["id"])
	if kept == nil {
		t.Fatal("CONTROL: the message does not wait for its key")
	}
	told := func() int {
		log.lock.Lock()
		defer log.lock.Unlock()
		n := 0
		for _, e := range log.events {
			if e["kind"] == "decrypted" && e["account"] == "m2" && e["id"] == sent["id"] {
				n++
			}
		}
		return n
	}

	// The key comes, and the call to the apps fails; then root closes their
	// account, and the apps take nothing of a quiet user (linked_inbound).
	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	var failing atomic.Bool
	failing.Store(true)
	var refused atomic.Int32
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "decrypted" && account == "m2" && e["id"] == sent["id"] && (failing.Load() || user_quiet_status(user.UID)) {
				refused.Add(1)
				return false
			}
		}
		return saved(user, account, network, events)
	}
	for _, row := range held {
		db.exec("insert into messages (user, device, sender, type, content, created) values (?, ?, ?, ?, ?, ?)", row["user"], row["device"], row["sender"], row["type"], row["content"], row["created"])
	}
	encryption_database(root).exec("insert into devices (account, device, created) values ('m2', ?, 1)", rd.device)
	encryption_delivered("@root:example.com", rd.device)
	wait(t, "CONTROL: the message read once its key came", func() bool { return refused.Load() > 0 })
	encryption_running.Wait()
	if !waiting() || told() != 0 {
		t.Fatalf("CONTROL: the message the apps did not take: waiting %v, told %d", waiting(), told())
	}
	users := db_open("db/users.db")
	if lacks, _ := users.lacks("users", "purge"); lacks {
		users.exec("alter table users add column purge integer not null default 0")
	}
	users.exec("update users set status='closing', purge=? where uid=?", now()+86400, root.UID)
	failing.Store(false)

	// The device reads again what waited, as an opening does, while root
	// closes: nothing is read for the apps to refuse, and the message waits.
	before := refused.Load()
	rd.retry()
	encryption_running.Wait()
	if n := refused.Load() - before; n != 0 || !waiting() || told() != 0 {
		t.Errorf("THE POINT: the message was read again while root closes: refused %d, waiting %v, told %d", n, waiting(), told())
	}

	// Root is suspended as they close, and the suspension lifted: root is
	// quiet still, closing, so nothing is read again for the apps to refuse.
	users.exec("update users set suspended=1 where uid=?", root.UID)
	before = refused.Load()
	user_activate(root.UID)
	encryption_running.Wait()
	if row, _ := users.row("select status, suspended from users where uid=?", root.UID); row_string(row, "status") != "closing" || row_int(row, "suspended") != 0 {
		t.Fatalf("CONTROL: root once the suspension was lifted: %v", row)
	}
	if n := refused.Load() - before; n != 0 || !waiting() || told() != 0 {
		t.Errorf("THE POINT: the message was read again as the suspension of a user still closing was lifted: refused %d, waiting %v, told %d", n, waiting(), told())
	}

	// The closing is cancelled.
	if refusal := closure_cancel(root.UID); refusal != nil {
		t.Fatalf("CONTROL: the closing was not cancelled: %v", refusal)
	}
	encryption_running.Wait()
	if n := told(); n != 1 {
		t.Errorf("THE POINT: the message the apps did not take was told %d times once the closing was cancelled, want once", n)
	}
	if waiting() {
		t.Error("THE POINT: the message still waits once told after the closing was cancelled")
	}

	// Kept again, as a call to the apps that failed keeps it, it is told as
	// the device next opens.
	encryption_database(root).exec("insert or ignore into pending (account, room, session, id, event, created) values (?, ?, ?, ?, ?, ?)", kept["account"], kept["room"], kept["session"], kept["id"], kept["event"], kept["created"])
	if !waiting() {
		t.Fatal("CONTROL: the message does not wait again")
	}
	encryption_lock.Lock()
	encryption_matrices[root.UID+"|m2"].end()
	delete(encryption_matrices, root.UID+"|m2")
	encryption_lock.Unlock()
	reopened, err := encryption_matrix_of(root, "m2")
	if err != nil {
		t.Fatalf("CONTROL: root's device did not open again: %v", err)
	}
	encryption_running.Wait()
	if n := told(); n != 2 {
		t.Errorf("THE POINT: the message kept was told %d times in all once the device opened again, want twice", n)
	}
	if waiting() {
		t.Error("THE POINT: the message still waits once told as the device opened again")
	}

	// Kept again past its thirty days, the apps failing still: the next
	// reading lets it go unread.
	encryption_database(root).exec("insert or ignore into pending (account, room, session, id, event, created) values (?, ?, ?, ?, ?, ?)", kept["account"], kept["room"], kept["session"], kept["id"], kept["event"], now()-31*86400)
	if !waiting() {
		t.Fatal("CONTROL: the message does not wait a third time")
	}
	failing.Store(true)
	before = refused.Load()
	reopened.retry()
	encryption_running.Wait()
	if n := refused.Load() - before; n != 0 || waiting() {
		t.Errorf("THE POINT: the message past its thirty days was read again %d times, waiting %v, want let go unread", n, waiting())
	}
}

// TestEncryptionRetrySuspended: an event that waited, the apps not having
// taken it, is read again as the device opens while its user is suspended
// but not closing: a suspension alone leaves what is taken in theirs
// (linked_inbound), so the event is told rather than left to wait out the
// suspension, or its thirty days.
func TestEncryptionRetrySuspended(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	encryption_database(root).exec("delete from devices where account='m2'")
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	db := networks_database()
	held, _ := db.rows("select * from messages where user='@root:example.com' and device=?", rd.device)
	db.exec("delete from messages where user='@root:example.com' and device=?", rd.device)
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Late"}, "chat|p1")
	log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	told := func() int {
		log.lock.Lock()
		defer log.lock.Unlock()
		n := 0
		for _, e := range log.events {
			if e["kind"] == "decrypted" && e["account"] == "m2" && e["id"] == sent["id"] {
				n++
			}
		}
		return n
	}
	waiting := func() bool {
		found, _ := encryption_database(root).exists("select 1 from pending where account='m2' and id=?", sent["id"])
		return found
	}
	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	var failing atomic.Bool
	failing.Store(true)
	var refused atomic.Int32
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "decrypted" && account == "m2" && e["id"] == sent["id"] && failing.Load() {
				refused.Add(1)
				return false
			}
		}
		return saved(user, account, network, events)
	}
	for _, row := range held {
		db.exec("insert into messages (user, device, sender, type, content, created) values (?, ?, ?, ?, ?, ?)", row["user"], row["device"], row["sender"], row["type"], row["content"], row["created"])
	}
	encryption_database(root).exec("insert into devices (account, device, created) values ('m2', ?, 1)", rd.device)
	encryption_delivered("@root:example.com", rd.device)
	wait(t, "CONTROL: the message read once its key came", func() bool { return refused.Load() > 0 })
	encryption_running.Wait()
	if !waiting() || told() != 0 {
		t.Fatalf("CONTROL: the message the apps did not take: waiting %v, told %d", waiting(), told())
	}

	failing.Store(false)
	db_open("db/users.db").exec("update users set suspended=1 where uid=?", root.UID)
	if !user_quiet_now(root.UID) || user_quiet_status(root.UID) {
		t.Fatalf("CONTROL: root suspended, not closing: quiet now %v, quiet by status %v", user_quiet_now(root.UID), user_quiet_status(root.UID))
	}
	rd.retry()
	encryption_running.Wait()
	if n := told(); n != 1 || waiting() {
		t.Errorf("THE POINT: the message read again as the device opened while root was suspended was told %d times, waiting %v, want told once", n, waiting())
	}
}

// TestEncryptionRetryOneSessionAtATime: the events that waited are read again
// as a user is shown again away from the caller, which holds the user's
// closure, and one session after another: sessions anyone who can send to
// the account can make up start no reading each at once.
func TestEncryptionRetryOneSessionAtATime(t *testing.T) {
	_, root, _, room, _, _ := encryption_pair(t)
	encryption_running.Wait()
	db := encryption_database(root)
	sessions := 6
	for i := range sessions {
		session := fmt.Sprintf("made-up-%d", i)
		e := matrix_event{ID: fmt.Sprintf("$made-up-%d", i), Type: "m.room.encrypted", Sender: "@stranger:remote.example", Content: map[string]any{"algorithm": "m.megolm.v1.aes-sha2", "sender_key": "key", "device_id": "STRANGER", "session_id": session, "ciphertext": "text"}}
		db.exec("insert into pending (account, room, session, id, event, created) values ('m2', ?, ?, ?, ?, ?)", room, session, e.ID, json_encode(e), now())
	}
	saved := encryption_rereading
	t.Cleanup(func() { encryption_rereading = saved })
	// The first reading waits for the test, and each a while, so readings
	// begun at once overlap.
	release := make(chan struct{})
	var first atomic.Bool
	var active, most, read atomic.Int32
	encryption_rereading = func(session id.SessionID) {
		if !strings.HasPrefix(string(session), "made-up-") {
			return
		}
		n := active.Add(1)
		for {
			if m := most.Load(); n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}
		read.Add(1)
		if first.CompareAndSwap(false, true) {
			<-release
		}
		time.Sleep(50 * time.Millisecond)
		active.Add(-1)
	}
	returned := make(chan struct{})
	go func() {
		encryption_unquiet(root.UID)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("THE POINT: root was shown again only once the events that waited were read")
	}
	wait(t, "CONTROL: a reading begun as root was shown again", func() bool { return read.Load() > 0 })
	close(release)
	encryption_running.Wait()
	if n := read.Load(); n != int32(sessions) {
		t.Fatalf("CONTROL: %d of the %d sessions read again as root was shown again", n, sessions)
	}
	if n := most.Load(); n != 1 {
		t.Errorf("THE POINT: %d sessions read again at once, want one at a time", n)
	}
}

// TestEncryptionOpenedApart: a linked account's device whose server does not
// answer its opening holds up no other user's opening; the opening gives up
// within its deadline, and the failure is answered from memory for a while
// rather than asked of the server again.
func TestEncryptionOpenedApart(t *testing.T) {
	alice, root, _, _, _, _ := encryption_pair(t)
	var asked atomic.Int64
	reached := make(chan struct{}, 16)
	gone := make(chan struct{})
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		reached <- struct{}{}
		// Read whole, so the server sees the client hang up.
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-gone:
		}
	}))
	t.Cleanup(func() {
		close(gone)
		stalled.Close()
	})
	host := fake_host(stalled)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": stalled.URL, "token": "mt1", "device": "LINKED"}))
	saved := encryption_opening_deadline
	encryption_opening_deadline = 3 * time.Second
	t.Cleanup(func() { encryption_opening_deadline = saved })
	failed := make(chan error, 1)
	go func() {
		_, err := encryption_matrix_of(alice, "l1")
		failed <- err
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the stalled server was never asked")
	}
	// Root's new hosted account opens while alice's waits on its server.
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', 'Root', '@other:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "other", "domain": "example.com"}))
	actor_register(root, "m3", "matrix", "example.com", "other")
	opened := make(chan error, 1)
	go func() {
		_, err := encryption_matrix_of(root, "m3")
		opened <- err
	}()
	select {
	case err := <-opened:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Error("THE POINT: another user's opening held up by a stalled server")
	}
	select {
	case err := <-failed:
		if err == nil {
			t.Fatal("CONTROL: the stalled opening succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("THE POINT: the opening outlived its deadline")
	}
	before := asked.Load()
	start := time.Now()
	if _, err := encryption_matrix_of(alice, "l1"); err == nil || time.Since(start) > 500*time.Millisecond || asked.Load() != before {
		t.Errorf("THE POINT: a failed opening asked again at once: %v, %v, %d requests more", err, time.Since(start), asked.Load()-before)
	}
}

// TestEncryptionOpenedApartWithinAUser: a linked account's device whose
// server does not answer its opening holds up none of the same user's other
// accounts: an event of their hosted account's room, read with the room
// held, is kept for its closed device, and that device opens, without
// waiting on the stalled server.
func TestEncryptionOpenedApartWithinAUser(t *testing.T) {
	alice, _, _, room, _, _ := encryption_pair(t)
	reached := make(chan struct{}, 16)
	gone := make(chan struct{})
	stalled := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reached <- struct{}{}
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-gone:
		}
	}))
	t.Cleanup(func() {
		close(gone)
		stalled.Close()
	})
	host := fake_host(stalled)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": stalled.URL, "token": "mt1", "device": "LINKED"}))
	saved := encryption_opening_deadline
	encryption_opening_deadline = 3 * time.Second
	t.Cleanup(func() { encryption_opening_deadline = saved })
	failed := make(chan error, 1)
	go func() {
		_, err := encryption_matrix_of(alice, "l1")
		failed <- err
	}()
	select {
	case <-reached:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the stalled server was never asked")
	}
	// Alice's hosted device is let go, as at a restart.
	encryption_lock.Lock()
	encryption_matrices[alice.UID+"|m1"].end()
	delete(encryption_matrices, alice.UID+"|m1")
	encryption_lock.Unlock()
	kept := make(chan *encryption_matrix, 1)
	go func() { kept <- encryption_closed(alice, "m1", room, &matrix_event{}) }()
	select {
	case d := <-kept:
		if d != nil {
			t.Error("CONTROL: a device not open was answered")
		}
	case <-time.After(1500 * time.Millisecond):
		t.Error("THE POINT: an event of the user's hosted room waited on their linked account's stalled opening")
	}
	opened := make(chan error, 1)
	go func() {
		_, err := encryption_matrix_of(alice, "m1")
		opened <- err
	}()
	select {
	case err := <-opened:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(1500 * time.Millisecond):
		t.Error("THE POINT: the user's hosted device's opening waited on their linked account's stalled one")
	}
	select {
	case <-failed:
	case <-time.After(10 * time.Second):
		t.Fatal("the stalled opening outlived its deadline")
	}
}

// TestEncryptionForgottenWhileOpening: an account removed while its device
// opens cancels the opening and waits for it, so the device is neither kept
// nor writes its rows after they go, and it is not opened again.
func TestEncryptionForgottenWhileOpening(t *testing.T) {
	_, root := create_clients_test_env(t)
	var asked atomic.Int64
	reached := make(chan struct{}, 16)
	release := make(chan struct{})
	var released sync.Once
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		if strings.HasSuffix(r.URL.Path, "/keys/upload") {
			reached <- struct{}{}
			select {
			case <-r.Context().Done():
				return
			case <-release:
			}
		}
		c, _ := gin.CreateTestContext(w)
		r.Host = "example.com"
		c.Request = r
		if !clients_route(c) {
			http.NotFound(w, r)
			return
		}
		c.Writer.WriteHeaderNow()
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { released.Do(func() { close(release) }) })
	minted, _ := signin_mint(root, "", "Linked", "matrix", "m2", clients_api_scopes[0], "", "", false, "")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"id": "@root:example.com", "server": "example.com", "base": server.URL, "token": minted.token, "device": minted.device}))
	saved := encryption_opening_deadline
	encryption_opening_deadline = time.Minute
	t.Cleanup(func() { encryption_opening_deadline = saved })
	opened := make(chan error, 1)
	go func() {
		_, err := encryption_matrix_of(root, "m3")
		opened <- err
	}()
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the opening never uploaded the device's keys")
	}
	row, _ := db_user(root, "user").row("select * from accounts where id='m3'")
	forgotten := make(chan struct{})
	go func() {
		encryption_forget(root, row)
		close(forgotten)
	}()
	select {
	case <-forgotten:
	case <-time.After(10 * time.Second):
		t.Fatal("THE POINT: the account's going waited out its device's opening")
	}
	// An opening still under way goes on.
	released.Do(func() { close(release) })
	select {
	case <-opened:
	case <-time.After(time.Minute):
		t.Fatal("the opening did not end")
	}
	encryption_lock.Lock()
	held := encryption_matrices[root.UID+"|m3"]
	encryption_lock.Unlock()
	db := encryption_database(root)
	if accounts := db.integer("select count(*) from crypto_account where account_id='m3'"); held != nil || accounts != 0 {
		t.Errorf("THE POINT: the device of an account gone came back: held %v, %d accounts in its store", held != nil, accounts)
	}
	before := asked.Load()
	if _, err := encryption_matrix_of(root, "m3"); err == nil || asked.Load() != before {
		t.Errorf("THE POINT: the device of an account gone opened again: %v, %d requests", err, asked.Load()-before)
	}
	before = asked.Load()
	encryption_matrix_retry(root, "m3")
	encryption_settle()
	if asked.Load() != before {
		t.Errorf("THE POINT: the device of an account gone was retried: %d requests", asked.Load()-before)
	}
}

// TestEncryptionLinkedFailsClosed: a linked Matrix room is sent to in the
// clear only where its server answers that it has no encryption; any other
// answer - a failure, a limit, a page that is not Matrix's, encryption with no
// algorithm - fails the send and the upload, with nothing sent. A room found
// encrypted is kept so, whatever the server answers after, and a sync's
// state tells the device of a room's encryption, kept too.
func TestEncryptionLinkedFailsClosed(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_matrix_room_fake(t)
	host := fake_host(fake.server)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": fake.server.URL, "token": "mt1"}))
	thread, fn := linked_thread(alice), sl.NewBuiltin("test", nil)
	send := func(room string, key string) error {
		_, err := matrix_send(context.Background(), linked_get(alice, "m1"), room, "m.room.message", map[string]any{"msgtype": "m.text", "body": "hello"}, key)
		return err
	}
	sent := func(room string) bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		for _, request := range fake.requests {
			if strings.HasPrefix(request, "PUT /_matrix/client/v3/rooms/"+room+"/send/") {
				return true
			}
		}
		return false
	}
	answering := func(room string, status int, body string) {
		fake.lock.Lock()
		fake.encryption[room] = matrix_answer{status, body}
		fake.lock.Unlock()
	}
	plain := "!plain:" + host
	if err := send(plain, "chat|p"); err != nil || !sent(plain) {
		t.Fatalf("CONTROL: a room without encryption sent to: %v", err)
	}
	for n, answer := range []matrix_answer{{500, `{"errcode":"M_UNKNOWN"}`}, {429, `{"errcode":"M_LIMIT_EXCEEDED"}`}, {404, "404 page not found"}, {502, "<html>Bad gateway</html>"}, {200, `{}`}} {
		room := fmt.Sprintf("!failing%d:%s", n, host)
		answering(room, answer.status, answer.body)
		if err := send(room, fmt.Sprintf("chat|f%d", n)); err == nil || !strings.Contains(err.Error(), "encryption") || sent(room) {
			t.Errorf("THE POINT: sent with the room's encryption answered %d %s: %v", answer.status, answer.body, err)
		}
		upload := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String("m1"), sl.Bytes("png"), sl.String("image/png")}, []sl.Tuple{{sl.String("conversation"), sl.String(room)}}))
		if upload["error"] == nil {
			t.Errorf("THE POINT: uploaded with the room's encryption answered %d: %v", answer.status, upload)
		}
	}
	secret := "!secret:" + host
	if err := send(secret, "chat|s1"); err == nil || !strings.Contains(err.Error(), "the room is encrypted") || sent(secret) {
		t.Fatalf("THE POINT: an encrypted room sent to in the clear: %v", err)
	}
	if kept, _ := encryption_database(alice).exists("select 1 from rooms where account='m1' and room=?", secret); !kept {
		t.Error("THE POINT: the encrypted room not kept")
	}
	answering(secret, 404, `{"errcode":"M_NOT_FOUND"}`)
	if err := send(secret, "chat|s2"); err == nil || !strings.Contains(err.Error(), "the room is encrypted") || sent(secret) {
		t.Errorf("THE POINT: a room kept encrypted sent to in the clear once its server said otherwise: %v", err)
	}

	// The device's own reading: the same answers, and what a sync's state
	// says.
	d := &encryption_matrix{user: alice, account: "m1", linked: linked_get(alice, "m1")}
	memory, _ := mautrix.NewMemoryStateStore().(*mautrix.MemoryStateStore)
	d.rooms = &encryption_rooms{MemoryStateStore: memory, d: d}
	d.syncer = mautrix.NewDefaultSyncer()
	ctx := context.Background()
	if encrypted, err := d.rooms.IsEncrypted(ctx, id.RoomID("!failing0:"+host)); err == nil || encrypted {
		t.Errorf("THE POINT: the device read a failed lookup as no encryption: %v %v", encrypted, err)
	}
	if encrypted, err := d.rooms.IsEncrypted(ctx, id.RoomID(plain)); err != nil || encrypted {
		t.Errorf("a room without encryption: %v %v", encrypted, err)
	}
	if encrypted, err := d.rooms.IsEncrypted(ctx, id.RoomID(secret)); err != nil || !encrypted {
		t.Errorf("THE POINT: the room kept encrypted, as the device reads it: %v %v", encrypted, err)
	}
	synced := "!synced:" + host
	d.sync(ctx, []byte(json_encode(map[string]any{"next_batch": "s1", "rooms": map[string]any{"join": map[string]any{synced: map[string]any{"state": map[string]any{"events": []any{map[string]any{"type": "m.room.encryption", "state_key": "", "event_id": "$enc", "sender": "@bob:" + host, "origin_server_ts": 1, "content": map[string]any{"algorithm": "m.megolm.v1.aes-sha2", "rotation_period_ms": 1000}}}}}}}})), "")
	if content := encryption_recorded(alice, "m1", synced); content == nil || content.RotationPeriodMillis != 1000 {
		t.Errorf("THE POINT: the room a sync's state says is encrypted, kept: %+v", content)
	}
	answering(synced, 404, `{"errcode":"M_NOT_FOUND"}`)
	fresh := &encryption_rooms{MemoryStateStore: mautrix.NewMemoryStateStore().(*mautrix.MemoryStateStore), d: d}
	if content, err := fresh.GetEncryptionEvent(ctx, id.RoomID(synced)); err != nil || content == nil || content.Algorithm != id.AlgorithmMegolmV1 {
		t.Errorf("THE POINT: a room the sync said is encrypted, read so after: %+v %v", content, err)
	}
}

// encryption_served is the client engine served over HTTP as example.com's,
// as a linked account's session and device reach a home server; while
// refusing is set, a device's key uploads are answered 500.
func encryption_served(t *testing.T) (*httptest.Server, *atomic.Bool) {
	t.Helper()
	refusing := &atomic.Bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refusing.Load() && strings.HasSuffix(r.URL.Path, "/keys/upload") {
			answer(w, 500, map[string]any{"errcode": "M_UNKNOWN", "error": "Unavailable"})
			return
		}
		c, _ := gin.CreateTestContext(w)
		r.Host = "example.com"
		c.Request = r
		if !clients_route(c) {
			http.NotFound(w, r)
			return
		}
		c.Writer.WriteHeaderNow()
	}))
	t.Cleanup(server.Close)
	return server, refusing
}

// An encryption_closing is root's linked Matrix account m3, signed in to
// the client engine over HTTP as a device of its own, whose device opened and
// read a message and then failed to open as its next session began; two
// encrypted messages came while it was closed: second, on the session whose
// key it holds, and third, on a new session whose key was sent to the closed
// device.
type encryption_closing struct {
	alice    *User
	root     *User
	log      *inbound_log
	room     string
	key      string
	refusing *atomic.Bool
	second   string
	third    string
}

// encryption_shut is an encryption_closing, its two messages waiting for
// the closed device.
func encryption_shut(t *testing.T) *encryption_closing {
	t.Helper()
	alice, root := create_clients_test_env(t)
	log := &inbound_log{}
	log.install(t)
	saved := matrix_sync_timeout
	matrix_sync_timeout = 200 * time.Millisecond
	t.Cleanup(func() { matrix_sync_timeout = saved })
	fn := sl.NewBuiltin("test", nil)
	made := decoded(t)(api_account_room_create(linked_thread(alice), fn, sl.Tuple{sl.String("m1"), sl.NewList([]sl.Value{sl.String("@root:example.com")})}, nil))
	room := made["conversation"].(string)
	decoded(t)(api_account_room_join(linked_thread(root), fn, sl.Tuple{sl.String("m2"), sl.String(room)}, nil))
	empty := ""
	if _, err := rooms_send(context.Background(), room, "@alice:example.com", "m.room.encryption", &empty, map[string]any{"algorithm": "m.megolm.v1.aes-sha2"}); err != nil {
		t.Fatal(err)
	}
	ad, err := encryption_matrix_of(alice, "m1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := encryption_matrix_of(root, "m2"); err != nil {
		t.Fatal(err)
	}
	server, refusing := encryption_served(t)
	minted, _ := signin_mint(root, "", "Linked", "matrix", "m2", clients_api_scopes[0], "", "", false, "")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"id": "@root:example.com", "server": "example.com", "base": server.URL, "token": minted.token, "device": minted.device}))
	c := &encryption_closing{alice: alice, root: root, log: log, room: room, key: root.UID + "|m3", refusing: refusing}
	linked_start(linked_get(root, "m3"))
	wait(t, "CONTROL: the linked device opened", func() bool { return c.held() != nil })
	encryption_sent(t, alice, "m1", map[string]any{"conversation": room, "content": "First"}, "chat|r1")
	encryption_heard(t, log, "m3", room, "First")

	// The session ends and the device is let go, as at a restart; the next
	// session's opening fails, its keys refused.
	linked_halted(t, root.UID, "m3")
	encryption_lock.Lock()
	encryption_matrices[c.key].end()
	delete(encryption_matrices, c.key)
	encryption_lock.Unlock()
	refusing.Store(true)
	linked_start(linked_get(root, "m3"))
	wait(t, "CONTROL: the second session's opening failed", func() bool {
		encryption_lock.Lock()
		defer encryption_lock.Unlock()
		_, failed := encryption_failures[c.key]
		return failed
	})
	c.second = encryption_sent(t, alice, "m1", map[string]any{"conversation": room, "content": "Second"}, "chat|r2")["id"].(string)
	if err := ad.machine.CryptoStore.RemoveOutboundGroupSession(context.Background(), id.RoomID(room)); err != nil {
		t.Fatal(err)
	}
	c.third = encryption_sent(t, alice, "m1", map[string]any{"conversation": room, "content": "Third"}, "chat|r3")["id"].(string)
	wait(t, "THE POINT: the messages that came while the device was closed kept waiting for it", func() bool { return c.waiting(c.second) && c.waiting(c.third) })
	if shown := log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m3" && e["id"] == c.third }); shown["body"] != "" || shown["encrypted"] != true {
		t.Errorf("a message shown waiting while the device was closed: %v", shown)
	}
	if c.held() != nil {
		t.Fatal("CONTROL: the device opened while its failure was answered")
	}
	return c
}

// held is the account's device, where it is open.
func (c *encryption_closing) held() *encryption_matrix {
	encryption_lock.Lock()
	defer encryption_lock.Unlock()
	return encryption_matrices[c.key]
}

// waiting reports whether a message of the room waits for the device.
func (c *encryption_closing) waiting(message string) bool {
	found, _ := encryption_database(c.root).exists("select 1 from pending where account='m3' and room=? and id=?", c.room, message)
	return found
}

// read checks that both messages reached the apps decrypted once the device
// opened, and left their wait.
func (c *encryption_closing) read(t *testing.T) {
	t.Helper()
	for message, body := range map[string]string{c.second: "Second", c.third: "Third"} {
		got := c.log.find(t, "decrypted", func(e map[string]any) bool { return e["account"] == "m3" && e["id"] == message })
		if got["body"] != body {
			t.Errorf("THE POINT: the message read once the device opened: %v", got)
		}
	}
	wait(t, "the messages read leave their wait", func() bool { return !c.waiting(c.second) && !c.waiting(c.third) })
}

// TestEncryptionLinkedReopened: a linked account's device that fails to open
// as its session begins is opened as the session goes on, once its failure's
// time is up. The encrypted messages that came meanwhile wait for it and are
// read once it opens: one whose key it already held, and one whose key came
// while it was closed, kept for it. A file it sends to an encrypted room has
// its key bound to the message that carried it.
func TestEncryptionLinkedReopened(t *testing.T) {
	c := encryption_shut(t)
	// Once the failure's time is up the session opens the device, which
	// reads both.
	c.refusing.Store(false)
	encryption_lock.Lock()
	delete(encryption_failures, c.key)
	encryption_lock.Unlock()
	wait(t, "THE POINT: the device opened during the session", func() bool { return c.held() != nil })
	c.read(t)

	// A file the linked account sends to the encrypted room is uploaded
	// encrypted, its key bound to the message once sent.
	thread, fn := linked_thread(c.root), sl.NewBuiltin("test", nil)
	uploaded := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String("m3"), sl.Bytes("a picture"), sl.String("image/png")}, []sl.Tuple{{sl.String("name"), sl.String("p.png")}, {sl.String("conversation"), sl.String(c.room)}}))
	address, _ := uploaded["url"].(string)
	if !strings.HasPrefix(address, "mxc://") || encryption_file(c.root, "m3", address, encryption_unsent) == nil {
		t.Fatalf("CONTROL: the file uploaded encrypted, its key kept: %v", uploaded)
	}
	sent := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m3"), sl.Value(sl_encode(map[string]any{"conversation": c.room, "file": uploaded}))}, []sl.Tuple{{sl.String("key"), sl.String("chat|lf1")}}))
	if e := rooms_event(sent["id"].(string)); e == nil || e.Type() != "m.room.encrypted" {
		t.Fatalf("CONTROL: the file's message sent encrypted: %v", sent)
	}
	if row, _ := encryption_database(c.root).row("select event from files where account='m3' and url=?", address); row_string(row, "event") != sent["id"] {
		t.Errorf("THE POINT: the key of the linked account's file bound to the message that carried it: %v %v", row, sent["id"])
	}
}

// TestEncryptionLinkedRestarted: what a closed linked device's syncs brought
// it outlasts a restart of the server. The server restarts while the device
// is closed, all it held in memory gone; the next session opens the device,
// which reads the message whose key it held and the one whose key came while
// it was closed, and its backlog goes once handed over.
func TestEncryptionLinkedRestarted(t *testing.T) {
	c := encryption_shut(t)
	db := encryption_database(c.root)
	if kept, _ := db.exists("select 1 from backlog where account='m3' and event!=''"); !kept {
		t.Fatal("CONTROL: nothing the closed device was sent is kept")
	}
	// The server restarts: the session ends, and the devices, their
	// failures and their openings held in memory go.
	linked_halted(t, c.root.UID, "m3")
	encryption_reset()
	c.refusing.Store(false)
	linked_start(linked_get(c.root, "m3"))
	wait(t, "CONTROL: the device opened as the next session began", func() bool { return c.held() != nil })
	c.read(t)
	// The messages may be read before the backlog that brought the key goes:
	// the key is read as it is handed over, and the backlog goes after.
	wait(t, "THE POINT: the backlog to go once handed to the device", func() bool {
		left, _ := db.exists("select 1 from backlog where account='m3'")
		return !left
	})
	// The backlog carries no count of the device's one-time keys, and is not
	// taken as a count of none: the device publishes no more than the fifty
	// it keeps, so its account never drops the private halves of keys still
	// published.
	linked, _ := db_user(c.root, "user").row("select data from accounts where id='m3'")
	device, _ := account_data(linked)["device"].(string)
	published, _ := networks_database().row("select count(*) as n from onetime where user='@root:example.com' and device=?", device)
	if device == "" || row_int(published, "n") == 0 || row_int(published, "n") > 50 {
		t.Errorf("THE POINT: the device publishes %d one-time keys once its backlog is handed over, want at most 50", row_int(published, "n"))
	}
}

// TestEncryptionMissKept: what a closed device's syncs brought it is kept in
// its account's backlog: a sync that brought nothing marks it once, a person
// whose devices changed is kept once, and what would take the backlog past
// its bound is let go.
func TestEncryptionMissKept(t *testing.T) {
	alice := create_linked_test_env(t)
	db := encryption_database(alice)
	kept := func() ([]string, []string, int) {
		rows, _ := db.rows("select event, person from backlog where account='m9' order by rowid")
		var events, people []string
		marks := 0
		for _, row := range rows {
			event, person := row_string(row, "event"), row_string(row, "person")
			switch {
			case event != "":
				events = append(events, event)
			case person != "":
				people = append(people, person)
			default:
				marks++
			}
		}
		return events, people, marks
	}
	encryption_miss(alice, "m9", []byte(`{"next_batch":"s1"}`))
	encryption_miss(alice, "m9", nil)
	if events, people, marks := kept(); len(events) != 0 || len(people) != 0 || marks != 1 {
		t.Errorf("THE POINT: syncs that brought nothing mark the device once: %v %v %d", events, people, marks)
	}
	large := `{"type":"m.room.encrypted","content":{"padding":"` + strings.Repeat("a", encryption_backlog_maximum/2) + `"}}`
	small := `{"type":"m.dummy","content":{}}`
	encryption_miss(alice, "m9", []byte(json_encode(map[string]any{
		"to_device":    map[string]any{"events": []json.RawMessage{json.RawMessage(large), json.RawMessage(large), json.RawMessage(small)}},
		"device_lists": map[string]any{"changed": []string{"@bob:example.com", "@bob:example.com", "@carol:example.com"}},
	})))
	encryption_miss(alice, "m9", []byte(json_encode(map[string]any{"device_lists": map[string]any{"changed": []string{"@carol:example.com"}}})))
	events, people, _ := kept()
	if !slices.Equal(events, []string{large, small}) {
		t.Errorf("THE POINT: the messages kept within the backlog's bound: %d kept", len(events))
	}
	if !slices.Equal(people, []string{"@bob:example.com", "@carol:example.com"}) {
		t.Errorf("THE POINT: each person whose devices changed kept once: %v", people)
	}
}

// TestEncryptionHostedReopened: an encrypted message that comes while a
// hosted account's device cannot be opened waits for it and is read once it
// opens: one whose key it held all along, and one whose key was sent to the
// closed device, which the key store keeps for it. A device another request
// opened meanwhile is handed back to read the message at once, nothing kept.
func TestEncryptionHostedReopened(t *testing.T) {
	_, root, log, room, ad, _ := encryption_pair(t)
	ctx := context.Background()
	encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "First"}, "chat|h1")
	encryption_heard(t, log, "m2", room, "First")

	// Root's device is let go, as at a restart, and cannot be opened again:
	// its store names a version newer than the library knows.
	key := root.UID + "|m2"
	held := func() *encryption_matrix {
		encryption_lock.Lock()
		defer encryption_lock.Unlock()
		return encryption_matrices[key]
	}
	encryption_lock.Lock()
	encryption_matrices[key].end()
	delete(encryption_matrices, key)
	encryption_lock.Unlock()
	store := encryption_database(root)
	version, _ := store.row("select version, compat from crypto_version")
	store.exec("update crypto_version set compat=?", row_int(version, "version")+1000)
	if _, err := encryption_matrix_of(root, "m2"); err == nil {
		t.Fatal("CONTROL: the device opened")
	}
	waiting := func(message string) bool {
		found, _ := store.exists("select 1 from pending where account='m2' and room=? and id=?", room, message)
		return found
	}
	second := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Second"}, "chat|h2")["id"].(string)
	if err := ad.machine.CryptoStore.RemoveOutboundGroupSession(ctx, id.RoomID(room)); err != nil {
		t.Fatal(err)
	}
	third := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Third"}, "chat|h3")["id"].(string)
	wait(t, "THE POINT: the messages that came while the device was closed kept waiting for it", func() bool { return waiting(second) && waiting(third) })
	if shown := log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == third }); shown["body"] != "" || shown["encrypted"] != true {
		t.Errorf("a message shown waiting while the device was closed: %v", shown)
	}
	if held() != nil {
		t.Fatal("CONTROL: the device opened while it could not be")
	}

	// The next request that wants the device opens it, and it reads both.
	store.exec("update crypto_version set compat=?", version["compat"])
	if _, err := encryption_matrix_of(root, "m2"); err != nil {
		t.Fatal(err)
	}
	for message, body := range map[string]string{second: "Second", third: "Third"} {
		got := log.find(t, "decrypted", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == message })
		if got["body"] != body {
			t.Errorf("THE POINT: the message read once the device opened: %v", got)
		}
	}
	wait(t, "the messages read leave their wait", func() bool { return !waiting(second) && !waiting(third) })
	if left, _ := store.exists("select 1 from backlog where account='m2'"); left {
		t.Error("THE POINT: the device's mark kept once it opened")
	}

	// A device opened as the message came is handed back to read it with,
	// nothing kept.
	late := &matrix_event{ID: "$late", Type: "m.room.encrypted", Sender: "@alice:example.com", Content: map[string]any{"algorithm": "m.megolm.v1.aes-sha2", "session_id": "s"}}
	if d := encryption_closed(root, "m2", room, late); d == nil || d != held() {
		t.Errorf("THE POINT: the device opened meanwhile not handed back: %v", d)
	}
	if left, _ := store.exists("select 1 from backlog where account='m2'"); left || waiting("$late") {
		t.Error("THE POINT: a message kept waiting for a device already open")
	}
}

// encryption_refusing makes every write to tables of a database fail, as a
// full disk or a closed handle does, until the answer is called or the test
// ends.
func encryption_refusing(t *testing.T, db *DB, tables ...string) func() {
	t.Helper()
	var names []string
	for _, table := range tables {
		for _, kind := range []string{"insert", "update", "delete"} {
			name := `"refuse ` + kind + ` ` + table + `"`
			db.exec("create trigger " + name + " before " + kind + " on " + table + " begin select raise(abort, 'refused'); end")
			names = append(names, name)
		}
	}
	allow := func() {
		for _, name := range names {
			db.exec("drop trigger if exists " + name)
		}
	}
	t.Cleanup(allow)
	return allow
}

// unpanicked runs work, failing the test where it panics: a write that
// panics on a goroutine of the server's own ends the server.
func unpanicked(t *testing.T, what string, work func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("THE POINT: %s panicked: %v", what, r)
		}
	}()
	work()
}

// TestEncryptionWritesRefused: the Matrix devices' writes made away from any
// request - a sync's, a delivery's, a message's read late - fail without
// ending the server where the database refuses them, and a device whose
// opening cannot keep its device fails to open, leaving no device in the key
// store.
func TestEncryptionWritesRefused(t *testing.T) {
	_, root, _, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	db := encryption_database(root)
	// A message root's device read, kept waiting again as if its key had
	// not come, and one kept waiting that cannot be read back.
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Late"}, "chat|w1")
	late := rooms_matrix_event(rooms_event(sent["id"].(string)))
	session, _ := late.Content["session_id"].(string)
	encryption_wait(root, "m2", room, &late)
	db.exec("insert into pending (account, room, session, id, event, created) values ('m2', ?, ?, '$broken', '{', ?)", room, session, now())
	// One kept past its thirty days, for the next wait to let go.
	db.exec("insert into pending (account, room, session, id, event, created) values ('m2', ?, 's0', '$old', '{}', 1)", room)
	encryption_miss(root, "m2", []byte(`{"to_device":{"events":[{"type":"m.dummy","content":{}}]}}`))
	allow := encryption_refusing(t, db, "pending", "backlog", "rooms", "files", "devices")
	unpanicked(t, "keeping an event waiting", func() {
		encryption_wait(root, "m2", room, &matrix_event{ID: "$other", Type: "m.room.encrypted", Content: map[string]any{"session_id": session}})
	})
	unpanicked(t, "keeping what a closed device missed", func() { encryption_miss(root, "m2", []byte(`{"device_lists":{"changed":["@carol:example.com"]}}`)) })
	unpanicked(t, "keeping a room found encrypted", func() {
		encryption_record(root, "m2", "!other:example.com", &event.EncryptionEventContent{Algorithm: id.AlgorithmMegolmV1})
	})
	unpanicked(t, "keeping a file's key", func() { rd.remember("$file", "mxc://example.com/f", map[string]any{"url": "mxc://example.com/f"}) })
	unpanicked(t, "keeping where a device's deliveries are taken to", func() {
		keyring_deliver("@alice:example.com", "@root:example.com", "m.dummy", map[string]json.RawMessage{rd.device: json.RawMessage(`{}`)})
		rd.poll(ctx)
	})
	unpanicked(t, "letting go of the events read late", func() {
		rd.received(ctx, id.RoomID(room), id.SessionID(session), 0)
		encryption_running.Wait()
	})
	unpanicked(t, "handing a device what it missed", func() {
		rd.missed(ctx, "")
		encryption_running.Wait()
	})

	// A hosted device whose opening cannot keep it fails to open, and leaves
	// no device of its in the key store.
	allow()
	encryption_lock.Lock()
	encryption_matrices[root.UID+"|m2"].end()
	delete(encryption_matrices, root.UID+"|m2")
	encryption_lock.Unlock()
	db.exec("delete from devices where account='m2'")
	devices := func() int {
		return networks_database().integer("select count(*) from devices where user='@root:example.com'")
	}
	before := devices()
	refused := encryption_refusing(t, db, "devices")
	if _, err := encryption_matrix_of(root, "m2"); err == nil {
		t.Error("THE POINT: a device opened that could not be kept")
	}
	if after := devices(); after != before {
		t.Errorf("THE POINT: the key store holds %d devices of root's after the failed opening, %d before", after, before)
	}
	// So does a linked account's, whose device its session names.
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', 'Root', '@root:elsewhere.test', ?, 1, 1, 1)", json_encode(map[string]any{"id": "@root:elsewhere.test", "server": "elsewhere.test", "base": "http://127.0.0.1:1", "token": "mt1", "device": "LINKED"}))
	unpanicked(t, "opening a linked device that cannot be kept", func() {
		if _, err := encryption_matrix_of(root, "l1"); err == nil {
			t.Error("THE POINT: a linked device opened that could not be kept")
		}
	})
	// So does a hosted one whose device the key store refuses to make,
	// without ending the server: its opening runs on goroutines of the
	// server's own.
	refused()
	encryption_lock.Lock()
	delete(encryption_failures, root.UID+"|m2")
	encryption_lock.Unlock()
	encryption_refusing(t, networks_database(), "devices")
	unpanicked(t, "opening a hosted device the key store cannot make", func() {
		if _, err := encryption_matrix_of(root, "m2"); err == nil {
			t.Error("THE POINT: a hosted device opened that the key store could not make")
		}
	})
	if kept := db.integer("select count(*) from devices where account='m2'"); kept != 0 {
		t.Errorf("THE POINT: the opening kept %d device rows for a device the key store never made", kept)
	}
}

// TestEncryptionMatrixRecovery: setting up recovery makes the account's
// cross-signing keys, signs the device and backs its room keys up - its own
// and those it was sent - the recovery key answered once; the recovery key
// is taken again and another refused.
func TestEncryptionMatrixRecovery(t *testing.T) {
	_, root, log, room, ad, _ := encryption_pair(t)
	ctx := context.Background()
	encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Before"}, "chat|r1")
	encryption_sent(t, root, "m2", map[string]any{"conversation": room, "content": "Answer"}, "chat|r2")
	encryption_heard(t, log, "m1", room, "Answer")
	recovery, err := ad.setup(ctx, "")
	if err != nil || recovery == "" {
		t.Fatalf("THE POINT: recovery set up: %v", err)
	}
	status := ad.status(ctx)
	if status["signing"] != true || status["verified"] != true || status["recovery"] != true || status["backup"] != true {
		t.Errorf("THE POINT: the device signed and backed up: %v", status)
	}
	version := ad.machine.KeyBackupVersion()
	held, _ := encryption_database(ad.user).row("select count(*) as n from crypto_megolm_inbound_session where account_id=?", ad.account)
	backed, _ := networks_database().row("select count(*) as n from sessions where user='@alice:example.com' and version=?", version.String())
	if held["n"] != int64(2) || backed["n"] != held["n"] {
		t.Errorf("THE POINT: each of the room's keys in the backup: %v held, %v backed up", held["n"], backed["n"])
	}
	if _, err := ad.recover(ctx, recovery); err != nil {
		t.Errorf("THE POINT: the recovery key taken: %v", err)
	}
	if _, err := ad.recover(ctx, "EsT0 notr eaLk ey00"); !errors.Is(err, encryption_recovery_refused) {
		t.Errorf("THE POINT: another key refused: %v", err)
	}

	// The right key, where secret storage has lost the cross-signing key:
	// failed, said why, not refused.
	recovering := func() map[string]any {
		t.Helper()
		return decoded(t)(api_account_encryption_recover(linked_thread(ad.user), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(recovery)}, nil))
	}
	keys_request(t, "m1", "@alice:example.com", ad.device, "PUT", "user/@alice:example.com/account_data/m.cross_signing.master", map[string]any{})
	if _, err := ad.recover(ctx, recovery); err == nil || errors.Is(err, encryption_recovery_refused) || errors.Is(err, encryption_recovery_missing) {
		t.Errorf("THE POINT: a failure other than the key's answered as: %v", err)
	}
	if answer := recovering(); answer["failed"] == nil || answer["missing"] != nil {
		t.Errorf("THE POINT: the app told of the failure: %v", answer)
	}
	// No secret storage at all: missing.
	keys_request(t, "m1", "@alice:example.com", ad.device, "PUT", "user/@alice:example.com/account_data/m.secret_storage.default_key", map[string]any{})
	if _, err := ad.recover(ctx, recovery); !errors.Is(err, encryption_recovery_missing) {
		t.Errorf("THE POINT: an account without recovery answered as: %v", err)
	}
	// Apps that read only refused are still refused, for one release.
	if answer := recovering(); answer["missing"] != true || answer["refused"] != true {
		t.Errorf("THE POINT: the app told of no recovery: %v", answer)
	}
}

// TestEncryptionBackupVersionWaitsForASync: the key backup's version was set
// under a lock of its own, which only core's readers of the version took, but
// the machine saves the account it is a field of from a sync too - after
// taking an Olm session's first message, and in sharing new one-time keys -
// so a recovery beside a sync pickled the Olm account while the sync changed
// it, and the sync's save, holding the version it had read before, could
// land after the recovery's and keep none. A sync is processed holding the
// device (poll, sync), and the version is set holding it too.
func TestEncryptionBackupVersionWaitsForASync(t *testing.T) {
	_, _, _, _, ad, _ := encryption_pair(t)
	ctx := context.Background()

	// A sync is under way.
	ad.lock.Lock()
	set := make(chan struct{})
	go func() {
		defer close(set)
		ad.backup_version_set(ctx, "7")
	}()
	select {
	case <-set:
		t.Error("THE POINT: the key backup's version was set, and the account saved, beside a sync")
	case <-time.After(time.Second):
	}
	ad.lock.Unlock()
	select {
	case <-set:
	case <-time.After(30 * time.Second):
		t.Fatal("CONTROL: the version was not set once the sync was done")
	}
	if version := ad.backup_version(); version != "7" {
		t.Errorf("CONTROL: the key backup's version is %q, want 7", version)
	}
}

// TestEncryptionMatrixVerification: a device without the account's
// cross-signing keys verifies nobody, asking or accepting, until recovery is
// set up; then alice asks root to compare emoji in their room, root is
// asked, accepts, and both are shown the same emoji; once both say they
// match, each has the other's device verified, its master key signed. The
// request is never a message to chat.
func TestEncryptionMatrixVerification(t *testing.T) {
	alice, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	if _, err := ad.verify(ctx, "@root:example.com", room); !errors.Is(err, encryption_signing_needed) {
		t.Fatalf("THE POINT: a verification asked without the cross-signing keys: %v", err)
	}
	asking := decoded(t)(api_account_encryption_verify(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String("@root:example.com")}, []sl.Tuple{{sl.String("room"), sl.String(room)}}))
	if asking["recovery"] != true {
		t.Errorf("THE POINT: the app told recovery comes first: %v", asking)
	}
	setup := func(d *encryption_matrix) {
		t.Helper()
		if _, err := d.setup(ctx, ""); err != nil {
			t.Fatal(err)
		}
		if d.status(ctx)["keys"] != true {
			t.Fatalf("the device holds the cross-signing keys once set up")
		}
	}
	setup(ad)
	asked, err := ad.verify(ctx, "@root:example.com", room)
	if err != nil {
		t.Fatalf("verification not asked: %v", err)
	}
	var theirs *encryption_verification
	wait(t, "root asked", func() bool {
		for _, v := range rd.verifications() {
			if v.Phase == "requested" && !v.Started {
				theirs = v
				return true
			}
		}
		return false
	})
	if theirs.Person != "@alice:example.com" {
		t.Errorf("the request as root sees it: %+v", theirs)
	}
	// Root's apps are told of the request without asking.
	if told := log.find(t, "verification", func(e map[string]any) bool { return e["account"] == "m2" && e["flow"] == theirs.Flow }); told["phase"] != "requested" || told["person"] != "@alice:example.com" {
		t.Errorf("THE POINT: the request as root's apps are told it: %v", told)
	}
	if err := rd.act(ctx, theirs.Flow, "accept"); !errors.Is(err, encryption_signing_needed) {
		t.Fatalf("THE POINT: a verification accepted without the cross-signing keys: %v", err)
	}
	setup(rd)
	if err := rd.act(ctx, theirs.Flow, "accept"); err != nil {
		t.Fatal(err)
	}
	phase := func(d *encryption_matrix, flow string, want string) *encryption_verification {
		t.Helper()
		var found *encryption_verification
		wait(t, d.address+" at "+want, func() bool {
			for _, v := range d.verifications() {
				if v.Flow == flow && v.Phase == want {
					found = v
					return true
				}
			}
			return false
		})
		return found
	}
	phase(ad, asked.Flow, "ready")
	if err := ad.act(ctx, asked.Flow, "start"); err != nil {
		t.Fatal(err)
	}
	mine, other := phase(ad, asked.Flow, "compare"), phase(rd, theirs.Flow, "compare")
	if len(mine.Emoji) != 7 || strings.Join(mine.Emoji, "") != strings.Join(other.Emoji, "") {
		t.Fatalf("THE POINT: the same emoji shown to both: %v %v", mine.Emoji, other.Emoji)
	}
	// As the apps are shown them.
	value, err := api_account_encryption_verifications(linked_thread(root), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m2")}, nil)
	listed, _ := sl_decode(value).([]any)
	if err != nil || len(listed) != 1 || listed[0].(map[string]any)["phase"] != "compare" || len(listed[0].(map[string]any)["emoji"].([]any)) != 7 {
		t.Fatalf("THE POINT: root's verifications as the apps are given them: %v %v", listed, err)
	}
	if err := ad.act(ctx, asked.Flow, "confirm"); err != nil {
		t.Fatal(err)
	}
	// THE POINT: the side that confirmed waits on the other, offered no
	// emoji to compare again, while the other still compares.
	if v := phase(ad, asked.Flow, "confirmed"); len(v.Emoji) != 0 {
		t.Fatalf("THE POINT: no emoji to compare once confirmed: %v", v.Emoji)
	}
	phase(rd, theirs.Flow, "compare")
	if err := rd.act(ctx, theirs.Flow, "confirm"); err != nil {
		t.Fatal(err)
	}
	phase(ad, asked.Flow, "done")
	phase(rd, theirs.Flow, "done")
	for _, side := range []struct{ account, flow string }{{"m1", asked.Flow}, {"m2", theirs.Flow}} {
		log.find(t, "verification", func(e map[string]any) bool {
			return e["account"] == side.account && e["flow"] == side.flow && e["phase"] == "done"
		})
	}
	for _, side := range []struct {
		d      *encryption_matrix
		person string
	}{{ad, "@root:example.com"}, {rd, "@alice:example.com"}} {
		devices := side.d.devices(ctx, side.person)
		if len(devices) != 1 || devices[0]["verified"] != true {
			t.Errorf("THE POINT: %s's device verified by the other: %v", side.person, devices)
		}
	}
	log.lock.Lock()
	for _, e := range log.events {
		if body, _ := e["body"].(string); strings.Contains(body, "verif") {
			t.Errorf("THE POINT: a verification handed to chat: %v", e)
		}
	}
	log.lock.Unlock()
	_ = root
}

// TestEncryptionDelivered: a room key sent to a hosted account's device here
// is taken at once, before any of the room's events is read.
func TestEncryptionDelivered(t *testing.T) {
	_, _, _, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	outbound, _ := ad.machine.CryptoStore.GetOutboundGroupSession(ctx, id.RoomID(room))
	wait(t, "THE POINT: root's device took the room key as it came", func() bool {
		session, _ := rd.machine.CryptoStore.GetGroupSession(ctx, id.RoomID(room), outbound.ID())
		return session != nil
	})
}

// TestEncryptionFunctions: the apps' functions show a Matrix account's
// device and a person's devices and take the user's word on them, behind the
// account's permission.
func TestEncryptionFunctions(t *testing.T) {
	alice, _, _, _, ad, rd := encryption_pair(t)
	thread, fn := linked_thread(alice), sl.NewBuiltin("test", nil)
	status := decoded(t)(api_account_encryption_status(thread, fn, sl.Tuple{sl.String("m1")}, nil))
	if status["network"] != "matrix" || status["device"] != ad.device || status["address"] != "@alice:example.com" || status["fingerprint"] == "" {
		t.Errorf("THE POINT: the Matrix device: %v", status)
	}
	value, err := api_account_encryption_devices(thread, fn, sl.Tuple{sl.String("m1"), sl.String("@root:example.com")}, nil)
	devices, _ := sl_decode(value).([]any)
	if err != nil || len(devices) != 1 || devices[0].(map[string]any)["id"] != rd.device {
		t.Fatalf("THE POINT: root's devices: %v %v", devices, err)
	}
	if _, err := api_account_encryption_trust(thread, fn, sl.Tuple{sl.String("m1"), sl.String("@root:example.com"), sl.String(rd.device), sl.String("verified")}, nil); err != nil {
		t.Fatal(err)
	}
	value, _ = api_account_encryption_devices(thread, fn, sl.Tuple{sl.String("m1"), sl.String("@root:example.com")}, nil)
	if verified := sl_decode(value).([]any)[0].(map[string]any)["verified"]; verified != true {
		t.Errorf("THE POINT: root's device verified by the user's word: %v", verified)
	}
	if _, err := api_account_encryption_trust(thread, fn, sl.Tuple{sl.String("m1"), sl.String("@root:example.com"), sl.String(rd.device), sl.String("sure")}, nil); err == nil {
		t.Error("THE POINT: a word that is none taken")
	}

	// An app without the account's permission is refused.
	other := create_external_app("app2")
	permission_grant(alice, other.id, "accounts/read")
	if _, err := api_account_encryption_status(create_test_thread(alice, other), fn, sl.Tuple{sl.String("m1")}, nil); err == nil {
		t.Error("THE POINT: an app without the account's permission shown its device")
	}
}

// TestEncryptionForget: an account removed takes its encryption device with
// it: the keys and sessions kept for it, what it missed while closed, and a
// hosted Matrix account's device in the key store.
func TestEncryptionForget(t *testing.T) {
	alice, _, _, room, ad, _ := encryption_pair(t)
	encryption_sent(t, alice, "m1", map[string]any{"conversation": room, "content": "Before"}, "chat|g1")
	db := encryption_database(alice)
	if kept, _ := db.exists("select 1 from crypto_megolm_inbound_session where account_id='m1'"); !kept {
		t.Fatal("no room key kept to forget")
	}
	encryption_miss(alice, "m1", []byte(`{"to_device":{"events":[{"type":"m.dummy","content":{}}]},"device_lists":{"changed":["@root:example.com"]}}`))
	if kept, _ := db.exists("select 1 from backlog where account='m1'"); !kept {
		t.Fatal("CONTROL: no backlog kept to forget")
	}
	if _, err := api_account_remove(reauthenticated_thread(linked_thread(alice)), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1")}, nil); err != nil {
		t.Fatal(err)
	}
	for _, query := range []string{"select 1 from crypto_megolm_inbound_session where account_id='m1'", "select 1 from crypto_account where account_id='m1'", "select 1 from devices where account='m1'", "select 1 from backlog where account='m1'"} {
		if left, _ := db.exists(query); left {
			t.Errorf("THE POINT: the account's encryption kept: %s", query)
		}
	}
	if keyring_known("@alice:example.com", ad.device) {
		t.Error("THE POINT: the account's device kept in the key store")
	}
}

// encryption_test_verification is a copy of a device's verification, read
// under the guard its handlers change it under, or nil for none.
func encryption_test_verification(d *encryption_matrix, flow string) *encryption_verification {
	d.guard.Lock()
	defer d.guard.Unlock()
	if v, ok := d.verifying.Load(flow); ok {
		return v.(*encryption_verification).copy()
	}
	return nil
}

// TestEncryptionMatrixOtherDevice: when another device of the user's accepts
// a verification in a room, this device shows it taken there and leaves its
// steps to that device, rather than cancelling it for everyone.
func TestEncryptionMatrixOtherDevice(t *testing.T) {
	_, _, _, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	if _, err := ad.setup(ctx, ""); err != nil {
		t.Fatal(err)
	}
	asked, err := ad.verify(ctx, "@root:example.com", room)
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "root asked", func() bool {
		v := encryption_test_verification(rd, asked.Flow)
		return v != nil && v.Phase == "requested"
	})
	step := func(kind string, sender string, content map[string]any) {
		content["m.relates_to"] = map[string]any{"rel_type": "m.reference", "event_id": asked.Flow}
		rd.dispatch(ctx, room, &matrix_event{Type: kind, Sender: sender, ID: "$" + kind, Content: content})
	}
	step("m.key.verification.ready", "@root:example.com", map[string]any{"from_device": "OTHER", "methods": []any{"m.sas.v1"}})
	if v := encryption_test_verification(rd, asked.Flow); v == nil || v.Phase != "cancelled" || v.Reason != "m.accepted" {
		t.Errorf("THE POINT: shown taken on the other device: %+v", v)
	}
	step("m.key.verification.start", "@alice:example.com", map[string]any{"from_device": ad.device, "method": "m.sas.v1"})
	time.Sleep(500 * time.Millisecond)
	if v := encryption_test_verification(ad, asked.Flow); v != nil && v.Phase == "cancelled" {
		t.Errorf("THE POINT: the verification cancelled for everyone by a device not in it: %+v", v)
	}
}

// TestEncryptionUserPurged: a user purged has their linked accounts'
// sessions ended and their encryption devices dropped, which would
// otherwise go on working against databases that are gone.
func TestEncryptionUserPurged(t *testing.T) {
	purge_test_env(t, "u-gone")
	ended := false
	linked_lock.Lock()
	linked_sessions[linked_session_key("u-gone", "l1")] = &linked_session{cancel: func() { ended = true }}
	linked_lock.Unlock()
	encryption_lock.Lock()
	encryption_matrices["u-gone|m1"] = &encryption_matrix{}
	encryption_lock.Unlock()
	omemo_lock.Lock()
	omemo_devices["u-gone|x1"] = &omemo_device{}
	omemo_lock.Unlock()
	t.Cleanup(encryption_reset)
	if _, err := user_delete("u-gone"); err != nil {
		t.Fatal(err)
	}
	linked_lock.Lock()
	_, running := linked_sessions[linked_session_key("u-gone", "l1")]
	linked_lock.Unlock()
	if running || !ended {
		t.Error("THE POINT: the purged user's linked session ended")
	}
	encryption_lock.Lock()
	_, matrix := encryption_matrices["u-gone|m1"]
	encryption_lock.Unlock()
	omemo_lock.Lock()
	_, omemo := omemo_devices["u-gone|x1"]
	omemo_lock.Unlock()
	if matrix || omemo {
		t.Error("THE POINT: the purged user's devices dropped")
	}
}

// TestEncryptionAuthenticate: a cross-signing upload refused for want of the
// password is told from another failure, as mautrix gives it: a value,
// wrapped.
func TestEncryptionAuthenticate(t *testing.T) {
	refused := fmt.Errorf("failed to publish cross-signing keys: %w", mautrix.HTTPError{Response: &http.Response{StatusCode: 401}})
	if !encryption_authenticate(refused) {
		t.Error("THE POINT: a 401 is the password wanted")
	}
	failed := fmt.Errorf("failed to publish cross-signing keys: %w", mautrix.HTTPError{Response: &http.Response{StatusCode: 500}})
	if encryption_authenticate(failed) || encryption_authenticate(nil) {
		t.Error("another failure, or none, is not")
	}
}

// TestEncryptionWaitsForBudget: a linked account's device, over the
// account's budget on its server, waits for the next window rather than
// failing the request, which would leave a verification half taken.
func TestEncryptionWaitsForBudget(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_matrix_fake(t)
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "alice", "server", fake_host(fake.server), "password", "secret")))
	linked_test_set(t, &rate_limit_host, &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 1})
	d := &encryption_matrix{linked: linked_get(alice, account["id"].(string))}
	address, _ := url.Parse(fake.server.URL + "/_matrix/client/v3/account/whoami")
	for i := range 2 {
		if status, _, err := d.request(context.Background(), "GET", address, nil); err != nil || status != 200 {
			t.Fatalf("THE POINT: request %d, over the budget, waited for it: %d %v", i, status, err)
		}
	}
}

// TestEncryptionOpenedTogether: a new Matrix device opened from several
// places at once is made once, one device in the key store, and is the same
// device to each.
func TestEncryptionOpenedTogether(t *testing.T) {
	_, root, _, _, _, _ := encryption_pair(t)
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', 'Root', '@other:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "other", "domain": "example.com"}))
	actor_register(root, "m3", "matrix", "example.com", "other")
	devices := make([]*encryption_matrix, 10)
	var group sync.WaitGroup
	for i := range devices {
		group.Go(func() {
			d, err := encryption_matrix_of(root, "m3")
			if err != nil {
				t.Error(err)
			}
			devices[i] = d
		})
	}
	group.Wait()
	for _, d := range devices {
		if d == nil || d != devices[0] {
			t.Fatal("THE POINT: one device for each that opened it")
		}
	}
	if made, _ := networks_database().row("select count(*) as n from devices where user='@other:example.com'"); made["n"] != int64(1) {
		t.Errorf("THE POINT: one device made in the key store: %v", made["n"])
	}
}

// TestEncryptionVerificationsToldAgain: a change to a verification the apps
// did not take - a call to them that failed, its user closing their account -
// is kept, and told as the events that waited for their keys are read again
// (retry), or with the next change: each verification's latest change, in
// the order they came.
func TestEncryptionVerificationsToldAgain(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	var lock sync.Mutex
	refusing := true
	var refused int
	var told []string
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		lock.Lock()
		defer lock.Unlock()
		var changes []string
		for _, e := range events {
			if e["kind"] == "verification" && account == "m1" && network == "matrix" {
				changes = append(changes, fmt.Sprint(e["flow"], " ", e["phase"]))
			}
		}
		if len(changes) == 0 {
			return true
		}
		if refusing {
			refused++
			return false
		}
		told = append(told, changes...)
		return true
	}
	refuse := func(on bool) {
		lock.Lock()
		defer lock.Unlock()
		refusing = on
	}
	heard := func() ([]string, int) {
		lock.Lock()
		defer lock.Unlock()
		return slices.Clone(told), refused
	}
	d := &encryption_matrix{user: alice, account: "m1"}

	d.verification("f1", func(v *encryption_verification) { v.Phase = "requested" })
	d.verification("f1", func(v *encryption_verification) { v.Phase = "ready" })
	encryption_settle()
	if changes, n := heard(); len(changes) != 0 || n == 0 {
		t.Fatalf("CONTROL: the changes the apps did not take: told %v, refused %d times", changes, n)
	}
	refuse(false)
	d.retry()
	encryption_settle()
	if changes, _ := heard(); !slices.Equal(changes, []string{"f1 ready"}) {
		t.Errorf("THE POINT: the changes the apps did not take, told as the events that waited were read again: %v, want the latest", changes)
	}

	refuse(true)
	d.verification("f2", func(v *encryption_verification) { v.Phase = "requested" })
	encryption_settle()
	refuse(false)
	d.verification("f3", func(v *encryption_verification) { v.Phase = "requested" })
	encryption_settle()
	if changes, _ := heard(); !slices.Equal(changes, []string{"f1 ready", "f2 requested", "f3 requested"}) {
		t.Errorf("THE POINT: a change the apps did not take, told with the next: %v", changes)
	}
}

// TestEncryptionWaitForgotten: an account that goes as one of its encrypted
// events comes to wait for its key, or as what its closed device missed is
// kept - a session or a reading outliving the account's going - keeps
// neither: its rows went with it, and what was kept as they went goes too,
// rather than wait for ever for a device that never opens again.
func TestEncryptionWaitForgotten(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db := encryption_database(alice)
	saved := encryption_keeping
	t.Cleanup(func() { encryption_keeping = saved })
	var placed atomic.Int32
	encryption_keeping = func(user *User, account string) {
		placed.Add(1)
		row, _ := db_user(user, "user").row("select * from accounts where id=?", account)
		if row == nil {
			row = map[string]any{"id": account}
		}
		encryption_forget(user, row)
	}
	e := matrix_event{ID: "$late", Type: "m.room.encrypted", Sender: "@stranger:remote.example", Content: map[string]any{"algorithm": "m.megolm.v1.aes-sha2", "sender_key": "key", "device_id": "STRANGER", "session_id": "s1", "ciphertext": "text"}}
	encryption_wait(alice, "m1", "!room:example.com", &e)
	if placed.Load() != 1 || !encryption_gone_of(alice.UID+"|m1") {
		t.Fatalf("CONTROL: the account's going placed %d times, gone %v", placed.Load(), encryption_gone_of(alice.UID+"|m1"))
	}
	if kept, _ := db.exists("select 1 from pending where account='m1'"); kept {
		t.Error("THE POINT: an event of an account that went as it came to wait is kept")
	}

	encryption_miss(alice, "m4", []byte(`{"to_device":{"events":[{"type":"m.dummy","content":{}}]},"device_lists":{"changed":["@root:example.com"]}}`))
	if placed.Load() != 2 || !encryption_gone_of(alice.UID+"|m4") {
		t.Fatalf("CONTROL: the account's going placed %d times, gone %v", placed.Load(), encryption_gone_of(alice.UID+"|m4"))
	}
	if kept, _ := db.exists("select 1 from backlog where account='m4'"); kept {
		t.Error("THE POINT: what the closed device of an account that went as it was kept missed is kept")
	}
}

// TestEncryptionKeptForgotten: an account that goes as a room it found
// encrypted is kept, as a key of a file a message carried is, or as the key
// of a file uploaded is bound to the message sent - a sync or a send
// outliving the account's going - keeps none of them.
func TestEncryptionKeptForgotten(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db := encryption_database(alice)
	saved := encryption_keeping
	t.Cleanup(func() { encryption_keeping = saved })
	encryption_keeping = func(user *User, account string) {
		encryption_forget(user, map[string]any{"id": account})
		// The upload's key, kept as the account went, unbound until its
		// message is sent.
		if account == "m7" {
			db.exec("insert into files (account, url, event, file, created) values ('m7', 'mxc://example.com/upload', ?, '{}', 1)", encryption_unsent)
		}
	}
	encryption_record(alice, "m5", "!room:example.com", &event.EncryptionEventContent{Algorithm: id.AlgorithmMegolmV1})
	encryption_remember(alice, "m6", "$message", "mxc://example.com/file", map[string]any{"key": "k"})
	encryption_bound(alice, "m7", "mxc://example.com/upload", "$sent")
	for _, account := range []string{"m5", "m6", "m7"} {
		if !encryption_gone_of(alice.UID + "|" + account) {
			t.Fatalf("CONTROL: account %s not gone as it was kept", account)
		}
	}
	if kept, _ := db.exists("select 1 from rooms where account='m5'"); kept {
		t.Error("THE POINT: a room found encrypted by an account that went as it was kept is kept")
	}
	if kept, _ := db.exists("select 1 from files where account='m6'"); kept {
		t.Error("THE POINT: the key of a file a message carried, of an account that went as it was kept, is kept")
	}
	if kept, _ := db.exists("select 1 from files where account='m7'"); kept {
		t.Error("THE POINT: the key of a file uploaded, of an account that went as it was bound to its message, is kept")
	}
}

// TestEncryptionStraysTriedAgain: what an account that went as it was kept
// kept goes though the first delete of it fails, as one finding the file
// locked by the account's own going does: the delete is tried again.
func TestEncryptionStraysTriedAgain(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db := encryption_database(alice)
	// The first delete of the account's rooms fails, the next goes through.
	db.exec("create table failing (n integer not null)")
	db.exec("insert into failing (n) values (1)")
	db.exec("create trigger failing_once before delete on rooms when (select n from failing)>0 begin update failing set n=n-1; select raise(fail, 'database is locked'); end")
	saved := encryption_keeping
	t.Cleanup(func() { encryption_keeping = saved })
	encryption_keeping = func(user *User, account string) {
		encryption_forget(user, map[string]any{"id": account})
	}
	encryption_record(alice, "m5", "!room:example.com", &event.EncryptionEventContent{Algorithm: id.AlgorithmMegolmV1})
	if n := db.integer("select n from failing"); n != 0 || !encryption_gone_of(alice.UID+"|m5") {
		t.Fatalf("CONTROL: the failing delete left %d to fail, the account gone %v", n, encryption_gone_of(alice.UID+"|m5"))
	}
	if kept, _ := db.exists("select 1 from rooms where account='m5'"); kept {
		t.Error("THE POINT: a room kept as its account went is kept once the first delete of it failed")
	}
}

// TestEncryptionWaitKeepsItsTime: an event that comes to wait again for its
// key - read again as a key came, one from later in its session - keeps the
// time it first came to wait, and goes once its thirty days from then are
// up, rather than wait thirty days more.
func TestEncryptionWaitKeepsItsTime(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db := encryption_database(alice)
	room := "!room:example.com"
	created := func(e matrix_event) int64 {
		row, _ := db.row("select created from pending where account='m1' and id=?", e.ID)
		if row == nil {
			return -1
		}
		return row_int(row, "created")
	}
	made := func(identifier string) matrix_event {
		return matrix_event{ID: identifier, Type: "m.room.encrypted", Sender: "@stranger:remote.example", Content: map[string]any{"algorithm": "m.megolm.v1.aes-sha2", "sender_key": "key", "device_id": "STRANGER", "session_id": "s1", "ciphertext": "text"}}
	}
	past, within := made("$past"), made("$within")
	for e, when := range map[string]int64{past.ID: now() - 31*86400, within.ID: now() - 29*86400} {
		event := made(e)
		db.exec("insert into pending (account, room, session, id, event, created) values ('m1', ?, 's1', ?, ?, ?)", room, e, json_encode(event), when)
	}
	first := created(within)
	encryption_wait(alice, "m1", room, &past)
	if n := created(past); n != -1 {
		t.Errorf("THE POINT: an event past its thirty days waits again from %d", n)
	}
	encryption_wait(alice, "m1", room, &within)
	if n := created(within); n != first {
		t.Errorf("CONTROL: an event within its thirty days waits again from %d, want %d as it first waited", n, first)
	}
}

// TestEncryptionRereadKeepsItsTime: a reading of an event that waited, its
// key still not come, leaves it waiting as it was, from the time it first
// waited: should it go as it is read, its days up, it is not kept again. One
// past its thirty days, its key held, is not read again as a key comes, and
// the next reading of every event lets it go unread (retry).
func TestEncryptionRereadKeepsItsTime(t *testing.T) {
	_, root, log, room, ad, rd := encryption_pair(t)
	ctx := context.Background()
	// Root's device is not told the key came, which waits on its way.
	encryption_database(root).exec("delete from devices where account='m2'")
	members, _ := ad.rooms.GetRoomJoinedOrInvitedMembers(ctx, id.RoomID(room))
	if err := ad.machine.ShareGroupSession(ctx, id.RoomID(room), members); err != nil {
		t.Fatal(err)
	}
	db := networks_database()
	held, _ := db.rows("select * from messages where user='@root:example.com' and device=?", rd.device)
	if len(held) == 0 {
		t.Fatal("no room key on its way to root's device")
	}
	db.exec("delete from messages where user='@root:example.com' and device=?", rd.device)
	sent := encryption_sent(t, ad.user, "m1", map[string]any{"conversation": room, "content": "Late"}, "chat|p1")
	log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == sent["id"] })
	store := encryption_database(root)
	kept, _ := store.row("select * from pending where account='m2' and id=?", sent["id"])
	if kept == nil {
		t.Fatal("CONTROL: the message does not wait for its key")
	}
	session := id.SessionID(row_string(kept, "session"))
	created := func() int64 {
		row, _ := store.row("select created from pending where account='m2' and id=?", sent["id"])
		if row == nil {
			return -1
		}
		return row_int(row, "created")
	}
	told := func() int {
		log.lock.Lock()
		defer log.lock.Unlock()
		n := 0
		for _, e := range log.events {
			if e["kind"] == "decrypted" && e["account"] == "m2" && e["id"] == sent["id"] {
				n++
			}
		}
		return n
	}

	// Read again, its key not come, as its days end: the row goes as an event
	// is kept, were the event kept again.
	encryption_settle()
	old := now() - 29*86400
	store.exec("update pending set created=? where account='m2' and id=?", old, sent["id"])
	keeping := encryption_keeping
	t.Cleanup(func() { encryption_keeping = keeping })
	encryption_keeping = func(user *User, account string) {
		if account == "m2" {
			store.exec("delete from pending where account='m2'")
		}
	}
	rd.reread(id.RoomID(room), session)
	encryption_keeping = keeping
	if n := created(); n != old {
		t.Errorf("THE POINT: the message read again, its key not come, waits from %d, want %d as it first waited", n, old)
	}

	// The key comes and the apps do not take the message, which waits on,
	// its key held.
	saved := linked_inbound
	t.Cleanup(func() { linked_inbound = saved })
	var refused atomic.Int32
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		for _, e := range events {
			if e["kind"] == "decrypted" && account == "m2" && e["id"] == sent["id"] {
				refused.Add(1)
				return false
			}
		}
		return saved(user, account, network, events)
	}
	for _, row := range held {
		db.exec("insert into messages (user, device, sender, type, content, created) values (?, ?, ?, ?, ?, ?)", row["user"], row["device"], row["sender"], row["type"], row["content"], row["created"])
	}
	store.exec("insert or replace into pending (account, room, session, id, event, created) values (?, ?, ?, ?, ?, ?)", kept["account"], kept["room"], kept["session"], kept["id"], kept["event"], old)
	store.exec("insert into devices (account, device, created) values ('m2', ?, 1)", rd.device)
	encryption_delivered("@root:example.com", rd.device)
	wait(t, "CONTROL: the message read once its key came", func() bool { return refused.Load() > 0 })
	encryption_settle()
	if created() != old || told() != 0 {
		t.Fatalf("CONTROL: the message the apps did not take: waits from %d, told %d", created(), told())
	}

	// Its thirty days are up: a key coming reads it no more, and the next
	// reading of every event lets it go.
	linked_inbound = saved
	store.exec("update pending set created=? where account='m2' and id=?", now()-31*86400, sent["id"])
	rd.reread(id.RoomID(room), session)
	encryption_settle()
	if n := told(); n != 0 {
		t.Errorf("THE POINT: the message past its thirty days read again and told %d times", n)
	}
	rd.retry()
	encryption_settle()
	if n, m := created(), told(); n != -1 || m != 0 {
		t.Errorf("THE POINT: the message past its thirty days not let go unread: waits from %d, told %d", n, m)
	}
}

// TestEncryptionKeysPublishedAgain: a device whose keys its homeserver no
// longer lists, as after it was signed out in another client and linked again
// under the same id, puts them up again as it opens, though its store marks
// them shared.
func TestEncryptionKeysPublishedAgain(t *testing.T) {
	_, root := create_clients_test_env(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, _ := gin.CreateTestContext(w)
		r.Host = "example.com"
		c.Request = r
		if !clients_route(c) {
			http.NotFound(w, r)
			return
		}
		c.Writer.WriteHeaderNow()
	}))
	t.Cleanup(server.Close)
	t.Cleanup(func() { encryption_drop_user(root.UID) })
	minted, _ := signin_mint(root, "", "Linked", "matrix", "m2", clients_api_scopes[0], "", "", false, "")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"id": "@root:example.com", "server": "example.com", "base": server.URL, "token": minted.token, "device": minted.device}))
	keys := func() string {
		row, _ := networks_database().row("select keys from devices where user='@root:example.com' and device=?", minted.device)
		return row_string(row, "keys")
	}
	if _, err := encryption_matrix_of(root, "m3"); err != nil {
		t.Fatal(err)
	}
	first := keys()
	if first == "" {
		t.Fatal("CONTROL: the first opening put up no keys")
	}
	networks_database().exec("update devices set keys='' where user='@root:example.com' and device=?", minted.device)
	encryption_drop_user(root.UID)
	if _, err := encryption_matrix_of(root, "m3"); err != nil {
		t.Fatal(err)
	}
	if again := keys(); again == "" {
		t.Error("THE POINT: the device opened again with its keys gone from its server and did not put them up")
	} else if !strings.Contains(again, minted.device) {
		t.Errorf("the keys put up again are not the device's: %s", again)
	}
}

// TestEncryptionRelinkedSameInterface: a link that signs in again as the
// device the account's encryption acts as hands that open device the new
// credential, but only when the sign-in was at the interface the device has
// been using: a sign-in another server answered is not given to it.
func TestEncryptionRelinkedSameInterface(t *testing.T) {
	user := &User{UID: "relinked-interface"}
	key := user.UID + "|m1"
	d := &encryption_matrix{user: user, account: "m1", device: "DEV1", linked: &linked{kind: "matrix", data: map[string]any{"base": "https://home.example", "device": "DEV1", "token": "old"}}}
	encryption_lock.Lock()
	encryption_matrices[key] = d
	encryption_lock.Unlock()
	t.Cleanup(func() {
		encryption_lock.Lock()
		delete(encryption_matrices, key)
		encryption_lock.Unlock()
	})

	encryption_relinked(user, "m1", map[string]any{"base": "https://elsewhere.example", "device": "DEV1", "token": "foreign"})
	if got := d.linked.get("token"); got != "old" {
		t.Errorf("THE POINT: a sign-in at another interface was handed to the open device: token %q", got)
	}
	encryption_relinked(user, "m1", map[string]any{"base": "https://home.example", "device": "DEV1", "token": "new"})
	if got := d.linked.get("token"); got != "new" {
		t.Errorf("CONTROL: a sign-in at the device's own interface was not handed to it: token %q", got)
	}
}
