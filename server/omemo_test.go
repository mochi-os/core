// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
	"mellium.im/xmpp/jid"
)

// omemo_published waits until an account's device is in its device lists.
func omemo_published(t *testing.T, user *User, account string) *omemo_device {
	t.Helper()
	d, err := omemo_device_of(user, account)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.announce(context.Background(), false); err != nil {
		t.Fatalf("device not published: %v", err)
	}
	return d
}

// omemo_present shows a user in Mochi for the rest of the test, so their
// hosted accounts send presence and are told when the lists they keep change.
func omemo_present(t *testing.T, user *User) {
	t.Helper()
	presence_connect(user.UID, "present", "", "web", "")
	t.Cleanup(func() {
		presence_lock.Lock()
		delete(presence_connections, user.UID)
		presence_lock.Unlock()
	})
}

// omemo_send sends a message of a conversation from Mochi's own sessions on a
// hosted account, as chat does.
func omemo_send(t *testing.T, user *User, account string, to string, text string, key string) map[string]any {
	t.Helper()
	return sl_decode(xmpp_call(t, user, api_account_object_create, sl.Tuple{sl.String(account), xmpp_object("conversation", "xmpp:"+to, "content", text)}, sl.Tuple{sl.String("key"), sl.String(key)})).(map[string]any)
}

// TestOmemoHosted: an account's device is published in its device lists and
// bundles of both versions, open to anyone; a message to someone with no
// devices goes in the clear, and once they have one it goes encrypted to
// their device and the sender's other devices in both versions, with the
// text other clients show, and is read by their device before chat hears
// it; the answer reads the other way, the key exchange stops once answered,
// and a message the other side's device began a session with is answered
// with keys only, which chat never hears. The archive gives an encrypted
// message as it came.
func TestOmemoHosted(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	b := env.bob_online(t)

	// Bob has no device yet: the message goes in the clear.
	sent := omemo_send(t, env.alice, "x1", "bob@example.com", "In the clear", "chat|k0")
	if sent["encrypted"] == true {
		t.Errorf("THE POINT: a message to someone with no devices encrypted: %v", sent)
	}
	b.expect(t, "the clear message", ">In the clear</body>")

	alice := omemo_published(t, env.alice, "x1")
	bob := omemo_published(t, env.bob, "x2")
	a := &xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}
	if config := xmpp_node_of(a, omemo_legacy_list); config == nil || config.access != "open" {
		t.Fatalf("THE POINT: bob's device list open to anyone: %v", config)
	}
	listed, _ := bob.listed(context.Background(), jid.MustParse("bob@example.com"), omemo_current, true)
	if len(listed) != 1 || listed[0] != bob.id {
		t.Fatalf("THE POINT: bob's device in his list: %v", listed)
	}
	items, _ := alice.fetch(context.Background(), jid.MustParse("bob@example.com"), omemo_current_nodes, strconv.FormatUint(uint64(bob.id), 10))
	if len(items) != 1 || strings.Count(items[0].Inner, "<pk ") != omemo_prekeys {
		t.Fatalf("THE POINT: bob's OMEMO 2 bundle with its pre-keys: %v", items)
	}

	sent = omemo_send(t, env.alice, "x1", "bob@example.com", "Secret", "chat|k1")
	if sent["encrypted"] != true || !strings.Contains(sent["payload"].(string), omemo_current) {
		t.Fatalf("THE POINT: the message sent encrypted, its payload answered: %v", sent)
	}
	got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|k1" })
	if got["body"] != "Secret" || got["encrypted"] != true {
		t.Fatalf("THE POINT: bob's device read it before chat heard it: %v", got)
	}
	if payload, _ := got["payload"].(string); !strings.Contains(payload, `<encrypted xmlns="`+omemo_current+`">`) {
		t.Errorf("the encrypted content kept for the archive: %v", got["payload"])
	}
	stanza := b.expect(t, "the encrypted message", `id="chat|k1"`)
	if strings.Contains(stanza, "Secret") || !strings.Contains(stanza, omemo_fallback[:20]) || !strings.Contains(stanza, `xmlns="urn:xmpp:eme:0"`) {
		t.Errorf("THE POINT: bob's client given it encrypted, with the fallback text: %s", stanza)
	}

	// Bob's device answers the key exchange with keys alone, which alice's
	// device takes and chat never hears.
	wait(t, "alice's session acknowledged", func() bool {
		s := alice.session(omemo_current, jid.MustParse("bob@example.com"), bob.id)
		return s != nil && s.Exchange == nil
	})
	if prekeys, _ := omemo_database(env.bob).row("select count(*) as n from prekeys where account='x2'"); row_int(prekeys, "n") != int64(omemo_prekeys) {
		t.Errorf("THE POINT: bob's used pre-key replaced: %v", prekeys)
	}

	omemo_send(t, env.bob, "x2", "alice@example.com", "Reply", "chat|k2")
	reply := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x1" && e["id"] == "chat|k2" })
	if reply["body"] != "Reply" || reply["encrypted"] != true {
		t.Fatalf("THE POINT: the reply read by alice's device: %v", reply)
	}
	env.log.lock.Lock()
	for _, e := range env.log.events {
		if e["kind"] == "message" && e["account"] == "x1" && e["body"] == "" {
			t.Errorf("THE POINT: a key transport heard by chat: %v", e)
		}
	}
	env.log.lock.Unlock()

	// The archive gives an encrypted message as it came, never as read.
	entries := xmpp_archive_items(&xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}, map[string]any{"archive": "A1", "id": "chat|k1", "person": "xmpp:alice@example.com", "body": "Secret", "created": int64(1), "payload": got["payload"]})
	if len(entries) != 1 || strings.Contains(entries[0].text, "Secret") || !strings.Contains(entries[0].text, omemo_current) {
		t.Errorf("THE POINT: the archive's encrypted message: %v", entries)
	}
}

// TestOmemoHostedUnlisted: a message from a hosted account to someone on
// another server that keeps no device list for them goes in the clear, the
// server answering as ejabberd does, with its text before its condition.
func TestOmemoHostedUnlisted(t *testing.T) {
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	x, answer := remote.link(t, false)
	if answer != "valid" {
		t.Fatalf("the remote's link refused: %s", answer)
	}
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		answered := map[string]bool{}
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
			}
			for _, text := range remote.heard("<iq ", `type="get"`, `to="carol@remote.test"`) {
				id := xml_attribute(text, "id")
				if answered[id] {
					continue
				}
				answered[id] = true
				x.write(`<iq xmlns="jabber:server" type="error" id="` + id + `" from="carol@remote.test" to="` + xml_attribute(text, "from") + `"><error type="cancel"><text xmlns="urn:ietf:params:xml:ns:xmpp-stanzas" xml:lang="en">Node not found</text><item-not-found xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`)
			}
		}
	}()

	sent, _ := sl_decode(xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), xmpp_object("conversation", "xmpp:carol@remote.test", "content", "In the clear")}, sl.Tuple{sl.String("key"), sl.String("chat|u1")})).(map[string]any)
	if sent == nil || sent["encrypted"] == true {
		t.Fatalf("THE POINT: the message sent, in the clear: %v", sent)
	}
	wait(t, "THE POINT: the message at carol's server in the clear", func() bool { return len(remote.heard(">In the clear</body>")) == 1 })
}

// TestOmemoTrust: a person's devices are used blindly until one of theirs is
// verified, then only those verified; a distrusted device is neither
// encrypted to nor read, and a message only for it is refused.
func TestOmemoTrust(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	alice := omemo_published(t, env.alice, "x1")
	bob := omemo_published(t, env.bob, "x2")
	person := jid.MustParse("bob@example.com")
	omemo_send(t, env.alice, "x1", "bob@example.com", "First", "chat|t1")
	env.log.find(t, "message", func(e map[string]any) bool { return e["id"] == "chat|t1" && e["body"] == "First" })

	db := omemo_database(env.alice)
	db.exec("insert into identities (account, person, device, key, trust, created) values ('x1', 'bob@example.com', 7, 'a2V5', '', 1)")
	seven := []byte("key")
	if !alice.usable(person, bob.id, bob.identity.Public) || !alice.usable(person, 7, seven) {
		t.Fatal("THE POINT: devices used blindly before any is verified")
	}
	if err := alice.trust(person, bob.id, "verified", ""); err != nil {
		t.Fatal(err)
	}
	if !alice.usable(person, bob.id, bob.identity.Public) || alice.usable(person, 7, seven) {
		t.Errorf("THE POINT: once one is verified, only those verified")
	}
	if err := alice.trust(person, 7, "verified", ""); err != nil || !alice.usable(person, 7, seven) {
		t.Errorf("a second device verified: %v", err)
	}
	if err := alice.trust(person, 99, "verified", ""); err == nil {
		t.Error("an unknown device's trust recorded")
	}

	if err := bob.trust(jid.MustParse("alice@example.com"), alice.id, "distrusted", ""); err != nil {
		t.Fatal(err)
	}
	omemo_send(t, env.alice, "x1", "bob@example.com", "Unread", "chat|t2")
	got := env.log.find(t, "message", func(e map[string]any) bool { return e["id"] == "chat|t2" })
	if got["body"] != "" || got["encrypted"] != true {
		t.Errorf("THE POINT: a distrusted device's message not read: %v", got)
	}
	// Bob's lists of alice's devices name only the one he distrusts: the
	// conversation can no longer be encrypted, so the message is refused for
	// him to choose the clear, and goes so only once he has. The lists, still
	// fresh enough to be used as they are, are read again before that.
	encryption_running.Wait()
	omemo_database(env.bob).exec("update lists set fetched=? where account='x2' and person='alice@example.com'", now()-100)
	refused, _ := sl_decode(xmpp_call(t, env.bob, api_account_object_create, sl.Tuple{sl.String("x2"), xmpp_object("conversation", "xmpp:alice@example.com", "content", "Nobody")})).(map[string]any)
	if refused["refused"] != "unencrypted" {
		t.Errorf("THE POINT: a message whose only device is distrusted refused as encryption lost: %v", refused)
	}
	if listed := omemo_database(env.bob).integer("select count(*) from lists where account='x2' and person='alice@example.com' and fetched>=?", now()-1); listed != 2 {
		t.Errorf("THE POINT: alice's lists read again before the message was refused: %d", listed)
	}
	chosen := sl_encode(map[string]any{"conversation": "xmpp:alice@example.com", "content": "In the clear", "unencrypted": true})
	sent, _ := sl_decode(xmpp_call(t, env.bob, api_account_object_create, sl.Tuple{sl.String("x2"), chosen})).(map[string]any)
	if sent["encrypted"] == true || sent["id"] == nil {
		t.Errorf("THE POINT: bob's choice of the clear sends it so: %v", sent)
	}
}

// TestOmemoBundle: a bundle is read in each version with one of its
// one-time pre-keys; one missing its parts is refused.
func TestOmemoBundle(t *testing.T) {
	identity, signed, once := omemo_generate(), omemo_generate(), omemo_generate()
	legacy := `<bundle xmlns="` + omemo_legacy + `"><signedPreKeyPublic signedPreKeyId="4">` + base64.StdEncoding.EncodeToString(omemo_typed(signed.Public)) + `</signedPreKeyPublic><signedPreKeySignature>` + base64.StdEncoding.EncodeToString(omemo_sign(identity.Private, omemo_typed(signed.Public))) + `</signedPreKeySignature><identityKey>` + base64.StdEncoding.EncodeToString(omemo_typed(identity.Public)) + `</identityKey><prekeys><preKeyPublic preKeyId="9">` + base64.StdEncoding.EncodeToString(omemo_typed(once.Public)) + `</preKeyPublic></prekeys></bundle>`
	b, err := omemo_bundle_parse(omemo_legacy, legacy)
	if err != nil || b.signed != 4 || b.prekey != 9 || !bytes.Equal(b.identity, identity.Public) || !bytes.Equal(b.once, once.Public) {
		t.Fatalf("THE POINT: the original version's bundle: %v %+v", err, b)
	}
	if _, err := omemo_begin(omemo_legacy, omemo_generate(), b); err != nil {
		t.Errorf("a session begun from it: %v", err)
	}
	current := `<bundle xmlns="` + omemo_current + `"><spk id="4">` + base64.StdEncoding.EncodeToString(signed.Public) + `</spk><spks>` + base64.StdEncoding.EncodeToString(omemo_sign(identity.Private, signed.Public)) + `</spks><ik>` + base64.StdEncoding.EncodeToString(omemo_identity(identity.Public)) + `</ik><prekeys><pk id="9">` + base64.StdEncoding.EncodeToString(once.Public) + `</pk></prekeys></bundle>`
	b, err = omemo_bundle_parse(omemo_current, current)
	if err != nil || !bytes.Equal(b.identity, identity.Public) || !bytes.Equal(b.edwards, omemo_identity(identity.Public)) || b.prekey != 9 {
		t.Fatalf("THE POINT: OMEMO 2's bundle: %v %+v", err, b)
	}
	if _, err := omemo_begin(omemo_current, omemo_generate(), b); err != nil {
		t.Errorf("a session begun from it: %v", err)
	}
	if _, err := omemo_bundle_parse(omemo_current, `<bundle xmlns="`+omemo_current+`"><spk id="4">AAAA</spk></bundle>`); err == nil {
		t.Error("THE POINT: a bundle missing its parts read")
	}
}

// TestOmemoContent: the original version's payload is read with its tag after
// the key or after the payload; OMEMO 2's envelope is read where it came from
// the sender and was for the room or the person it is read for, both named;
// and what it protected is given to the message.
func TestOmemoContent(t *testing.T) {
	material, payload := omemo_envelope(`<body xmlns="jabber:client">Hi &amp; bye</body><reply xmlns="urn:xmpp:reply:0" id="r1"/>`, "alice@example.com", "club@rooms.example.com")
	sealed, _ := base64.StdEncoding.DecodeString(payload)
	content, err := omemo_unenvelope(material, sealed, "alice@example.com", "club@rooms.example.com", "bob@example.com")
	if err != nil {
		t.Fatalf("THE POINT: the envelope read: %v", err)
	}
	if _, err := omemo_unenvelope(material, sealed, "mallory@example.com", "club@rooms.example.com", "bob@example.com"); err == nil {
		t.Error("THE POINT: an envelope naming another sender read")
	}
	if _, err := omemo_unenvelope(material, sealed, "alice@example.com", "other@rooms.example.com", "bob@example.com"); err == nil {
		t.Error("THE POINT: an envelope for another room read")
	}
	// A room's message given as a private one, as its room's server could.
	if _, err := omemo_unenvelope(material, sealed, "alice@example.com", "", "bob@example.com"); err == nil {
		t.Error("THE POINT: an envelope for a room read as a message between two people")
	}
	for _, named := range [][2]string{{"", "bob@example.com"}, {"alice@example.com", ""}} {
		material, payload := omemo_envelope(`<body xmlns="jabber:client">Hi</body>`, named[0], named[1])
		sealed, _ := base64.StdEncoding.DecodeString(payload)
		if _, err := omemo_unenvelope(material, sealed, "alice@example.com", "", "bob@example.com"); err == nil {
			t.Errorf("THE POINT: an envelope naming nobody as from %q or to %q read", named[0], named[1])
		}
	}
	direct, payload := omemo_envelope(`<body xmlns="jabber:client">Hi</body>`, "alice@example.com", "bob@example.com")
	plain, _ := base64.StdEncoding.DecodeString(payload)
	if _, err := omemo_unenvelope(direct, plain, "alice@example.com", "", "bob@example.com"); err != nil {
		t.Errorf("THE POINT: an envelope for the person read: %v", err)
	}
	if _, err := omemo_unenvelope(direct, plain, "alice@example.com", "", "carol@example.com"); err == nil {
		t.Error("THE POINT: an envelope for another person read")
	}
	changed := bytes.Clone(sealed)
	changed[0] ^= 1
	if _, err := omemo_unenvelope(material, changed, "alice@example.com", "", "bob@example.com"); err == nil {
		t.Error("THE POINT: a changed payload read")
	}
	var m xmpp_message
	omemo_apply(&m, omemo_current, content)
	if m.opened == nil || *m.opened != "Hi & bye" || m.Reply == nil || m.Reply.ID != "r1" {
		t.Errorf("THE POINT: what the envelope protected given to the message: %+v", m)
	}

	// The original version: AES-GCM, its tag with the key or the payload.
	for _, tagged := range []bool{true, false} {
		key, iv := bytes.Repeat([]byte{1}, 16), bytes.Repeat([]byte{2}, 12)
		sealed := omemo_test_gcm(t, key, iv, "Legacy")
		material, body := append(key, sealed[len(sealed)-16:]...), sealed[:len(sealed)-16]
		if !tagged {
			material, body = key, sealed
		}
		if text, err := omemo_gcm_open(material, iv, body); err != nil || text != "Legacy" {
			t.Errorf("THE POINT: the original version's payload, tag with the key %v: %q %v", tagged, text, err)
		}
	}
	if _, err := omemo_gcm_open(make([]byte, 20), make([]byte, 12), make([]byte, 20)); err == nil {
		t.Error("key material of another length read")
	}
}

// TestOmemoFiles: a file shared encrypted is named by an aesgcm address
// carrying its key, fetched at the https address it stands for and decrypted
// with the key kept for it; one with no key kept is given as fetched.
func TestOmemoFiles(t *testing.T) {
	create_signin_test_env(t)
	user := user_by_uid("u-alice")
	sealed, key := omemo_file_seal([]byte("picture"))
	address, found := omemo_shared("aesgcm://files.example.com/a/photo.jpg#" + key)
	if address != "https://files.example.com/a/photo.jpg" || found != key {
		t.Fatalf("THE POINT: the address and key: %q %q", address, found)
	}
	for _, bad := range []string{"https://files.example.com/a#" + key, "aesgcm://files.example.com/a#00", "aesgcm://files.example.com/a b#" + key} {
		if address, _ := omemo_shared(bad); address != "" {
			t.Errorf("%q read as a shared file", bad)
		}
	}
	encryption_remember(user, "x1", "m1", address, map[string]string{"aesgcm": key})
	if plain, err := encryption_opened(user, "x1", address, "m1", sealed); err != nil || string(plain) != "picture" {
		t.Errorf("THE POINT: the file decrypted: %q %v", plain, err)
	}
	if plain, _ := encryption_opened(user, "x1", "https://files.example.com/other", "m1", []byte("as is")); string(plain) != "as is" {
		t.Errorf("a file with no key changed: %q", plain)
	}
	if _, err := encryption_opened(user, "x1", address, "m1", []byte("not sealed")); err == nil {
		t.Error("THE POINT: a file that does not decrypt given")
	}
}

// omemo_test_gcm seals text with AES-GCM, its tag after it.
func omemo_test_gcm(t *testing.T, key []byte, iv []byte, text string) []byte {
	t.Helper()
	block, err := aes.NewCipher(key)
	if err != nil {
		t.Fatal(err)
	}
	gcm, _ := cipher.NewGCM(block)
	return gcm.Seal(nil, iv, []byte(text), nil)
}

// TestOmemoRoom: in a room that shows who its people are, each of whom has a
// device, a message goes encrypted to their devices, OMEMO 2's envelope
// naming the room, and the other's device reads it from the person the room
// shows the sender to be. Once it went encrypted, someone with no device or
// shown only by nick refuses the next message, which goes in the clear only
// where the user chooses so; a room never encrypted takes it in the clear.
func TestOmemoRoom(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	made := sl_decode(xmpp_call(t, env.alice, api_account_room_create, sl.Tuple{sl.String("x1"), sl.NewList([]sl.Value{sl.String("bob@example.com"), sl.String("carol@remote.test")})})).(map[string]any)
	conversation := made["conversation"].(string)
	room := strings.TrimPrefix(conversation, "xmpp:")
	xmpp_call(t, env.bob, api_account_room_join, sl.Tuple{sl.String("x2"), sl.String(room)})
	// A second device of alice's, which a room's message goes to as one of
	// the sender's own.
	other := omemo_test_new()
	a := &xmpp_account{user: env.alice, id: "x1", address: jid.MustParse("alice@example.com")}
	b := other.bundle(omemo_current)
	xmpp_pep_publish(a, omemo_current_nodes, "4242", `<bundle xmlns="`+omemo_current+`"><spk id="7">`+base64.StdEncoding.EncodeToString(b.key)+`</spk><spks>`+base64.StdEncoding.EncodeToString(b.signature)+`</spks><ik>`+base64.StdEncoding.EncodeToString(b.edwards)+`</ik><prekeys><pk id="9">`+base64.StdEncoding.EncodeToString(b.once)+`</pk></prekeys></bundle>`, map[string]string{"pubsub#access_model": "open", "pubsub#max_items": "max"})
	alice := omemo_devices["u-alice|x1"]
	alice.list_publish(context.Background(), omemo_current, []uint32{alice.id, 4242})
	wait(t, "each known to the other by address", func() bool {
		a, b := omemo_people("x1", jid.MustParse(room), true), omemo_people("x2", jid.MustParse(room), true)
		return len(a) == 1 && a[0].String() == "bob@example.com" && len(b) == 1 && b[0].String() == "alice@example.com"
	})
	// Another client of alice's in the room, by her own address.
	omemo_occupant("x1", room, "alice-phone", "alice@example.com", false)
	sent := omemo_send(t, env.alice, "x1", room, "In the room", "chat|r1")
	if payload, _ := sent["payload"].(string); strings.Count(payload, `<keys jid="alice@example.com"`) != 1 || strings.Count(payload, `rid="4242"`) != 1 {
		t.Errorf("THE POINT: the sender's other device named once: %s", payload)
	}
	got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["body"] == "In the room" })
	if got["encrypted"] != true || got["conversation"] != conversation {
		t.Errorf("THE POINT: the room's message read by bob's device: %v %v", got, sent)
	}

	// Bob's device read a message of the room, so his side holds it as
	// encrypted too.
	if !omemo_devices["u-bob|x2"].encrypted(room) {
		t.Error("THE POINT: a room whose encrypted message was read held as encrypted")
	}

	// Someone with no device joins: the room no longer takes messages in the
	// clear unasked.
	omemo_occupant("x1", room, "carol", "carol@example.com", false)
	if value, _ := sl_decode(xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), xmpp_object("conversation", conversation, "content", "To everyone")})).(map[string]any); value["refused"] != "unencrypted" {
		t.Errorf("THE POINT: a message to a room gone encrypted refused, not sent in the clear to someone with no device: %v", value)
	}
	target := jid.MustParse(room)
	if _, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", target, true, omemo_outgoing{body: "To everyone"}); !errors.Is(err, omemo_downgrade) {
		t.Errorf("THE POINT: the refusal says why: %v", err)
	}
	if sealed, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", target, true, omemo_outgoing{body: "To everyone", clear: true}); sealed != "" || err != nil {
		t.Errorf("THE POINT: the user's choice of the clear sends it so: %q %v", sealed, err)
	}
	// One shown only by nick: nothing can be encrypted to them, and the room
	// refuses the message likewise.
	omemo_occupant("x1", room, "carol", "", false)
	if people := omemo_people("x1", target, true); people != nil {
		t.Errorf("THE POINT: a room hiding someone's address encrypted to: %v", people)
	}
	if _, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", target, true, omemo_outgoing{body: "To everyone"}); !errors.Is(err, omemo_downgrade) {
		t.Errorf("THE POINT: a room gone encrypted showing someone by nick alone refuses the clear: %v", err)
	}
	// A room never encrypted takes it in the clear.
	omemo_occupant("x1", "open@rooms.example.com", "carol", "", false)
	if sealed, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", jid.MustParse("open@rooms.example.com"), true, omemo_outgoing{body: "Hello"}); sealed != "" || err != nil {
		t.Errorf("THE POINT: a room never encrypted takes it in the clear: %q %v", sealed, err)
	}
}

// TestOmemoFileUploadedForgotten: the key of a file uploaded encrypted by an
// account that went as it was uploaded is not kept, bound to no message, for
// a message that will never be sent.
func TestOmemoFileUploadedForgotten(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	key := env.bob.UID + "|x2"
	encryption_lock.Lock()
	encryption_forgotten[key] = true
	encryption_lock.Unlock()
	t.Cleanup(func() {
		encryption_lock.Lock()
		delete(encryption_forgotten, key)
		encryption_lock.Unlock()
	})
	fn := sl.NewBuiltin("test", nil)
	uploaded := decoded(t)(api_account_upload(linked_thread(env.bob), fn, sl.Tuple{sl.String("x2"), sl.Bytes("a picture"), sl.String("image/png")}, []sl.Tuple{{sl.String("name"), sl.String("p.png")}, {sl.String("conversation"), sl.String("xmpp:alice@example.com")}}))
	row, _ := networks_database().row("select id from uploads where user='u-bob' order by created desc limit 1")
	stored, _ := os.ReadFile(media_path(env.bob, row_string(row, "id")))
	if uploaded["url"] == nil || len(stored) == 0 || bytes.Contains(stored, []byte("a picture")) {
		t.Fatalf("CONTROL: the file uploaded encrypted: %v %q", uploaded, stored)
	}
	if kept, _ := encryption_database(env.bob).exists("select 1 from files where account='x2'"); kept {
		t.Error("THE POINT: the key of a file uploaded by an account that went as it was uploaded is kept")
	}
}

// TestOmemoFilesHosted: a file for an encrypted conversation is uploaded
// encrypted and shared by its aesgcm address inside the encrypted message;
// the other side's apps are given its https address, whose key their device
// keeps, and the stored file decrypts with it.
func TestOmemoFilesHosted(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	fn := sl.NewBuiltin("test", nil)
	uploaded := decoded(t)(api_account_upload(linked_thread(env.bob), fn, sl.Tuple{sl.String("x2"), sl.Bytes("a picture"), sl.String("image/png")}, []sl.Tuple{{sl.String("name"), sl.String("p.png")}, {sl.String("conversation"), sl.String("xmpp:alice@example.com")}}))
	address := uploaded["url"].(string)
	row, _ := networks_database().row("select id from uploads where user='u-bob' order by created desc limit 1")
	stored, _ := os.ReadFile(media_path(env.bob, row_string(row, "id")))
	if bytes.Contains(stored, []byte("a picture")) || uploaded["type"] != "image/png" || encryption_aesgcm(encryption_kept(env.bob, "x2", address, encryption_unsent)) == "" {
		t.Fatalf("THE POINT: the file uploaded encrypted, its key kept: %v %q", uploaded, stored)
	}
	sent := sl_decode(xmpp_call(t, env.bob, api_account_object_create, sl.Tuple{sl.String("x2"), sl.Value(sl_encode(map[string]any{"conversation": "xmpp:alice@example.com", "file": uploaded}))}, sl.Tuple{sl.String("key"), sl.String("chat|f1")})).(map[string]any)
	if sent["encrypted"] != true || strings.Contains(sent["payload"].(string), "aesgcm") {
		t.Fatalf("THE POINT: the file's message encrypted: %v", sent)
	}
	got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x1" && e["id"] == "chat|f1" })
	files, _ := got["files"].([]any)
	if len(files) != 1 || files[0].(map[string]any)["url"] != address || got["body"] != "" {
		t.Fatalf("THE POINT: alice's apps given the file's address: %v", got)
	}
	if plain, err := encryption_opened(env.alice, "x1", address, "chat|f1", stored); err != nil || string(plain) != "a picture" {
		t.Errorf("THE POINT: the file decrypted with the key alice's device kept: %q %v", plain, err)
	}
}

// TestOmemoFilesClearChosen: the user's choice to send in the clear does not
// send a file in the clear where its conversation can be encrypted: it is
// uploaded encrypted, and its message, chosen clear too, goes encrypted with
// its key, as the message's text would.
func TestOmemoFilesClearChosen(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	fn := sl.NewBuiltin("test", nil)
	uploaded := decoded(t)(api_account_upload(linked_thread(env.bob), fn, sl.Tuple{sl.String("x2"), sl.Bytes("a picture"), sl.String("image/png")}, []sl.Tuple{{sl.String("name"), sl.String("p.png")}, {sl.String("conversation"), sl.String("xmpp:alice@example.com")}, {sl.String("unencrypted"), sl.True}}))
	address, _ := uploaded["url"].(string)
	row, _ := networks_database().row("select id from uploads where user='u-bob' order by created desc limit 1")
	stored, _ := os.ReadFile(media_path(env.bob, row_string(row, "id")))
	if address == "" || len(stored) == 0 || bytes.Contains(stored, []byte("a picture")) || encryption_aesgcm(encryption_kept(env.bob, "x2", address, encryption_unsent)) == "" {
		t.Fatalf("THE POINT: a file chosen clear for a conversation that can be encrypted uploaded encrypted, its key kept: %v %q", uploaded, stored)
	}
	sent := sl_decode(xmpp_call(t, env.bob, api_account_object_create, sl.Tuple{sl.String("x2"), sl.Value(sl_encode(map[string]any{"conversation": "xmpp:alice@example.com", "file": uploaded, "unencrypted": true}))}, sl.Tuple{sl.String("key"), sl.String("chat|c1")})).(map[string]any)
	if sent["encrypted"] != true {
		t.Fatalf("THE POINT: the file's message encrypted, its key with it: %v", sent)
	}
	got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x1" && e["id"] == "chat|c1" })
	if plain, err := encryption_opened(env.alice, "x1", address, "chat|c1", stored); err != nil || string(plain) != "a picture" {
		t.Errorf("THE POINT: the file decrypted with the key alice's device kept: %q %v (%v)", plain, err, got)
	}
}

// TestOmemoFilesBound: a file's key is kept for the message that shared it,
// by the id the apps know the message by: a second message naming the same
// address with a key of its own, as anyone who can send the account a
// message could, binds that key to itself and leaves the first message's
// file opening with the first's key, and so does one sent again under the
// first's id, which the apps keep only once. The apps' fetch opens a file
// with the key of the message it names, and naming none, the latest's.
func TestOmemoFilesBound(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	address := "https://files.example.com/photo.jpg"
	first, key := omemo_file_seal([]byte("a picture"))
	second, other := omemo_file_seal([]byte("another"))
	// Bob shares the address in three messages, each time with a key of his
	// choosing, the third under the first's id.
	share := func(key string, message string, count int) {
		t.Helper()
		encryption_database(env.bob).exec("insert or replace into files (account, url, event, file, created) values ('x2', ?, ?, ?, ?)", address, encryption_unsent, json_encode(map[string]string{"aesgcm": key}), now())
		sent := sl_decode(xmpp_call(t, env.bob, api_account_object_create, sl.Tuple{sl.String("x2"), sl.Value(sl_encode(map[string]any{"conversation": "xmpp:alice@example.com", "file": map[string]any{"url": address}}))}, sl.Tuple{sl.String("key"), sl.String(message)})).(map[string]any)
		if sent["encrypted"] != true {
			t.Fatalf("the file's message encrypted: %v", sent)
		}
		var got []map[string]any
		wait(t, "alice's device read the message "+message, func() bool {
			got = env.log.matching(func(e map[string]any) bool {
				return e["kind"] == "message" && e["account"] == "x1" && e["id"] == message
			})
			return len(got) == count
		})
		if files, _ := got[count-1]["files"].([]any); len(files) != 1 || files[0].(map[string]any)["url"] != address {
			t.Fatalf("alice's apps given the file's address: %v", got)
		}
	}
	share(key, "chat|b1", 1)
	share(other, "chat|b2", 1)
	_, again := omemo_file_seal([]byte("again"))
	share(again, "chat|b1", 2)
	if found := encryption_shared(env.alice, "x1", address, "chat|b1"); found != key {
		t.Errorf("THE POINT: the first message's key kept for it after a second named the address and a third its id: %q", found)
	}
	if found := encryption_shared(env.alice, "x1", address, "chat|b2"); found != other {
		t.Errorf("THE POINT: the second message's key kept for it: %q", found)
	}
	if plain, err := encryption_opened(env.alice, "x1", address, "chat|b1", first); err != nil || string(plain) != "a picture" {
		t.Errorf("THE POINT: the first message's file opened with its own key: %q %v", plain, err)
	}
	if plain, err := encryption_opened(env.alice, "x1", address, "chat|b2", second); err != nil || string(plain) != "another" {
		t.Errorf("THE POINT: the second message's file opened with its own key: %q %v", plain, err)
	}
	if found := encryption_shared(env.alice, "x1", address, "chat|b3"); found != "" {
		t.Errorf("a message that shared nothing given a key: %q", found)
	}

	// The apps' fetch, of a file served here: opened with the key of the
	// message named, as fetched where that message shared none, and with the
	// latest's where none is named.
	files := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write(first)
	}))
	defer files.Close()
	served := files.URL + "/photo.jpg"
	encryption_remember(env.alice, "x1", "chat|s1", served, map[string]string{"aesgcm": key})
	fetch := func(message string) string {
		t.Helper()
		var kwargs []sl.Tuple
		if message != "" {
			kwargs = []sl.Tuple{{sl.String("event"), sl.String(message)}}
		}
		fetched, _ := sl_decode(xmpp_call(t, env.alice, api_account_media, sl.Tuple{sl.String("x1"), sl.String(served)}, kwargs...)).(map[string]any)
		return string(repository_bytes(fetched["data"]))
	}
	if data := fetch("chat|s1"); data != "a picture" {
		t.Errorf("THE POINT: the file fetched for its message decrypted: %q", data)
	}
	if data := fetch("chat|s2"); data != string(first) {
		t.Errorf("THE POINT: the file fetched for a message that shared no key given as fetched: %q", data)
	}
	if data := fetch(""); data != "a picture" {
		t.Errorf("the file fetched naming no message, with the latest message's key: %q", data)
	}
}

// TestOmemoNotices: a device list someone's server tells of as it changes is
// kept without asking; the account's own list without its device has it
// published again.
func TestOmemoNotices(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	alice := omemo_published(t, env.alice, "x1")
	bob := omemo_published(t, env.bob, "x2")
	b := &xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}
	xmpp_pep_publish(b, omemo_current_list, "current", `<devices xmlns="`+omemo_current+`"><device id="`+strconv.FormatUint(uint64(bob.id), 10)+`"/><device id="77"/></devices>`, nil)
	wait(t, "alice told of bob's new list", func() bool {
		row, _ := omemo_database(env.alice).row("select devices from lists where account='x1' and person='bob@example.com' and version=?", omemo_current)
		return strings.Contains(row_string(row, "devices"), "77")
	})
	a := &xmpp_account{user: env.alice, id: "x1", address: jid.MustParse("alice@example.com")}
	xmpp_pep_publish(a, omemo_legacy_list, "current", `<list xmlns="`+omemo_legacy+`"><device id="5"/></list>`, nil)
	alice.heard(context.Background(), jid.MustParse("alice@example.com"), omemo_legacy_list, `<list xmlns="`+omemo_legacy+`"><device id="5"/></list>`)
	wait(t, "alice's device published again", func() bool {
		items, _ := alice.fetch(context.Background(), jid.MustParse("alice@example.com"), omemo_legacy_list, "")
		return len(items) == 1 && strings.Contains(items[0].Inner, strconv.FormatUint(uint64(alice.id), 10)) && strings.Contains(items[0].Inner, `id="5"`)
	})
}

// TestOmemoFunctions: the apps' functions show an XMPP account's device, a
// fingerprint for each version, and a person's devices with the user's word
// on each, a person in a room named as the room shows them; Matrix's alone
// are refused for an XMPP account.
func TestOmemoFunctions(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob := omemo_published(t, env.bob, "x2")
	thread, fn := linked_thread(env.alice), sl.NewBuiltin("test", nil)
	xmpp := decoded(t)(api_account_encryption_status(thread, fn, sl.Tuple{sl.String("x1")}, nil))
	if fingerprints, _ := xmpp["fingerprints"].([]any); xmpp["network"] != "xmpp" || len(fingerprints) != 2 {
		t.Errorf("THE POINT: the XMPP device, a fingerprint for each version: %v", xmpp)
	}
	if _, err := api_account_encryption_setup(thread, fn, sl.Tuple{sl.String("x1")}, nil); err == nil {
		t.Error("THE POINT: Matrix's recovery set up for an XMPP account")
	}
	if value, err := api_account_encryption_verifications(thread, fn, sl.Tuple{sl.String("x1")}, nil); err != nil || value.(*sl.List).Len() != 0 {
		t.Errorf("an XMPP account's verifications: %v %v", value, err)
	}

	value, err := api_account_encryption_devices(thread, fn, sl.Tuple{sl.String("x1"), sl.String("xmpp:bob@example.com")}, nil)
	devices, _ := sl_decode(value).([]any)
	if err != nil || len(devices) == 0 || devices[0].(map[string]any)["id"] != strconv.FormatUint(uint64(bob.id), 10) || devices[0].(map[string]any)["trust"] != "undecided" || devices[0].(map[string]any)["fingerprint"] == "" {
		t.Fatalf("THE POINT: bob's devices: %v %v", devices, err)
	}
	if _, err := api_account_encryption_trust(thread, fn, sl.Tuple{sl.String("x1"), sl.String("xmpp:bob@example.com"), sl.String(strconv.FormatUint(uint64(bob.id), 10)), sl.String("distrusted")}, nil); err != nil {
		t.Fatal(err)
	}
	value, _ = api_account_encryption_devices(thread, fn, sl.Tuple{sl.String("x1"), sl.String("xmpp:bob@example.com")}, nil)
	if trust := sl_decode(value).([]any)[0].(map[string]any)["trust"]; trust != "distrusted" {
		t.Errorf("THE POINT: the user's word kept: %v", trust)
	}
	// Someone in a room, by the address the room shows.
	omemo_occupant("x1", "club@rooms.example.com", "Bobby", "bob@example.com", false)
	value, _ = api_account_encryption_devices(thread, fn, sl.Tuple{sl.String("x1"), sl.String("xmpp:club@rooms.example.com/Bobby")}, nil)
	if room := sl_decode(value).([]any); len(room) == 0 || room[0].(map[string]any)["trust"] != "distrusted" {
		t.Errorf("THE POINT: someone in a room as the room shows them: %v", room)
	}
}

// TestOmemoLinkedNotHeld: a linked account's device waiting on its server's
// answer to publishing it does not keep a message that came meanwhile from
// being opened. The answer is read by the same session that opens the
// message, so a device held across the request would wait out its timeout.
func TestOmemoLinkedNotHeld(t *testing.T) {
	saved := xmpp_query_timeout
	xmpp_query_timeout = 5 * time.Second
	t.Cleanup(func() { xmpp_query_timeout = saved })
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	// The publication is held unanswered until the test ends: a stanza the
	// fake does not answer is refused at once.
	held := make(chan struct{})
	t.Cleanup(func() { close(held) })
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		if strings.Contains(text, "<publish ") {
			<-held
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
	}
	log := &inbound_log{}
	log.install(t)
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	fake.await(t, "the device being published", "<publish ")
	fake.push(t, `<message xmlns="jabber:client" type="chat" id="o1" from="bob@example.org/phone"><encrypted xmlns="eu.siacs.conversations.axolotl"><payload>abc</payload></encrypted></message>`)
	if message := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "o1" }); message["encrypted"] != true {
		t.Errorf("THE POINT: the message opened while the device is published: %v", message)
	}
}

// TestOmemoLinkedNotHeldSealing: neither does a message being sealed, its
// recipient's devices asked of the network.
func TestOmemoLinkedNotHeldSealing(t *testing.T) {
	saved := xmpp_query_timeout
	xmpp_query_timeout = 5 * time.Second
	t.Cleanup(func() { xmpp_query_timeout = saved })
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	held := make(chan struct{})
	t.Cleanup(func() { close(held) })
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		if strings.Contains(text, `to="bob@example.org"`) {
			<-held
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
	}
	log := &inbound_log{}
	log.install(t)
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	d, err := omemo_device_of(alice, id)
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the device published", func() bool { return d.published.Load() })
	encryption_running.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*xmpp_query_timeout)
		defer cancel()
		d.seal(ctx, []jid.JID{jid.MustParse("bob@example.org")}, "", omemo_outgoing{body: "Hello"})
	})
	fake.await(t, "bob's devices asked for", `to="bob@example.org"`)
	fake.push(t, `<message xmlns="jabber:client" type="chat" id="o2" from="carol@example.org/phone"><encrypted xmlns="eu.siacs.conversations.axolotl"><payload>abc</payload></encrypted></message>`)
	if message := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "o2" }); message["encrypted"] != true {
		t.Errorf("THE POINT: the message opened while another is sealed: %v", message)
	}
}

// TestOmemoLinkedLists: a linked account's device reads the device lists its
// server answers with, its own and other people's, items and all: it adds
// itself to the account's list beside the devices of the user's other
// clients, and encrypts to the devices a person lists.
func TestOmemoLinkedLists(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	var unreachable atomic.Bool
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		id := xml_attribute(text, "id")
		switch {
		case strings.Contains(text, `to="erin@example.org"`) || strings.Contains(text, `to="bob@example.org"`) && unreachable.Load():
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="wait"><remote-server-timeout xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
		case strings.Contains(text, `to="dave@example.org"`):
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="auth"><forbidden xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
		case strings.Contains(text, `to="frank@example.org"`):
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="cancel"><feature-not-implemented xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
		case strings.Contains(text, `to="gina@example.org"`):
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="cancel"><not-allowed xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
		case strings.Contains(text, `to="hana@example.org"`):
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="cancel"><text xmlns="urn:ietf:params:xml:ns:xmpp-stanzas" xml:lang="en">Node not found</text><item-not-found xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
		case strings.Contains(text, "<items ") && strings.Contains(text, `node="urn:xmpp:omemo:2:devices"`):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:omemo:2:devices"><item id="current"><devices xmlns="urn:xmpp:omemo:2"><device id="77"/></devices></item></items></pubsub></iq>`}
		case strings.Contains(text, "<items ") && strings.Contains(text, `node="eu.siacs.conversations.axolotl.devicelist"`):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="eu.siacs.conversations.axolotl.devicelist"><item id="current"><list xmlns="eu.siacs.conversations.axolotl"><device id="77"/></list></item></items></pubsub></iq>`}
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	d, err := omemo_device_of(alice, id)
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the device published", func() bool { return d.published.Load() })
	own := strconv.FormatUint(uint64(d.id), 10)
	for _, node := range []string{"urn:xmpp:omemo:2:devices", "eu.siacs.conversations.axolotl.devicelist"} {
		if published := fake.heard("<publish ", `node="`+node+`"`, `id="77"`, `id="`+own+`"`); len(published) == 0 {
			t.Errorf("THE POINT: the account's %s list keeps its other clients' device beside this one: %v", node, fake.heard("<publish ", `node="`+node+`"`))
		}
	}
	listed, err := d.listed(context.Background(), jid.MustParse("bob@example.org"), omemo_current, true)
	if err != nil || len(listed) != 1 || listed[0] != 77 {
		t.Errorf("THE POINT: bob's device read from his list: %v %v", listed, err)
	}
	if listed, err := d.listed(context.Background(), jid.JID{}, omemo_current, true); listed != nil || err != nil || len(fake.heard(`to=""`)) > 0 {
		t.Errorf("THE POINT: nobody's devices are not asked for: %v %v", listed, err)
	}
	// Dave's server does not show his lists to the account.
	dave := jid.MustParse("dave@example.org")
	for range 2 {
		if listed, err := d.listed(context.Background(), dave, omemo_current, false); len(listed) != 0 || err != nil {
			t.Errorf("THE POINT: lists not shown list nothing: %v %v", listed, err)
		}
	}
	if asked := fake.heard(`to="dave@example.org"`); len(asked) != 1 {
		t.Errorf("THE POINT: the refusal kept, not asked again: %d", len(asked))
	}
	// Frank's server publishes nothing; Gina's does not allow it read; Hana's
	// has no list for her, saying so as ejabberd does, its text first.
	for _, person := range []string{"frank@example.org", "gina@example.org", "hana@example.org"} {
		if listed, err := d.listed(context.Background(), jid.MustParse(person), omemo_current, true); len(listed) != 0 || err != nil {
			t.Errorf("THE POINT: %s lists nothing to encrypt to: %v %v", person, listed, err)
		}
	}
	if sealed, err := omemo_seal_outgoing(context.Background(), alice, id, jid.MustParse("hana@example.org"), false, omemo_outgoing{body: "Hello"}); sealed != "" || err != nil {
		t.Errorf("THE POINT: a message to hana goes in the clear: %q %v", sealed, err)
	}
	// Erin's server does not answer, and her lists were never read: nothing
	// goes to her in the clear, and a file for her goes encrypted.
	erin := jid.MustParse("erin@example.org")
	if sealed, err := omemo_seal_outgoing(context.Background(), alice, id, erin, false, omemo_outgoing{body: "Hello"}); err == nil {
		t.Errorf("THE POINT: a message refused where her devices cannot be read: %q", sealed)
	}
	if !omemo_encrypted(context.Background(), alice, id, erin, false, false) {
		t.Error("THE POINT: a file for her goes encrypted")
	}
	// Bob's stops answering after his lists were read: they stand in, old
	// as they are, but not where a list read now is asked for.
	unreachable.Store(true)
	omemo_database(alice).exec("update lists set fetched=1 where person='bob@example.org'")
	if listed, err := d.listed(context.Background(), jid.MustParse("bob@example.org"), omemo_current, false); err != nil || len(listed) != 1 || listed[0] != 77 {
		t.Errorf("THE POINT: bob's last list stands in: %v %v", listed, err)
	}
	if _, err := d.listed(context.Background(), jid.MustParse("bob@example.org"), omemo_current, true); err == nil {
		t.Error("THE POINT: a list read now fails while it cannot be read")
	}
}

// TestOmemoLinkedPrecondition: a linked account's server whose bundles node
// is set up otherwise than the publication asks refuses it with pubsub's
// precondition-not-met; the node is opened and the bundle published again.
func TestOmemoLinkedPrecondition(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	var configured atomic.Bool
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		id := xml_attribute(text, "id")
		if strings.Contains(text, "<configure ") {
			configured.Store(true)
		} else if strings.Contains(text, "<publish ") && strings.Contains(text, `node="urn:xmpp:omemo:2:bundles"`) && !configured.Load() {
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="cancel"><conflict xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/><precondition-not-met xmlns="http://jabber.org/protocol/pubsub#errors"/></error></iq>`}
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	d, err := omemo_device_of(alice, id)
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the device published", func() bool { return d.published.Load() })
	if configure := fake.heard("<configure ", `node="urn:xmpp:omemo:2:bundles"`, "pubsub#node_config", "pubsub#access_model"); len(configure) == 0 {
		t.Error("THE POINT: the refused node opened")
	}
	if published := fake.heard("<publish ", `node="urn:xmpp:omemo:2:bundles"`); len(published) < 2 {
		t.Errorf("THE POINT: the bundle published again once opened: %d", len(published))
	}
}

// omemo_lists_fake is an XMPP server for one account whose device lists
// keep what is published to them, starting with another client's device 77.
func omemo_lists_fake(t *testing.T) *xmpp_fake {
	t.Helper()
	fake := create_xmpp_fake(t, "secret")
	var lock sync.Mutex
	lists := map[string]string{
		"urn:xmpp:omemo:2:devices":                  `<devices xmlns="urn:xmpp:omemo:2"><device id="77"/></devices>`,
		"eu.siacs.conversations.axolotl.devicelist": `<list xmlns="eu.siacs.conversations.axolotl"><device id="77"/></list>`,
	}
	payload := regexp.MustCompile(`(?s)<item[^>]*>(.*)</item>`)
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		id := xml_attribute(text, "id")
		lock.Lock()
		defer lock.Unlock()
		for node := range lists {
			if !strings.Contains(text, `node="`+node+`"`) {
				continue
			}
			if strings.Contains(text, "<publish ") {
				if found := payload.FindStringSubmatch(text); found != nil {
					lists[node] = found[1]
				}
				break
			}
			if strings.Contains(text, "<items ") {
				return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="` + node + `"><item id="current">` + lists[node] + `</item></items></pubsub></iq>`}
			}
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
	}
	return fake
}

// omemo_withdrawn checks that the latest list published for each node no
// longer names the device, and still names the other client's.
func omemo_withdrawn(t *testing.T, fake *xmpp_fake, device uint32) {
	t.Helper()
	own := `id="` + strconv.FormatUint(uint64(device), 10) + `"`
	for _, node := range []string{"urn:xmpp:omemo:2:devices", "eu.siacs.conversations.axolotl.devicelist"} {
		published := fake.heard("<publish ", `node="`+node+`"`)
		if len(published) < 2 {
			t.Fatalf("the %s list was published %d times", node, len(published))
		}
		if latest := published[len(published)-1]; strings.Contains(latest, own) || !strings.Contains(latest, `id="77"`) {
			t.Errorf("THE POINT: the device withdrawn from the account's %s list, the other client's kept: %s", node, latest)
		}
	}
	if len(fake.heard("<retract ", "urn:xmpp:omemo:2:bundles")) == 0 || len(fake.heard("<delete ", "eu.siacs.conversations.axolotl.bundles:")) == 0 {
		t.Error("THE POINT: the device's bundles taken off the account's server")
	}
}

// TestOmemoLinkedWithdrawn: a linked XMPP account removed takes core's
// device out of the account's device lists and its bundles off its server,
// so its contacts stop encrypting to it; so does its user purged.
func TestOmemoLinkedWithdrawn(t *testing.T) {
	for _, way := range []string{"removed", "purged"} {
		t.Run(way, func(t *testing.T) {
			alice := create_linked_test_env(t)
			fake := omemo_lists_fake(t)
			thread, fn := linked_thread(alice), sl.NewBuiltin("test", nil)
			account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
			id := account["id"].(string)
			wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
			d, err := omemo_device_of(alice, id)
			if err != nil {
				t.Fatal(err)
			}
			wait(t, "the device published", func() bool { return d.published.Load() })
			if way == "removed" {
				if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil {
					t.Fatal(err)
				}
			} else {
				// The rest of core's schema, which a purge goes through.
				db_create()
				if _, err := user_delete(alice.UID); err != nil {
					t.Fatal(err)
				}
			}
			omemo_withdrawn(t, fake, d.id)
		})
	}
}

// TestOmemoOpenedTogether: a new account's device opened from several places
// at once - a session's first message and its publication - is made once
// and is the same device to each.
func TestOmemoOpenedTogether(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	devices := make([]*omemo_device, 20)
	var group sync.WaitGroup
	for i := range devices {
		group.Go(func() {
			d, err := omemo_device_of(env.alice, "x1")
			if err != nil {
				t.Error(err)
			}
			devices[i] = d
		})
	}
	group.Wait()
	for _, d := range devices {
		if d == nil || d != devices[0] {
			t.Fatal("THE POINT: one device, made once, for each that opened it")
		}
	}
}

// TestOmemoUnreadableHistory: a message encrypted for the account's other
// devices only can never be read by its device here. One sent before the
// device was made, the history of every account newly added, is told apart
// from one sent since, and a message the device fails to open is neither.
func TestOmemoUnreadableHistory(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	d, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	made := now() - 1000
	omemo_database(env.bob).exec("update omemo set created=? where account='x2'", made)
	mine := strconv.FormatUint(uint64(d.id), 10)
	other := strconv.FormatUint(uint64(d.id)+1, 10)
	heard := func(rid string, sent int64) map[string]any {
		var m xmpp_message
		raw := `<message from="alice@example.com/phone" to="bob@example.com" type="chat" id="m` + strconv.FormatInt(sent, 10) + `"><body>fallback</body><encrypted xmlns="urn:xmpp:omemo:2"><header sid="77"><keys jid="bob@example.com"><key rid="` + rid + `">AAAA</key></keys></header><payload>AAAA</payload></encrypted></message>`
		if err := xml.Unmarshal([]byte(raw), &m); err != nil {
			t.Fatal(err)
		}
		omemo_read(env.bob, "x2", &m, jid.MustParse("alice@example.com"), "", "")
		delay := &xmpp_delay{Stamp: time.Unix(sent, 0).UTC().Format(time.RFC3339)}
		events := xmpp_events(&m, delay, jid.MustParse("alice@example.com/phone"), "xmpp:alice@example.com", "xmpp:alice@example.com", "", "", false)
		if len(events) != 1 || events[0]["encrypted"] != true || events[0]["body"] != "" {
			t.Fatalf("an encrypted message the device could not read: %v", events)
		}
		return events[0]
	}
	if e := heard(other, made-100); e["unreadable"] != "before" {
		t.Errorf("THE POINT: one sent for other devices before the device was made: %v", e)
	}
	if e := heard(other, made+100); e["unreadable"] != "excluded" {
		t.Errorf("THE POINT: one sent for other devices since the device was made: %v", e)
	}
	if e := heard(mine, made-100); e["unreadable"] != nil {
		t.Errorf("THE POINT: one sent for the device that it failed to open: %v", e)
	}
}

// TestOmemoDeviceWhole: a device is made whole or not at all. A write that
// fails as it is made - a full disk, a closed database - is answered as a
// failure, on the session's own goroutine as anywhere, with no panic and no
// row of the device left; made once the database takes writes again, it
// holds every row.
func TestOmemoDeviceWhole(t *testing.T) {
	env := create_xmpp_server_env(t)
	db := omemo_database(env.alice)
	count := func(table string) int {
		return db.integer("select count(*) from " + table + " where account='x1'")
	}
	if count("omemo") != 0 {
		t.Fatal("CONTROL: the device made before the test")
	}
	db.exec(`create trigger "refuse prekey" before insert on prekeys when new.id=50 begin select raise(abort, 'refused'); end`)
	unpanicked(t, "making a device that cannot be kept", func() {
		if d, err := omemo_device_of(env.alice, "x1"); err == nil || d != nil {
			t.Errorf("THE POINT: a device made that could not be kept: %v", err)
		}
		omemo_start(env.alice, "x1")
	})
	for _, table := range []string{"omemo", "signed", "prekeys"} {
		if n := count(table); n != 0 {
			t.Errorf("THE POINT: %d rows of %s left of a device not made", n, table)
		}
	}
	db.exec(`drop trigger "refuse prekey"`)
	if _, err := omemo_device_of(env.alice, "x1"); err != nil {
		t.Fatal(err)
	}
	if count("omemo") != 1 || count("signed") != 1 || count("prekeys") != omemo_prekeys {
		t.Errorf("CONTROL: the device made whole: %d, %d, %d", count("omemo"), count("signed"), count("prekeys"))
	}
}

// TestOmemoWritesRefused: a device's writes made away from any request fail
// without ending the server where the database refuses them. A signed
// pre-key not renewed fails the device's publication and keeps the key it
// had; device lists read, told and published are answered, unkept; a key
// exchange whose session cannot be kept is not read and leaves its one-time
// pre-key, so it is read once writes are taken again, a first-seen identity
// and the message read kept or not; one-time pre-keys are replaced together
// with the count of those made, or not at all; and a message whose sessions
// cannot be kept is not sent.
func TestOmemoWritesRefused(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	alice := omemo_published(t, env.alice, "x1")
	bob := omemo_published(t, env.bob, "x2")
	ctx := context.Background()
	mine, theirs := omemo_database(env.alice), omemo_database(env.bob)
	person := jid.MustParse("bob@example.com")

	// The signed pre-key due to be renewed.
	mine.exec("update signed set created=0 where account='x1'")
	signed := mine.integer("select max(id) from signed where account='x1'")
	allow := encryption_refusing(t, mine, "signed")
	unpanicked(t, "renewing a signed pre-key", func() {
		if err := alice.announce(ctx, true); err == nil {
			t.Error("THE POINT: the device published with its signed pre-key not renewed")
		}
	})
	allow()
	if kept := mine.integer("select max(id) from signed where account='x1'"); kept != signed {
		t.Errorf("THE POINT: the signed pre-key had = %d, want %d", kept, signed)
	}
	mine.exec("update signed set created=? where account='x1'", now())

	// Bob's list kept, so that a change told of it is heeded.
	if _, err := alice.listed(ctx, person, omemo_current, true); err != nil {
		t.Fatal(err)
	}
	allow = encryption_refusing(t, mine, "lists")
	unpanicked(t, "keeping a device list read", func() {
		if listed, err := alice.listed(ctx, person, omemo_current, true); err != nil || len(listed) != 1 || listed[0] != bob.id {
			t.Errorf("THE POINT: the list read answered = %v %v", listed, err)
		}
	})
	unpanicked(t, "keeping a device list told", func() {
		alice.heard(ctx, person, omemo_current_list, `<devices xmlns="`+omemo_current+`"><device id="5"/></devices>`)
	})
	unpanicked(t, "keeping the account's own list published", func() { alice.list_publish(ctx, omemo_current, []uint32{alice.id}) })
	allow()

	// Bob's device reads a key exchange whose session it cannot keep.
	allow = encryption_refusing(t, theirs, "sessions")
	omemo_send(t, env.alice, "x1", "bob@example.com", "Secret", "chat|w1")
	if got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|w1" }); got["body"] == "Secret" {
		t.Errorf("THE POINT: a message read on a session not kept: %v", got)
	}
	if n := theirs.integer("select count(*) from prekeys where account='x2'"); n != omemo_prekeys {
		t.Errorf("THE POINT: %d one-time pre-keys left once a session was not kept, want %d", n, omemo_prekeys)
	}
	allow()
	allow = encryption_refusing(t, theirs, "identities", "opened")
	omemo_send(t, env.alice, "x1", "bob@example.com", "Again", "chat|w2")
	if got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|w2" }); got["body"] != "Again" {
		t.Errorf("THE POINT: the key exchange read once its session could be kept: %v", got)
	}
	encryption_running.Wait()
	allow()

	// The pre-keys made, but not the count of them.
	theirs.exec("delete from prekeys where account='x2' and id=(select min(id) from prekeys where account='x2')")
	before := theirs.integer("select count(*) from prekeys where account='x2'")
	allow = encryption_refusing(t, theirs, "omemo")
	unpanicked(t, "replacing one-time pre-keys", func() { bob.replenish(ctx) })
	if n := theirs.integer("select count(*) from prekeys where account='x2'"); n != before {
		t.Errorf("THE POINT: %d one-time pre-keys once their count could not be kept, want %d", n, before)
	}
	allow()

	// Alice's sessions cannot be kept: nothing goes.
	allow = encryption_refusing(t, mine, "sessions")
	if value, _ := api_account_object_create(linked_thread(env.alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("x1"), xmpp_object("conversation", "xmpp:bob@example.com", "content", "Unkept")}, nil); value != sl.None {
		t.Errorf("THE POINT: a message sent whose sessions could not be kept: %v", value)
	}
	allow()

	// Nor where no session was had and the one begun cannot be kept: this
	// server's failure, not the conversation's encryption lost.
	mine.exec("delete from sessions where account='x1' and person='bob@example.com'")
	allow = encryption_refusing(t, mine, "sessions")
	if value, _ := api_account_object_create(linked_thread(env.alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("x1"), xmpp_object("conversation", "xmpp:bob@example.com", "content", "Unbegun")}, nil); value != sl.None {
		t.Errorf("THE POINT: a message whose session could not be begun is not sent, nor refused as encryption lost: %v", value)
	}
	allow()
}

// omemo_test_bundle is a device's OMEMO 2 bundle as its database holds it,
// with the first of its one-time pre-keys.
func omemo_test_bundle(t *testing.T, d *omemo_device) *omemo_bundle {
	t.Helper()
	db := omemo_database(d.user)
	signed, _ := db.row("select * from signed where account=? order by id desc limit 1", d.account)
	prekey, _ := db.row("select id, key from prekeys where account=? order by id limit 1", d.account)
	if signed == nil || prekey == nil {
		t.Fatal("the device has no bundle")
	}
	var key, once omemo_pair
	json.Unmarshal([]byte(row_string(signed, "key")), &key)
	json.Unmarshal([]byte(row_string(prekey, "key")), &once)
	signature, _ := base64.StdEncoding.DecodeString(row_string(signed, "current"))
	return &omemo_bundle{identity: d.identity.Public, edwards: omemo_identity(d.identity.Public), signed: uint32(row_int(signed, "id")), key: key.Public, signature: signature, prekey: uint32(row_int(prekey, "id")), once: once.Public}
}

// An omemo_test_sender is someone's device, of an id and an identity of the
// test's choosing, writing OMEMO 2 messages to a device here.
type omemo_test_sender struct {
	identity omemo_pair
	id       uint32
	session  *omemo_session
}

// write is an OMEMO 2 element for the device d carrying content in an
// envelope from one address to another; the first begins the session.
func (s *omemo_test_sender) write(t *testing.T, d *omemo_device, content string, from string, to string) string {
	t.Helper()
	if s.session == nil {
		session, err := omemo_begin(omemo_current, s.identity, omemo_test_bundle(t, d))
		if err != nil {
			t.Fatal(err)
		}
		s.session = session
	}
	material, payload := omemo_envelope(content, from, to)
	sealed, kex, err := s.session.encrypt(s.identity.Public, material, s.id)
	if err != nil {
		t.Fatal(err)
	}
	flag := ""
	if kex {
		flag = ` kex="true"`
	}
	return `<encrypted xmlns="` + omemo_current + `"><header sid="` + strconv.FormatUint(uint64(s.id), 10) + `"><keys jid="` + d.address.String() + `"><key rid="` + strconv.FormatUint(uint64(d.id), 10) + `"` + flag + `>` + base64.StdEncoding.EncodeToString(sealed) + `</key></keys></header><payload>` + payload + `</payload></encrypted>`
}

// omemo_test_message is a message as it came, read.
func omemo_test_message(t *testing.T, raw string) *xmpp_message {
	t.Helper()
	var m xmpp_message
	if err := xml.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	return &m
}

// omemo_test_reader reads a message of dave's to bob's device here, as it
// came by an id.
func omemo_test_reader(t *testing.T, user *User) func(id string, element string) *xmpp_message {
	return func(id string, element string) *xmpp_message {
		t.Helper()
		m := omemo_test_message(t, `<message from="dave@remote.test/phone" to="bob@example.com" type="chat" id="`+id+`"><body>fallback</body>`+element+`</message>`)
		omemo_read(user, "x2", m, jid.MustParse("dave@remote.test"), "", "")
		return m
	}
}

// TestOmemoIdentityKept: an identity is a device's key. A key exchange naming
// a device the user verified, with a key other than the one verified, is
// refused, the device's session kept, the message handed on unreadable with
// why; the new key is kept beside the verified one, undecided, the apps told
// the device's identity changed; the person stays verified; and the user's
// word names the key compared, by its fingerprint where one is given.
func TestOmemoIdentityKept(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	read := omemo_test_reader(t, env.bob)
	person := jid.MustParse("dave@remote.test")
	real := &omemo_test_sender{identity: omemo_generate(), id: 4242}
	if m := read("d1", real.write(t, bob, `<body xmlns="jabber:client">First</body>`, "dave@remote.test", "bob@example.com")); m.opened == nil || *m.opened != "First" {
		t.Fatalf("CONTROL: dave's first message read: %+v", m)
	}
	if err := bob.trust(person, 4242, "verified", "00"); err == nil {
		t.Error("THE POINT: a device verified by a fingerprint not its own")
	}
	if err := bob.trust(person, 4242, "verified", omemo_fingerprint(real.identity.Public, omemo_current)); err != nil {
		t.Fatal(err)
	}
	kept := bob.session(omemo_current, person, 4242)

	// Whoever can deliver dave's messages begins a session as his verified
	// device, with a key of their own.
	forged := &omemo_test_sender{identity: omemo_generate(), id: 4242}
	m := read("d2", forged.write(t, bob, `<body xmlns="jabber:client">Pay me</body>`, "dave@remote.test", "bob@example.com"))
	if m.opened != nil || m.refused != "changed" {
		t.Errorf("THE POINT: a key exchange of another identity for a verified device refused: %q %q", m.Body, m.refused)
	}
	events := xmpp_events(m, nil, jid.MustParse("dave@remote.test/phone"), "xmpp:dave@remote.test", "xmpp:dave@remote.test", "", "", false)
	if len(events) != 1 || events[0]["unreadable"] != "changed" || events[0]["body"] != "" {
		t.Errorf("THE POINT: handed on unreadable, saying why: %v", events)
	}
	if after := bob.session(omemo_current, person, 4242); after == nil || !bytes.Equal(after.Base, kept.Base) {
		t.Error("THE POINT: the verified device's session not replaced")
	}
	db := omemo_database(env.bob)
	rows, _ := db.rows("select key, trust from identities where account='x2' and person='dave@remote.test' and device=4242 order by created, rowid")
	if len(rows) != 2 || row_string(rows[0], "trust") != "verified" || row_string(rows[1], "trust") != "" || row_string(rows[1], "key") != base64.StdEncoding.EncodeToString(forged.identity.Public) {
		t.Errorf("THE POINT: the new identity kept beside the verified one, undecided: %v", rows)
	}
	env.log.find(t, "identity", func(e map[string]any) bool {
		return e["person"] == "xmpp:dave@remote.test" && e["device"] == "4242" && e["fingerprint"] == omemo_fingerprint(forged.identity.Public, omemo_current)
	})

	// Nothing goes to the new identity, the real device's session goes on,
	// and the person is still verified: a device new to the user waits.
	if bob.usable(person, 4242, forged.identity.Public) || !bob.usable(person, 4242, real.identity.Public) {
		t.Error("THE POINT: only the verified identity encrypted to")
	}
	if m := read("d3", real.write(t, bob, `<body xmlns="jabber:client">Second</body>`, "dave@remote.test", "bob@example.com")); m.opened == nil || *m.opened != "Second" {
		t.Errorf("THE POINT: the verified device's next message read: %+v", m)
	}
	db.exec("insert into identities (account, person, device, key, trust, created) values ('x2', 'dave@remote.test', 77, 'a2V5', '', 1)")
	if bob.usable(person, 77, []byte("key")) {
		t.Error("THE POINT: the person still verified, a device new to the user waits for them")
	}

	// The word names the key compared, by its fingerprint: one the device
	// never presented passes for none of its keys.
	if err := bob.trust(person, 4242, "verified", omemo_fingerprint(omemo_generate().Public, omemo_current)); err == nil {
		t.Error("THE POINT: the device verified by the fingerprint of a key it never presented")
	}
	if err := bob.trust(person, 4242, "verified", omemo_fingerprint(real.identity.Public, omemo_current)); err != nil {
		t.Errorf("THE POINT: the key the device uses verified by its own fingerprint: %v", err)
	}
	if err := bob.trust(person, 4242, "distrusted", omemo_fingerprint(forged.identity.Public, omemo_legacy)); err != nil {
		t.Errorf("the new identity distrusted by its fingerprint: %v", err)
	}
	if trust := bob.trusted(person, 4242, forged.identity.Public); trust != "distrusted" {
		t.Errorf("the new identity's word = %q", trust)
	}
	if trust := bob.trusted(person, 4242, real.identity.Public); trust != "distrusted" {
		t.Errorf("THE POINT: a distrust of the device left a key it presented %q", trust)
	}
}

// TestOmemoIdentityInUse: a device is known by the key it last presented, a
// message its session reads presenting it as a key exchange does, so a key
// exchange with another key, refused, stops being the device's once its
// session goes on. A distrust is on every key the device presented: given
// while the refused key is the latest, it still revokes the key in use.
func TestOmemoIdentityInUse(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	read := omemo_test_reader(t, env.bob)
	person := jid.MustParse("dave@remote.test")
	db := omemo_database(env.bob)
	real := &omemo_test_sender{identity: omemo_generate(), id: 4343}
	if m := read("u1", real.write(t, bob, `<body xmlns="jabber:client">First</body>`, "dave@remote.test", "bob@example.com")); m.opened == nil {
		t.Fatalf("CONTROL: dave's first message read: %+v", m)
	}
	if err := bob.trust(person, 4343, "verified", omemo_fingerprint(real.identity.Public, omemo_current)); err != nil {
		t.Fatal(err)
	}
	forged := &omemo_test_sender{identity: omemo_generate(), id: 4343}
	if m := read("u2", forged.write(t, bob, `<body xmlns="jabber:client">Pay me</body>`, "dave@remote.test", "bob@example.com")); m.refused != "changed" {
		t.Fatalf("CONTROL: the other key's exchange refused: %+v", m)
	}
	// The real key was first presented a while ago, the other since.
	moments := func(key []byte, moment int64) {
		db.exec("update identities set created=?, presented=? where account='x2' and person='dave@remote.test' and device=4343 and key=?", moment, moment, base64.StdEncoding.EncodeToString(key))
	}
	moments(real.identity.Public, now()-100)
	moments(forged.identity.Public, now()-50)
	if key := bob.identity_of(person, 4343); !bytes.Equal(key, forged.identity.Public) {
		t.Fatal("CONTROL: the device known by the key it presented last")
	}

	if m := read("u3", real.write(t, bob, `<body xmlns="jabber:client">Second</body>`, "dave@remote.test", "bob@example.com")); m.opened == nil {
		t.Fatalf("CONTROL: the real device's next message read: %+v", m)
	}
	if key := bob.identity_of(person, 4343); !bytes.Equal(key, real.identity.Public) {
		t.Error("THE POINT: the device known by a key it presented once and was refused, not the one its session uses")
	}

	// The other key presented last again: the user distrusts the device.
	moments(forged.identity.Public, now()+50)
	if err := bob.trust(person, 4343, "distrusted", ""); err != nil {
		t.Fatal(err)
	}
	if trust := bob.trusted(person, 4343, real.identity.Public); trust != "distrusted" {
		t.Errorf("THE POINT: the key in use left %q by the device's distrust", trust)
	}
	if m := read("u4", real.write(t, bob, `<body xmlns="jabber:client">Third</body>`, "dave@remote.test", "bob@example.com")); m.opened != nil || m.refused != "distrusted" {
		t.Errorf("THE POINT: a distrusted device's key in use still read: %+v", m)
	}
	if err := bob.trust(person, 4343, "undecided", ""); err != nil {
		t.Fatal(err)
	}
	if bob.trusted(person, 4343, real.identity.Public) != "" || bob.trusted(person, 4343, forged.identity.Public) != "" {
		t.Error("taking the word back with no fingerprint left a key decided")
	}
}

// TestOmemoWithdrawnBySender: what the device read of a message goes only on
// a withdrawal the apps can take: by its sender as the device read them, or
// the account's own of its own, in the conversation it came in, or by its
// room's moderation. Ids are the senders' to choose, so anyone else's names
// another's message in vain.
func TestOmemoWithdrawnBySender(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	read := omemo_test_reader(t, env.bob)
	db := omemo_database(env.bob)
	kept := func(id string) bool {
		found, _ := db.exists("select 1 from opened where account='x2' and message=?", id)
		return found
	}
	withdraw := func(event map[string]any) {
		event["kind"] = "delete"
		omemo_withdrawals(env.bob, "x2", []map[string]any{event})
	}
	room := "club@rooms.example.com"
	omemo_occupant("x2", room, "dave", "dave@remote.test", false)
	omemo_occupant("x2", room, "eve", "eve@remote.test", false)
	omemo_occupant("x2", room, "hidden", "", false)
	dave := &omemo_test_sender{identity: omemo_generate(), id: 4545}

	read("w1", dave.write(t, bob, `<body xmlns="jabber:client">Direct</body>`, "dave@remote.test", "bob@example.com"))
	if !kept("w1") {
		t.Fatal("CONTROL: dave's message read and kept")
	}
	withdraw(map[string]any{"conversation": "xmpp:dave@remote.test", "from": "xmpp:eve@remote.test", "id": "w1"})
	withdraw(map[string]any{"conversation": "xmpp:dave@remote.test", "from": "xmpp:bob@example.com", "id": "w1", "own": true})
	withdraw(map[string]any{"conversation": "xmpp:" + room, "from": "xmpp:" + room + "/dave", "id": "w1"})
	if !kept("w1") {
		t.Error("THE POINT: dave's message let go on another's withdrawal, the account's own or dave's in another conversation")
	}
	withdraw(map[string]any{"conversation": "xmpp:dave@remote.test", "from": "xmpp:dave@remote.test", "id": "w1"})
	if kept("w1") {
		t.Error("THE POINT: dave's message kept past his own withdrawal")
	}

	group := func(id string, text string) {
		m := omemo_test_message(t, `<message from="`+room+`/dave" to="bob@example.com" type="groupchat" id="`+id+`"><body>fallback</body>`+dave.write(t, bob, `<body xmlns="jabber:client">`+text+`</body>`, "dave@remote.test", room)+`</message>`)
		if omemo_read(env.bob, "x2", m, jid.MustParse("dave@remote.test"), room, ""); m.opened == nil {
			t.Fatalf("CONTROL: the room's message %s read", id)
		}
	}
	group("g1", "In the room")
	withdraw(map[string]any{"conversation": "xmpp:" + room, "from": "xmpp:" + room + "/eve", "id": "g1"})
	withdraw(map[string]any{"conversation": "xmpp:" + room, "from": "xmpp:" + room + "/hidden", "id": "g1"})
	withdraw(map[string]any{"conversation": "xmpp:" + room, "from": "xmpp:" + room + "/eve", "id": "g1", "moderated": true})
	if !kept("g1") {
		t.Error("THE POINT: a room's message let go on an occupant's withdrawal not its sender's")
	}
	withdraw(map[string]any{"conversation": "xmpp:" + room, "from": "xmpp:" + room, "id": "g1", "moderated": true})
	if kept("g1") {
		t.Error("THE POINT: a room's message kept past the room's moderation")
	}
	group("g2", "Again")
	withdraw(map[string]any{"conversation": "xmpp:" + room, "from": "xmpp:" + room + "/dave", "id": "g2"})
	if kept("g2") {
		t.Error("THE POINT: a room's message kept past its sender's withdrawal")
	}
}

// TestOmemoReplayElsewhere: a message read before is given again from what
// was read only where it came as it came: in the same room or none, for the
// same recipient. The same element given in a room, whose envelope check the
// cache would skip, is the same keys sent again, which the session refuses.
func TestOmemoReplayElsewhere(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	read := omemo_test_reader(t, env.bob)
	dave := &omemo_test_sender{identity: omemo_generate(), id: 4646}
	element := dave.write(t, bob, `<body xmlns="jabber:client">Just between us</body>`, "dave@remote.test", "bob@example.com")
	if m := read("c1", element); m.opened == nil {
		t.Fatalf("CONTROL: dave's direct message read: %+v", m)
	}
	room := "club@rooms.example.com"
	m := omemo_test_message(t, `<message from="`+room+`/dave" to="bob@example.com" type="groupchat" id="c1"><body>fallback</body>`+element+`</message>`)
	if omemo_read(env.bob, "x2", m, jid.MustParse("dave@remote.test"), room, ""); m.opened != nil {
		t.Errorf("THE POINT: a direct message given again in a room read as said there: %q", *m.opened)
	}
	if m := read("c1", element); m.opened == nil || *m.opened != "Just between us" {
		t.Errorf("the direct message given again as it came: %+v", m)
	}
}

// TestOmemoIdentityBundle: a bundle presenting a key other than the one the
// user verified for its device begins no session, and nothing goes to it.
func TestOmemoIdentityBundle(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	bob := omemo_published(t, env.bob, "x2")
	// Bob is in Mochi, so the lists he keeps of alice stand while fresh.
	omemo_present(t, env.bob)
	person := jid.MustParse("alice@example.com")
	verified := omemo_generate()
	db := omemo_database(env.bob)
	db.exec("insert into identities (account, person, device, key, trust, created) values ('x2', 'alice@example.com', 4242, ?, 'verified', 1)", base64.StdEncoding.EncodeToString(verified.Public))
	db.exec("insert or replace into lists (account, person, version, devices, fetched) values ('x2', 'alice@example.com', ?, '[4242]', ?)", omemo_current, now())
	db.exec("insert or replace into lists (account, person, version, devices, fetched) values ('x2', 'alice@example.com', ?, '[]', ?)", omemo_legacy, now())
	// The bundle alice's server gives for the device is another's.
	other := omemo_test_new()
	b := other.bundle(omemo_current)
	a := &xmpp_account{user: env.alice, id: "x1", address: person}
	xmpp_pep_publish(a, omemo_current_nodes, "4242", `<bundle xmlns="`+omemo_current+`"><spk id="7">`+base64.StdEncoding.EncodeToString(b.key)+`</spk><spks>`+base64.StdEncoding.EncodeToString(b.signature)+`</spks><ik>`+base64.StdEncoding.EncodeToString(b.edwards)+`</ik><prekeys><pk id="9">`+base64.StdEncoding.EncodeToString(b.once)+`</pk></prekeys></bundle>`, map[string]string{"pubsub#access_model": "open", "pubsub#max_items": "max"})
	if sealed, err := bob.seal(context.Background(), []jid.JID{person}, "", omemo_outgoing{body: "Hello"}); err == nil {
		t.Errorf("THE POINT: a message encrypted to a bundle of another identity: %s", sealed)
	}
	if bob.session(omemo_current, person, 4242) != nil {
		t.Error("THE POINT: a session begun from it")
	}
	if trust := bob.trusted(person, 4242, other.identity.Public); trust != "" || bob.trusted(person, 4242, verified.Public) != "verified" {
		t.Errorf("THE POINT: the bundle's identity kept undecided beside the verified one: %q", trust)
	}
}

// TestOmemoReplay: a message read before is given again from what was read
// only for the message it came as; the same keys under another id, as a
// server on the way could send them, are refused by the session, and a file
// they share binds no key to the new id.
func TestOmemoReplay(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	read := omemo_test_reader(t, env.bob)
	dave := &omemo_test_sender{identity: omemo_generate(), id: 5151}
	element := dave.write(t, bob, `<body xmlns="jabber:client">Yes, go ahead</body>`, "dave@remote.test", "bob@example.com")
	if m := read("q1", element); m.opened == nil || *m.opened != "Yes, go ahead" {
		t.Fatalf("CONTROL: the message read: %+v", m)
	}
	if m := read("q1", element); m.opened == nil || *m.opened != "Yes, go ahead" {
		t.Errorf("THE POINT: the message given again as the archive gives it back: %+v", m)
	}
	if m := read("q2", element); m.opened != nil {
		t.Errorf("THE POINT: the message's keys sent again under another id read as a new message: %q", *m.opened)
	}
	_, key := omemo_file_seal([]byte("picture"))
	shared := dave.write(t, bob, `<body xmlns="jabber:client">aesgcm://files.example.com/p.jpg#`+key+`</body>`, "dave@remote.test", "bob@example.com")
	read("f1", shared)
	read("f2", shared)
	if found := encryption_shared(env.bob, "x2", "https://files.example.com/p.jpg", "f1"); found != key {
		t.Errorf("CONTROL: the file's key kept for its message: %q", found)
	}
	if found := encryption_shared(env.bob, "x2", "https://files.example.com/p.jpg", "f2"); found != "" {
		t.Errorf("THE POINT: a file's keys sent again bound to another id: %q", found)
	}
}

// TestOmemoAddressed: OMEMO 2's envelope must name whom it was for: the
// account for a message between two people, the room for a room's message,
// and for a copy of what the account's other device sent, the person it went
// to. One for a room given as a private message, or for another person, is
// refused.
func TestOmemoAddressed(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	read := omemo_test_reader(t, env.bob)
	body := `<body xmlns="jabber:client">Hello</body>`
	for _, c := range []struct {
		to     string
		opened bool
	}{{"bob@example.com", true}, {"club@rooms.example.com", false}, {"carol@example.com", false}} {
		dave := &omemo_test_sender{identity: omemo_generate(), id: 6000 + uint32(len(c.to))}
		if m := read("a-"+c.to, dave.write(t, bob, body, "dave@remote.test", c.to)); (m.opened != nil) != c.opened {
			t.Errorf("THE POINT: dave's private message for %s read %v, want %v", c.to, m.opened != nil, c.opened)
		}
	}
	// The room's message, as from the person the room shows its sender to
	// be.
	dave := &omemo_test_sender{identity: omemo_generate(), id: 6100}
	m := omemo_test_message(t, `<message from="club@rooms.example.com/dave" to="bob@example.com" type="groupchat" id="g1"><body>fallback</body>`+dave.write(t, bob, body, "dave@remote.test", "club@rooms.example.com")+`</message>`)
	if omemo_read(env.bob, "x2", m, jid.MustParse("dave@remote.test"), "club@rooms.example.com", ""); m.opened == nil {
		t.Error("THE POINT: the room's message for the room read")
	}
	// What bob's other device sent dave, copied here.
	for _, c := range []struct {
		to     string
		opened bool
	}{{"dave@remote.test", true}, {"carol@example.com", false}} {
		own := &omemo_test_sender{identity: omemo_generate(), id: 6200 + uint32(len(c.to))}
		m := omemo_test_message(t, `<message from="bob@example.com/phone" to="dave@remote.test" type="chat" id="o-`+c.to+`"><body>fallback</body>`+own.write(t, bob, body, "bob@example.com", c.to)+`</message>`)
		if omemo_read(env.bob, "x2", m, jid.MustParse("bob@example.com"), "", ""); (m.opened != nil) != c.opened {
			t.Errorf("THE POINT: the account's own copy to dave of an envelope for %s read %v, want %v", c.to, m.opened != nil, c.opened)
		}
	}
}

// TestOmemoEnvelopeWins: Mochi's own OMEMO 2 envelope carries what a message
// corrects and replies to, and what an envelope carries is the message's:
// the copies outside the encryption, which any server on the way can add,
// are not taken. The original version, which protects the body alone, keeps
// them.
func TestOmemoEnvelopeWins(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	alice := omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	sealed, err := alice.seal(context.Background(), []jid.JID{jid.MustParse("bob@example.com")}, "", omemo_outgoing{body: "Fixed", correct: "c1", reply: "r1"})
	if err != nil {
		t.Fatal(err)
	}
	added := `<replace xmlns="urn:xmpp:message-correct:0" id="X"/><reply xmlns="urn:xmpp:reply:0" id="X"/><reactions xmlns="urn:xmpp:reactions:0" id="X"><reaction>+</reaction></reactions><x xmlns="jabber:x:oob"><url>https://files.example.com/x</url></x>`
	m := omemo_test_message(t, `<message from="alice@example.com/phone" to="bob@example.com" type="chat" id="e1"><body>fallback</body>`+sealed+added+`</message>`)
	omemo_read(env.bob, "x2", m, jid.MustParse("alice@example.com"), "", "")
	if m.opened == nil || *m.opened != "Fixed" || m.Replace == nil || m.Replace.ID != "c1" || m.Reply == nil || m.Reply.ID != "r1" {
		t.Fatalf("THE POINT: the correction and reply as the envelope carries them: %+v", m)
	}
	if m.Reactions != nil || len(m.Links) != 0 {
		t.Errorf("THE POINT: what the stanza adds outside the envelope not taken: %+v %+v", m.Reactions, m.Links)
	}
	events := xmpp_events(m, nil, jid.MustParse("alice@example.com/phone"), "xmpp:alice@example.com", "xmpp:alice@example.com", "", "", false)
	if len(events) != 1 || events[0]["kind"] != "edit" || events[0]["id"] != "c1" || events[0]["encrypted"] != true {
		t.Errorf("THE POINT: the correction of the message the envelope names: %v", events)
	}
	var legacy xmpp_message
	xml.Unmarshal([]byte(`<message><replace xmlns="urn:xmpp:message-correct:0" id="Y"/></message>`), &legacy)
	omemo_apply(&legacy, omemo_legacy, "Fixed")
	if legacy.Replace == nil || legacy.Replace.ID != "Y" {
		t.Errorf("the original version keeps what the stanza carries: %+v", legacy.Replace)
	}
}

// TestOmemoOpenedPruned: what the device read goes once older than kept, as
// the device reads again, and a message's as it is withdrawn.
func TestOmemoOpenedPruned(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	bob, err := omemo_device_of(env.bob, "x2")
	if err != nil {
		t.Fatal(err)
	}
	db := omemo_database(env.bob)
	db.exec("insert into opened (account, digest, message, body, created) values ('x2', 'old', 'm0', 'Old', ?)", now()-omemo_kept-60)
	read := omemo_test_reader(t, env.bob)
	dave := &omemo_test_sender{identity: omemo_generate(), id: 7171}
	read("p1", dave.write(t, bob, `<body xmlns="jabber:client">New</body>`, "dave@remote.test", "bob@example.com"))
	if found, _ := db.exists("select 1 from opened where digest='old'"); found {
		t.Error("THE POINT: a message read longer ago than kept still kept")
	}
	if found, _ := db.exists("select 1 from opened where account='x2' and message='p1'"); !found {
		t.Fatal("CONTROL: the message read kept, bound to its id")
	}
	xmpp_tell(&xmpp_account{user: env.bob, id: "x2", address: jid.MustParse("bob@example.com")}, []map[string]any{{"kind": "delete", "conversation": "xmpp:dave@remote.test", "from": "xmpp:dave@remote.test", "id": "p1"}})
	env.log.find(t, "delete", nil)
	if found, _ := db.exists("select 1 from opened where account='x2' and message='p1'"); found {
		t.Error("THE POINT: a withdrawn message's text still kept")
	}
}

// TestOmemoSticky: once the account had a session with a person's device, a
// list of theirs that names none refuses the next message, which goes in the
// clear only where the user chooses so; someone never seen with a device
// takes it in the clear.
func TestOmemoSticky(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "Secret", "chat|s1"); sent["encrypted"] != true {
		t.Fatalf("CONTROL: the first message encrypted: %v", sent)
	}
	// Bob's server now lists no devices of his, as alice's device last read
	// them. (Bob's own device would publish itself again were his list
	// changed on his server.) Alice is in Mochi, so the list she keeps stands
	// while fresh.
	omemo_present(t, env.alice)
	omemo_database(env.alice).exec("update lists set devices='[]', fetched=? where account='x1' and person='bob@example.com'", now())
	if value, _ := sl_decode(xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), xmpp_object("conversation", "xmpp:bob@example.com", "content", "In the clear?")})).(map[string]any); value["refused"] != "unencrypted" {
		t.Errorf("THE POINT: a message to a person whose devices went refused, not sent in the clear: %v", value)
	}
	person := jid.MustParse("bob@example.com")
	if _, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", person, false, omemo_outgoing{body: "In the clear?"}); !errors.Is(err, omemo_downgrade) {
		t.Errorf("THE POINT: the refusal says why: %v", err)
	}
	if sealed, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", person, false, omemo_outgoing{body: "In the clear", clear: true}); sealed != "" || err != nil {
		t.Errorf("THE POINT: the user's choice of the clear sends it so: %q %v", sealed, err)
	}
	if !omemo_encrypted(context.Background(), env.alice, "x1", person, false, false) {
		t.Error("THE POINT: a file for him goes encrypted, since his message will not go in the clear unasked")
	}
	if omemo_encrypted(context.Background(), env.alice, "x1", person, false, true) {
		t.Error("THE POINT: a file the user chose to send in the clear with its message goes encrypted, though the message goes clear and its key with nothing")
	}
	// Carol was never seen with a device.
	if sealed, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", jid.MustParse("carol@example.com"), false, omemo_outgoing{body: "Hello"}); sealed != "" || err != nil {
		t.Errorf("THE POINT: someone never seen with a device takes it in the clear: %q %v", sealed, err)
	}
}

// TestOmemoDeviceUnopened: an account whose device cannot be opened sends no
// message in the clear, and its files go encrypted, since its conversations
// may be; an account that is not an XMPP account has no device, and its
// messages go as they are.
func TestOmemoDeviceUnopened(t *testing.T) {
	env := create_xmpp_server_env(t)
	db := omemo_database(env.alice)
	db.exec("insert or ignore into omemo (account, device, identity, next, created) values ('x1', 5, '{}', 1, 1)")
	db.exec("alter table omemo rename to omemo_away")
	db.exec("create view omemo as select account, abs(-9223372036854775807 - overflow) as device, identity, next, created from (select *, 1 as overflow from omemo_away)")
	bob := jid.MustParse("bob@example.com")
	if _, err := omemo_device_of(env.alice, "x1"); err == nil {
		t.Fatal("CONTROL: a device whose row cannot be read was opened")
	}
	if sealed, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", bob, false, omemo_outgoing{body: "Secret?"}); err == nil {
		t.Errorf("THE POINT: a message of an account whose device cannot be opened goes in the clear: %q", sealed)
	}
	if !omemo_encrypted(context.Background(), env.alice, "x1", bob, false, false) {
		t.Error("THE POINT: a file of an account whose device cannot be opened goes in the clear")
	}
	if sealed, err := omemo_seal_outgoing(context.Background(), env.alice, "none", bob, false, omemo_outgoing{body: "Hello"}); sealed != "" || err != nil {
		t.Errorf("THE POINT: a message of an account that is not an XMPP account = %q %v, want it as it is", sealed, err)
	}
	if omemo_encrypted(context.Background(), env.alice, "none", bob, false, false) {
		t.Error("THE POINT: a file of an account that is not an XMPP account goes encrypted")
	}
	db.exec("drop view omemo")
	db.exec("alter table omemo_away rename to omemo")
	if sealed, err := omemo_seal_outgoing(context.Background(), env.alice, "x1", bob, false, omemo_outgoing{body: "Hello"}); sealed != "" || err != nil {
		t.Errorf("CONTROL: a message to someone never seen with a device once the device opens = %q %v", sealed, err)
	}
}

// TestOmemoHoldsFreedOnPanic: a panic inside any of the device's holds - its
// bundles built, its pre-keys made, a key sealed for an answer, a message
// opened - as a guard recovers it, leaves the device free, so a later seal
// or open on it does not wait for ever.
func TestOmemoHoldsFreedOnPanic(t *testing.T) {
	env := create_xmpp_server_env(t)
	d := omemo_published(t, env.alice, "x1")
	encryption_running.Wait()
	var element omemo_element
	if err := xml.Unmarshal([]byte(`<encrypted><header sid="7"><key rid="`+strconv.FormatUint(uint64(d.id), 10)+`">eA==</key><iv>AAAA</iv></header></encrypted>`), &element); err != nil {
		t.Fatal(err)
	}
	user := d.user
	t.Cleanup(func() { d.user = user })
	for _, hold := range []struct {
		name string
		f    func()
	}{
		{"bundles", func() { d.bundles() }},
		{"prekeys", func() { d.prekeys() }},
		{"sealing", func() {
			d.sealing(omemo_target{person: jid.MustParse("bob@example.com"), id: 7, version: omemo_current}, make([]byte, 48))
		}},
		{"opening", func() { d.opening(omemo_arrival{sender: jid.MustParse("bob@example.com")}, nil, &element) }},
	} {
		// Without its user, the device panics on reading its database.
		d.user = nil
		panicked := false
		guard("test "+hold.name, nil, func() {
			defer func() {
				if fault := recover(); fault != nil {
					panicked = true
					panic(fault)
				}
			}()
			hold.f()
		})
		d.user = user
		if !panicked {
			t.Errorf("CONTROL: %s did not panic", hold.name)
			continue
		}
		if !d.lock.TryLock() {
			t.Errorf("THE POINT: a panic in %s left the device held", hold.name)
		}
		// Freed either way, so the next hold is not kept waiting on it.
		d.lock.Unlock()
	}
}

// TestOmemoRefusedListKept: a person's server refusing their device list
// takes away no devices once listed: the last list naming any stands.
func TestOmemoRefusedListKept(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		id := xml_attribute(text, "id")
		if strings.Contains(text, `to="dave@example.org"`) {
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="auth"><forbidden xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	d, err := omemo_device_of(alice, id)
	if err != nil {
		t.Fatal(err)
	}
	omemo_database(alice).exec("insert or replace into lists (account, person, version, devices, fetched) values (?, 'dave@example.org', ?, '[5]', 1)", id, omemo_current)
	if listed, err := d.listed(context.Background(), jid.MustParse("dave@example.org"), omemo_current, true); err != nil || len(listed) != 1 || listed[0] != 5 {
		t.Errorf("THE POINT: the list last read stands through a refusal: %v %v", listed, err)
	}
	if listed, err := d.listed(context.Background(), jid.MustParse("erin@example.org"), omemo_current, true); err != nil || len(listed) != 0 {
		t.Errorf("a refusal for someone never listed lists nothing: %v %v", listed, err)
	}
}

// TestOmemoListsOrdered: reads of someone's device list asked together go to
// their server once; a read that a newer list overtook keeps nothing, and a
// read asked after the newer list asks anew; an event without its list has
// the list read again; one with no sender is of the account's own lists; and
// a device taken out of the account's lists as it goes is not put back by the
// change its server tells of.
func TestOmemoListsOrdered(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	var gate atomic.Pointer[chan struct{}]
	hold := func() chan struct{} {
		c := make(chan struct{})
		gate.Store(&c)
		return c
	}
	free := func(c chan struct{}) {
		gate.Store(nil)
		close(c)
	}
	var listing atomic.Value
	listing.Store("77")
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		id := xml_attribute(text, "id")
		if strings.Contains(text, `to="bob@example.org"`) && strings.Contains(text, "<items ") && strings.Contains(text, `node="urn:xmpp:omemo:2:devices"`) {
			// The answer is the list as it stands when asked, sent once the
			// gate opens.
			answer := []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:omemo:2:devices"><item id="current"><devices xmlns="urn:xmpp:omemo:2"><device id="` + listing.Load().(string) + `"/></devices></item></items></pubsub></iq>`}
			if g := gate.Load(); g != nil {
				<-*g
			}
			return answer
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	d, err := omemo_device_of(alice, id)
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the device published", func() bool { return d.published.Load() })
	encryption_running.Wait()
	bob := jid.MustParse("bob@example.org")
	asked := func() int {
		return len(fake.heard("<items ", `to="bob@example.org"`, `node="urn:xmpp:omemo:2:devices"`))
	}
	type result struct {
		devices []uint32
		err     error
	}
	read := func(into chan result) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		devices, err := d.listed(ctx, bob, omemo_current, true)
		into <- result{devices, err}
	}

	// Five reads asked while one is under way.
	c := hold()
	results := make(chan result, 5)
	for range 5 {
		go read(results)
	}
	wait(t, "bob's list asked for", func() bool { return asked() == 1 })
	time.Sleep(200 * time.Millisecond)
	free(c)
	for range 5 {
		if r := <-results; r.err != nil || len(r.devices) != 1 || r.devices[0] != 77 {
			t.Errorf("CONTROL: bob's device read: %v %v", r.devices, r.err)
		}
	}
	if n := asked(); n != 1 {
		t.Errorf("THE POINT: reads asked together went to bob's server %d times, want once", n)
	}

	// A read under way when bob's server tells of his list changing.
	c = hold()
	first := make(chan result, 1)
	go read(first)
	wait(t, "bob's list asked for again", func() bool { return asked() == 2 })
	listing.Store("5")
	d.heard(context.Background(), bob, omemo_current_list, `<devices xmlns="urn:xmpp:omemo:2"><device id="5"/></devices>`)
	second := make(chan result, 1)
	go read(second)
	time.Sleep(200 * time.Millisecond)
	free(c)
	if r := <-first; r.err != nil || len(r.devices) != 1 || r.devices[0] != 5 {
		t.Errorf("THE POINT: a read the told change overtook answers the newer list: %v %v", r.devices, r.err)
	}
	if r := <-second; r.err != nil || len(r.devices) != 1 || r.devices[0] != 5 {
		t.Errorf("CONTROL: the read asked after the change: %v %v", r.devices, r.err)
	}
	if n := asked(); n != 3 {
		t.Errorf("THE POINT: a read asked after the change asks anew: bob's server asked %d times, want 3", n)
	}
	if kept := d.list_kept(bob, omemo_current); len(kept) != 1 || kept[0] != 5 {
		t.Errorf("THE POINT: the list kept is the newer one: %v", kept)
	}

	// An event that does not carry the list.
	listing.Store("9")
	d.heard(context.Background(), bob, omemo_current_list, "")
	wait(t, "THE POINT: bob's list read again on an event without it", func() bool {
		kept := d.list_kept(bob, omemo_current)
		return len(kept) == 1 && kept[0] == 9
	})

	// A first read under way, nothing kept, when bob's server tells of his
	// list changing without the list: the read answers his server's list as
	// it is after the change, asked once more, neither the nothing kept nor
	// the answer from before the change. The server answers in turn, so the
	// read that the change begins waits behind the first read's answer.
	encryption_running.Wait()
	omemo_database(alice).exec("delete from lists where account=? and person='bob@example.org'", id)
	before := asked()
	listing.Store("12")
	c = hold()
	third := make(chan result, 1)
	go read(third)
	wait(t, "bob's list asked for once more", func() bool { return asked() == before+1 })
	listing.Store("13")
	d.heard(context.Background(), bob, omemo_current_list, "")
	behind := hold()
	close(c)
	time.Sleep(300 * time.Millisecond)
	free(behind)
	if r := <-third; r.err != nil || len(r.devices) != 1 || r.devices[0] != 13 {
		t.Errorf("THE POINT: a read a change without the list overtook, nothing kept, answers %v %v, want bob's server's list after the change", r.devices, r.err)
	}
	encryption_running.Wait()
	if kept := d.list_kept(bob, omemo_current); len(kept) != 1 || kept[0] != 13 {
		t.Errorf("CONTROL: the list kept once both reads answered: %v", kept)
	}

	// An event with no sender is of the account's own list, which lacks this
	// device and is published again with it.
	own := strconv.FormatUint(uint64(d.id), 10)
	d.heard(context.Background(), jid.JID{}, omemo_current_list, `<devices xmlns="urn:xmpp:omemo:2"><device id="88"/></devices>`)
	encryption_running.Wait()
	if published := fake.heard("<publish ", `node="urn:xmpp:omemo:2:devices"`, `id="88"`, `id="`+own+`"`); len(published) != 1 {
		t.Errorf("THE POINT: the account's own list published again with this device: %d", len(published))
	}
	if stray := omemo_database(alice).integer("select count(*) from lists where account=? and person=''", id); stray != 0 {
		t.Errorf("THE POINT: no list kept for nobody: %d", stray)
	}

	// Once the device has taken itself out as the account goes, a change
	// told of does not put it back.
	omemo_withdraw(context.Background(), alice, id)
	d.heard(context.Background(), jid.JID{}, omemo_current_list, `<devices xmlns="urn:xmpp:omemo:2"><device id="99"/></devices>`)
	encryption_running.Wait()
	if published := fake.heard("<publish ", `node="urn:xmpp:omemo:2:devices"`, `id="99"`); len(published) != 0 {
		t.Errorf("THE POINT: a withdrawn device not published again: %v", published)
	}
}

// TestOmemoListsHeeded: a change told of a device list is heeded only for a
// list the account keeps or is reading, its own among them: a stranger's,
// with the list or without it, is neither kept nor read; and the changes
// told without the list while it is read have it read once more after, not
// once each.
func TestOmemoListsHeeded(t *testing.T) {
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	d := omemo_published(t, env.alice, "x1")
	encryption_running.Wait()
	ctx := context.Background()
	// The reads asked of someone's list, which the remote answers only when
	// the test answers for it.
	asked := func(person string) []string {
		return remote.heard("<items ", `to="`+person+`"`, `node="urn:xmpp:omemo:2:devices"`)
	}
	answer := func(read string, device string) {
		xmpp_answered(xmpp_make("iq", `<pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:omemo:2:devices"><item id="current"><devices xmlns="urn:xmpp:omemo:2"><device id="`+device+`"/></devices></item></items></pubsub>`, "type", "result", "id", xml_attribute(read, "id")))
	}

	// A stranger tells alice of their list, with it and without it.
	mallory := jid.MustParse("mallory@remote.test")
	d.heard(ctx, mallory, omemo_current_list, `<devices xmlns="urn:xmpp:omemo:2"><device id="5"/></devices>`)
	for range 20 {
		d.heard(ctx, mallory, omemo_current_list, "")
	}
	time.Sleep(300 * time.Millisecond)
	if kept := omemo_database(env.alice).integer("select count(*) from lists where account='x1' and person='mallory@remote.test'"); kept != 0 {
		t.Errorf("THE POINT: a stranger's list told of was kept: %d", kept)
	}
	if n := len(asked("mallory@remote.test")); n != 0 {
		t.Errorf("THE POINT: a stranger's changes told of had their list read %d times", n)
	}

	// Dave, whose presence alice sees, tells her of his list, which is kept;
	// erin, who sees alice's but not the other way, is passed over as a
	// stranger is.
	a := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(a, &xmpp_item{address: "dave@remote.test", subscription: "to", listed: true})
	xmpp_roster_save(a, &xmpp_item{address: "erin@remote.test", subscription: "from", listed: true})
	dave, erin := jid.MustParse("dave@remote.test"), jid.MustParse("erin@remote.test")
	d.heard(ctx, dave, omemo_current_list, `<devices xmlns="urn:xmpp:omemo:2"><device id="6"/></devices>`)
	d.heard(ctx, erin, omemo_current_list, `<devices xmlns="urn:xmpp:omemo:2"><device id="7"/></devices>`)
	if kept := d.list_kept(dave, omemo_current); len(kept) != 1 || kept[0] != 6 {
		t.Errorf("THE POINT: a contact's list told of was not kept: %v", kept)
	}
	if kept := d.list_kept(erin, omemo_current); kept != nil {
		t.Errorf("THE POINT: the list of a contact whose presence alice does not see was kept: %v", kept)
	}

	// Carol's list, which alice keeps, changes twenty times more while it is
	// read.
	carol := jid.MustParse("carol@remote.test")
	omemo_database(env.alice).exec("insert into lists (account, person, version, devices, fetched) values ('x1', 'carol@remote.test', ?, '[77]', ?)", omemo_current, now())
	d.heard(ctx, carol, omemo_current_list, "")
	wait(t, "carol's list read", func() bool { return len(asked("carol@remote.test")) == 1 })
	for range 20 {
		d.heard(ctx, carol, omemo_current_list, "")
	}
	time.Sleep(300 * time.Millisecond)
	if n := len(asked("carol@remote.test")); n != 1 {
		t.Errorf("THE POINT: changes told while carol's list was read asked beside it: %d reads, want 1", n)
	}
	for _, read := range asked("carol@remote.test") {
		answer(read, "77")
	}
	wait(t, "THE POINT: the changes told meanwhile have carol's list read once more after", func() bool { return len(asked("carol@remote.test")) >= 2 })
	answer(asked("carol@remote.test")[1], "9")
	encryption_running.Wait()
	if n := len(asked("carol@remote.test")); n != 2 {
		t.Errorf("THE POINT: carol's list read %d times, want twice", n)
	}
	if kept := d.list_kept(carol, omemo_current); len(kept) != 1 || kept[0] != 9 {
		t.Errorf("THE POINT: the list kept is the one read after the changes: %v", kept)
	}
}

// TestOmemoListUnpublished: a device whose list its account's server refuses
// is not taken as published, so it is published again when next it is
// wanted.
func TestOmemoListUnpublished(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		id := xml_attribute(text, "id")
		if strings.Contains(text, "<publish ") && (strings.Contains(text, `node="urn:xmpp:omemo:2:devices"`) || strings.Contains(text, `node="eu.siacs.conversations.axolotl.devicelist"`)) {
			return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="cancel"><not-allowed xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	d, err := omemo_device_of(alice, id)
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the list publication refused", func() bool {
		return len(fake.heard("<publish ", `node="eu.siacs.conversations.axolotl.devicelist"`)) > 0
	})
	encryption_running.Wait()
	if d.published.Load() {
		t.Error("THE POINT: a device whose list was refused is not taken as published")
	}
	if err := d.announce(context.Background(), false); err == nil {
		t.Error("THE POINT: the refused list publication reported")
	}
}

// TestOmemoListsStale: a message whose kept lists, fresh enough to be used as
// they are, name only a device the person no longer has reads the lists
// again, and goes encrypted to the device they list now.
func TestOmemoListsStale(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "First", "chat|l1"); sent["encrypted"] != true {
		t.Fatalf("CONTROL: the first message encrypted: %v", sent)
	}
	encryption_running.Wait()
	omemo_database(env.alice).exec("update lists set devices='[999]', fetched=? where account='x1' and person='bob@example.com'", now()-100)
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "Second", "chat|l2"); sent["encrypted"] != true {
		t.Errorf("THE POINT: the message goes encrypted to the device bob lists now: %v", sent)
	}
	if got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|l2" }); got["body"] != "Second" {
		t.Errorf("THE POINT: bob's device reads it: %v", got)
	}
}

// TestOmemoListsUnheard: a hosted account whose user is not in Mochi sends no
// presence, so it is told of no change to the lists it keeps: a kept list,
// though fresh, is read again before a message is sealed. Once the user is in
// Mochi the kept list stands.
func TestOmemoListsUnheard(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "First", "chat|u1"); sent["encrypted"] != true {
		t.Fatalf("CONTROL: the first message encrypted: %v", sent)
	}
	encryption_running.Wait()
	kept := func() {
		omemo_database(env.alice).exec("update lists set devices='[]', fetched=? where account='x1' and person='bob@example.com'", now())
	}
	kept()
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "Second", "chat|u2"); sent["encrypted"] != true {
		t.Errorf("THE POINT: alice's kept lists, which she is told of no change to, read again before the message: %v", sent)
	}
	if got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|u2" }); got["body"] != "Second" {
		t.Errorf("THE POINT: bob's device reads it: %v", got)
	}
	encryption_running.Wait()
	omemo_present(t, env.alice)
	account := &xmpp_account{user: env.alice, id: "x1", address: jid.MustParse("alice@example.com")}
	xmpp_hosted_share(account, false)
	kept()
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "Hidden", "chat|u3"); sent["encrypted"] != true {
		t.Errorf("THE POINT: in Mochi but hiding the account, alice's kept lists read again: %v", sent)
	}
	encryption_running.Wait()
	xmpp_hosted_share(account, true)
	kept()
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "Shown", "chat|u4"); sent["refused"] != "unencrypted" {
		t.Errorf("CONTROL: with alice in Mochi and shown, the fresh list stands: %v", sent)
	}
}

// TestOmemoStickyChosen: a hosted account's correction goes in OMEMO 2's
// envelope, which the other side's device takes it from; a message to a
// conversation that can no longer be encrypted tells the app why it was
// refused, and the user's choice of the clear sends it so.
func TestOmemoStickyChosen(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	if sent := omemo_send(t, env.alice, "x1", "bob@example.com", "Secret", "chat|c1"); sent["encrypted"] != true {
		t.Fatalf("CONTROL: the first message encrypted: %v", sent)
	}
	env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|c1" })
	xmpp_call(t, env.alice, api_account_object_update, sl.Tuple{sl.String("x1"), sl.String("chat|c1"), xmpp_object("conversation", "xmpp:bob@example.com", "content", "Fixed")})
	edit := env.log.find(t, "edit", func(e map[string]any) bool { return e["account"] == "x2" })
	if edit["id"] != "chat|c1" || edit["body"] != "Fixed" || edit["encrypted"] != true {
		t.Errorf("THE POINT: the correction read from the envelope: %v", edit)
	}

	// Alice is in Mochi, so the lists she keeps of bob stand while fresh.
	omemo_present(t, env.alice)
	omemo_database(env.alice).exec("update lists set devices='[]', fetched=? where account='x1' and person='bob@example.com'", now())
	refused, _ := sl_decode(xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), xmpp_object("conversation", "xmpp:bob@example.com", "content", "In the clear?")}, sl.Tuple{sl.String("key"), sl.String("chat|c2")})).(map[string]any)
	if refused["refused"] != "unencrypted" {
		t.Errorf("THE POINT: the app told why the message was refused: %v", refused)
	}
	chosen := sl_encode(map[string]any{"conversation": "xmpp:bob@example.com", "content": "In the clear", "unencrypted": true})
	sent, _ := sl_decode(xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), chosen}, sl.Tuple{sl.String("key"), sl.String("chat|c3")})).(map[string]any)
	if sent["id"] != "chat|c3" || sent["encrypted"] == true {
		t.Errorf("THE POINT: the user's choice of the clear sends it so: %v", sent)
	}
	got := env.log.find(t, "message", func(e map[string]any) bool { return e["account"] == "x2" && e["id"] == "chat|c3" })
	if got["body"] != "In the clear" || got["encrypted"] != false {
		t.Errorf("THE POINT: it went in the clear: %v", got)
	}
}
