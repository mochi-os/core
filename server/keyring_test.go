// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
	sl "go.starlark.net/starlark"
)

// An olm_key is an ed25519 key pair a test signs Matrix key objects with, as
// a device or a cross-signing key would.
type olm_key struct {
	private ed25519.PrivateKey
	public  string
}

func create_olm_key(t *testing.T) *olm_key {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	return &olm_key{private: private, public: base64.RawStdEncoding.EncodeToString(public)}
}

// sign signs a key object as signer by the key's id, answering it signed.
func (k *olm_key) sign(t *testing.T, object map[string]any, signer string, id string) map[string]any {
	t.Helper()
	signed, err := gomatrixserverlib.SignJSON(signer, gomatrixserverlib.KeyID(id), k.private, mustjson(object))
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	json.Unmarshal(signed, &out)
	return out
}

// device_keys is a device's own keys, signed by it.
func (k *olm_key) device_keys(t *testing.T, user string, device string) map[string]any {
	return k.sign(t, map[string]any{"user_id": user, "device_id": device, "algorithms": []any{"m.olm.v1.curve25519-aes-sha2", "m.megolm.v1.aes-sha2"},
		"keys": map[string]any{"curve25519:" + device: "curve" + device, "ed25519:" + device: k.public}}, user, "ed25519:"+device)
}

// signing_key is a cross-signing key object of a purpose.
func (k *olm_key) signing_key(user string, purpose string) map[string]any {
	return map[string]any{"user_id": user, "usage": []any{purpose}, "keys": map[string]any{"ed25519:" + k.public: k.public}}
}

// keys_request sends a request of a device of an account's to the key
// store, answering the status and the body.
func keys_request(t *testing.T, account string, user string, device string, method string, path string, body any) (int, map[string]any) {
	t.Helper()
	var raw json.RawMessage
	if body != nil {
		raw = mustjson(body)
	}
	answer := keyring_request(context.Background(), account, user, device, method, path, raw, false)
	var decoded map[string]any
	json.Unmarshal(mustjson(answer.body), &decoded)
	return answer.status, decoded
}

// keys_sync reads what arrived for a device since a position.
func keys_sync(t *testing.T, user string, device string, since string) map[string]any {
	t.Helper()
	return sl_decode(sl_encode(keyring_sync(user, device, since))).(map[string]any)
}

// TestKeyringDeviceLists: a key sync lists in changed someone a user newly
// shares a room with, whether the user joined their room or they the
// user's, and in left someone the user no longer shares any room with,
// whether they left or the user did, and not while another room is still
// shared; whether they share a room at the sync decides which; a change of
// name is neither; and a claim of keys no one has leaves the user out.
// TestKeyringWritesRefused: the key store's writes that a device's opening
// reaches on goroutines of the server's own answer a refused write instead
// of ending the server: the device made, the device taken back, the change
// recorded and the message queued for the other servers.
func TestKeyringWritesRefused(t *testing.T) {
	create_matrix_test_env(t)
	db := networks_database()
	allow := encryption_refusing(t, db, "devices")
	unpanicked(t, "making a device", func() {
		if _, err := keyring_device("@alice:example.com", "Mochi"); err == nil {
			t.Error("THE POINT: a device the key store refused was answered as made")
		}
	})
	allow()
	for _, table := range []string{"devices", "signatures", "changes"} {
		// A device of its own for each, since a deletion refused part way
		// has taken the device's row with it.
		device := must(keyring_device("@alice:example.com", "Mochi"))
		// A signature of it, for the deletion of its signatures to have one
		// to refuse.
		db.exec("insert into signatures (user, target, signer, id, value) values ('@alice:example.com', ?, '@alice:example.com', 'ed25519:K', 'S')", device)
		allow = encryption_refusing(t, db, table)
		unpanicked(t, "taking a device back with "+table+" refused", func() {
			if err := keyring_delete("@alice:example.com", device); err == nil {
				t.Errorf("THE POINT: a deletion whose %s were refused was answered as done", table)
			}
		})
		allow()
	}
	encryption_refusing(t, db, "outbox")
	unpanicked(t, "queueing a message for another server", func() {
		federation_queue([]string{"other.example"}, "example.com", "message", "{}")
	})
}

// TestKeyringDeleteWhole: a device's deletion is one with the change that
// tells of it: one refused part way leaves the device with all it had and
// tells no one, and the deletion asked again deletes it all and tells of it.
// The signature the device made on the account's master key goes with it, so
// the master key is not served signed by a later device of that id, and the
// servers sharing a room are told the master key changed.
func TestKeyringDeleteWhole(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	matrix_join(t, r, alice, r.room("keys", "invite"))
	user := "@alice:example.com"
	db := networks_database()
	device := must(keyring_device(user, "Phone"))
	key := create_olm_key(t)
	if status, body := keys_request(t, "m1", user, device, "POST", "keys/upload", map[string]any{
		"device_keys":   key.device_keys(t, user, device),
		"one_time_keys": map[string]any{"signed_curve25519:AAAAAQ": key.sign(t, map[string]any{"key": "one"}, user, "ed25519:"+device)},
		"fallback_keys": map[string]any{"signed_curve25519:AAAAAG": key.sign(t, map[string]any{"key": "fallback", "fallback": true}, user, "ed25519:"+device)},
	}); status != 200 {
		t.Fatalf("CONTROL: the device putting up its keys = %d %v", status, body)
	}
	master := create_olm_key(t)
	db.exec("insert into signing (user, purpose, key) values (?, 'master', ?)", user, json_encode(master.signing_key(user, "master")))
	// The device's signature on the master key, and the self-signing key's on
	// the device.
	db.exec("insert into signatures (user, target, signer, id, value) values (?, ?, ?, ?, 'by the device')", user, master.public, user, "ed25519:"+device)
	db.exec("insert into signatures (user, target, signer, id, value) values (?, ?, ?, 'ed25519:SELF', 'on the device')", user, device, user)
	db.exec("insert into messages (user, device, sender, type, content, created) values (?, ?, '@bob:elsewhere.test', 'm.room.encrypted', '{}', ?)", user, device, now())
	held := func() string {
		counts := map[string]int{}
		for _, table := range []string{"devices", "onetime", "fallbacks", "messages"} {
			counts[table] = db.integer("select count(*) from "+table+" where user=? and device=?", user, device)
		}
		counts["signatures"] = db.integer("select count(*) from signatures where user=? and (target=? or (signer=? and id=?))", user, device, user, "ed25519:"+device)
		return fmt.Sprint(counts)
	}
	changes := func() int {
		return db.integer("select count(*) from changes where user=?", user)
	}
	all := held()
	if all != "map[devices:1 fallbacks:1 messages:1 onetime:1 signatures:2]" {
		t.Fatalf("CONTROL: the device holds %s", all)
	}
	told := changes()

	allow := encryption_refusing(t, db, "signatures")
	if err := keyring_delete(user, device); err == nil {
		t.Error("CONTROL: a deletion refused part way was answered as done")
	}
	allow()
	if got := held(); got != all || changes() != told {
		t.Errorf("THE POINT: a deletion refused part way left %s of %s, and told of it %d times", got, all, changes()-told)
	}

	updates := len(r.edus_of("m.signing_key_update"))
	if err := keyring_delete(user, device); err != nil {
		t.Fatal(err)
	}
	if got := held(); got != "map[devices:0 fallbacks:0 messages:0 onetime:0 signatures:0]" {
		t.Errorf("THE POINT: the deletion asked again left %s", got)
	}
	if changes() != told+1 {
		t.Errorf("THE POINT: the deletion asked again was told of %d times, want once", changes()-told)
	}
	if signed := string(keyring_signing_key(user, "master")); strings.Contains(signed, "ed25519:"+device) || !strings.Contains(signed, master.public) {
		t.Errorf("THE POINT: the master key is served as %s", signed)
	}
	wait(t, "THE POINT: the servers sharing a room told the master key changed", func() bool { return len(r.edus_of("m.signing_key_update")) > updates })
}

// TestKeyringDeleteInlineSignature: a client setting up cross-signing may
// upload the master key with its device's signature inside, as mautrix does,
// which is kept with the key. The device's deletion takes that signature
// from the key served too, keeping the key's own, and tells the servers
// sharing a room that the master key changed.
func TestKeyringDeleteInlineSignature(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	matrix_join(t, r, alice, r.room("keys", "invite"))
	user := "@alice:example.com"
	device := must(keyring_device(user, "Phone"))
	key := create_olm_key(t)
	if status, body := keys_request(t, "m1", user, device, "POST", "keys/upload", map[string]any{"device_keys": key.device_keys(t, user, device)}); status != 200 {
		t.Fatalf("CONTROL: the device putting up its keys = %d %v", status, body)
	}
	master := create_olm_key(t)
	signed := key.sign(t, master.signing_key(user, "master"), user, "ed25519:"+device)
	if answer := keyring_signing_upload(user, mustjson(map[string]any{"master_key": signed}), true); answer.status != 200 {
		t.Fatalf("CONTROL: the master key's upload = %d %v", answer.status, answer.body)
	}
	if served := string(keyring_signing_key(user, "master")); !strings.Contains(served, "ed25519:"+device) || !strings.Contains(served, "ed25519:"+master.public) {
		t.Fatalf("CONTROL: the master key is served as %s", served)
	}
	updates := len(r.edus_of("m.signing_key_update"))
	if err := keyring_delete(user, device); err != nil {
		t.Fatal(err)
	}
	served := string(keyring_signing_key(user, "master"))
	if strings.Contains(served, "ed25519:"+device) {
		t.Errorf("THE POINT: the master key is served signed by the deleted device: %s", served)
	}
	if !strings.Contains(served, "ed25519:"+master.public) {
		t.Errorf("THE POINT: the master key lost its own signature: %s", served)
	}
	wait(t, "THE POINT: the servers sharing a room told the master key changed", func() bool { return len(r.edus_of("m.signing_key_update")) > updates })
}

func TestKeyringDeviceLists(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room, second := r.room("devices", "invite"), r.room("second", "invite")
	bob, carol := r.user("bob"), r.user("carol")
	ad := must(keyring_device("@alice:example.com", "Mochi"))
	listed := func(value any, person string) bool {
		list, _ := value.([]any)
		return slices.Contains(list, any(person))
	}
	position := fmt.Sprint(keys_sync(t, "@alice:example.com", ad, "")["next"])
	next := func() map[string]any {
		t.Helper()
		got := keys_sync(t, "@alice:example.com", ad, position)
		position = fmt.Sprint(got["next"])
		return got
	}
	member := func(name string, where string, who string, membership string, content map[string]any) gomatrixserverlib.PDU {
		if content == nil {
			content = map[string]any{}
		}
		content["membership"] = membership
		sender := who
		if membership == "invite" {
			sender = bob
		}
		event := r.event(where, sender, spec.MRoomMember, &who, content)
		r.push(t, name, event)
		return event
	}

	matrix_join(t, r, alice, room)
	if got := next(); !listed(got["changed"], bob) || !listed(got["changed"], "@alice:example.com") {
		t.Errorf("THE POINT: joining a room listed not its members and the joiner, for their other devices: %v", got["changed"])
	}
	matrix_join(t, r, alice, second)
	next()
	for _, where := range []string{room, second} {
		member("carol-invite-"+where, where, carol, "invite", nil)
		member("carol-join-"+where, where, carol, "join", nil)
	}
	if got := next(); !listed(got["changed"], carol) {
		t.Errorf("THE POINT: someone joining the user's room was not listed: %v", got["changed"])
	}
	member("rename", room, bob, "join", map[string]any{"displayname": "Robert"})
	if got := next(); listed(got["changed"], bob) {
		t.Errorf("THE POINT: a change of name was listed as a change of devices: %v", got["changed"])
	}
	member("carol-leave-room", room, carol, "leave", nil)
	if got := next(); listed(got["left"], carol) {
		t.Errorf("THE POINT: someone still sharing another room was listed as left: %v", got["left"])
	}
	member("carol-leave-second", second, carol, "leave", nil)
	if got := next(); !listed(got["left"], carol) || listed(got["changed"], carol) {
		t.Errorf("THE POINT: someone the user no longer shares a room with was not listed as left: changed %v, left %v", got["changed"], got["left"])
	}
	member("carol-back-invite", second, carol, "invite", nil)
	member("carol-back", second, carol, "join", nil)
	member("carol-gone", second, carol, "leave", nil)
	if got := next(); !listed(got["left"], carol) || listed(got["changed"], carol) {
		t.Errorf("THE POINT: joining and leaving between two syncs was not told as the leaving: changed %v, left %v", got["changed"], got["left"])
	}
	member("carol-again-invite", second, carol, "invite", nil)
	member("carol-again", second, carol, "join", nil)
	next()
	member("carol-out", second, carol, "leave", nil)
	member("carol-in-invite", second, carol, "invite", nil)
	member("carol-in", second, carol, "join", nil)
	if got := next(); listed(got["left"], carol) || !listed(got["changed"], carol) {
		t.Errorf("THE POINT: leaving and joining again between two syncs was not told as the joining: changed %v, left %v", got["changed"], got["left"])
	}

	nothing := map[string]any{"one_time_keys": map[string]any{"@alice:example.com": map[string]any{"NODEVICE": "signed_curve25519"}}}
	if status, body := r.call(t, "POST", "/_matrix/federation/v1/user/keys/claim", nothing); status != 200 || body["one_time_keys"].(map[string]any)["@alice:example.com"] != nil {
		t.Errorf("THE POINT: another server's claim of keys alice has none of answered her: %d %v", status, body)
	}
	if answer := keyring_claim(t.Context(), "@alice:example.com", mustjson(nothing)); answer.status != 200 || answer.body.(map[string]any)["one_time_keys"].(map[string]any)["@alice:example.com"] != nil {
		t.Errorf("THE POINT: a claim here of keys alice has none of answered her: %d %v", answer.status, answer.body)
	}

	thread := linked_thread(alice)
	for _, where := range []string{room, second} {
		if _, err := api_account_room_leave(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.String(where)}, nil); err != nil {
			t.Fatal(err)
		}
		got := next()
		if where == room && listed(got["left"], bob) {
			t.Errorf("THE POINT: leaving one of two rooms shared with bob listed him as left: %v", got["left"])
		}
		if where == second && !listed(got["left"], bob) {
			t.Errorf("THE POINT: leaving the last room shared with bob did not list him as left: changed %v, left %v", got["changed"], got["left"])
		}
	}
}

// keys_hosted_pair is alice's and root's hosted Matrix accounts here, in a
// room together, with a device each.
func keys_hosted_pair(t *testing.T) (alice *User, root *User, ad string, rd string, room string) {
	alice, _ = create_matrix_test_env(t)
	root = user_by_uid("u-root")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'root', 'u-root', 'handle', 1)")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m2', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "root", "domain": "example.com"}))
	actor_register(root, "m2", "matrix", "example.com", "root")
	fn := sl.NewBuiltin("test", nil)
	thread, rooted := linked_thread(alice), linked_thread(root)
	made := decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), sl.NewList([]sl.Value{sl.String("@root:example.com")})}, nil))
	room = made["conversation"].(string)
	decoded(t)(api_account_room_join(rooted, fn, sl.Tuple{sl.String("m2"), sl.String(room)}, nil))
	ad = must(keyring_device("@alice:example.com", "Mochi"))
	rd = must(keyring_device("@root:example.com", "Mochi"))
	return
}

// TestKeyringDevices: a device of a hosted Matrix account, named as made,
// uploads its keys, signed by itself and never changed, and its one-time and fallback
// keys; another account's device in a room with it learns it changed, reads
// its keys with its name, and claims its one-time keys until only the
// fallback key is left; what one device sends another waits for it, once,
// until it says it has it; the device's keys go with it.
func TestKeyringDevices(t *testing.T) {
	_, _, ad, rd, _ := keys_hosted_pair(t)
	if name := keyring_name("@alice:example.com", ad); name != "Mochi" {
		t.Errorf("the device's name = %q", name)
	}
	root_position := fmt.Sprint(keys_sync(t, "@root:example.com", rd, "")["next"])

	device := create_olm_key(t)
	if status, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{"device_keys": device.device_keys(t, "@root:example.com", ad)}); status != 400 {
		t.Errorf("THE POINT: keys for another user taken: %d %v", status, body)
	}
	// Signed by the device itself, under alice's name, yet naming root.
	naming := device.sign(t, map[string]any{"user_id": "@root:example.com", "device_id": ad, "algorithms": []any{"m.olm.v1.curve25519-aes-sha2"},
		"keys": map[string]any{"curve25519:" + ad: "curve" + ad, "ed25519:" + ad: device.public}}, "@alice:example.com", "ed25519:"+ad)
	if status, _ := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{"device_keys": naming}); status != 400 {
		t.Errorf("THE POINT: keys signed by the device but naming another user taken: %d", status)
	}
	forged := device.device_keys(t, "@alice:example.com", ad)
	forged["algorithms"] = []any{"m.olm.v1.curve25519-aes-sha2"}
	if status, _ := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{"device_keys": forged}); status != 400 {
		t.Errorf("THE POINT: keys whose signature does not check taken: %d", status)
	}
	onetime := map[string]any{}
	for _, id := range []string{"AAAAAQ", "AAAAAg"} {
		onetime["signed_curve25519:"+id] = device.sign(t, map[string]any{"key": "otk" + id}, "@alice:example.com", "ed25519:"+ad)
	}
	status, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{
		"device_keys":   device.device_keys(t, "@alice:example.com", ad),
		"one_time_keys": onetime,
		"fallback_keys": map[string]any{"signed_curve25519:AAAAAw": device.sign(t, map[string]any{"key": "fallback", "fallback": true}, "@alice:example.com", "ed25519:"+ad)},
	})
	if status != 200 || fmt.Sprint(body["one_time_key_counts"]) != "map[signed_curve25519:2]" {
		t.Fatalf("THE POINT: the upload: %d %v", status, body)
	}
	changed := create_olm_key(t)
	if status, _ := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{"device_keys": changed.device_keys(t, "@alice:example.com", ad)}); status != 400 {
		t.Errorf("THE POINT: a device's keys changed: %d", status)
	}

	synced := keys_sync(t, "@root:example.com", rd, root_position)
	if fmt.Sprint(synced["changed"]) != "[@alice:example.com]" {
		t.Errorf("THE POINT: the room told alice's device changed: %v", synced["changed"])
	}
	status, body = keys_request(t, "m2", "@root:example.com", rd, "POST", "keys/query", map[string]any{"device_keys": map[string]any{"@alice:example.com": []any{}}})
	keys, _ := body["device_keys"].(map[string]any)["@alice:example.com"].(map[string]any)[ad].(map[string]any)
	if status != 200 || keys["user_id"] != "@alice:example.com" || keys["unsigned"].(map[string]any)["device_display_name"] != "Mochi" {
		t.Fatalf("THE POINT: alice's keys read: %d %v", status, body)
	}
	delete(keys, "unsigned")
	if !keyring_verify(mustjson(keys), "@alice:example.com", "ed25519:"+ad, device.public) {
		t.Error("THE POINT: the keys read no longer carry the device's signature")
	}

	claim := map[string]any{"one_time_keys": map[string]any{"@alice:example.com": map[string]any{ad: "signed_curve25519"}}}
	var claimed []string
	for range 4 {
		_, body := keys_request(t, "m2", "@root:example.com", rd, "POST", "keys/claim", claim)
		got, _ := body["one_time_keys"].(map[string]any)["@alice:example.com"].(map[string]any)[ad].(map[string]any)
		for id := range got {
			claimed = append(claimed, id)
		}
	}
	if strings.Join(claimed, " ") != "signed_curve25519:AAAAAQ signed_curve25519:AAAAAg signed_curve25519:AAAAAw signed_curve25519:AAAAAw" {
		t.Errorf("THE POINT: the one-time keys once each, then the fallback key: %v", claimed)
	}
	position := fmt.Sprint(keys_sync(t, "@alice:example.com", ad, "")["next"])
	if counted := keys_sync(t, "@alice:example.com", ad, position); fmt.Sprint(counted["counts"]) != "map[signed_curve25519:0]" || fmt.Sprint(counted["fallback"]) != "[]" {
		t.Errorf("the device's counts: %v %v", counted["counts"], counted["fallback"])
	}

	message := map[string]any{"messages": map[string]any{"@alice:example.com": map[string]any{ad: map[string]any{"algorithm": "m.olm.v1.curve25519-aes-sha2", "ciphertext": "c1"}}}}
	for range 2 {
		if status, _ := keys_request(t, "m2", "@root:example.com", rd, "PUT", "sendToDevice/m.room.encrypted/t1", message); status != 200 {
			t.Fatalf("send = %d", status)
		}
	}
	got := keys_sync(t, "@alice:example.com", ad, position)
	events, _ := got["events"].([]any)
	if len(events) != 1 || events[0].(map[string]any)["sender"] != "@root:example.com" || events[0].(map[string]any)["type"] != "m.room.encrypted" {
		t.Fatalf("THE POINT: what root sent alice's device, once: %v", events)
	}
	if again := keys_sync(t, "@alice:example.com", ad, position)["events"].([]any); len(again) != 1 {
		t.Errorf("what the device has not said it has is given again: %v", again)
	}
	if after := keys_sync(t, "@alice:example.com", ad, fmt.Sprint(got["next"]))["events"].([]any); len(after) != 0 {
		t.Errorf("THE POINT: what the device said it has is let go: %v", after)
	}
	if kept, _ := networks_database().exists("select 1 from messages where user=? and device=?", "@alice:example.com", ad); kept {
		t.Error("THE POINT: what the device said it has is still kept")
	}

	must(keyring_delete("@alice:example.com", ad))
	if keyring_known("@alice:example.com", ad) {
		t.Error("THE POINT: the device outlived its holder")
	}
	if _, body := keys_request(t, "m2", "@root:example.com", rd, "POST", "keys/query", map[string]any{"device_keys": map[string]any{"@alice:example.com": []any{}}}); len(body["device_keys"].(map[string]any)["@alice:example.com"].(map[string]any)) != 0 {
		t.Errorf("the deleted device's keys are still read: %v", body)
	}
}

// TestKeyringClaimedOnce: claims of one device's one-time keys made at once
// are each given a key of their own, which the device accepts once; and the
// algorithm claimed is matched as written, a key of another algorithm whose
// name the claim's underscore would match never given.
func TestKeyringClaimedOnce(t *testing.T) {
	_, _, ad, rd, _ := keys_hosted_pair(t)
	device := create_olm_key(t)
	onetime := map[string]any{}
	for i := range 200 {
		id := fmt.Sprintf("AAAA%03d", i)
		onetime["signed_curve25519:"+id] = device.sign(t, map[string]any{"key": "otk" + id}, "@alice:example.com", "ed25519:"+ad)
	}
	// Ordered before the others, so a wildcard would take it first.
	onetime["signedXcurve25519:AAAAAA"] = device.sign(t, map[string]any{"key": "other"}, "@alice:example.com", "ed25519:"+ad)
	if status, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{"device_keys": device.device_keys(t, "@alice:example.com", ad), "one_time_keys": onetime}); status != 200 {
		t.Fatalf("the upload: %d %v", status, body)
	}
	claim := map[string]any{"one_time_keys": map[string]any{"@alice:example.com": map[string]any{ad: "signed_curve25519"}}}
	var lock sync.Mutex
	var claimed []string
	var group sync.WaitGroup
	for range 200 {
		group.Go(func() {
			_, body := keys_request(t, "m2", "@root:example.com", rd, "POST", "keys/claim", claim)
			got, _ := body["one_time_keys"].(map[string]any)["@alice:example.com"].(map[string]any)[ad].(map[string]any)
			lock.Lock()
			defer lock.Unlock()
			for id := range got {
				claimed = append(claimed, id)
			}
		})
	}
	group.Wait()
	slices.Sort(claimed)
	if distinct := slices.Compact(slices.Clone(claimed)); len(claimed) != 200 || len(distinct) != 200 {
		t.Errorf("THE POINT: each claim given a key of its own: %d claimed, %d distinct", len(claimed), len(distinct))
	}
	for _, id := range claimed {
		if !strings.HasPrefix(id, "signed_curve25519:") {
			t.Errorf("THE POINT: a key of another algorithm given: %s", id)
		}
	}
}

// TestKeyringSigning: the account's cross-signing keys are kept, a
// self-signing key only where the master key signs it; the self-signing
// key's signature on a device of the account's is read with the device's
// keys, a forged one refused; a signature of the user-signing key on someone
// else's master key is shown to the signer alone; and the room is told the
// keys changed.
func TestKeyringSigning(t *testing.T) {
	_, _, ad, rd, _ := keys_hosted_pair(t)
	device := create_olm_key(t)
	keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{"device_keys": device.device_keys(t, "@alice:example.com", ad)})
	position := fmt.Sprint(keys_sync(t, "@root:example.com", rd, "")["next"])

	master, self, users := create_olm_key(t), create_olm_key(t), create_olm_key(t)
	unsigned := map[string]any{"master_key": master.signing_key("@alice:example.com", "master"), "self_signing_key": self.signing_key("@alice:example.com", "self_signing")}
	if status, _ := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/device_signing/upload", unsigned); status != 400 {
		t.Errorf("THE POINT: a self-signing key the master key did not sign taken: %d", status)
	}
	upload := map[string]any{
		"master_key":       master.signing_key("@alice:example.com", "master"),
		"self_signing_key": master.sign(t, self.signing_key("@alice:example.com", "self_signing"), "@alice:example.com", "ed25519:"+master.public),
		"user_signing_key": master.sign(t, users.signing_key("@alice:example.com", "user_signing"), "@alice:example.com", "ed25519:"+master.public),
	}
	if status, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/device_signing/upload", upload); status != 200 {
		t.Fatalf("the cross-signing keys: %d %v", status, body)
	}
	synced := keys_sync(t, "@root:example.com", rd, position)
	if changed := synced["changed"]; fmt.Sprint(changed) != "[@alice:example.com]" {
		t.Errorf("THE POINT: the room told alice's keys changed: %v", changed)
	}
	position = fmt.Sprint(synced["next"])

	stored := keyring_devices("@alice:example.com", []string{ad})[ad]
	var object map[string]any
	json.Unmarshal(stored, &object)
	delete(object, "unsigned")
	forged := create_olm_key(t).sign(t, object, "@alice:example.com", "ed25519:"+self.public)
	if _, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/signatures/upload", map[string]any{"@alice:example.com": map[string]any{ad: forged}}); len(body["failures"].(map[string]any)) == 0 {
		t.Errorf("THE POINT: a forged signature taken: %v", body)
	}
	signed := self.sign(t, object, "@alice:example.com", "ed25519:"+self.public)
	if _, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/signatures/upload", map[string]any{"@alice:example.com": map[string]any{ad: signed}}); len(body["failures"].(map[string]any)) != 0 {
		t.Fatalf("the self-signing key's signature: %v", body)
	}
	if changed := keys_sync(t, "@root:example.com", rd, position)["changed"]; fmt.Sprint(changed) != "[@alice:example.com]" {
		t.Errorf("THE POINT: the room told alice's device was signed: %v", changed)
	}
	_, body := keys_request(t, "m2", "@root:example.com", rd, "POST", "keys/query", map[string]any{"device_keys": map[string]any{"@alice:example.com": []any{}}})
	read := body["device_keys"].(map[string]any)["@alice:example.com"].(map[string]any)[ad].(map[string]any)
	if read["signatures"].(map[string]any)["@alice:example.com"].(map[string]any)["ed25519:"+self.public] == nil {
		t.Errorf("THE POINT: the device read with the self-signing key's signature: %v", read)
	}
	if body["master_keys"].(map[string]any)["@alice:example.com"] == nil || body["self_signing_keys"].(map[string]any)["@alice:example.com"] == nil {
		t.Errorf("alice's cross-signing keys read: %v", body)
	}
	if len(body["user_signing_keys"].(map[string]any)) != 0 {
		t.Errorf("THE POINT: alice's user-signing key shown to root: %v", body["user_signing_keys"])
	}

	// Alice's user-signing key signs root's master key: alice sees it, root
	// does not.
	rootmaster := create_olm_key(t)
	keys_request(t, "m2", "@root:example.com", rd, "POST", "keys/device_signing/upload", map[string]any{"master_key": rootmaster.signing_key("@root:example.com", "master")})
	theirs := users.sign(t, rootmaster.signing_key("@root:example.com", "master"), "@alice:example.com", "ed25519:"+users.public)
	waiting, done := clients_waiter("@alice:example.com")
	defer done()
	if _, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/signatures/upload", map[string]any{"@root:example.com": map[string]any{rootmaster.public: theirs}}); len(body["failures"].(map[string]any)) != 0 {
		t.Fatalf("the user-signing signature: %v", body)
	}
	select {
	case <-waiting:
	default:
		t.Error("THE POINT: alice's signature of root's key woke none of her syncs, which show it")
	}
	_, seen := keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/query", map[string]any{"device_keys": map[string]any{"@root:example.com": []any{}}})
	if !strings.Contains(string(mustjson(seen["master_keys"])), users.public) {
		t.Errorf("THE POINT: the signer sees their signature: %v", seen["master_keys"])
	}
	_, unseen := keys_request(t, "m2", "@root:example.com", rd, "POST", "keys/query", map[string]any{"device_keys": map[string]any{"@root:example.com": []any{}}})
	if strings.Contains(string(mustjson(unseen["master_keys"])), users.public) {
		t.Errorf("THE POINT: someone else's signature shown to root: %v", unseen["master_keys"])
	}
}

// TestKeyringBackup: a backup version is made and read; room keys go into
// the current version only, a better copy replacing a worse; they are read
// back whole, by room and by session; the account's data is kept and read,
// another user's refused; and a path outside the device's requests is
// refused.
func TestKeyringBackup(t *testing.T) {
	_, _, ad, rd, room := keys_hosted_pair(t)
	auth := map[string]any{"public_key": "pk1"}
	status, body := keys_request(t, "m1", "@alice:example.com", ad, "POST", "room_keys/version", map[string]any{"algorithm": "m.megolm_backup.v1.curve25519-aes-sha2", "auth_data": auth})
	if status != 200 || body["version"] != "1" {
		t.Fatalf("THE POINT: the backup made: %d %v", status, body)
	}
	if _, body := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/version", nil); body["version"] != "1" || body["algorithm"] != "m.megolm_backup.v1.curve25519-aes-sha2" || fmt.Sprint(body["auth_data"]) != "map[public_key:pk1]" {
		t.Errorf("the backup read: %v", body)
	}
	key := func(first int, data string) map[string]any {
		return map[string]any{"first_message_index": first, "forwarded_count": 0, "is_verified": false, "session_data": map[string]any{"ciphertext": data}}
	}
	put := map[string]any{"rooms": map[string]any{room: map[string]any{"sessions": map[string]any{"s1": key(3, "late")}}}}
	if status, body := keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys?version=2", put); status != 403 || body["errcode"] != "M_WRONG_ROOM_KEYS_VERSION" || body["current_version"] != "1" {
		t.Errorf("THE POINT: keys for a version not current taken: %d %v", status, body)
	}
	if status, body := keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys?version=1", put); status != 200 || fmt.Sprint(body["count"]) != "1" {
		t.Fatalf("THE POINT: the room key backed up: %d %v", status, body)
	}
	keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys?version=1", map[string]any{"rooms": map[string]any{room: map[string]any{"sessions": map[string]any{"s1": key(0, "early")}}}})
	keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys?version=1", map[string]any{"rooms": map[string]any{room: map[string]any{"sessions": map[string]any{"s1": key(5, "later")}}}})
	_, whole := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/keys?version=1", nil)
	if !strings.Contains(string(mustjson(whole)), "early") || strings.Contains(string(mustjson(whole)), "later") {
		t.Errorf("THE POINT: the better copy kept: %v", whole)
	}
	// Of two copies from the same index, the one forwarded fewer times.
	forwarded := func(count int, data string) map[string]any {
		return map[string]any{"first_message_index": 0, "forwarded_count": count, "is_verified": false, "session_data": map[string]any{"ciphertext": data}}
	}
	for _, copy := range []map[string]any{forwarded(2, "relayed"), forwarded(0, "direct"), forwarded(3, "relayed again")} {
		keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys?version=1", map[string]any{"rooms": map[string]any{room: map[string]any{"sessions": map[string]any{"s2": copy}}}})
	}
	if _, two := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/keys/"+room+"/s2?version=1", nil); !strings.Contains(string(mustjson(two)), "direct") {
		t.Errorf("THE POINT: the copy forwarded fewest times kept: %v", two)
	}
	if _, one := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/keys/"+room+"/s1?version=1", nil); !strings.Contains(string(mustjson(one)), "early") {
		t.Errorf("a session read alone: %v", one)
	}
	// One room's sessions put by the room's path, its sessions the body.
	if status, body := keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys/"+room+"?version=1", map[string]any{"sessions": map[string]any{"s3": key(0, "by room"), "s4": key(0, "by room too")}}); status != 200 || fmt.Sprint(body["count"]) != "4" {
		t.Errorf("THE POINT: a room's sessions put by its path: %d %v", status, body)
	}
	if _, three := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/keys/"+room+"/s3?version=1", nil); !strings.Contains(string(mustjson(three)), "by room") {
		t.Errorf("THE POINT: a session put by its room's path read back: %v", three)
	}
	// A body shaped for another path names no session, and is refused.
	if status, body := keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys/"+room+"?version=1", map[string]any{"rooms": map[string]any{room: map[string]any{"sessions": map[string]any{"s5": key(0, "lost")}}}}); status != 400 || body["errcode"] != "M_BAD_JSON" {
		t.Errorf("THE POINT: a put that names no session answered: %d %v", status, body)
	}
	other := "!other:example.com"
	keys_request(t, "m1", "@alice:example.com", ad, "PUT", "room_keys/keys?version=1", map[string]any{"rooms": map[string]any{other: map[string]any{"sessions": map[string]any{"s6": key(0, "elsewhere")}}}})
	// A delete takes what its path names, and answers what remains.
	remaining := func(path string, want string) {
		t.Helper()
		if status, body := keys_request(t, "m1", "@alice:example.com", ad, "DELETE", path, nil); status != 200 || fmt.Sprint(body["count"]) != want {
			t.Errorf("THE POINT: %s left %v of the backup's keys, want %s: %d", path, body["count"], want, status)
		}
	}
	remaining("room_keys/keys/"+room+"/s3?version=1", "4")
	if status, _ := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/keys/"+room+"/s3?version=1", nil); status != 404 {
		t.Errorf("the session deleted is still read: %d", status)
	}
	if _, four := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/keys/"+room+"/s4?version=1", nil); !strings.Contains(string(mustjson(four)), "by room too") {
		t.Errorf("THE POINT: the room's other session deleted with one: %v", four)
	}
	remaining("room_keys/keys/"+room+"?version=1", "1")
	if _, kept := keys_request(t, "m1", "@alice:example.com", ad, "GET", "room_keys/keys/"+other+"/s6?version=1", nil); !strings.Contains(string(mustjson(kept)), "elsewhere") {
		t.Errorf("THE POINT: another room's session deleted with a room: %v", kept)
	}
	remaining("room_keys/keys?version=1", "0")

	data := map[string]any{"key": "default"}
	if status, _ := keys_request(t, "m1", "@alice:example.com", ad, "PUT", "user/@alice:example.com/account_data/m.secret_storage.default_key", data); status != 200 {
		t.Errorf("the account's data kept: %d", status)
	}
	if _, read := keys_request(t, "m1", "@alice:example.com", ad, "GET", "user/@alice:example.com/account_data/m.secret_storage.default_key", nil); read["key"] != "default" {
		t.Errorf("THE POINT: the account's data read: %v", read)
	}
	if _, read := keys_request(t, "m1", "@alice:example.com", ad, "GET", "user/%40alice%3Aexample.com/account_data/m.secret_storage.default_key", nil); read["key"] != "default" {
		t.Errorf("THE POINT: read by the address escaped, as a device writes the path: %v", read)
	}
	// A secret storage key's id may hold a slash, escaped in the path.
	keys_request(t, "m1", "@alice:example.com", ad, "PUT", "user/@alice:example.com/account_data/m.secret_storage.key.ab%2Fcd", map[string]any{"key": "slashed"})
	if _, read := keys_request(t, "m1", "@alice:example.com", ad, "GET", "user/@alice:example.com/account_data/m.secret_storage.key.ab%2Fcd", nil); read["key"] != "slashed" {
		t.Errorf("THE POINT: a type with an escaped slash kept and read: %v", read)
	}
	// A `|` beside the escaped slash makes Go rebuild the path, unescaping it.
	keys_request(t, "m1", "@alice:example.com", ad, "PUT", "user/@alice:example.com/account_data/m.secret_storage.key.a|b%2Fcd", map[string]any{"key": "piped"})
	if _, read := keys_request(t, "m1", "@alice:example.com", ad, "GET", "user/@alice:example.com/account_data/m.secret_storage.key.a|b%2Fcd", nil); read["key"] != "piped" {
		t.Errorf("THE POINT: a type with | beside an escaped slash kept and read: %v", read)
	}
	refused := func(account string, user string, device string, path string, want int) {
		t.Helper()
		if status, _ := keys_request(t, account, user, device, "GET", path, nil); status != want {
			t.Errorf("THE POINT: %s answered %d, not %d", path, status, want)
		}
	}
	refused("m2", "@root:example.com", rd, "user/@alice:example.com/account_data/m.secret_storage.default_key", 403)
	refused("m2", "@root:example.com", rd, "user/%40alice%3Aexample.com/account_data/m.secret_storage.default_key", 403)
	refused("m1", "@alice:example.com", ad, "rooms/"+room+"/messages", 404)
	refused("m1", "@alice:example.com", ad, "account/whoami", 404)
	refused("m1", "@alice:example.com", "NOBODY", "keys/query", 401)
	refused("m1", "@alice:example.com", rd, "keys/query", 401)
}

// TestKeyringFederation: another server reads the keys of a device here and
// claims its one-time key, both as kept and still signed, and reads the
// account's device list; it is told when the device's keys come; what its
// users send a device here waits for it, not what it says another server's
// users sent; a change it tells of reaches the device; and keys of its users
// are read from it, of its own users only.
func TestKeyringFederation(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("talk", "invite")
	matrix_join(t, r, alice, room)
	ad := must(keyring_device("@alice:example.com", "Mochi"))
	position := fmt.Sprint(keys_sync(t, "@alice:example.com", ad, "")["next"])
	device := create_olm_key(t)
	keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/upload", map[string]any{
		"device_keys":   device.device_keys(t, "@alice:example.com", ad),
		"one_time_keys": map[string]any{"signed_curve25519:AAAAAQ": device.sign(t, map[string]any{"key": "otk1"}, "@alice:example.com", "ed25519:"+ad)},
	})
	wait(t, "THE POINT: the remote told of alice's device", func() bool { return len(r.edus_of("m.device_list_update")) > 0 })
	update := r.edus_of("m.device_list_update")[0]
	if !strings.Contains(string(update.Content), ad) || !strings.Contains(string(update.Content), "@alice:example.com") {
		t.Errorf("the update: %s", update.Content)
	}

	status, body := r.call(t, "POST", "/_matrix/federation/v1/user/keys/query", map[string]any{"device_keys": map[string]any{"@alice:example.com": []any{}, "@carol:elsewhere.test": []any{}}})
	keys, _ := body["device_keys"].(map[string]any)["@alice:example.com"].(map[string]any)[ad].(map[string]any)
	if status != 200 || keys == nil {
		t.Fatalf("THE POINT: the remote read alice's keys: %d %v", status, body)
	}
	delete(keys, "unsigned")
	if !keyring_verify(mustjson(keys), "@alice:example.com", "ed25519:"+ad, device.public) {
		t.Error("THE POINT: the keys the remote read are not signed as uploaded")
	}
	if _, others := body["device_keys"].(map[string]any)["@carol:elsewhere.test"]; others {
		t.Error("another server's user answered for")
	}
	status, body = r.call(t, "POST", "/_matrix/federation/v1/user/keys/claim", map[string]any{"one_time_keys": map[string]any{"@alice:example.com": map[string]any{ad: "signed_curve25519"}}})
	if status != 200 || !strings.Contains(string(mustjson(body)), "otk1") {
		t.Errorf("THE POINT: the remote claimed the one-time key: %d %v", status, body)
	}
	status, body = r.call(t, "GET", "/_matrix/federation/v1/user/devices/@alice:example.com", nil)
	if devices, _ := body["devices"].([]any); status != 200 || len(devices) != 1 || devices[0].(map[string]any)["device_id"] != ad || as_int64(body["stream_id"]) == 0 {
		t.Errorf("THE POINT: the device list read: %d %v", status, body)
	}

	r.signal(t, "e1", matrix_edu("m.direct_to_device", map[string]any{"sender": r.user("bob"), "type": "m.room.encrypted", "message_id": "m1", "messages": map[string]any{"@alice:example.com": map[string]any{ad: map[string]any{"ciphertext": "from bob"}}}}))
	r.signal(t, "e2", matrix_edu("m.direct_to_device", map[string]any{"sender": "@mallory:elsewhere.test", "type": "m.room.encrypted", "message_id": "m2", "messages": map[string]any{"@alice:example.com": map[string]any{ad: map[string]any{"ciphertext": "forged"}}}}))
	r.signal(t, "e3", matrix_edu("m.device_list_update", map[string]any{"user_id": r.user("bob"), "device_id": "BOBDEV", "stream_id": 1, "prev_id": []any{}}))
	got := keys_sync(t, "@alice:example.com", ad, position)
	events, _ := got["events"].([]any)
	if len(events) != 1 || events[0].(map[string]any)["sender"] != r.user("bob") {
		t.Errorf("THE POINT: what bob sent alice's device, and only that: %v", events)
	}
	if !strings.Contains(fmt.Sprint(got["changed"]), r.user("bob")) {
		t.Errorf("THE POINT: bob's device change reached alice's device: %v", got["changed"])
	}
	// Nothing bob sends a device here once the owner blocks him.
	if err := server_blocked_add(r.user("bob"), "", ""); err != nil {
		t.Fatal(err)
	}
	r.signal(t, "e4", matrix_edu("m.direct_to_device", map[string]any{"sender": r.user("bob"), "type": "m.room.encrypted", "message_id": "m4", "messages": map[string]any{"@alice:example.com": map[string]any{ad: map[string]any{"ciphertext": "from blocked bob"}}}}))
	if events, _ := keys_sync(t, "@alice:example.com", ad, fmt.Sprint(got["next"]))["events"].([]any); len(events) != 0 {
		t.Errorf("THE POINT: a blocked person's message reached alice's device: %v", events)
	}
	networks_database().exec("delete from blocked")

	r.lock.Lock()
	r.keys = map[string]any{"device_keys": map[string]any{r.user("bob"): map[string]any{"BOBDEV": map[string]any{"user_id": r.user("bob"), "device_id": "BOBDEV", "keys": map[string]any{"ed25519:BOBDEV": "bobkey"}}}, "@carol:elsewhere.test": map[string]any{"C": map[string]any{}}}}
	r.lock.Unlock()
	_, body = keys_request(t, "m1", "@alice:example.com", ad, "POST", "keys/query", map[string]any{"device_keys": map[string]any{r.user("bob"): []any{}}})
	if !strings.Contains(string(mustjson(body["device_keys"])), "bobkey") || strings.Contains(string(mustjson(body["device_keys"])), "carol") {
		t.Errorf("THE POINT: bob's keys read from his server, his only: %v", body)
	}

	message := map[string]any{"messages": map[string]any{r.user("bob"): map[string]any{"BOBDEV": map[string]any{"ciphertext": "to bob"}}}}
	keys_request(t, "m1", "@alice:example.com", ad, "PUT", "sendToDevice/m.room.encrypted/t9", message)
	wait(t, "THE POINT: what alice's device sent bob reached his server", func() bool {
		for _, edu := range r.edus_of("m.direct_to_device") {
			if strings.Contains(string(edu.Content), "to bob") {
				return true
			}
		}
		return false
	})
}

// TestKeyringRemoteQueryBatched: the keys of many users of another server are
// asked for keyring_query_batch users at a time, each answer read to the
// bound on devices' keys, and what the server answered is kept where it did
// not answer for some.
func TestKeyringRemoteQueryBatched(t *testing.T) {
	create_matrix_test_env(t)
	const server = "keys.example"
	var lock sync.Mutex
	var asked []int
	remote := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		var query struct {
			Keys map[string][]string `json:"device_keys"`
		}
		json.NewDecoder(req.Body).Decode(&query)
		lock.Lock()
		asked = append(asked, len(query.Keys))
		lock.Unlock()
		if _, found := query.Keys["@u150:"+server]; found {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		// Twenty devices each, as many accounts have, so a hundred users'
		// answer is over a megabyte.
		devices := map[string]any{}
		for person := range query.Keys {
			mine := map[string]any{}
			for d := range 20 {
				device := fmt.Sprintf("DEVICE%02d", d)
				mine[device] = map[string]any{"user_id": person, "device_id": device, "algorithms": []string{"m.olm.v1.curve25519-aes-sha2"}, "keys": map[string]any{"ed25519:" + device: strings.Repeat("k", 43), "curve25519:" + device: strings.Repeat("c", 43)}, "signatures": map[string]any{person: map[string]any{"ed25519:" + device: strings.Repeat("s", 86)}}, "unsigned": map[string]any{"device_display_name": strings.Repeat("n", 300)}}
			}
			devices[person] = mine
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"device_keys": devices})
	}))
	t.Cleanup(remote.Close)
	federation_targets.put(server, federation_target{address: fake_host(remote), tls: server, host: server}, time.Hour)
	wanted := map[string][]string{}
	for i := range 250 {
		wanted[fmt.Sprintf("@u%03d:%s", i, server)] = nil
	}
	answer, err := keyring_remote_query(t.Context(), "@alice:example.com", server, wanted)
	if err == nil {
		t.Error("CONTROL: the batch the server did not answer was not failed")
	}
	if len(answer.Devices) != 150 || answer.Devices["@u000:"+server] == nil || answer.Devices["@u249:"+server] == nil || answer.Devices["@u150:"+server] != nil {
		t.Errorf("THE POINT: the server's answers for %d users kept, want the 150 of the batches it answered (%v)", len(answer.Devices), err)
	}
	lock.Lock()
	defer lock.Unlock()
	if len(asked) != 3 || slices.Max(asked) > keyring_query_batch {
		t.Errorf("THE POINT: the 250 users were asked for in queries of %v users", asked)
	}
}
