// Mochi server: Tests for did:plc identities
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"net/http"
	"testing"

	"github.com/bluesky-social/indigo/atproto/atcrypto"
	"github.com/bluesky-social/indigo/atproto/atdata"
	sl "go.starlark.net/starlark"
)

// plc_test_arrived makes b1's identity as an account that moved here holds it:
// a rotation key of the user's own above the server's, a second alias, and a
// labeller's service and key. It answers the user's key.
func plc_test_arrived(t *testing.T, alice *User, did string) string {
	t.Helper()
	own, _ := atcrypto.GeneratePrivateKeyP256()
	public, _ := own.PublicKey()
	server := keypair_get(alice, "b1", key_rotation).Public
	if err := plc_update(context.Background(), alice, "b1", did, func(op map[string]any) {
		op["rotationKeys"] = []any{public.DIDKey(), server}
		op["alsoKnownAs"] = append(op["alsoKnownAs"].([]any), "at://alice.example")
		op["verificationMethods"].(map[string]any)["atproto_label"] = public.DIDKey()
		op["services"].(map[string]any)["atproto_labeler"] = map[string]any{"type": "AtprotoLabeler", "endpoint": "https://labels.example"}
	}); err != nil {
		t.Fatal(err)
	}
	return public.DIDKey()
}

// TestPlcUpdateKeepsTheOperation: a change to an identity alters only what it
// means to. A replaced signing key leaves every rotation key, alias, service
// and other verification method the identity lists, whoever wrote them; a
// recovery key goes just above the server's own, the user's own key staying
// first, and the next takes the place of the one kept.
func TestPlcUpdateKeepsTheOperation(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	own := plc_test_arrived(t, alice, did)
	server := keypair_get(alice, "b1", key_rotation).Public
	before := plc.last(did)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)

	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	after := plc.last(did)
	for _, field := range []string{"rotationKeys", "alsoKnownAs", "services"} {
		if json_encode(after[field]) != json_encode(before[field]) {
			t.Errorf("THE POINT: replacing the signing key changed %s from %s to %s", field, json_encode(before[field]), json_encode(after[field]))
		}
	}
	methods, _ := after["verificationMethods"].(map[string]any)
	if methods["atproto"] != keypair_get(alice, "b1", key_signing).Public || methods["atproto_label"] != own || len(methods) != 2 {
		t.Errorf("THE POINT: verificationMethods after the replacement = %v", methods)
	}

	recovery := func() string {
		t.Helper()
		made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
		if err != nil {
			t.Fatal(err)
		}
		return sl_decode_map(made)["public"].(string)
	}
	first := recovery()
	if keys := object_strings(plc.last(did)["rotationKeys"]); json_encode(keys) != json_encode([]string{own, first, server}) {
		t.Errorf("THE POINT: rotationKeys after a recovery key = %v, want the user's own, the recovery key and the server's", keys)
	}
	second := recovery()
	if keys := object_strings(plc.last(did)["rotationKeys"]); json_encode(keys) != json_encode([]string{own, second, server}) {
		t.Errorf("THE POINT: rotationKeys after another recovery key = %v, want it in the place of %s", keys, first)
	}
	if plc.refused != 0 {
		t.Errorf("the directory refused %d operations", plc.refused)
	}
}

// TestPlcRecoveryPlaced: the new recovery key takes the kept one's place
// wherever it stands, goes just above the server's key where none is kept or
// the kept one is no longer listed, and first where the server's is not there.
func TestPlcRecoveryPlaced(t *testing.T) {
	for _, c := range []struct {
		name string
		keys []string
		kept string
		want []string
	}{
		{"kept", []string{"old", "server"}, "old", []string{"new", "server"}},
		{"kept below", []string{"own", "server", "old"}, "old", []string{"own", "server", "new"}},
		{"none kept", []string{"own", "server"}, "", []string{"own", "new", "server"}},
		{"kept gone", []string{"own", "server"}, "old", []string{"own", "new", "server"}},
		{"no server", []string{"own"}, "", []string{"new", "own"}},
	} {
		if got := object_strings(plc_recovery(c.keys, c.kept, "new", "server")); json_encode(got) != json_encode(c.want) {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
}

// TestPlcUpdateRefusesAnIdentityHeldElsewhere: an identity that no longer
// names the account's server is not rewritten from here: neither a replaced
// signing key nor a recovery key reaches it, and the key the account has is
// kept.
func TestPlcUpdateRefusesAnIdentityHeldElsewhere(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	if err := plc_update(ctx, alice, "b1", did, func(op map[string]any) {
		op["services"] = map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": "https://other.example"}}
	}); err != nil {
		t.Fatal(err)
	}
	moved := plc.last(did)
	signing := keypair_get(alice, "b1", key_signing).Public
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)

	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); !refused(err, "errors.key_not_announced", "no longer names this server") {
		t.Errorf("THE POINT: a key replaced on an identity moved away: %v", err)
	}
	if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); !refused(err, "errors.recovery_not_listed", "no longer names this server") {
		t.Errorf("THE POINT: a recovery key made for an identity moved away: %v", err)
	}
	if last := plc.last(did); last["sig"] != moved["sig"] {
		t.Errorf("THE POINT: the identity at its new home was rewritten: %v", last)
	}
	if keypair_get(alice, "b1", key_signing).Public != signing || keypair_get(alice, "b1", key_recovery) != nil {
		t.Error("the account's keys changed")
	}
}

// TestPlcLastCached: the last operation is read from the directory once for
// many readers, again once this server sends an operation for the identity,
// and always afresh where it must be; a cache of one directory does not answer
// for another.
func TestPlcLastCached(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	reads := func() int {
		plc.lock.Lock()
		defer plc.lock.Unlock()
		return plc.reads
	}
	start := reads()
	for range 3 {
		if _, _, err := plc_last(ctx, did); err != nil {
			t.Fatal(err)
		}
	}
	if n := reads() - start; n != 1 {
		t.Errorf("THE POINT: three reads of the last operation asked the directory %d times, want once", n)
	}
	op, _, _ := plc_last(ctx, did)
	op["type"] = "changed by a reader"
	if again, _, _ := plc_last(ctx, did); again["type"] != "plc_operation" {
		t.Error("a reader's change reached the next reader")
	}
	start = reads()
	if _, _, err := plc_fresh(ctx, did); err != nil || reads()-start != 1 {
		t.Errorf("THE POINT: a fresh read was answered from the cache (%d reads, %v)", reads()-start, err)
	}

	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if _, err := api_account_key_replace(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	last, _, err := plc_last(ctx, did)
	if err != nil {
		t.Fatal(err)
	}
	if methods, _ := last["verificationMethods"].(map[string]any); methods["atproto"] != keypair_get(alice, "b1", key_signing).Public {
		t.Errorf("THE POINT: after an operation was sent the cache still answers the one before: %v", methods)
	}

	start = reads()
	bluesky_plc = plc_refusing(t, plc).URL
	if _, _, err := plc_last(ctx, did); err != nil || reads()-start != 1 {
		t.Errorf("another directory was answered from this one's cache (%d reads, %v)", reads()-start, err)
	}
}

// plc_test_due makes every kept operation due now.
func plc_test_due() {
	networks_database().exec("update operations set next=0")
}

// plc_test_kept counts the kept operations.
func plc_test_kept() int {
	return networks_database().integer("select count(*) from operations")
}

// TestAtprotoRemoveKeepsTheTombstone: an account removed while the directory
// cannot take the tombstone - it refuses changes for a while, or cannot be
// read at all - goes at once with its keys, and the tombstone signed before
// they went is sent once the directory answers, chained to the last operation
// it took from this server where it could not be read.
func TestAtprotoRemoveKeepsTheTombstone(t *testing.T) {
	for _, c := range []struct {
		name string
		down func(f *plc_fake)
		up   func(f *plc_fake)
	}{
		{"refusing changes", func(f *plc_fake) { f.down = true }, func(f *plc_fake) { f.down = false }},
		{"unreadable", func(f *plc_fake) { f.unreadable = true }, func(f *plc_fake) { f.unreadable = false }},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, plc := create_atproto_test_env(t)
			ctx := context.Background()
			if err := atproto_account_create(ctx, alice, "b1"); err != nil {
				t.Fatal(err)
			}
			did := atproto_did(account_hosted_get(alice, "b1"))
			thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
			plc.set(c.down)
			if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
				t.Fatal(err)
			}
			if keypair_get(alice, "b1", key_rotation) != nil {
				t.Error("the account's keys outlived it")
			}
			if last := plc.last(did); last["type"] == "plc_tombstone" {
				t.Fatal("the directory took a tombstone it was refusing")
			}
			if plc_test_kept() != 1 {
				t.Fatalf("THE POINT: %d tombstones kept for the directory, want 1", plc_test_kept())
			}

			plc_test_due()
			plc_resend(ctx)
			if plc_test_kept() != 1 || networks_database().integer("select attempts from operations") != 1 {
				t.Error("a tombstone the directory still could not take was not kept for later")
			}
			plc.set(c.up)
			plc_test_due()
			plc_resend(ctx)
			if last := plc.last(did); last["type"] != "plc_tombstone" {
				t.Errorf("THE POINT: once the directory answered, the identity's last operation is %v", last["type"])
			}
			if plc_test_kept() != 0 || networks_database().integer("select count(*) from heads") != 0 {
				t.Error("the tombstone or the head outlived the identity")
			}
			if plc.refused != 0 {
				t.Errorf("the directory refused %d operations", plc.refused)
			}
		})
	}
}

// TestAtprotoRemoveOwesTheTombstone: an account this server holds no head
// for, removed while the directory cannot be read, goes at once, but its
// rotation key is kept under the identity until the tombstone, chained to the
// identity's last operation once that can be read, has gone; then the key
// goes too.
func TestAtprotoRemoveOwesTheTombstone(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	rotation := keypair_get(alice, "b1", key_rotation)
	// An account from before the heads were kept.
	plc_head_forget(did)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(alice, "b1") != nil || keypair_get(alice, "b1", key_rotation) != nil {
		t.Error("the account or its keys outlived it")
	}
	if kept := keypair_get(alice, did, key_rotation); kept == nil || kept.Public != rotation.Public {
		t.Fatal("THE POINT: the rotation key went before the tombstone it is owed for")
	}
	if plc_test_kept() != 1 {
		t.Fatalf("THE POINT: %d tombstones owed, want 1", plc_test_kept())
	}

	plc_test_due()
	plc_resend(ctx)
	if plc_test_kept() != 1 || keypair_get(alice, did, key_rotation) == nil {
		t.Error("an owed tombstone the directory still could not take was not kept for later, with its key")
	}
	last := plc.last(did)
	previous, _ := plc_cid(last)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	plc_test_due()
	plc_resend(ctx)
	ended := plc.last(did)
	if ended["type"] != "plc_tombstone" || ended["prev"] != previous {
		t.Errorf("THE POINT: once the directory could be read, the identity's last operation is %v", ended)
	}
	if plc_test_kept() != 0 || keypair_get(alice, did, key_rotation) != nil {
		t.Error("the owed tombstone or its key outlived the identity")
	}
	if plc.refused != 0 {
		t.Errorf("the directory refused %d operations", plc.refused)
	}
}

// TestPlcGarbledLogUnsettled: a log the directory answers that cannot be
// read says no more than a directory not reached: a tombstone - signed as
// the account goes, kept from before, or owed - is kept for later rather than
// dropped, and sent once the log can be read.
func TestPlcGarbledLogUnsettled(t *testing.T) {
	for _, c := range []struct {
		name   string
		before func(f *plc_fake)
		forget bool
	}{
		{"signed as the account goes", nil, false},
		{"kept from before", func(f *plc_fake) { f.unreadable = true }, false},
		{"owed", func(f *plc_fake) { f.unreadable = true }, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			alice, plc := create_atproto_test_env(t)
			ctx := context.Background()
			if err := atproto_account_create(ctx, alice, "b1"); err != nil {
				t.Fatal(err)
			}
			did := atproto_did(account_hosted_get(alice, "b1"))
			if c.forget {
				plc_head_forget(did)
			}
			thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
			garbled := func(f *plc_fake) { f.garbled = true }
			if c.before != nil {
				plc.set(c.before)
			} else {
				plc.set(garbled)
			}
			if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
				t.Fatal(err)
			}
			plc.set(func(f *plc_fake) { f.unreadable = false })
			plc.set(garbled)
			if plc_test_kept() != 1 {
				t.Fatalf("THE POINT: %d tombstones kept for the directory, want 1", plc_test_kept())
			}
			plc_test_due()
			plc_resend(ctx)
			if plc_test_kept() != 1 || (c.forget && keypair_get(alice, did, key_rotation) == nil) {
				t.Errorf("THE POINT: a tombstone tried while the log could not be read was dropped (%d kept)", plc_test_kept())
			}
			plc.set(func(f *plc_fake) { f.garbled = false })
			plc_test_due()
			plc_resend(ctx)
			if last := plc.last(did); last["type"] != "plc_tombstone" || plc_test_kept() != 0 {
				t.Errorf("once the log could be read, the identity's last operation is %v, %d kept", last["type"], plc_test_kept())
			}
		})
	}
}

// TestPlcGarbledLogRestoreWaits: a move of a restored account tried while the
// directory answers a log that cannot be read is tried again later, the
// account still waiting, not given up.
func TestPlcGarbledLogRestoreWaits(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_waiting(t, alice, plc, did)
	plc.set(func(f *plc_fake) { f.garbled = true })
	plc_test_due()
	plc_resend(context.Background())
	plc.set(func(f *plc_fake) { f.garbled = false })
	if row := account_hosted_get(alice, "b1"); row == nil || !atproto_restoring(row) || plc_test_kept() != 1 {
		t.Fatalf("THE POINT: a move tried while the log could not be read gave the account up: %v, %d kept", row, plc_test_kept())
	}
	plc_test_due()
	plc_resend(context.Background())
	if row := account_hosted_get(alice, "b1"); row == nil || atproto_restoring(row) {
		t.Errorf("once the log could be read, the account = %v", row)
	}
}

// TestAtprotoKeptTombstoneFollowsTheIdentity: a kept tombstone is checked
// against the identity before it goes: once the user has changed the identity
// with their recovery key, the tombstone no longer follows its last operation
// and is dropped unsent.
func TestAtprotoKeptTombstoneFollowsTheIdentity(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	made, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	private, _ := hex.DecodeString(sl_decode_map(made)["private"].(string))
	plc.set(func(f *plc_fake) { f.down = true })
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.down = false })
	if plc_test_kept() != 1 {
		t.Fatalf("%d tombstones kept", plc_test_kept())
	}

	// The user takes the identity elsewhere with the key they hold.
	last := plc.last(did)
	previous, _ := plc_cid(last)
	op := map[string]any{"type": "plc_operation", "prev": previous, "rotationKeys": last["rotationKeys"], "verificationMethods": last["verificationMethods"], "alsoKnownAs": last["alsoKnownAs"], "services": map[string]any{"atproto_pds": map[string]any{"type": "AtprotoPersonalDataServer", "endpoint": "https://other.example"}}}
	data, _ := atdata.MarshalCBOR(op)
	key, err := atcrypto.ParsePrivateBytesP256(private)
	if err != nil {
		t.Fatal(err)
	}
	signature, err := key.HashAndSign(data)
	if err != nil {
		t.Fatal(err)
	}
	op["sig"] = base64.RawURLEncoding.EncodeToString(signature)
	response, err := http.Post(plc.server.URL+"/"+did, "application/json", bytes.NewReader([]byte(json_encode(op))))
	if err != nil || response.StatusCode != 200 {
		t.Fatalf("the user's own move: %v %v", response, err)
	}
	response.Body.Close()

	plc_test_due()
	plc_resend(ctx)
	if last := plc.last(did); last["sig"] != op["sig"] {
		t.Errorf("THE POINT: the identity the user moved was changed after: %v", last)
	}
	if plc.refused != 0 {
		t.Errorf("THE POINT: a tombstone that no longer follows the identity was sent (%d refused)", plc.refused)
	}
	if plc_test_kept() != 0 {
		t.Error("the stale tombstone was kept")
	}
}

// TestAtprotoCreateAnswerLost: an account whose identity the directory took
// but answered as failed is undone, and the identity is ended once the
// directory answers; one it never took is dropped from the queue unsent.
func TestAtprotoCreateAnswerLost(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	db := db_user(alice, "user")
	db.exec("delete from accounts where id='b1'")
	keypairs_delete(db, "b1")
	networks_database().exec("delete from actors where id='b1'")
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	add := func() error {
		_, err := api_account_add(thread, fn, sl.Tuple{sl.String("bluesky")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}})
		return err
	}

	plc.set(func(f *plc_fake) { f.lossy = true })
	if err := add(); !refused(err, "errors.directory_refused", "") {
		t.Fatalf("an account whose identity's answer was lost: %v", err)
	}
	if len(accounts_hosted(alice, "bluesky")) != 0 {
		t.Error("the account was kept")
	}
	plc.lock.Lock()
	var did string
	for logged := range plc.logs {
		did = logged
	}
	plc.lock.Unlock()
	if did == "" || plc_test_kept() != 1 {
		t.Fatalf("THE POINT: the identity the directory took (%q) has %d tombstones kept", did, plc_test_kept())
	}
	plc.set(func(f *plc_fake) { f.lossy = false })
	plc_test_due()
	plc_resend(ctx)
	if last := plc.last(did); last["type"] != "plc_tombstone" {
		t.Errorf("THE POINT: the abandoned identity's last operation is %v", last["type"])
	}

	plc.set(func(f *plc_fake) { f.down = true })
	if err := add(); !refused(err, "errors.directory_refused", "") {
		t.Fatalf("an account the directory refused: %v", err)
	}
	plc.set(func(f *plc_fake) { f.down = false })
	if plc_test_kept() != 1 {
		t.Fatalf("%d tombstones kept for an identity the directory may have", plc_test_kept())
	}
	plc_test_due()
	plc_resend(ctx)
	if plc_test_kept() != 0 || plc.refused != 0 {
		t.Errorf("THE POINT: a tombstone for an identity the directory never had: %d kept, %d refused", plc_test_kept(), plc.refused)
	}
}
