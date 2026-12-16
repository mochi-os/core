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
	"os"
	"path/filepath"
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

// plc_test_owing has alice's b1 removed while the directory cannot be read and
// this server knows no head for it, so its tombstone is owed: the key in her
// own database, none of it in the server's.
func plc_test_owing(t *testing.T) (*User, *plc_fake, string) {
	t.Helper()
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	plc_head_forget(did)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	plc.set(func(f *plc_fake) { f.unreadable = true })
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if plc_test_kept() != 1 || keypair_get(alice, did, key_rotation) == nil || plc_test_private(did) != "" {
		t.Fatalf("CONTROL: %d tombstones owed, want one, its key in the user's own database", plc_test_kept())
	}
	return alice, plc, did
}

// plc_test_private is the private key a kept operation of an identity holds,
// or empty.
func plc_test_private(did string) string {
	row, _ := networks_database().row("select json_extract(operation, '$.private') as private from operations where did=?", did)
	return row_string(row, "private")
}

// plc_test_ended sends what is due and checks the identity is tombstoned and
// nothing of it is left in the server's networks database.
func plc_test_ended(t *testing.T, plc *plc_fake, did string, name string) {
	t.Helper()
	previous, _ := plc_cid(plc.last(did))
	plc_test_resend()
	if ended := plc.last(did); ended["type"] != "plc_tombstone" || ended["prev"] != previous {
		t.Errorf("THE POINT: %s, once the directory could be read, the identity's last operation is %v", name, ended["type"])
	}
	if n := networks_database().integer("select count(*) from operations where did=?", did); n != 0 || plc_head(did) != "" {
		t.Errorf("THE POINT: %s, %d operations and the head %q outlived the identity", name, n, plc_head(did))
	}
	if plc.refused != 0 {
		t.Errorf("%s, the directory refused %d operations", name, plc.refused)
	}
}

// TestAtprotoOwedTombstoneOutlivesUser: a tombstone owed for an account whose
// user is deleted before the directory can be read is sent once it can, with
// the key kept in the tombstone itself from the deletion until then; it goes
// unsent where the directory no longer has the identity. Either way nothing of
// it, or of the user, is left.
func TestAtprotoOwedTombstoneOutlivesUser(t *testing.T) {
	// The rest of what a purge clears.
	purge := func(t *testing.T, alice *User) {
		t.Helper()
		db_create()
		if _, err := user_delete(alice.UID); err != nil {
			t.Fatal(err)
		}
		removed_absent(t, alice.UID, "CONTROL: the user was not deleted")
	}
	waits := func(t *testing.T, did string) {
		t.Helper()
		plc_test_resend()
		if plc_test_kept() != 1 || plc_test_private(did) == "" {
			t.Fatalf("THE POINT: %d tombstones wait for the directory with their key, want 1", plc_test_kept())
		}
	}
	t.Run("removed and then deleted", func(t *testing.T) {
		alice, plc, did := plc_test_owing(t)
		purge(t, alice)
		waits(t, did)
		plc.set(func(f *plc_fake) { f.unreadable = false })
		plc_test_ended(t, plc, did, "the user deleted")
		removed_absent(t, alice.UID, "sending the tombstone")
	})
	t.Run("deleted with the account", func(t *testing.T) {
		alice, plc := create_atproto_test_env(t)
		if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
			t.Fatal(err)
		}
		did := atproto_did(account_hosted_get(alice, "b1"))
		plc_head_forget(did)
		plc.set(func(f *plc_fake) { f.unreadable = true })
		purge(t, alice)
		waits(t, did)
		plc.set(func(f *plc_fake) { f.unreadable = false })
		plc_test_ended(t, plc, did, "the user deleted with the account")
		removed_absent(t, alice.UID, "sending the tombstone")
	})
	t.Run("suspended and then deleted", func(t *testing.T) {
		alice, plc, did := plc_test_owing(t)
		user_suspend(alice.UID)
		purge(t, alice)
		waits(t, did)
		plc.set(func(f *plc_fake) { f.unreadable = false })
		plc_test_ended(t, plc, did, "the user suspended and deleted")
	})
	t.Run("identity gone", func(t *testing.T) {
		alice, plc, did := plc_test_owing(t)
		purge(t, alice)
		waits(t, did)
		plc.set(func(f *plc_fake) { f.unreadable, f.logs = false, map[string][]map[string]any{} })
		plc_test_resend()
		if plc_test_kept() != 0 {
			t.Error("THE POINT: the tombstone of an identity the directory does not have, or its key, was kept")
		}
	})
}

// TestPlcOwedAfterList: a tombstone owed with no endpoint is sent where the
// identity's last operation is among those it was owed after, read as the
// list plc_owe keeps; one whose after is a single content id, a form no
// release kept, is owed after none, and dropped unsent.
func TestPlcOwedAfterList(t *testing.T) {
	for _, listed := range []bool{true, false} {
		t.Run(map[bool]string{true: "a list", false: "a single content id"}[listed], func(t *testing.T) {
			alice, _, plc := create_appview_test_env(t)
			did := atproto_did(account_hosted_get(alice, "b1"))
			_, previous, _, _, err := plc_read(context.Background(), did)
			if err != nil || previous == "" {
				t.Fatalf("the identity's last operation not read: %v", err)
			}
			if err := plc_owe(alice, "b1", did, keypair_get(alice, "b1", key_rotation).Public, "", []string{previous}); err != nil {
				t.Fatal(err)
			}
			if !listed {
				networks_database().exec("update operations set operation=json_set(operation, '$.after', ?) where did=?", previous, did)
			}
			plc_test_resend()
			ended := plc.last(did)["type"] == "plc_tombstone"
			if plc_test_kept() != 0 {
				t.Errorf("CONTROL: the owed tombstone was kept: %d", plc_test_kept())
			}
			if listed && !ended {
				t.Errorf("CONTROL: the tombstone owed after the identity's last operation was not sent: %v", plc.last(did))
			}
			if !listed && ended {
				t.Error("THE POINT: a tombstone owed after a single content id, not a list, ended the identity")
			}
		})
	}
}

// TestAtprotoOwedTombstoneDeletionRefused: a deletion that cannot keep the key
// of a tombstone the user owes ends before the key goes, to be tried again.
func TestAtprotoOwedTombstoneDeletionRefused(t *testing.T) {
	alice, plc, did := plc_test_owing(t)
	db_create()
	networks := networks_database()
	networks.exec("create trigger operations_refused before update on operations begin select raise(abort, 'refused for the test'); end")
	_, err := user_delete(alice.UID)
	networks.exec("drop trigger operations_refused")
	if err == nil || user_by_uid(alice.UID) == nil || keypair_get(alice, did, key_rotation) == nil {
		t.Fatalf("THE POINT: the user was deleted though the key of a tombstone they owe could not be kept: %v", err)
	}
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	plc_test_ended(t, plc, did, "the deletion tried again")
}

// TestAtprotoOwedTombstoneInherited: only an owed tombstone takes its key with
// it, not another operation of the user's, whatever else is kept, and a
// deletion that ends after the key was kept leaves no copy of it behind once
// the tombstone is sent.
func TestAtprotoOwedTombstoneInherited(t *testing.T) {
	alice, plc, did := plc_test_owing(t)
	networks_database().exec("insert into operations (did, operation, rotation, endpoint, next, created) values ('did:plc:malformed', 'not json', '', '', 0, 1)")
	other := "did:plc:otherotherotherotherothe"
	rotation := keypair_get(alice, did, key_rotation)
	db_user_brief(alice, "user").exec("insert into keys (account, kind, algorithm, public, private, created) values (?, ?, ?, ?, ?, 1)", other, key_rotation, rotation.Algorithm, rotation.Public, rotation.Private)
	if err := plc_keep(alice.UID, "b1", other, map[string]any{"type": "plc_key"}, rotation.Public, ""); err != nil {
		t.Fatal(err)
	}
	// A signed tombstone kept for an account of hers names her too, and
	// needs no key.
	signed := "did:plc:signedsignedsignedsignedsi"
	db_user_brief(alice, "user").exec("insert into keys (account, kind, algorithm, public, private, created) values (?, ?, ?, ?, ?, 1)", signed, key_rotation, rotation.Algorithm, rotation.Public, rotation.Private)
	if err := plc_keep(alice.UID, "b2", signed, map[string]any{"type": "plc_tombstone", "prev": "bafyprevious", "sig": "signed"}, rotation.Public, ""); err != nil {
		t.Fatal(err)
	}
	if err := plc_inherit(alice.UID); err != nil {
		t.Fatal(err)
	}
	if plc_test_private(did) != rotation.Private {
		t.Error("CONTROL: the owed tombstone did not take its key")
	}
	if plc_test_private(other) != "" || plc_test_private(signed) != "" {
		t.Error("THE POINT: an operation that is no owed tombstone took a key")
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	plc_test_ended(t, plc, did, "the key taken")
	if keypair_get(alice, did, key_rotation) != nil {
		t.Error("THE POINT: the user's copy of the key outlived the tombstone")
	}
}

// TestAtprotoOwedTombstoneSuspended: a tombstone owed by a user suspended
// meanwhile is sent once the directory can be read.
func TestAtprotoOwedTombstoneSuspended(t *testing.T) {
	alice, plc, did := plc_test_owing(t)
	user_suspend(alice.UID)
	plc_test_resend()
	if plc_test_kept() != 1 {
		t.Fatal("THE POINT: the tombstone a suspended user owes was dropped")
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	plc_test_ended(t, plc, did, "the user suspended")
	if keypair_get(alice, did, key_rotation) != nil {
		t.Error("the owed key outlived the tombstone")
	}
}

// plc_test_key makes one of an account's keys unreadable, as a row whose read
// fails is, or readable again.
func plc_test_key(user *User, account string, kind string, readable bool) {
	created := any("unread")
	if readable {
		created = 1
	}
	db_user_brief(user, "user").exec("update keys set created=? where account=? and kind=?", created, account, kind)
}

// TestUserDeletedSuspendedBluesky: deleting a suspended user ends their
// Bluesky identity, as deleting any user does.
func TestUserDeletedSuspendedBluesky(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	user_suspend(alice.UID)
	if user_by_uid(alice.UID) != nil {
		t.Fatal("CONTROL: the user is not suspended")
	}
	db_create()
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" {
		t.Errorf("THE POINT: a suspended user's identity was left naming this server: %v", kind)
	}
	if n := networks_database().integer("select count(*) from identities where did=?", did); n != 0 || restore_test_deleted(t, did) != 1 {
		t.Errorf("THE POINT: the deleted user's account is still registered (%d), or the relays were told %d times", n, restore_test_deleted(t, did))
	}
}

// TestUserDeletedRestoring: deleting the placeholder of a restore that did not
// finish ends none of the accounts it brought, which are still the old
// server's: a Bluesky identity is not tombstoned nor its account said deleted
// on the stream, and a fediverse account's followers are sent no Delete. Only
// this server's own rows of them go.
func TestUserDeletedRestoring(t *testing.T) {
	t.Run("bluesky", func(t *testing.T) {
		alice, plc := create_atproto_test_env(t)
		if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
			t.Fatal(err)
		}
		did := atproto_did(account_hosted_get(alice, "b1"))
		db_open("db/users.db").exec("update users set status='pending-restore' where uid=?", alice.UID)
		db_create()
		if _, err := user_delete(alice.UID); err != nil {
			t.Fatal(err)
		}
		if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" {
			t.Error("THE POINT: a restoring placeholder's deletion tombstoned the identity the old server serves")
		}
		if n := restore_test_deleted(t, did); n != 0 {
			t.Errorf("THE POINT: the relays were told the account is deleted %d times", n)
		}
		if n := networks_database().integer("select count(*) from operations where did=?", did); n != 0 {
			t.Errorf("THE POINT: %d operations kept to end the identity later", n)
		}
	})
	t.Run("fediverse", func(t *testing.T) {
		alice, _ := create_activitypub_test_env(t)
		box := create_inbox(t, alice)
		db_user(alice, "user").exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, ?, 1)", box.server.URL+"/u/bob/inbox", box.server.URL+"/inbox")
		networks_database().exec("insert into pictrs (file, user, token, type, created) values ('hers.png', ?, 't', 'image/png', 1)", alice.UID)
		db_open("db/users.db").exec("update users set status='pending-restore' where uid=?", alice.UID)
		db_create()
		if _, err := user_delete(alice.UID); err != nil {
			t.Fatal(err)
		}
		if rows := delivery_rows(t); len(rows) != 0 {
			t.Errorf("THE POINT: the old server's followers are sent %v on deleting a restoring placeholder", rows)
		}
		if n := networks_database().integer("select count(*) from pictrs where user=?", alice.UID); n != 0 {
			t.Errorf("THE POINT: %d of this server's own files of the placeholder kept", n)
		}
	})
}

// plc_test_ordered gives alice's b1, made here, and f1, a fediverse actor here,
// that order among her accounts, and answers b1's identifier.
func plc_test_ordered(t *testing.T, alice *User) string {
	t.Helper()
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	db := db_user_brief(alice, "user")
	db.exec("update accounts set created=1 where id='b1'")
	db.exec("update accounts set created=2 where id='f1'")
	actor_register(alice, "f1", "fediverse", "example.com", "alice")
	db_create()
	return atproto_did(account_hosted_get(alice, "b1"))
}

// TestUserDeletedKeyUnread: deleting a user one of whose hosted accounts' keys
// cannot be read is refused before any account is ended - those before it
// are not told they are gone either - to be tried again; once the key reads,
// the deletion ends each.
func TestUserDeletedKeyUnread(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	did := plc_test_ordered(t, alice)
	plc_test_key(alice, "f1", key_signing, false)
	if _, err := user_delete(alice.UID); err == nil {
		t.Fatal("THE POINT: the user was deleted with an account's key unread")
	}
	if kind, _ := plc.last(did)["type"].(string); kind == "plc_tombstone" || restore_test_deleted(t, did) != 0 || account_hosted_get(alice, "b1") == nil {
		t.Errorf("THE POINT: the account before the one whose key could not be read was ended: %v, %d events", kind, restore_test_deleted(t, did))
	}
	if a := actor_get("f1"); a == nil || a.Deleted != 0 {
		t.Errorf("THE POINT: the account whose key could not be read was marked gone: %v", a)
	}
	plc_test_key(alice, "f1", key_signing, true)
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" || restore_test_deleted(t, did) != 1 {
		t.Errorf("CONTROL: once the key read, the deletion left the identity %v, %d events", kind, restore_test_deleted(t, did))
	}
}

// TestUserDeletedResumes: a deletion refused part way, by an account whose
// followers cannot be read, has already taken the accounts it ended before it
// from the user's database, so the deletion tried again does not end them a
// second time.
func TestUserDeletedResumes(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	did := plc_test_ordered(t, alice)
	db_user_brief(alice, "user").exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', 'https://remote.example/u/bob/inbox', '', 1)")
	follows_test_unreadable(t, alice, "followers", true)
	if _, err := user_delete(alice.UID); err == nil {
		t.Fatal("CONTROL: the deletion went through with the followers unread")
	}
	if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" || restore_test_deleted(t, did) != 1 {
		t.Fatalf("CONTROL: the account before the one refused was not ended: %v", kind)
	}
	if account_hosted_get(alice, "b1") != nil || keypair_get(alice, "b1", key_rotation) != nil {
		t.Error("THE POINT: the account ended was kept in the user's database")
	}
	follows_test_unreadable(t, alice, "followers", false)
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if n := restore_test_deleted(t, did); n != 1 {
		t.Errorf("THE POINT: the account ended before the refusal was ended again: told %d times", n)
	}
}

// TestAtprotoOweKeyRefused: a removal whose tombstone is owed, and whose
// rotation key cannot be moved under the identity for it, is refused in the
// user's language and leaves the account whole, rather than going with the
// key the tombstone needs; tried again once the key moves, it goes, and the
// tombstone is sent once the directory reads.
func TestAtprotoOweKeyRefused(t *testing.T) {
	alice, plc := create_atproto_test_env(t)
	if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	plc_head_forget(did)
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	db := db_user_brief(alice, "user")
	db.exec("create trigger keys_refused before update on keys begin select raise(abort, 'refused for the test'); end")
	plc.set(func(f *plc_fake) { f.unreadable = true })
	_, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil)
	db.exec("drop trigger keys_refused")
	if !restore_test_refused(err, "errors.account_unreadable", http.StatusInternalServerError) {
		t.Errorf("THE POINT: the removal whose key could not be kept = %v", err)
	}
	if account_hosted_get(alice, "b1") == nil || keypair_get(alice, "b1", key_rotation) == nil || restore_test_deleted(t, did) != 0 {
		t.Error("THE POINT: the account, or its key, went, or the stream was told, though the key could not be kept")
	}
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	if account_hosted_get(alice, "b1") != nil || keypair_get(alice, did, key_rotation) == nil || plc_test_kept() != 1 {
		t.Fatal("CONTROL: tried again, the account did not go with its tombstone owed")
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	plc_test_ended(t, plc, did, "the removal tried again")
}

// TestUserHeld: user_held answers for a suspended user, as user_by_uid does
// not, and for no one else it would not.
func TestUserHeld(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	user_suspend(alice.UID)
	if u := user_held(alice.UID); u == nil || u.UID != alice.UID || u.Identity == nil || user_by_uid(alice.UID) != nil {
		t.Errorf("THE POINT: the suspended user held = %v", u)
	}
	if user_held("") != nil || user_held("u-nobody") != nil {
		t.Error("someone who is no user is held")
	}
	db_open("db/users.db").exec("delete from entities where user=?", alice.UID)
	if user_held(alice.UID) != nil {
		t.Error("a user with no identity is held")
	}
}

// TestPlcSuspendedKept: a kept operation of a suspended user's account - a
// pending key - waits for them to be back, and is tried again then; one whose
// user is gone is done with.
func TestPlcSuspendedKept(t *testing.T) {
	back := func(alice *User) {
		db_open("db/users.db").exec("update users set suspended=0 where uid=?", alice.UID)
	}
	gone := func(t *testing.T, kind string) {
		t.Helper()
		if err := plc_keep("u-gone", "b1", "did:plc:gonegonegonegonegonegone", map[string]any{"type": kind}, "", ""); err != nil {
			t.Fatal(err)
		}
		plc_test_resend()
		if n := networks_database().integer("select count(*) from operations where did='did:plc:gonegonegonegonegonegone'"); n != 0 {
			t.Error("CONTROL: an operation of a user gone was kept")
		}
	}
	t.Run("pending key", func(t *testing.T) {
		alice, plc := create_atproto_test_env(t)
		if err := atproto_account_create(context.Background(), alice, "b1"); err != nil {
			t.Fatal(err)
		}
		pending := atproto_test_pending(t, alice, plc)
		user_suspend(alice.UID)
		plc_test_resend()
		if plc_test_kept() != 1 {
			t.Fatal("THE POINT: the pending key of a suspended user's account was dropped")
		}
		back(alice)
		plc_test_resend()
		if keypair_get(alice, "b1", key_signing).Public != pending.Public || plc_test_kept() != 0 {
			t.Error("THE POINT: the user back, the pending key was not settled")
		}
		gone(t, "plc_key")
	})
}

// TestPlcKeyUnread: what would be given up for want of a key is kept while the
// key cannot be read, and goes on once it can.
func TestPlcKeyUnread(t *testing.T) {
	ctx := context.Background()
	fn := sl.NewBuiltin("test", nil)
	t.Run("owed tombstone", func(t *testing.T) {
		alice, plc, did := plc_test_owing(t)
		plc.set(func(f *plc_fake) { f.unreadable = false })
		plc_test_key(alice, did, key_rotation, false)
		plc_test_resend()
		if plc_test_kept() != 1 {
			t.Fatal("THE POINT: an owed tombstone was dropped, its key unread")
		}
		plc_test_key(alice, did, key_rotation, true)
		plc_test_ended(t, plc, did, "its key read")
	})
	removed := func(t *testing.T) (*User, *plc_fake, string) {
		t.Helper()
		alice, plc := create_atproto_test_env(t)
		if err := atproto_account_create(ctx, alice, "b1"); err != nil {
			t.Fatal(err)
		}
		did := atproto_did(account_hosted_get(alice, "b1"))
		plc_test_key(alice, "b1", key_rotation, false)
		if _, err := api_account_remove(atproto_thread(alice), fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
			t.Fatal(err)
		}
		if account_hosted_get(alice, "b1") != nil {
			t.Fatal("CONTROL: the account was not removed")
		}
		if plc_test_kept() != 1 {
			t.Fatal("THE POINT: no tombstone is owed for an account removed with its key unread")
		}
		plc_test_key(alice, did, key_rotation, true)
		return alice, plc, did
	}
	t.Run("removed", func(t *testing.T) {
		alice, plc, did := removed(t)
		plc_test_ended(t, plc, did, "the account removed")
		if keypair_get(alice, did, key_rotation) != nil {
			t.Error("the owed key outlived the tombstone")
		}
	})
	t.Run("removed and deleted", func(t *testing.T) {
		alice, plc, did := removed(t)
		db_create()
		if _, err := user_delete(alice.UID); err != nil {
			t.Fatal(err)
		}
		plc_test_ended(t, plc, did, "the user deleted")
	})
	t.Run("created", func(t *testing.T) {
		alice, plc := create_atproto_test_env(t)
		var did string
		plc.set(func(f *plc_fake) {
			f.lossy = true
			f.hook = func(asked string) {
				did = asked
				plc_test_key(alice, "b1", key_rotation, false)
			}
		})
		if err := atproto_account_create(ctx, alice, "b1"); err == nil {
			t.Fatal("CONTROL: the account was made though its identity's answer was lost")
		}
		plc.set(func(f *plc_fake) { f.lossy, f.hook = false, nil })
		plc_test_resend()
		if kind, _ := plc.last(did)["type"].(string); kind != "plc_tombstone" {
			t.Errorf("THE POINT: the identity of an account undone with its key unread was left: %v", kind)
		}
	})
	t.Run("restored", func(t *testing.T) {
		alice, _, plc := create_appview_test_env(t)
		did := atproto_did(account_hosted_get(alice, "b1"))
		restore_test_away(t, alice, did)
		plc_test_key(alice, "b1", key_rotation, false)
		restore_test_restored(t, alice)
		plc_test_key(alice, "b1", key_rotation, true)
		restore_test_kept(t, alice, did, 0, "restored with its key unread")
		if _, err := api_account_update(atproto_thread(alice), fn, sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}}); err != nil {
			t.Fatalf("its key read, the restored account was not moved: %v", err)
		}
		restore_test_moved(t, alice, plc, did, "alice")
	})
	for _, kind := range []string{key_pending, key_unconfirmed} {
		t.Run(kind+" key", func(t *testing.T) {
			alice, plc := create_atproto_test_env(t)
			if err := atproto_account_create(ctx, alice, "b1"); err != nil {
				t.Fatal(err)
			}
			if kind == key_pending {
				atproto_test_pending(t, alice, plc)
			} else {
				keypair_unconfirmed_keep(alice, "b1", keypair_get(alice, "b1", key_rotation).Public)
				atproto_key_later(alice, account_hosted_get(alice, "b1"))
			}
			plc_test_key(alice, "b1", kind, false)
			unlock := plc_hold(alice, "b1")
			err := atproto_key_settle(ctx, alice, "b1")
			unlock()
			if err == nil {
				t.Error("THE POINT: a key that could not be read was settled as none")
			}
			plc_test_resend()
			if plc_test_kept() != 1 {
				t.Error("THE POINT: the settling of a key that could not be read was dropped")
			}
			plc_test_key(alice, "b1", kind, true)
			plc_test_resend()
			if keypair_get(alice, "b1", kind) != nil || plc_test_kept() != 0 {
				t.Error("CONTROL: its key read, it was not settled")
			}
		})
	}
	t.Run("settled later", func(t *testing.T) {
		alice, plc := create_atproto_test_env(t)
		if err := atproto_account_create(ctx, alice, "b1"); err != nil {
			t.Fatal(err)
		}
		row := account_hosted_get(alice, "b1")
		plc_test_key(alice, "b1", key_rotation, false)
		atproto_key_later(alice, row)
		plc_test_key(alice, "b1", key_rotation, true)
		if plc_test_kept() != 1 || plc.refused != 0 {
			t.Error("THE POINT: a pending key is not settled later, the rotation key unread")
		}
	})
	t.Run("recovery key", func(t *testing.T) {
		alice, plc := create_atproto_test_env(t)
		if err := atproto_account_create(ctx, alice, "b1"); err != nil {
			t.Fatal(err)
		}
		did := atproto_did(account_hosted_get(alice, "b1"))
		thread := atproto_thread(alice)
		if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
			t.Fatal(err)
		}
		before := json_encode(plc.last(did))
		plc_test_key(alice, "b1", key_recovery, false)
		if _, err := api_account_key_recovery(thread, fn, sl.Tuple{sl.String("b1")}, nil); err == nil {
			t.Error("THE POINT: a recovery key was added beside one that could not be read")
		}
		if json_encode(plc.last(did)) != before {
			t.Errorf("THE POINT: the identity lists a recovery key beside the one unread: %v", plc.last(did)["rotationKeys"])
		}
		if keys, _, err := plc_keys(alice, "b1"); err == nil {
			t.Errorf("THE POINT: the account's rotation keys leave the one unread out: %v", keys)
		}
		plc_test_key(alice, "b1", key_recovery, true)
		if keys, _, err := plc_keys(alice, "b1"); err != nil || len(keys) != 2 {
			t.Errorf("CONTROL: its key read, the account's rotation keys are %v (%v)", keys, err)
		}
	})
}

// TestPlcResendRowFails: a kept operation whose handling fails - its user's
// database refuses the write, so the handling panics - is put off as one not
// done is, and the operations due after it are sent in the same pass, rather
// than the failing one staying first and holding back every other user's.
func TestPlcResendRowFails(t *testing.T) {
	alice, plc, did := plc_test_owing(t)
	plc.set(func(f *plc_fake) { f.unreadable = false })
	user := db_user_brief(alice, "user")
	user.exec("insert into keys (account, kind, algorithm, public, private, created) select 'gone', ?, algorithm, public, private, created from keys where account=? and kind=?", key_pending, did, key_rotation)
	user.exec("create trigger refuse_gone before delete on keys when old.account='gone' begin select raise(abort, 'refused'); end")
	networks := networks_database()
	networks.exec("insert into operations (did, operation, rotation, endpoint, attempts, next, created) values ('did:plc:failingfailingfailing', ?, '', '', 0, 1, 1)", json_encode(map[string]any{"type": "plc_key", "user": alice.UID, "account": "gone"}))
	networks.exec("update operations set next=2 where did=?", did)
	previous, _ := plc_cid(plc.last(did))
	guard("test identity resend", nil, func() { plc_resend(context.Background()) })
	if ended := plc.last(did); ended["type"] != "plc_tombstone" || ended["prev"] != previous {
		t.Errorf("THE POINT: the operation due after a failing one was not sent: the identity's last operation is %v", ended["type"])
	}
	row, _ := networks.row("select attempts, next from operations where did='did:plc:failingfailingfailing'")
	if row_int(row, "attempts") != 1 || row_int(row, "next") <= now() {
		t.Errorf("THE POINT: the failing operation was not put off: %v", row)
	}
}

// TestExportLeavesOwedKeys: a key kept for a tombstone this server owes does
// not leave with the user's export, among the secrets or in the user.db it
// carries, as the keys of their accounts do.
func TestExportLeavesOwedKeys(t *testing.T) {
	alice, _, did := plc_test_owing(t)
	if err := keypairs_create(alice, "b2", "bluesky"); err != nil {
		t.Fatal(err)
	}
	copied := filepath.Join(data_dir, "staged", "user.db")
	if err := os.MkdirAll(filepath.Dir(copied), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := snapshot_copy_db(filepath.Join(data_dir, "users", alice.UID, "user.db"), copied); err != nil {
		t.Fatal(err)
	}
	staged := db_open(filepath.Join("staged", "user.db"))
	t.Cleanup(func() { staged.close() })
	held := func(account string) int {
		return staged.integer("select count(*) from keys where account=? and kind=?", account, key_rotation)
	}
	if held(did) != 1 || held("b2") != 1 {
		t.Fatal("CONTROL: the copy does not hold the owed key and the account's")
	}
	secrets, err := export_keys_extract(staged)
	if err != nil {
		t.Fatal(err)
	}
	account := false
	for _, secret := range secrets {
		if secret.Account == did {
			t.Error("THE POINT: the owed key is among the export's secrets")
		}
		account = account || secret.Account == "b2" && secret.Kind == key_rotation && secret.Private != ""
	}
	if !account || held("b2") != 1 {
		t.Error("CONTROL: the account's own key did not leave with the export")
	}
	if held(did) != 0 {
		t.Error("THE POINT: the owed key is in the user.db the export carries")
	}
	if keypair_get(alice, did, key_rotation) == nil {
		t.Error("the export took the owed key from the user's own database")
	}
}

// TestPlcGarbledLogUnsettled: a log the directory answers that cannot be
// read, or a refusal to be read such as a cache's 403, says no more than a
// directory not reached: a tombstone - signed as the account goes, kept from
// before, or owed - is kept for later rather than dropped, and sent once the
// log can be read.
func TestPlcGarbledLogUnsettled(t *testing.T) {
	for _, mode := range []struct {
		name string
		set  func(f *plc_fake, on bool)
	}{
		{"garbled", func(f *plc_fake, on bool) { f.garbled = on }},
		{"refused", func(f *plc_fake, on bool) { f.forbidden = on }},
	} {
		for _, c := range []struct {
			name   string
			before func(f *plc_fake)
			forget bool
		}{
			{"signed as the account goes", nil, false},
			{"signed as the account goes, no head", nil, true},
			{"kept from before", func(f *plc_fake) { f.unreadable = true }, false},
			{"owed", func(f *plc_fake) { f.unreadable = true }, true},
		} {
			t.Run(mode.name+" "+c.name, func(t *testing.T) {
				broken := func(f *plc_fake) { mode.set(f, true) }
				mended := func(f *plc_fake) { mode.set(f, false) }
				plc_test_unsettled(t, broken, mended, c.before, c.forget)
			})
		}
	}
}

// plc_test_unsettled removes alice's b1 while the directory answers its log
// as broken says (before: as it did when the account went, where that is a
// different failure), and checks the tombstone is kept until mended answers
// it, then sent.
func plc_test_unsettled(t *testing.T, broken func(f *plc_fake), mended func(f *plc_fake), before func(f *plc_fake), forget bool) {
	t.Helper()
	alice, plc := create_atproto_test_env(t)
	ctx := context.Background()
	if err := atproto_account_create(ctx, alice, "b1"); err != nil {
		t.Fatal(err)
	}
	did := atproto_did(account_hosted_get(alice, "b1"))
	if forget {
		plc_head_forget(did)
	}
	thread, fn := atproto_thread(alice), sl.NewBuiltin("test", nil)
	if before != nil {
		plc.set(before)
	} else {
		plc.set(broken)
	}
	if _, err := api_account_remove(thread, fn, sl.Tuple{sl.String("b1")}, nil); err != nil {
		t.Fatal(err)
	}
	plc.set(func(f *plc_fake) { f.unreadable = false })
	plc.set(broken)
	if plc_test_kept() != 1 {
		t.Fatalf("THE POINT: %d tombstones kept for the directory, want 1", plc_test_kept())
	}
	plc_test_due()
	plc_resend(ctx)
	if plc_test_kept() != 1 || (forget && keypair_get(alice, did, key_rotation) == nil) {
		t.Errorf("THE POINT: a tombstone tried while the log could not be read was dropped (%d kept)", plc_test_kept())
	}
	plc.set(mended)
	plc_test_due()
	plc_resend(ctx)
	if last := plc.last(did); last["type"] != "plc_tombstone" || plc_test_kept() != 0 {
		t.Errorf("once the log could be read, the identity's last operation is %v, %d kept", last["type"], plc_test_kept())
	}
}

// TestPlcGarbledLogRestoreInactive: a restored account whose identity's log
// the directory answers but cannot be read is kept inactive, and a move its
// user asks for meanwhile is refused as a directory not reached, the account
// kept as it was; once the log reads, the move is made.
func TestPlcGarbledLogRestoreInactive(t *testing.T) {
	alice, _, plc := create_appview_test_env(t)
	did := atproto_did(account_hosted_get(alice, "b1"))
	restore_test_away(t, alice, did)
	plc.set(func(f *plc_fake) { f.garbled = true })
	restore_test_restored(t, alice)
	restore_test_kept(t, alice, did, 0, "restored while the log could not be read")
	move := func() error {
		_, err := api_account_update(atproto_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("b1")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}})
		return err
	}
	if err := move(); !restore_test_refused(err, "errors.directory_unreachable", http.StatusBadGateway) {
		t.Errorf("THE POINT: a move while the log could not be read = %v", err)
	}
	restore_test_kept(t, alice, did, 0, "moved while the log could not be read")
	plc.set(func(f *plc_fake) { f.garbled = false })
	if err := move(); err != nil {
		t.Fatalf("once the log could be read, the move = %v", err)
	}
	restore_test_moved(t, alice, plc, did, "alice")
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
		_, err := api_account_add(thread, fn, sl.Tuple{sl.String("bluesky")}, []sl.Tuple{{sl.String("handle"), sl.String("alice")}, {sl.String("domain"), sl.String("example.com")}})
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
