// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	sl "go.starlark.net/starlark"
)

// create_acting_thread is a thread of an external app granted account:f1 by
// alice, with a request context.
func create_acting_thread(alice *User) *sl.Thread {
	app := create_external_app("app1")
	permission_grant(alice, app.id, "account:f1")
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	return thread
}

// object_dict makes a Starlark dict of strings.
func object_dict(pairs ...string) *sl.Dict {
	d := sl.NewDict(len(pairs) / 2)
	for i := 0; i+1 < len(pairs); i += 2 {
		d.SetKey(sl.String(pairs[i]), sl.String(pairs[i+1]))
	}
	return d
}

// result_id reads the id a publish answered with.
func result_id(value sl.Value) string {
	d, _ := value.(*sl.Dict)
	if d == nil {
		return ""
	}
	v, _, _ := d.Get(sl.String("id"))
	s, _ := sl.AsString(v)
	return s
}

// delivery_body decodes the body of the newest queued delivery.
func delivery_body(t *testing.T) (string, map[string]any) {
	t.Helper()
	row, _ := db_open("db/networks.db").row("select inbox, body from deliveries order by created desc, rowid desc limit 1")
	if row == nil {
		t.Fatal("nothing queued")
	}
	var activity map[string]any
	if err := json.Unmarshal([]byte(row["body"].(string)), &activity); err != nil {
		t.Fatal(err)
	}
	return row["inbox"].(string), activity
}

// TestObjectCreateUpdateDelete: an object published as a hosted account gets its
// id under the account, attributedTo, published and the public addressing;
// Create goes to the followers' inboxes; Update keeps the id and published and
// adds updated; Delete sends a tombstone and keeps the id.
func TestObjectCreateUpdateDelete(t *testing.T) {
	alice := create_delivery_test_env(t)
	box := create_inbox(t, alice)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	db := db_user(alice, "user")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/bob', ?, '', 1)", box.server.URL+"/u/bob/inbox")
	db.exec("insert into followers (account, actor, inbox, shared, created) values ('f1', 'https://remote.example/u/carol', ?, ?, 1)", box.server.URL+"/u/carol/inbox", box.server.URL+"/inbox")

	value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note", "content", "<p>Hello</p>")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	remote := result_id(value)
	if !strings.HasPrefix(remote, "https://example.com/~f1/") {
		t.Fatalf("object id %q", remote)
	}
	row, _ := db.row("select app, type, addressing, deleted from objects where account='f1'")
	if row == nil || row["app"] != "app1" || row["type"] != "Note" {
		t.Errorf("objects row = %v", row)
	}
	rows := delivery_rows(t)
	if len(rows) != 2 {
		t.Fatalf("%d deliveries queued, want one per follower inbox: %v", len(rows), rows)
	}
	_, activity := delivery_body(t)
	object, _ := activity["object"].(map[string]any)
	if activity["type"] != "Create" || activity["actor"] != "https://example.com/~f1" || activity["id"] != remote+"/activity" {
		t.Errorf("Create activity = %v", activity)
	}
	if object["id"] != remote || object["attributedTo"] != "https://example.com/~f1" || object["published"] == nil || object["content"] != "<p>Hello</p>" {
		t.Errorf("Create object = %v", object)
	}
	to, _ := object["to"].([]any)
	cc, _ := object["cc"].([]any)
	if len(to) != 1 || to[0] != activitystreams_public || len(cc) != 1 || cc[0] != "https://example.com/~f1/followers" {
		t.Errorf("addressing to=%v cc=%v", to, cc)
	}
	delivery_process()
	if box.count() != 2 {
		t.Errorf("%d requests delivered, want 2", box.count())
	}
	for _, err := range box.errors {
		if err != nil {
			t.Errorf("delivery signature: %v", err)
		}
	}

	value, err = api_account_object_update(thread, fn, sl.Tuple{sl.String("f1"), sl.String(remote), object_dict("type", "Note", "content", "<p>Edited</p>")}, nil)
	if err != nil || result_id(value) != remote {
		t.Fatalf("update = %v, %v", value, err)
	}
	_, activity = delivery_body(t)
	object, _ = activity["object"].(map[string]any)
	if activity["type"] != "Update" || object["id"] != remote || object["content"] != "<p>Edited</p>" || object["updated"] == nil || object["published"] == nil {
		t.Errorf("Update = %v", activity)
	}
	if cc, _ := object["cc"].([]any); len(cc) != 1 || cc[0] != "https://example.com/~f1/followers" {
		t.Errorf("Update kept no addressing: %v", object)
	}
	row, _ = db.row("select updated from objects where account='f1'")
	if row["updated"].(int64) == 0 {
		t.Error("objects row not marked updated")
	}

	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("f1"), sl.String(remote)}, nil); err != nil {
		t.Fatal(err)
	}
	_, activity = delivery_body(t)
	object, _ = activity["object"].(map[string]any)
	if activity["type"] != "Delete" || object["id"] != remote || object["type"] != "Tombstone" {
		t.Errorf("Delete = %v", activity)
	}
	row, _ = db.row("select deleted from objects where account='f1'")
	if row == nil || row["deleted"].(int64) == 0 {
		t.Error("objects row not kept as deleted")
	}
	queued := len(delivery_rows(t))
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("f1"), sl.String(remote)}, nil); err != nil {
		t.Errorf("second delete = %v", err)
	}
	if len(delivery_rows(t)) != queued {
		t.Error("a second delete queued more")
	}
	if _, err := api_account_object_update(thread, fn, sl.Tuple{sl.String("f1"), sl.String(remote), object_dict("type", "Note")}, nil); err == nil {
		t.Error("update of a deleted object allowed")
	}
	if _, err := api_account_object_update(thread, fn, sl.Tuple{sl.String("f1"), sl.String("https://example.com/~f1/nothing"), object_dict("type", "Note")}, nil); err == nil {
		t.Error("update of an unknown object allowed")
	}
}

// TestObjectAddressing: addressing the object carries is kept, a mentioned
// person's inbox is found through their actor document, and the public gets
// no delivery.
func TestObjectAddressing(t *testing.T) {
	alice := create_delivery_test_env(t)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		return []byte(`{"id":"https://remote.example/u/bob","type":"Person","preferredUsername":"bob","inbox":"https://remote.example/u/bob/inbox","endpoints":{"sharedInbox":"https://remote.example/inbox"}}`), nil
	}
	t.Cleanup(func() { resolve_fetch = saved })

	object := object_dict("type", "Note", "content", "<p>@bob</p>", "to", "https://remote.example/u/bob")
	object.SetKey(sl.String("cc"), sl.NewList([]sl.Value{sl.String(activitystreams_public)}))
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object}, nil); err != nil {
		t.Fatal(err)
	}
	rows := delivery_rows(t)
	if len(rows) != 1 || rows[0]["inbox"] != "https://remote.example/u/bob/inbox" {
		t.Errorf("deliveries = %v, want bob's inbox alone", rows)
	}
	_, activity := delivery_body(t)
	if to, _ := activity["to"].([]any); len(to) != 1 || to[0] != "https://remote.example/u/bob" {
		t.Errorf("to = %v", activity["to"])
	}
}

// TestObjectDeleteSigned: the Delete of an object and the Undo of a boost
// find the inboxes of the people they address as the Create and the
// Announce did, signed as the account, so a person on a server that gives
// its documents to signed requests only, as GoToSocial does, is sent them.
func TestObjectDeleteSigned(t *testing.T) {
	alice := create_delivery_test_env(t)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		request, _ := http.NewRequestWithContext(ctx, "GET", address, nil)
		if sign := resolve_signed_by(ctx); sign != nil {
			sign(request)
		}
		if request.Header.Get("Signature") == "" {
			return nil, &resolve_refusal{Status: 401}
		}
		switch address {
		case "https://remote.example/u/bob":
			return []byte(`{"id":"https://remote.example/u/bob","type":"Person","preferredUsername":"bob","inbox":"https://remote.example/u/bob/inbox"}`), nil
		case "https://remote.example/u/bob/notes/1":
			return []byte(`{"id":"https://remote.example/u/bob/notes/1","type":"Note","attributedTo":"https://remote.example/u/bob"}`), nil
		}
		return nil, &resolve_refusal{Status: 404}
	}
	t.Cleanup(func() { resolve_fetch = saved })
	inboxes := func() []string {
		var found []string
		for _, row := range delivery_rows(t) {
			found = append(found, row["inbox"].(string))
		}
		return found
	}

	value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note", "content", "<p>@bob</p>", "to", "https://remote.example/u/bob")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	note := result_id(value)
	value, err = api_account_announce(thread, fn, sl.Tuple{sl.String("f1"), sl.String("https://remote.example/u/bob/notes/1")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	announce := result_id(value)
	if found := inboxes(); len(found) != 2 || found[0] != "https://remote.example/u/bob/inbox" || found[1] != "https://remote.example/u/bob/inbox" {
		t.Fatalf("deliveries of the Create and the Announce = %v, want bob's inbox", found)
	}

	// Asked again, as once the lookup is no longer kept.
	resolve_lock.Lock()
	resolve_cache = map[string]resolve_entry{}
	resolve_lock.Unlock()
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("f1"), sl.String(note)}, nil); err != nil {
		t.Fatal(err)
	}
	if inbox, activity := delivery_body(t); activity["type"] != "Delete" || inbox != "https://remote.example/u/bob/inbox" {
		t.Errorf("THE POINT: the Delete was queued %v to %q, want bob's inbox", activity["type"], inbox)
	}
	resolve_lock.Lock()
	resolve_cache = map[string]resolve_entry{}
	resolve_lock.Unlock()
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("f1"), sl.String(announce)}, nil); err != nil {
		t.Fatal(err)
	}
	if inbox, activity := delivery_body(t); activity["type"] != "Undo" || inbox != "https://remote.example/u/bob/inbox" {
		t.Errorf("THE POINT: the Undo of the boost was queued %v to %q, want bob's inbox", activity["type"], inbox)
	}
}

// TestObjectAddressingLoopback: a person addressed by an http id on a
// stand-in server on loopback is delivered to under the development allowance,
// as the engine takes their activities, and not without it.
func TestObjectAddressingLoopback(t *testing.T) {
	alice := create_delivery_test_env(t)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		return []byte(`{"id":"http://127.0.0.1:9999/u/carol","type":"Person","preferredUsername":"carol","inbox":"http://127.0.0.1:9999/u/carol/inbox"}`), nil
	}
	saved_private := url_allow_private
	t.Cleanup(func() {
		resolve_fetch = saved
		url_allow_private = saved_private
	})

	url_allow_private = false
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note", "content", "<p>one</p>", "to", "http://127.0.0.1:9999/u/carol")}, nil); err != nil {
		t.Fatal(err)
	}
	if rows := delivery_rows(t); len(rows) != 0 {
		t.Errorf("deliveries without the allowance = %v, want none", rows)
	}
	url_allow_private = true
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note", "content", "<p>two</p>", "to", "http://127.0.0.1:9999/u/carol")}, nil); err != nil {
		t.Fatal(err)
	}
	if rows := delivery_rows(t); len(rows) != 1 || rows[0]["inbox"] != "http://127.0.0.1:9999/u/carol/inbox" {
		t.Errorf("deliveries = %v, want carol's inbox", rows)
	}
}

// TestObjectRefusals: publishing needs the account permission, the account must
// be the user's own and on the fediverse or on Bluesky with its repository
// made, and the object a type.
func TestObjectRefusals(t *testing.T) {
	alice := create_delivery_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	app := create_external_app("app2")
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())

	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note")}, nil); err == nil || !strings.Contains(err.Error(), "permission") {
		t.Errorf("ungranted app = %v, want a permission error", err)
	}
	permission_grant(alice, app.id, "account:*")
	// A Bluesky account whose repository was never made (switching it on
	// failed, or a row from before the engine) publishes nothing.
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("b1"), object_dict("type", "Note")}, nil); err == nil || !strings.Contains(err.Error(), "no repository") {
		t.Errorf("bluesky account = %v", err)
	}
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("nope"), object_dict("type", "Note")}, nil); err == nil || !strings.Contains(err.Error(), "no such account") {
		t.Errorf("unknown account = %v", err)
	}
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("content", "x")}, nil); err == nil || !strings.Contains(err.Error(), "type") {
		t.Errorf("object without a type = %v", err)
	}
	setting_set("fediverse", "false")
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note")}, nil); err == nil || !strings.Contains(err.Error(), "off") {
		t.Errorf("network off = %v", err)
	}
	setting_set("fediverse", "true")
	if n := len(delivery_rows(t)); n != 0 {
		t.Errorf("%d deliveries queued by refused calls", n)
	}
}

// TestObjectAccountNotLiveRefused: an app cannot publish, nor the user move,
// as a hosted fediverse account not live here (account_live), though the
// account holds a key of its own, as a restore bundle brings: one a restore
// brought and did not carry over, naming its old server's address with no
// actor here (f2); one whose id another user's actor holds (f3); one whose
// actor here is at another address than the account names (f4); one whose
// actor is a tombstone (f5); nor any while the actors cannot be read. Nothing
// is recorded or queued; f1 publishes. Lookups are not signed as any of them,
// and the user's own lookups pass over one listed first for f1.
func TestObjectAccountNotLiveRefused(t *testing.T) {
	alice := create_delivery_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	app := create_external_app("app2")
	permission_grant(alice, app.id, "account:*")
	permission_grant(alice, app.id, "accounts/write")
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	db, networks := db_user(alice, "user"), networks_database()
	for _, account := range []struct{ id, domain string }{{"f2", "old.example"}, {"f3", "example.com"}, {"f4", "old.example"}, {"f5", "example.com"}} {
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values (?, 'fediverse', '', ?, ?, 2, 1)", account.id, "@alice@"+account.domain, json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": account.domain}))
		if err := keypairs_create(alice, account.id, "fediverse"); err != nil {
			t.Fatal(err)
		}
	}
	networks.exec("insert into actors (id, user, domain, handle, network, created) values ('f3', 'u-root', 'example.com', 'rooty', 'fediverse', 1)")
	networks.exec("insert into actors (id, user, domain, handle, network, created) values ('f4', ?, 'example.com', 'alicia', 'fediverse', 1)", alice.UID)
	networks.exec("insert into actors (id, user, domain, handle, network, created, deleted, key) values ('f5', ?, 'example.com', 'alicib', 'fediverse', 1, 1, 'k')", alice.UID)
	for _, id := range []string{"f1", "f2", "f3", "f4", "f5"} {
		db.exec("insert into followers (account, actor, inbox, shared, created) values (?, 'https://remote.example/u/bob', 'https://remote.example/u/bob/inbox', '', 1)", id)
	}

	for _, id := range []string{"f2", "f3", "f4", "f5"} {
		if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object_dict("type", "Note", "content", "x")}, nil); err == nil || !strings.Contains(err.Error(), "not on this server") {
			t.Errorf("THE POINT: publishing as %s = %v", id, err)
		}
		if _, err := api_account_move(thread, fn, sl.Tuple{sl.String(id), sl.String("https://remote.example/u/carol")}, nil); err == nil || !strings.Contains(err.Error(), "not on this server") {
			t.Errorf("THE POINT: moving %s = %v", id, err)
		}
	}
	networks.exec("alter table actors rename to hidden")
	_, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note", "content", "x")}, nil)
	networks.exec("alter table hidden rename to actors")
	if err == nil || !strings.Contains(err.Error(), "could not be read") {
		t.Errorf("THE POINT: publishing while the actors could not be read = %v", err)
	}
	if n := db.integer("select count(*) from objects"); n != 0 {
		t.Errorf("THE POINT: %d objects recorded by refused calls", n)
	}
	if n := len(delivery_rows(t)); n != 0 {
		t.Errorf("THE POINT: %d deliveries queued by refused calls", n)
	}

	value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("f1"), object_dict("type", "Note", "content", "x")}, nil)
	if err != nil || !strings.HasPrefix(result_id(value), "https://example.com/~f1/") || len(delivery_rows(t)) != 1 {
		t.Errorf("CONTROL: f1 did not publish: %v, %v, %d deliveries", value, err, len(delivery_rows(t)))
	}

	// Lookups are signed as an account live here alone, and as the user's
	// first such account, past one listed before it that is not (f0).
	ctx := context.Background()
	for _, id := range []string{"f2", "f3", "f4", "f5"} {
		if signatory := resolve_signatory(activitypub_signing(ctx, alice, id)); signatory != "" {
			t.Errorf("THE POINT: lookups as %s signed as %s", id, signatory)
		}
	}
	networks.exec("alter table actors rename to hidden")
	signatory := resolve_signatory(activitypub_signing(ctx, alice, "f1"))
	networks.exec("alter table hidden rename to actors")
	if signatory != "" {
		t.Errorf("THE POINT: lookups signed as %s while the actors could not be read", signatory)
	}
	if signatory := resolve_signatory(activitypub_signing(ctx, alice, "f1")); signatory != "https://example.com/~f1#main-key" {
		t.Errorf("CONTROL: lookups as f1 signed as %q", signatory)
	}
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('f0', 'fediverse', '', '@alice@old.example', ?, 0, 1)", json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "old.example"}))
	if err := keypairs_create(alice, "f0", "fediverse"); err != nil {
		t.Fatal(err)
	}
	if first := row_string(accounts_hosted(alice, "fediverse")[0], "id"); first != "f0" {
		t.Fatalf("CONTROL: the first hosted fediverse account is %s, not f0", first)
	}
	if signatory := resolve_signatory(resolve_hosted(ctx, alice)); signatory != "https://example.com/~f1#main-key" {
		t.Errorf("THE POINT: the user's lookups signed as %q", signatory)
	}
}

// TestFollowUnfollow: following resolves the handle to the person's id and
// inbox, records the follow as pending and sends Follow; unfollowing sends Undo
// of that Follow and forgets it.
func TestFollowUnfollow(t *testing.T) {
	alice := create_delivery_test_env(t)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		if strings.Contains(address, "webfinger") {
			return []byte(`{"subject":"acct:bob@remote.example","links":[{"rel":"self","type":"application/activity+json","href":"https://remote.example/u/bob"}]}`), nil
		}
		return []byte(`{"id":"https://remote.example/u/bob","type":"Person","preferredUsername":"bob","inbox":"https://remote.example/u/bob/inbox"}`), nil
	}
	t.Cleanup(func() { resolve_fetch = saved })
	db := db_user(alice, "user")

	if _, err := api_account_follow(thread, fn, sl.Tuple{sl.String("f1"), sl.String("@bob@remote.example")}, nil); err != nil {
		t.Fatal(err)
	}
	row, _ := db.row("select actor, inbox, activity, accepted from following where account='f1'")
	if row == nil || row["actor"] != "https://remote.example/u/bob" || row["inbox"] != "https://remote.example/u/bob/inbox" || row["accepted"].(int64) != 0 {
		t.Fatalf("following row = %v", row)
	}
	activity := row["activity"].(string)
	if !strings.HasPrefix(activity, "https://example.com/~f1/follows/") {
		t.Errorf("follow activity id %q", activity)
	}
	inbox, body := delivery_body(t)
	if inbox != "https://remote.example/u/bob/inbox" || body["type"] != "Follow" || body["id"] != activity || body["actor"] != "https://example.com/~f1" || body["object"] != "https://remote.example/u/bob" {
		t.Errorf("Follow = %v to %s", body, inbox)
	}

	// Following again re-sends the same Follow rather than a second one.
	api_account_follow(thread, fn, sl.Tuple{sl.String("f1"), sl.String("https://remote.example/u/bob")}, nil)
	if _, body := delivery_body(t); body["id"] != activity {
		t.Errorf("a second follow made a new activity %v", body["id"])
	}

	if _, err := api_account_unfollow(thread, fn, sl.Tuple{sl.String("f1"), sl.String("@bob@remote.example")}, nil); err != nil {
		t.Fatal(err)
	}
	if row, _ := db.row("select 1 from following where account='f1'"); row != nil {
		t.Error("following row kept after unfollow")
	}
	_, body = delivery_body(t)
	undone, _ := body["object"].(map[string]any)
	if body["type"] != "Undo" || body["id"] != activity+"/undo" || undone["id"] != activity || undone["type"] != "Follow" || undone["object"] != "https://remote.example/u/bob" {
		t.Errorf("Undo = %v", body)
	}
	if _, err := api_account_unfollow(thread, fn, sl.Tuple{sl.String("f1"), sl.String("@bob@remote.example")}, nil); err == nil {
		t.Error("unfollowing someone not followed allowed")
	}

	// A person on a domain the user blocks cannot be followed.
	block_add(db, "remote.example")
	if _, err := api_account_follow(thread, fn, sl.Tuple{sl.String("f1"), sl.String("@bob@remote.example")}, nil); err == nil {
		t.Error("following on a blocked domain allowed")
	}
}

// TestMedia: a file is fetched as the account with a signed GET and returned
// with its status and type; one over the cap, or on a blocked host, is not.
func TestMedia(t *testing.T) {
	alice := create_delivery_test_env(t)
	thread := create_acting_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	var signed atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Signature") != "" {
			signed.Add(1)
		}
		w.Header().Set("Content-Type", "image/png")
		w.Write([]byte("PNGDATA"))
	}))
	t.Cleanup(server.Close)

	value, err := api_account_media(thread, fn, sl.Tuple{sl.String("f1"), sl.String(server.URL + "/a.png")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	result, ok := value.(*sl.Dict)
	if !ok {
		t.Fatalf("media = %v, want a dict", value)
	}
	status, _, _ := result.Get(sl.String("status"))
	kind, _, _ := result.Get(sl.String("type"))
	data, _, _ := result.Get(sl.String("data"))
	if status != sl.MakeInt(200) || kind != sl.String("image/png") || data != sl.Bytes("PNGDATA") {
		t.Errorf("media = status %v type %v data %v", status, kind, data)
	}
	if signed.Load() != 1 {
		t.Error("the fetch was not signed")
	}

	saved := media_maximum
	media_maximum = 3
	t.Cleanup(func() { media_maximum = saved })
	if value, _ := api_account_media(thread, fn, sl.Tuple{sl.String("f1"), sl.String(server.URL + "/a.png")}, nil); value != sl.None {
		t.Errorf("media over the cap = %v, want None", value)
	}
	media_maximum = saved

	host, _, _ := strings.Cut(strings.TrimPrefix(server.URL, "http://"), ":")
	block_add(db_user(alice, "user"), host)
	if value, _ := api_account_media(thread, fn, sl.Tuple{sl.String("f1"), sl.String(server.URL + "/a.png")}, nil); value != sl.None {
		t.Errorf("media from a blocked host = %v, want None", value)
	}
	if signed.Load() != 2 {
		t.Errorf("%d fetches reached the server, want 2", signed.Load())
	}
}

// TestAccountDownload: a linked account's download streams into the app's
// storage past media's cap and replaces the file only once it is whole; a
// refusal, an answer over the caller's maximum or a host that cannot be
// reached leaves the file before it and says why; the user's storage is
// charged for the file kept and nothing else.
func TestAccountDownload(t *testing.T) {
	alice := create_linked_test_env(t)
	saved := networks_development
	networks_development = true
	t.Cleanup(func() { networks_development = saved })
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('l1', 'bluesky', 'Alice', 'alice.example', '{\"server\":\"127.0.0.1\",\"did\":\"did:plc:alice\"}', 1, 1)")
	app := create_external_app("app1")
	permission_grant(alice, app.id, "account:l1")
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	fn := sl.NewBuiltin("test", nil)

	first := strings.Repeat("first", 20)
	second := strings.Repeat("second", 30)
	body := first
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/refused" {
			w.WriteHeader(400)
			w.Write([]byte(`{"error":"RepoNotFound"}`))
			return
		}
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)

	saved_maximum := media_maximum
	media_maximum = 8
	t.Cleanup(func() { media_maximum = saved_maximum })
	if _, err := storage_remaining(storage_request_of(thread), alice); err != nil {
		t.Fatal(err)
	}
	figure := storage_figure_of(alice.UID)
	if figure.measured.IsZero() {
		t.Fatal("the user's storage was never measured, so nothing below is charged")
	}
	used := func() int64 {
		figure.lock.Lock()
		defer figure.lock.Unlock()
		return figure.used
	}
	before := used()

	base := api_file_base(alice, app)
	kept := func() string {
		data, _ := os.ReadFile(filepath.Join(base, "backups", "l1", "repository.car"))
		return string(data)
	}
	partials := func() []string {
		matches, _ := filepath.Glob(filepath.Join(base, ".download-*"))
		return matches
	}
	download := func(address string, kwargs ...sl.Tuple) map[string]any {
		t.Helper()
		value, err := api_account_download(thread, fn, sl.Tuple{sl.String("l1"), sl.String(address), sl.String("backups/l1/repository.car")}, kwargs)
		if err != nil {
			t.Fatal(err)
		}
		answer, _ := sl_decode(value).(map[string]any)
		return answer
	}

	answer := download(server.URL + "/repo")
	if answer["status"] != int64(200) || answer["size"] != int64(len(first)) || answer["type"] != "application/vnd.ipld.car" || kept() != first {
		t.Errorf("THE POINT: a download past media's cap = %v, kept %q", answer, kept())
	}
	if n := used() - before; n != int64(len(first)) {
		t.Errorf("the download charged %d bytes, want %d", n, len(first))
	}

	body = second
	if answer := download(server.URL + "/repo"); answer["size"] != int64(len(second)) || kept() != second {
		t.Errorf("a second download = %v, kept %q", answer, kept())
	}
	if n := used() - before; n != int64(len(second)) {
		t.Errorf("after replacing the file the user is charged %d bytes, want %d: the file replaced is given back", n, len(second))
	}

	answer = download(server.URL+"/repo", sl.Tuple{sl.String("maximum"), sl.MakeInt(len(second) - 1)})
	if answer["status"] != int64(0) || !strings.Contains(fmt.Sprint(answer["error"]), "over") || kept() != second {
		t.Errorf("a download over the maximum = %v, kept %q: the file before it stays", answer, kept())
	}
	answer = download(server.URL + "/refused")
	if answer["status"] != int64(400) || !strings.Contains(fmt.Sprint(answer["error"]), "RepoNotFound") || kept() != second {
		t.Errorf("a refused download = %v, kept %q", answer, kept())
	}
	closed := httptest.NewServer(http.NotFoundHandler())
	address := closed.URL
	closed.Close()
	if answer := download(address + "/repo"); answer["status"] != int64(0) || answer["error"] == "" || kept() != second {
		t.Errorf("a download from a host that does not answer = %v", answer)
	}
	if n := used() - before; n != int64(len(second)) {
		t.Errorf("after the failed downloads the user is charged %d bytes, want %d", n, len(second))
	}
	if left := partials(); len(left) != 0 {
		t.Errorf("half-made downloads were left behind: %v", left)
	}
}

// TestAccountDownloadHeldToTheQuotaUnmeasured. A download is the one write
// that comes with no measurement of its own, and a user whose storage has not
// been walked since the server started has no figure to hold it to: it must
// measure, or it stores whatever the far end sends for as long as it is let.
func TestAccountDownloadHeldToTheQuotaUnmeasured(t *testing.T) {
	alice := create_linked_test_env(t)
	saved := networks_development
	networks_development = true
	t.Cleanup(func() { networks_development = saved })
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('l1', 'bluesky', 'Alice', 'alice.example', '{\"server\":\"127.0.0.1\",\"did\":\"did:plc:alice\"}', 1, 1)")
	app := create_external_app("app1")
	permission_grant(alice, app.id, "account:l1")
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/vnd.ipld.car")
		w.Write(make([]byte, 4000))
	}))
	t.Cleanup(server.Close)

	used, err := dir_size(user_storage_dir(alice))
	if err != nil {
		t.Fatal(err)
	}
	previous := file_maximum_storage
	file_maximum_storage = used + 1000
	t.Cleanup(func() { file_maximum_storage = previous })
	// Never measured, as after a restart.
	storage_forget(alice.UID)

	value, err := api_account_download(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("l1"), sl.String(server.URL + "/repo"), sl.String("backups/l1/repository.car")}, nil)
	if err != nil {
		t.Fatal(err)
	}
	answer, _ := sl_decode(value).(map[string]any)
	if answer["status"] != int64(0) || !strings.Contains(fmt.Sprint(answer["error"]), "storage limit exceeded") {
		t.Errorf("THE POINT: a download past the quota = %v, want refused for the storage limit", answer)
	}
	base := api_file_base(alice, app)
	if _, err := os.Stat(filepath.Join(base, "backups", "l1", "repository.car")); !os.IsNotExist(err) {
		t.Errorf("THE POINT: the download past the quota was kept: %v", err)
	}
	if left, _ := filepath.Glob(filepath.Join(base, ".download-*")); len(left) != 0 {
		t.Errorf("half-made downloads were left behind: %v", left)
	}
}

// TestBlocks: a user's blocks and the owner's are kept apart, each under its own
// permission, listed and removed, and a block covers the domains under it.
func TestBlocks(t *testing.T) {
	alice := create_delivery_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	app := create_external_app("app3")
	thread := create_test_thread(alice, app)

	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String("Spam.example")}, nil); err == nil {
		t.Error("block without accounts/write allowed")
	}
	permission_grant(alice, app.id, "accounts/write")
	permission_grant(alice, app.id, "accounts/read")
	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String("Spam.example")}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := api_account_block_add(thread, fn, sl.Tuple{sl.String("not a domain")}, nil); err == nil {
		t.Error("an invalid domain was blocked")
	}
	value, err := api_account_block_list(thread, fn, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	list := sl_decode(value).([]any)
	if len(list) != 1 || list[0].(map[string]any)["domain"] != "spam.example" {
		t.Errorf("user blocks = %v", list)
	}
	if err := host_allowed(alice, "fediverse", "a.b.spam.example"); err == nil {
		t.Error("a domain under the block is allowed")
	}
	if err := host_allowed(alice, "fediverse", "notspam.example"); err != nil {
		t.Errorf("a sibling domain is refused: %v", err)
	}
	// Spellings the transport dials as the blocked host are blocked too.
	for _, spelling := range []string{"ｓpam.example", "spam。example", "SPAM.example.", "a.b.Ｓpam.example"} {
		if err := host_allowed(alice, "fediverse", spelling); err == nil {
			t.Errorf("THE POINT: %q, dialled as the blocked spam.example, is allowed", spelling)
		}
	}
	if err := host_allowed(nil, "fediverse", "spam.example"); err != nil {
		t.Errorf("the user's block applied to the server: %v", err)
	}
	if _, err := api_account_block_remove(thread, fn, sl.Tuple{sl.String("spam.example")}, nil); err != nil {
		t.Fatal(err)
	}
	if err := host_allowed(alice, "fediverse", "spam.example"); err != nil {
		t.Errorf("removed block still applies: %v", err)
	}

	// The owner's blocks need settings/write, and apply to everyone.
	if _, err := api_server_block_add(thread, fn, sl.Tuple{sl.String("bad.example")}, nil); err == nil {
		t.Error("server block by an ordinary user allowed")
	}
	admin := create_test_admin(t, "u-root")
	admin_thread := create_test_thread(admin, app)
	permission_grant(admin, app.id, "settings/write")
	permission_grant(admin, app.id, "server/read")
	if _, err := api_server_block_add(admin_thread, fn, sl.Tuple{sl.String("bad.example")}, nil); err != nil {
		t.Fatal(err)
	}
	value, err = api_server_block_list(admin_thread, fn, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if list := sl_decode(value).([]any); len(list) != 1 || list[0].(map[string]any)["domain"] != "bad.example" {
		t.Errorf("server blocks = %v", list)
	}
	if err := host_allowed(alice, "fediverse", "bad.example"); err == nil {
		t.Error("the owner's block did not apply to a user")
	}
	if _, err := api_server_block_remove(admin_thread, fn, sl.Tuple{sl.String("bad.example")}, nil); err != nil {
		t.Fatal(err)
	}
	if err := host_allowed(alice, "fediverse", "bad.example"); err != nil {
		t.Errorf("removed server block still applies: %v", err)
	}
}

// TestResolveHonoursPolicy: mochi.account.resolve answers None for a person on
// a domain the user blocks or a network that is off, without a fetch.
func TestResolveHonoursPolicy(t *testing.T) {
	alice := create_delivery_test_env(t)
	fn := sl.NewBuiltin("test", nil)
	thread := create_test_thread(alice, create_external_app("app4"))
	var fetches atomic.Int32
	saved := resolve_fetch
	resolve_fetch = func(ctx context.Context, address string, accept string) ([]byte, error) {
		fetches.Add(1)
		return []byte(`{"id":"https://remote.example/u/bob","type":"Person","preferredUsername":"bob","inbox":"https://remote.example/u/bob/inbox"}`), nil
	}
	t.Cleanup(func() { resolve_fetch = saved })

	block_add(db_user(alice, "user"), "remote.example")
	if value, _ := api_account_resolve(thread, fn, sl.Tuple{sl.String("https://remote.example/u/bob")}, nil); value != sl.None {
		t.Errorf("resolve on a blocked domain = %v", value)
	}
	block_remove(db_user(alice, "user"), "remote.example")
	setting_set("fediverse", "false")
	if value, _ := api_account_resolve(thread, fn, sl.Tuple{sl.String("@bob@remote.example")}, nil); value != sl.None {
		t.Errorf("resolve with the network off = %v", value)
	}
	setting_set("fediverse", "true")
	if fetches.Load() != 0 {
		t.Errorf("%d fetches made for refused lookups", fetches.Load())
	}
	if value, _ := api_account_resolve(thread, fn, sl.Tuple{sl.String("https://remote.example/u/bob")}, nil); value == sl.None {
		t.Error("an allowed lookup answered None")
	}
}
