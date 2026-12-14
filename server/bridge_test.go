// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/spec"
	sl "go.starlark.net/starlark"
)

// bridge_test_left reports whether a remote server was told a stand-in left.
func bridge_test_left(r *matrix_remote, standin string) bool {
	for _, event := range r.received_of(spec.MRoomMember, standin) {
		if membership, _ := event.Membership(); membership == spec.Leave {
			return true
		}
	}
	return false
}

// TestMatrixRelaysGoWithTheUser: a user deleted takes their Matrix relays
// with them, as closing each does: every stand-in leaves the room, the room
// is relayed no more, and their stand-ins go at once. The stand-ins were all
// that made the domain one this server speaks for on Matrix, and the room's
// other server is unreachable for longer than anything waits: the leaves go
// out all the same once it can be reached, signed as the domain and checked
// by its keys, after which the domain is no longer one this server sends as.
// A user suspended before they were deleted is no different.
func TestMatrixRelaysGoWithTheUser(t *testing.T) {
	for _, suspended := range []bool{false, true} {
		t.Run(fmt.Sprintf("suspended %v", suspended), func(t *testing.T) { bridge_test_gone(t, suspended) })
	}
}

func bridge_test_gone(t *testing.T, suspended bool) {
	t.Helper()
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread, _ := matrix_bridge_env(t, alice)
	fn := sl.NewBuiltin("test", nil)
	bob := r.user("bob")
	member := "1MemberEntityForTheGoneTestXXXXXXXXXXXXXXXXXXXXXXXX"
	made := decoded(t)(api_bridge_create(thread, fn, sl.Tuple{sl.String("chat1"), sl.String("Group"), sl.NewList([]sl.Value{sl.String(bob)})}, []sl.Tuple{{sl.String("members"), sl_encode([]any{map[string]any{"entity": member, "name": "Member"}})}}))
	room, _ := made["room"].(string)
	if room == "" {
		t.Fatalf("create = %v", made)
	}
	matrix_remote_join(t, r, room, bob)
	standins := []string{bridge_of(room).standin, "@mochi-" + fmt.Sprintf("%x", fingerprint(member)) + ":example.com"}
	for _, standin := range standins {
		if rooms_membership(room, standin) != spec.Join {
			t.Fatalf("CONTROL: %s is not in the room", standin)
		}
	}
	// The domain is this server's on Matrix through the stand-ins alone.
	networks_database().exec("delete from actors where id='m1'")
	if !federation_local("example.com") {
		t.Fatal("CONTROL: the stand-ins do not make the domain this server's")
	}
	// The room's other server cannot be reached for an hour, as far as the
	// worker sending to it knows.
	destination := string(r.name)
	wait(t, "what the room sent the other server so far gone", func() bool {
		return networks_database().integer("select count(*) from outbox where destination=?", destination) == 0
	})
	networks_database().exec("insert into destinations (name, failures, retry) values (?, 1, ?) on conflict(name) do update set retry=excluded.retry", destination, now()+3600)

	if suspended {
		user_suspend(alice.UID)
	}
	// The rest of core's schema, which a purge goes through.
	db_create()
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if bridge_of(room) != nil {
		t.Error("THE POINT: a deleted user's room is still relayed")
	}
	for _, standin := range standins {
		if bridge_standin_of(standin) != nil {
			t.Errorf("THE POINT: the deleted user's stand-in %s is still kept", standin)
		}
	}
	if federation_local("example.com") {
		t.Fatal("CONTROL: the domain is still one this server speaks for")
	}
	if bridge_test_left(r, standins[0]) || bridge_test_left(r, standins[1]) {
		t.Fatal("CONTROL: the leaves went while the other server could not be reached")
	}
	get := func(path string) int {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "http://example.com"+path, nil)
		if !federation_route(c) {
			return 0
		}
		return w.Code
	}
	if federation_identity_of("example.com") == nil || get("/.well-known/matrix/server") != 200 || get("/_matrix/key/v2/server") != 200 {
		t.Errorf("THE POINT: the domain is not found, or its keys not answered for, while its leaves wait: %d %d", get("/.well-known/matrix/server"), get("/_matrix/key/v2/server"))
	}
	// Asked of an event, unsigned: refused for want of a signature, not as
	// no server's.
	event := "/_matrix/federation/v1/event/$unknown"
	if status := get(event); status == 404 || status == 0 {
		t.Errorf("THE POINT: the domain is not asked of its events while its leaves wait: %d", status)
	}

	// The other server is reached again.
	networks_database().exec("update destinations set retry=0 where name=?", destination)
	federation_worker_start(destination)
	wait(t, "THE POINT: the room's other server told each stand-in left, the leaves checked by the domain's keys", func() bool {
		return bridge_test_left(r, standins[0]) && bridge_test_left(r, standins[1])
	})
	wait(t, "THE POINT: the domain no longer one this server sends as, its leaves sent", func() bool {
		return federation_identity_of("example.com") == nil && get("/_matrix/key/v2/server") == 404 && get("/.well-known/matrix/server") == 0 && get(event) == 404
	})
}

// TestMatrixRelayKeepsItsDomain: a relayed room's stand-ins are made on the
// domain of the user's first hosted Matrix account and stay there once
// another account is added, even one that comes first (one a restore brings
// keeps its own creation time): a member seated after is seated as a
// stand-in on the room's domain.
func TestMatrixRelayKeepsItsDomain(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread, _ := matrix_bridge_env(t, alice)
	fn := sl.NewBuiltin("test", nil)
	made := decoded(t)(api_bridge_create(thread, fn, sl.Tuple{sl.String("chat1"), sl.String("Group"), sl.NewList([]sl.Value{sl.String(r.user("bob"))})}, nil))
	room, _ := made["room"].(string)
	if room == "" || !strings.HasSuffix(bridge_of(room).standin, ":example.com") {
		t.Fatalf("CONTROL: create = %v", made)
	}

	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.net', 1, 1, 1)")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.net', 'alice', 'u-alice', 'handle', 1)")
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', '', '@alice:example.net', ?, 0, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "example.net"}))
	actor_register(alice, "m3", "matrix", "example.net", "alice")
	networks_database().exec("update actors set created=0 where id='m3'")
	if domain := bridge_domain(alice); domain != "example.net" {
		t.Fatalf("CONTROL: the account first now is on %q, not example.net", domain)
	}

	member := "1DanaEntityForTheBridgeDomainTestXXXXXXXXXXXXXXXXX"
	seated, err := api_bridge_member(thread, fn, sl.Tuple{sl.String(room), sl.String(member), sl.String("Dana")}, nil)
	standin, _ := sl.AsString(seated)
	if err != nil || standin != "@mochi-"+fmt.Sprintf("%x", fingerprint(member))+":example.com" || rooms_membership(room, standin) != spec.Join {
		t.Errorf("THE POINT: the member seated after the account was added = %v %v, want a stand-in on example.com in the room", seated, err)
	}
}

// TestMatrixRelayRedactions: a relayed room's redaction comes to the relaying
// user only where the server applied it: one by a person of another server
// with no power over the message it names is kept unapplied and not passed
// on, and its sender's own is.
func TestMatrixRelayRedactions(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	elsewhere := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread, log := matrix_bridge_env(t, alice)
	fn := sl.NewBuiltin("test", nil)
	bob, carol := r.user("bob"), elsewhere.user("carol")
	made := decoded(t)(api_bridge_create(thread, fn, sl.Tuple{sl.String("chat1"), sl.String("Group"), sl.NewList([]sl.Value{sl.String(bob), sl.String(carol)})}, nil))
	room, _ := made["room"].(string)
	if room == "" {
		t.Fatalf("CONTROL: create = %v", made)
	}
	matrix_remote_join(t, r, room, bob)
	matrix_remote_join(t, elsewhere, room, carol)
	hello := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "hello group"})
	r.push(t, "hello", hello)
	log.find(t, "message", func(e map[string]any) bool { return e["id"] == hello.EventID() })
	deleted := func() bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "delete" && e["id"] == hello.EventID() })) > 0
	}

	refused := elsewhere.redaction(room, carol, hello.EventID())
	elsewhere.push(t, "refused", refused)
	marker := elsewhere.event(room, carol, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "marker"})
	elsewhere.push(t, "marker", marker)
	log.find(t, "message", func(e map[string]any) bool { return e["id"] == marker.EventID() })
	if !rooms_known(refused.EventID()) || rooms_event(hello.EventID()).Redacted() {
		t.Fatal("CONTROL: carol's redaction was not taken unapplied")
	}
	if deleted() {
		t.Error("THE POINT: the relaying user was passed a redaction its sender may not make")
	}

	own := r.redaction(room, bob, hello.EventID())
	r.push(t, "own", own)
	wait(t, "THE POINT: bob's redaction of his own message passed on", deleted)
}

// TestMatrixRelayOnServedDomains: once the domain of the user's first hosted
// Matrix account is deleted, a new relayed room is made on the domain of the
// next account, and once no domain of theirs is served, relaying is offered
// no more and no room is made.
func TestMatrixRelayOnServedDomains(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread, _ := matrix_bridge_env(t, alice)
	fn := sl.NewBuiltin("test", nil)
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.net', 1, 1, 1)")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.net', 'alice', 'u-alice', 'handle', 1)")
	db_user_brief(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', '', '@alice:example.net', ?, 2, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "example.net"}))
	actor_register(alice, "m3", "matrix", "example.net", "alice")
	networks_database().exec("update actors set created=created+1 where id='m3'")
	people := sl.NewList([]sl.Value{sl.String(r.user("bob"))})
	create := func(chat string) string {
		made, err := api_bridge_create(thread, fn, sl.Tuple{sl.String(chat), sl.String("Group"), people}, nil)
		if err != nil || made == sl.None {
			return ""
		}
		room, _ := decoded(t)(made, nil)["room"].(string)
		if b := bridge_of(room); b != nil {
			return b.standin
		}
		return ""
	}
	available := func() sl.Value {
		answer, _ := api_bridge_available(thread, fn, nil, nil)
		return answer
	}

	if standin := create("chat1"); !strings.HasSuffix(standin, ":example.com") {
		t.Fatalf("CONTROL: the first relayed room's stand-in = %q, want one on example.com", standin)
	}

	if err := domain_delete("example.com"); err != nil {
		t.Fatal(err)
	}
	if standin := create("chat2"); !strings.HasSuffix(standin, ":example.net") {
		t.Errorf("THE POINT: the relayed room made once example.com was deleted has its stand-in %q, want one on example.net", standin)
	}
	if available() != sl.True {
		t.Error("THE POINT: relaying not offered with example.net served")
	}

	if err := domain_delete("example.net"); err != nil {
		t.Fatal(err)
	}
	if available() != sl.False {
		t.Error("THE POINT: relaying offered with no domain of the user's served")
	}
	if standin := create("chat3"); standin != "" {
		t.Errorf("THE POINT: a room made with no domain of the user's served, its stand-in %q", standin)
	}
}

// TestMatrixRelayStandinKept: a stand-in of a deleted user's that another
// user's relayed room has in it too leaves only the deleted user's room, and
// is kept, the other user's from then on.
func TestMatrixRelayStandinKept(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	thread, _ := matrix_bridge_env(t, alice)
	fn := sl.NewBuiltin("test", nil)
	administrator := user_by_uid("u-root")
	// The other user relays on the domain of their own hosted Matrix
	// account, no domain being the server's own.
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'root', 'u-root', 'handle', 1)")
	db_user(administrator, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m2', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "root", "domain": "example.com"}))
	actor_register(administrator, "m2", "matrix", "example.com", "root")
	other := linked_thread(administrator)
	if app, _ := other.Local("app").(*App); app != nil {
		permission_grant(administrator, app.id, "bridge/write")
	}
	shared := "1SharedEntityForTheKeptTestXXXXXXXXXXXXXXXXXXXXXXXX"
	members := []sl.Tuple{{sl.String("members"), sl_encode([]any{map[string]any{"entity": shared, "name": "Shared"}})}}
	people := sl.NewList([]sl.Value{sl.String(r.user("bob"))})
	mine := decoded(t)(api_bridge_create(thread, fn, sl.Tuple{sl.String("chat1"), sl.String("Mine"), people}, members))["room"].(string)
	theirs := decoded(t)(api_bridge_create(other, fn, sl.Tuple{sl.String("chat2"), sl.String("Theirs"), people}, members))["room"].(string)
	standin := "@mochi-" + fmt.Sprintf("%x", fingerprint(shared)) + ":example.com"
	if row := bridge_standin_of(standin); row == nil || row_string(row, "user") != alice.UID || rooms_membership(mine, standin) != spec.Join || rooms_membership(theirs, standin) != spec.Join {
		t.Fatalf("CONTROL: the shared stand-in, alice's, in both rooms: %v", row)
	}
	own := bridge_of(mine).standin

	db_create()
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if rooms_membership(theirs, standin) != spec.Join || bridge_of(theirs) == nil {
		t.Error("THE POINT: the stand-in left the other user's room")
	}
	if row := bridge_standin_of(standin); row == nil || row_string(row, "user") != administrator.UID {
		t.Errorf("THE POINT: the stand-in in the other user's room is not theirs to keep: %v", row)
	}
	if bridge_standin_of(own) != nil {
		t.Error("THE POINT: the deleted user's own stand-in is still kept")
	}
}
