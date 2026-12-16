// Mochi server: the per-user learned directory. Rows are learned from
// claim-verified contact, confirmed on delivery success, and evicted only on
// terminal send failure or beyond the LRU cap - never by age.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"strings"
	"testing"
)

func test_directory_user(t *testing.T) *User {
	create_test_users_db(t)
	db := db_open("db/users.db")
	db.exec("create table if not exists entities (id text not null primary key, private text not null default '', fingerprint text not null default '', user text not null, parent text not null default '', class text not null default '', name text not null default '', privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	test_account("u-dir")
	return &User{UID: "u-dir"}
}

func TestDirectoryUserLifecycle(t *testing.T) {
	user := test_directory_user(t)
	entity := strings.Repeat("a", 50)
	peer := "12D3KooWTestPeerOne"

	directory_user_learn(user, entity, peer)
	rows := directory_user_peers(user, entity)
	if len(rows) != 1 || rows[0]["peer"] != peer {
		t.Fatalf("learned rows = %v, want one row for %q", rows, peer)
	}

	// Throttle: an immediate relearn must not move seen.
	db := db_user(user, "user")
	db.exec("update directory set seen=? where entity=?", now()-10, entity)
	directory_user_learn(user, entity, peer)
	if seen := db.integer("select seen from directory where entity=?", entity); int64(seen) > now()-5 {
		t.Errorf("seen moved within the refresh window: %d", seen)
	}

	// A stale row IS refreshed.
	db.exec("update directory set seen=? where entity=?", now()-2*directory_user_refresh, entity)
	directory_user_learn(user, entity, peer)
	if seen := db.integer("select seen from directory where entity=?", entity); int64(seen) < now()-5 {
		t.Errorf("stale row not refreshed: %d", seen)
	}

	// Confirm bumps a stale row the same way.
	db.exec("update directory set seen=? where entity=?", now()-2*directory_user_refresh, entity)
	directory_user_confirm(user, entity, peer)
	if seen := db.integer("select seen from directory where entity=?", entity); int64(seen) < now()-5 {
		t.Errorf("confirm did not refresh: %d", seen)
	}

	// A second peer for the same entity coexists (mid-move); freshest first.
	peer2 := "12D3KooWTestPeerTwo"
	directory_user_learn(user, entity, peer2)
	db.exec("update directory set seen=? where entity=? and peer=?", now()-1000, entity, peer)
	rows = directory_user_peers(user, entity)
	if len(rows) != 2 || rows[0]["peer"] != peer2 {
		t.Fatalf("freshest-first ordering broken: %v", rows)
	}

	// Terminal failure evicts exactly the dead row.
	directory_user_forget(user, entity, peer)
	rows = directory_user_peers(user, entity)
	if len(rows) != 1 || rows[0]["peer"] != peer2 {
		t.Fatalf("forget removed the wrong row: %v", rows)
	}

	// Local entities and self-peer rows are never learned.
	local := strings.Repeat("b", 50)
	db_open("db/users.db").exec("insert into entities (id, user) values (?, 'u-dir')", local)
	directory_user_learn(user, local, peer2)
	if got := directory_user_peers(user, local); len(got) != 0 {
		t.Errorf("learned a local entity: %v", got)
	}
}

// The queue's resolution calls confirm and forget on the Sender's read loop,
// which nothing recovers: a write the user's database refuses is reported, not
// raised.
func TestDirectoryUserResolutionSurvivesARefusedWrite(t *testing.T) {
	user := test_directory_user(t)
	entity := strings.Repeat("a", 50)
	peer := "12D3KooWTestPeerOne"
	directory_user_learn(user, entity, peer)
	db := db_user(user, "user")
	db.exec("create trigger refuse_update before update on directory begin select raise(fail, 'refused'); end")
	db.exec("create trigger refuse_delete before delete on directory begin select raise(fail, 'refused'); end")
	defer func() {
		if fault := recover(); fault != nil {
			t.Fatalf("THE POINT: a refused write in the learned directory's resolution panicked: %v", fault)
		}
	}()
	directory_user_confirm(user, entity, peer)
	directory_user_forget(user, entity, peer)
	if rows := directory_user_peers(user, entity); len(rows) != 1 {
		t.Errorf("CONTROL: the refused delete removed the row: %v", rows)
	}
}

func TestDirectoryUserCap(t *testing.T) {
	user := test_directory_user(t)
	db := db_user(user, "user")
	// Seed cap-1 old rows directly, then learn two fresh ones: total exceeds
	// the cap by one, and the eviction must take the oldest-seen row.
	for i := 0; i < directory_user_cap-1; i++ {
		db.exec("insert into directory (entity, peer, created, seen) values (?, 'p', ?, ?)",
			fmt.Sprintf("%050d", i), now(), int64(i))
	}
	fresh := strings.Repeat("c", 50)
	directory_user_learn(user, fresh, "12D3KooWFresh")
	fresh2 := strings.Repeat("d", 50)
	directory_user_learn(user, fresh2, "12D3KooWFresh")
	if total := db.integer("select count(*) from directory"); total != directory_user_cap {
		t.Errorf("cap not enforced: %d rows", total)
	}
	if got := directory_user_peers(user, fresh2); len(got) != 1 {
		t.Errorf("freshest row evicted instead of oldest")
	}
	if got := directory_user_peers(user, "%050d"); len(got) != 0 {
		_ = got
	}
	if remaining := db.integer("select count(*) from directory where entity=?", fmt.Sprintf("%050d", 0)); remaining != 0 {
		t.Errorf("oldest row survived the cap eviction")
	}
}

func TestEntityPeersForMerge(t *testing.T) {
	user := test_directory_user(t)
	udb := db_open("db/users.db")
	udb.exec("insert or replace into users (uid, username) values ('u-dir', 'dir@test')")
	sender := strings.Repeat("e", 50)
	udb.exec("insert into entities (id, user, class) values (?, 'u-dir', 'person')", sender)

	// Public directory knows nothing about this private target.
	ddb := db_open("db/directory.db")
	ddb.exec("create table if not exists entries ( entity text not null, peer text not null, seen integer not null )")

	target := strings.Repeat("f", 50)
	directory_user_learn(user, target, "12D3KooWPrivateHome")

	peers := entity_peers_for(sender, target)
	if len(peers) != 1 || peers[0] != "12D3KooWPrivateHome" {
		t.Fatalf("merge did not resolve the private target: %v", peers)
	}

	// A fresher public row outranks the learned one.
	ddb.exec("insert into entries (entity, peer, seen) values (?, '12D3KooWPublicNew', ?)", target, now()+100)
	peers = entity_peers_for(sender, target)
	if len(peers) != 2 || peers[0] != "12D3KooWPublicNew" {
		t.Fatalf("freshest-first merge broken: %v", peers)
	}

	// No sender context: public rows only.
	peers = entity_peers_for("", target)
	if len(peers) != 1 || peers[0] != "12D3KooWPublicNew" {
		t.Fatalf("anonymous resolution leaked user rows: %v", peers)
	}
}

// A locally-owned entity resolves to the self-loop only, on both
// entity_peers_for and entity_peers_failover_for; a learned row is never
// appended. directory_user_learn refuses local entities, so the fixture row is
// inserted directly.
func TestLocalEntityResolutionIgnoresLearnedGhosts(t *testing.T) {
	orig := net_id
	net_id = "self"
	defer func() { net_id = orig }()
	user := test_directory_user(t)
	udb := db_open("db/users.db")
	udb.exec("insert or replace into users (uid, username) values ('u-dir', 'dir@test')")
	viewer := strings.Repeat("e", 50)
	udb.exec("insert into entities (id, user, class) values (?, 'u-dir', 'person')", viewer)

	// A locally-owned feed, and a stale ghost row the viewer learned before
	// the learn-guard shipped.
	feed := strings.Repeat("a", 50)
	udb.exec("insert into entities (id, user, class, privacy) values (?, 'owner', 'feed', 'public')", feed)
	db_user(user, "user").exec("insert into directory (entity, peer, created, seen) values (?, '12D3KooWGhostDrill', ?, ?)", feed, now(), now())

	if got := entity_peers_failover_for(viewer, feed); len(got) != 1 || got[0] != net_id {
		t.Errorf("RPC/stream resolution to a local feed must be self-loop only, got %v", got)
	}
	if got := entity_peers_for(viewer, feed); len(got) != 1 || got[0] != net_id {
		t.Errorf("delivery to a local feed must be self-loop only, got %v", got)
	}
}

// The gate predicate shared by mochi.remote.ping and mochi.entity.info: a
// private local entity is "foreign" to an unrelated caller (blocked), but not
// to its owner; public entities and remote entities are never foreign.
// request/stream and delivery are NOT gated — the bare liveness probe and the
// description are, because both would otherwise confirm the entity to someone
// with no relationship to it.
func TestPrivateLocalForeign(t *testing.T) {
	create_test_users_db(t)
	db := db_open("db/users.db")
	db.exec("create table if not exists entities (id text not null primary key, private text not null default '', fingerprint text not null default '', user text not null, parent text not null default '', class text not null default '', name text not null default '', privacy text not null default 'public', data text not null default '', published integer not null default 0)")

	priv := strings.Repeat("a", 50)
	pub := strings.Repeat("b", 50)
	owner_ent := strings.Repeat("c", 50)
	other_ent := strings.Repeat("d", 50)
	remote := strings.Repeat("e", 50) // not in entities -> not local
	db.exec("insert into entities (id, user, class, privacy) values (?, 'owner', 'feed', 'private')", priv)
	db.exec("insert into entities (id, user, class, privacy) values (?, 'owner', 'feed', 'public')", pub)
	db.exec("insert into entities (id, user, class, privacy) values (?, 'owner', 'person', 'public')", owner_ent)
	db.exec("insert into entities (id, user, class, privacy) values (?, 'other', 'person', 'public')", other_ent)

	if !entity_private_local_foreign(other_ent, priv) {
		t.Error("private local entity should be foreign to an unrelated caller (ping blocked)")
	}
	if entity_private_local_foreign(owner_ent, priv) {
		t.Error("a private entity must NOT be foreign to its own owner")
	}
	if entity_private_local_foreign(other_ent, pub) {
		t.Error("a public entity is never foreign")
	}
	if entity_private_local_foreign(other_ent, remote) {
		t.Error("a non-local (remote/unknown) entity is never foreign")
	}
	if !entity_private_local_foreign("", priv) {
		t.Error("anonymous caller must be treated as foreign to a private entity")
	}

	// The general resolvers are deliberately UN-gated (request/stream/delivery
	// must reach a private local entity; the app handler is the access gate).
	if got := entity_peers_failover_for(other_ent, priv); len(got) != 1 || got[0] != net_id {
		t.Errorf("request/stream resolution must still self-loop to a private local entity: %v", got)
	}
	if got := entity_peers_for(other_ent, priv); len(got) != 1 || got[0] != net_id {
		t.Errorf("delivery to a private local entity must still self-loop: %v", got)
	}
}
