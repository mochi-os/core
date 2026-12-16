// Mochi server: directory unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/fxamacker/cbor/v2"
	p2p_crypto "github.com/libp2p/go-libp2p/core/crypto"
	p2p_peer "github.com/libp2p/go-libp2p/core/peer"
	sl "go.starlark.net/starlark"
)

// The directory is one row per (entity, peer), self-verifying: entry_store
// checks the entity's signature before storing. These tests mint real ed25519
// keys and libp2p host identities so the verification paths run for real.

func setup_directory_test(t *testing.T) {
	setup_replication_test(t) // sets data_dir + net_id="self"
	// This host as a peer id, as entry_store checks a row's peer is: a row
	// naming it is an echo, for the ghost branch.
	net_id = "12D3KooWDirectoryTestHostAAAAAAAAAAAAAAAAAAAAAAAAAAA"
	protocol2_init() // canonical_encoder for the signables
	// entry_store refuses a row when the ownership check itself errors, so the
	// entities table has to exist or every store fails.
	setup_users_test_schema()
	db := db_open("db/directory.db")
	db.exec(entries_schema)
	db.exec(withdrawals_schema)
	db.exec(tombstones_schema)
	db.exec(cursors_schema)
}

// test_identity mints an entity keypair. The entity id IS the public key.
func test_identity(t *testing.T) (string, ed25519.PrivateKey) {
	t.Helper()
	public, private, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("entity keygen: %v", err)
	}
	return base58_encode(public), private
}

// test_host mints a libp2p host identity whose peer id self-certifies.
func test_host(t *testing.T) (string, p2p_crypto.PrivKey) {
	t.Helper()
	private, _, err := p2p_crypto.GenerateKeyPairWithReader(p2p_crypto.Ed25519, 256, rand.Reader)
	if err != nil {
		t.Fatalf("host keygen: %v", err)
	}
	id, err := p2p_peer.IDFromPrivateKey(private)
	if err != nil {
		t.Fatalf("host id: %v", err)
	}
	return id.String(), private
}

// test_entry builds a row as its signed announcement: the entity signs the
// whole message, and the row stores the id/expires/signature so it verifies
// identically off-frame. host is accepted so callers can mint a peer that
// does NOT hold the entity key, which the hijack test needs.
func test_entry(t *testing.T, entity string, key ed25519.PrivateKey, peer string, host p2p_crypto.PrivKey, name string, version, created, seen int64) *Entry {
	t.Helper()
	en := &Entry{
		Entity:  entity,
		Peer:    peer,
		Name:    name,
		Class:   "person",
		Data:    "x",
		Version: version,
		Created: created,
		Seen:    seen,
		Message: "msg-" + peer,
		Expires: i64toa(now() + pubsub_expires_ttl),
	}
	signable, err := pubsub_signable(en.Message, entity, "directory", "publish", en.Expires, entry_content(en))
	if err != nil {
		t.Fatalf("pubsub_signable: %v", err)
	}
	en.Signature = base58_encode(ed25519.Sign(key, signable))
	return en
}

// TestEntryStoreHostHijack: the signature covers peer, so a stranger cannot
// claim to host an entity it holds no keys for. Replaying a genuine row with
// its own peer id substituted must fail, and so must signing that claim with
// its own entity key.
func TestEntryStoreHostHijack(t *testing.T) {
	setup_directory_test(t)

	entity, key := test_identity(t)
	real_peer, real_host := test_host(t)
	rogue_peer, rogue_host := test_host(t)

	base := now() - 100
	real_row := test_entry(t, entity, key, real_peer, real_host, "Real", 100, 100, base)
	if !entry_store(real_row, "test") {
		t.Fatal("the entity's own row must be stored")
	}

	// Replay the genuine row with ONLY the peer substituted — every other
	// field, and the signature itself, byte-identical. If the signable did
	// not cover peer this would verify and be stored under the rogue's peer,
	// which is the whole attack.
	replay := *real_row
	replay.Peer = rogue_peer
	if entry_store(&replay, "test") {
		t.Error("a row whose peer was swapped must be refused")
	}

	// Signing the claim with a key the rogue does control proves nothing:
	// verification is against the entity id, not the signer's choice.
	_, other := test_identity(t)
	forged := test_entry(t, entity, other, rogue_peer, rogue_host, "Real", 100, 100, base+100)
	if entry_store(forged, "test") {
		t.Error("a row signed with the wrong key must be refused")
	}

	db := db_open("db/directory.db")
	var peer string
	if row, _ := db.row("select peer from entries where entity=?", entity); row != nil {
		peer, _ = row["peer"].(string)
	}
	if peer != real_peer {
		t.Errorf("entity should still resolve to its real host, got peer %q", peer)
	}
}

// add_entry inserts a bare row directly — for cleanup/routing tests that
// exercise paths which read rows but never verify them.
func add_entry(t *testing.T, entity, peer string, seen int64) {
	t.Helper()
	db := db_open("db/directory.db")
	db.exec("insert or replace into entries (entity, peer, name, class, version, created, seen) values (?, ?, 'n', 'person', 1, 1, ?)", entity, peer, seen)
}

// --- entry_store: verification gate ---

// TestEntryStoreVerified: a fully-signed row from another peer is stored
// with its fields intact and the fingerprint derived locally.
func TestEntryStoreVerified(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	peer, hk := test_host(t)
	en := test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, now())

	if !entry_store(en, "test") {
		t.Fatal("verified row was not stored")
	}
	db := db_open("db/directory.db")
	row, _ := db.row("select * from entries where entity=? and peer=?", entity, peer)
	if row == nil {
		t.Fatal("no row stored")
	}
	if n, _ := row["name"].(string); n != "Alice" {
		t.Errorf("name = %q, want Alice", n)
	}
	if fp, _ := row["fingerprint"].(string); fp != fingerprint(entity) {
		t.Errorf("fingerprint = %q, want locally-derived %q", fp, fingerprint(entity))
	}
}

// TestEntryStoreRejectsSelf: this host is authoritative for its own rows;
// a replayed copy of our row must not be stored by the receive path.
func TestEntryStoreRejectsSelf(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	_, hk := test_host(t)
	en := test_entry(t, entity, ek, net_id, hk, "Alice", 100, 50, now())

	if entry_store(en, "test") {
		t.Error("row naming net_id was stored; want refused")
	}
}

// TestEntryStoreRejectsTamperedContent: flipping a content fact after
// signing must fail the entity signature.
func TestEntryStoreRejectsTamperedContent(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	peer, hk := test_host(t)
	en := test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, now())
	en.Name = "Mallory"

	if entry_store(en, "test") {
		t.Error("tampered content was stored; want content-signature failure")
	}
}

// TestEntryStoreRejectsTamperedAttestation: flipping the claim freshness
// after attestation must fail the host signature.
func TestEntryStoreRejectsTamperedAttestation(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	peer, hk := test_host(t)
	en := test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, now()-600)
	en.Seen = now() // claim fresher than attested

	if entry_store(en, "test") {
		t.Error("tampered attestation was stored; want attestation failure")
	}
}

// TestEntryStoreRejectsWrongPeer: an attestation signed by one host cannot
// be presented as another peer's row — the peer id is the verification key.
func TestEntryStoreRejectsWrongPeer(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	peer, hk := test_host(t)
	other, _ := test_host(t)
	en := test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, now())
	en.Peer = other // claim grafted onto a different peer

	if entry_store(en, "test") {
		t.Error("row with another peer's attestation was stored; want refused")
	}
}

// --- entry_store: ordering ---

// TestEntryStoreOrdering: content LWW by version; equal version with newer
// seen is an attestation refresh and replaces; equal version and seen is a
// re-flood and is dropped; older version is always dropped.
func TestEntryStoreOrdering(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	peer, hk := test_host(t)
	db := db_open("db/directory.db")
	base := now() - 100

	if !entry_store(test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, base), "test") {
		t.Fatal("seed row not stored")
	}
	if !entry_store(test_entry(t, entity, ek, peer, hk, "Alice Smith", 200, 50, base+1), "test") {
		t.Error("newer version was not stored")
	}
	if entry_store(test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, base+2), "test") {
		t.Error("older version was stored; want dropped")
	}
	if entry_store(test_entry(t, entity, ek, peer, hk, "Different", 200, 50, base+1), "test") {
		t.Error("equal version + equal seen was stored; want dropped")
	}
	if !entry_store(test_entry(t, entity, ek, peer, hk, "Alice Smith", 200, 50, base+60), "test") {
		t.Error("attestation refresh (same version, newer seen) was not stored")
	}
	row, _ := db.row("select name, seen from entries where entity=? and peer=?", entity, peer)
	if n, _ := row["name"].(string); n != "Alice Smith" {
		t.Errorf("final name = %q, want Alice Smith", n)
	}
	if s := row_int(row, "seen"); s != base+60 {
		t.Errorf("final seen = %d, want %d", s, base+60)
	}
}

// --- delete event ---

// dir_delete_event builds a directory/delete event with a host-key
// attestation, as directory_delete_event receives it from the peer it names.
func dir_delete_event(t *testing.T, entity, peer string, host p2p_crypto.PrivKey, when int64) *Event {
	t.Helper()
	signable, err := entry_delete_signable(entity, peer, when)
	if err != nil {
		t.Fatalf("entry_delete_signable: %v", err)
	}
	sig, err := host.Sign(signable)
	if err != nil {
		t.Fatalf("host sign: %v", err)
	}
	return &Event{
		service: "directory",
		event:   "delete",
		origin:  peer,
		content: map[string]any{
			"entity":      entity,
			"peer":        peer,
			"time":        i64toa(when),
			"attestation": base58_encode(sig),
		},
	}
}

// TestDirectoryDeleteEvent: a host-signed withdrawal removes that peer's
// row when the row's seen <= the delete time, keeps a fresher row, never
// touches other peers' rows, and rejects an attestation by the wrong host.
func TestDirectoryDeleteEvent(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	peer, hk := test_host(t)
	other, ohk := test_host(t)
	db := db_open("db/directory.db")
	base := now() - 100

	entry_store(test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, base), "test")
	entry_store(test_entry(t, entity, ek, other, ohk, "Alice", 100, 50, base), "test")

	// Wrong key: attestation by `other` claiming to withdraw `peer`.
	directory_delete_event(dir_delete_event(t, entity, peer, ohk, base+1))
	if n := db.integer("select count(*) from entries where entity=? and peer=?", entity, peer); n != 1 {
		t.Error("withdrawal with another host's key removed the row; want kept")
	}

	// Correct withdrawal removes only peer's row.
	directory_delete_event(dir_delete_event(t, entity, peer, hk, base+1))
	if n := db.integer("select count(*) from entries where entity=? and peer=?", entity, peer); n != 0 {
		t.Error("valid withdrawal did not remove the row")
	}
	if n := db.integer("select count(*) from entries where entity=? and peer=?", entity, other); n != 1 {
		t.Error("withdrawal removed another peer's row")
	}

	// A row fresher than the delete time survives (the peer re-joined).
	entry_store(test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, base+50), "test")
	directory_delete_event(dir_delete_event(t, entity, peer, hk, base+10))
	if n := db.integer("select count(*) from entries where entity=? and peer=?", entity, peer); n != 1 {
		t.Error("stale withdrawal removed a fresher row; want kept")
	}
}

// --- dead-peer cleanup ---

// setup_directory_cleanup_test extends setup_directory_test with the
// queue + peers schemas that directory_forget_peer touches.
func setup_directory_cleanup_test(t *testing.T) {
	setup_directory_test(t)
	queue_test_table()
	pdb := db_open("db/peers.db")
	pdb.exec("create table if not exists peers ( id text not null, address text not null, updated integer not null, primary key (id, address) )")
}

// reset_caches clears the in-memory peer caches between tests; they're
// package-level so test order would otherwise leak state.
func reset_caches(t *testing.T) {
	t.Helper()
	peer_reachability_lock.Lock()
	peer_reachability = map[string]PeerReachability{}
	peer_reachability_lock.Unlock()
	peer_reconnect_lock.Lock()
	peer_reconnects = map[string]PeerReconnect{}
	peer_reconnect_lock.Unlock()
	peers_lock.Lock()
	peers = map[string]Peer{}
	peers_lock.Unlock()
}

// TestDirectoryForgetPeerClearsAllStores: directory_forget_peer must
// remove the dead peer's rows from directory.db.entries, queue.db
// (target=peer), peers.db (id=peer), AND the three in-memory caches.
// One peer's removal must not touch other peers' rows.
func TestDirectoryForgetPeerClearsAllStores(t *testing.T) {
	setup_directory_cleanup_test(t)
	defer reset_caches(t)

	dead := "12D3KooWFakeDeadPeerForForgetTest"
	live := "12D3KooWFakeLivePeerKeptAfterCleanup"

	ddb := db_open("db/directory.db")
	qdb := db_open("db/queue.db")
	pdb := db_open("db/peers.db")

	// Two dead-peer rows, one live-peer row in each table.
	for _, e := range []string{"ent-A", "ent-B"} {
		add_entry(t, e, dead, now()-86400)
	}
	add_entry(t, "ent-C", live, now())
	for i, target := range []string{dead, dead, live} {
		qdb.exec(`insert into queue (id, type, target, from_entity, to_entity, service, event, next_retry, created, priority)
			values (?, 'direct', ?, '', '', 't', 'm', ?, ?, ?)`,
			fmt.Sprintf("q-%d", i), target, now()-1, now()-100, priority_interactive)
	}
	pdb.exec("insert into peers (id, address, updated) values (?, ?, ?)", dead, "/ip4/1.1.1.1/tcp/1443", now())
	pdb.exec("insert into peers (id, address, updated) values (?, ?, ?)", dead, "/ip4/2.2.2.2/tcp/1443", now())
	pdb.exec("insert into peers (id, address, updated) values (?, ?, ?)", live, "/ip4/3.3.3.3/tcp/1443", now())
	peer_reachability_lock.Lock()
	peer_reachability[dead] = PeerReachability{ConsecutiveFailures: 99, LastAttempt: now()}
	peer_reachability_lock.Unlock()
	peer_reconnect_lock.Lock()
	peer_reconnects[dead] = PeerReconnect{NextRetry: now()}
	peer_reconnect_lock.Unlock()
	peers_lock.Lock()
	peers[dead] = Peer{ID: dead}
	peer_stranger_add(dead, "directory forget test", now())
	peers_lock.Unlock()
	t.Cleanup(func() {
		peers_lock.Lock()
		peer_stranger_remove(dead)
		peers_lock.Unlock()
	})

	directory_forget_peer(dead)

	if n := ddb.integer("select count(*) from entries where peer=?", dead); n != 0 {
		t.Errorf("entries rows for dead peer after forget = %d, want 0", n)
	}
	if n := qdb.integer("select count(*) from queue where target=?", dead); n != 0 {
		t.Errorf("queue rows for dead peer after forget = %d, want 0", n)
	}
	if n := pdb.integer("select count(*) from peers where id=?", dead); n != 0 {
		t.Errorf("peers rows for dead peer after forget = %d, want 0", n)
	}
	if n := ddb.integer("select count(*) from entries where peer=?", live); n != 1 {
		t.Errorf("entries rows for live peer after forget = %d, want 1 (must not touch other peers)", n)
	}
	if n := qdb.integer("select count(*) from queue where target=?", live); n != 1 {
		t.Errorf("queue rows for live peer after forget = %d, want 1", n)
	}
	if n := pdb.integer("select count(*) from peers where id=?", live); n != 1 {
		t.Errorf("peers rows for live peer after forget = %d, want 1", n)
	}
	if peer_is_silent(dead) {
		t.Error("silent-cache still marks dead peer; peer_mark_reachable should have cleared it")
	}
	peer_reconnect_lock.Lock()
	_, sched := peer_reconnects[dead]
	peer_reconnect_lock.Unlock()
	if sched {
		t.Error("peer_reconnects still has dead peer scheduled")
	}
	peers_lock.Lock()
	_, in_peers := peers[dead]
	_, strange := peer_strangers[dead]
	counted := peer_sources["directory forget test"]
	peers_lock.Unlock()
	if in_peers {
		t.Error("peers map still has dead peer")
	}
	if strange || counted != 0 {
		t.Error("THE POINT: the registry let the dead peer go but still counts it a stranger")
	}
}

// TestDirectoryCleanupDeadPeersSkipsFreshSeen: a peer whose latest
// `seen` is recent must NOT be forgotten even if peer_is_silent says
// it's unreachable. The two criteria together prevent forgetting a
// peer that's only briefly offline.
func TestDirectoryCleanupDeadPeersSkipsFreshSeen(t *testing.T) {
	setup_directory_cleanup_test(t)
	defer reset_caches(t)

	silent_but_recent := "12D3KooWFakeSilentButRecentlySeenPeer"
	add_entry(t, "ent-X", silent_but_recent, now()-3600) // 1h ago

	// Mark silent (cache positive), but seen is fresh.
	peer_reachability_lock.Lock()
	peer_reachability[silent_but_recent] = PeerReachability{
		ConsecutiveFailures: peer_silent_failure_threshold + 10,
		LastAttempt:         now(),
	}
	peer_reachability_lock.Unlock()

	directory_cleanup_dead_peers()

	ddb := db_open("db/directory.db")
	if n := ddb.integer("select count(*) from entries where peer=?", silent_but_recent); n != 1 {
		t.Errorf("recently-seen but silent peer was forgotten (rows now=%d); want kept", n)
	}
}

// TestDirectoryCleanupDeadPeersSkipsLiveCache: a peer whose latest
// `seen` is ancient but is NOT in the silent-cache (e.g. server just
// restarted, cache empty) must NOT be forgotten yet — the next hourly
// sweep will re-evaluate once the silent-cache rebuilds.
func TestDirectoryCleanupDeadPeersSkipsLiveCache(t *testing.T) {
	setup_directory_cleanup_test(t)
	defer reset_caches(t)

	stale_but_unsilenced := "12D3KooWFakeStaleButNotYetSilencedPeer"
	add_entry(t, "ent-X", stale_but_unsilenced, now()-directory_location_age_maximum-1)

	// silent-cache is empty (cold).
	directory_cleanup_dead_peers()

	ddb := db_open("db/directory.db")
	if n := ddb.integer("select count(*) from entries where peer=?", stale_but_unsilenced); n != 1 {
		t.Errorf("stale-but-unsilenced peer was forgotten (rows now=%d); want kept until silent-cache confirms unreachable", n)
	}
}

// TestDirectoryCleanupDeadPeersForgetsStaleAndSilent: a peer that
// meets BOTH criteria — seen > max_age old AND silent-cache positive —
// must be forgotten.
func TestDirectoryCleanupDeadPeersForgetsStaleAndSilent(t *testing.T) {
	setup_directory_cleanup_test(t)
	defer reset_caches(t)

	dead := "12D3KooWFakeStaleSilentDeadPeer"
	add_entry(t, "ent-X", dead, now()-directory_location_age_maximum-1)

	peer_reachability_lock.Lock()
	peer_reachability[dead] = PeerReachability{
		ConsecutiveFailures: peer_silent_failure_threshold + 10,
		LastAttempt:         now(),
	}
	peer_reachability_lock.Unlock()

	directory_cleanup_dead_peers()

	ddb := db_open("db/directory.db")
	if n := ddb.integer("select count(*) from entries where peer=?", dead); n != 0 {
		t.Errorf("stale+silent peer was NOT forgotten (rows now=%d); want 0", n)
	}
}

// TestDirectoryCleanupDeadPeersSkipsBootstrap: bootstrap peers are
// trusted infrastructure and must never be forgotten regardless of
// silent/stale state.
func TestDirectoryCleanupDeadPeersSkipsBootstrap(t *testing.T) {
	setup_directory_cleanup_test(t)
	defer reset_caches(t)

	bootstrap_id := peers_bootstrap[0].ID
	add_entry(t, "ent-X", bootstrap_id, now()-directory_location_age_maximum-1)

	peer_reachability_lock.Lock()
	peer_reachability[bootstrap_id] = PeerReachability{
		ConsecutiveFailures: peer_silent_failure_threshold + 99,
		LastAttempt:         now(),
	}
	peer_reachability_lock.Unlock()

	directory_cleanup_dead_peers()

	ddb := db_open("db/directory.db")
	if n := ddb.integer("select count(*) from entries where peer=?", bootstrap_id); n != 1 {
		t.Errorf("bootstrap peer was forgotten (rows now=%d); want kept regardless of silent/stale state", n)
	}
}

// TestDirectoryTtlSweep: the daily sweep removes rows whose seen is past
// the 30-day retention and keeps fresher ones.
func TestDirectoryTtlSweep(t *testing.T) {
	setup_directory_test(t)

	add_entry(t, "ent-old", "peerY", now()-31*86400)
	add_entry(t, "ent-new", "peerY", now()-86400)

	db := db_open("db/directory.db")
	db.exec("delete from entries where seen<?", now()-30*86400)

	if n := db.integer("select count(*) from entries where entity='ent-old'"); n != 0 {
		t.Errorf("expired row survived the sweep")
	}
	if n := db.integer("select count(*) from entries where entity='ent-new'"); n != 1 {
		t.Errorf("fresh row removed by the sweep")
	}
}

// --- directory push: reliable self-row delivery to sync peers ---

// TestDirectoryPushRowsSelectsOwnNewerRows: only this host's own rows
// past the watermark are selected, oldest first.
func TestDirectoryPushRowsSelectsOwnNewerRows(t *testing.T) {
	setup_directory_test(t)

	t0 := now()
	add_entry(t, "ent-a", net_id, t0-100) // own, below watermark
	add_entry(t, "ent-b", net_id, t0-50)  // own, above watermark
	add_entry(t, "ent-c", net_id, t0-10)  // own, above watermark
	add_entry(t, "ent-d", "peerZ", t0)    // foreign: never pushed

	rows := directory_push_rows(directory_push_mark{seen: t0 - 60}, directory_sync_page)
	if len(rows) != 2 {
		t.Fatalf("selected %d rows, want 2", len(rows))
	}
	if rows[0].Entity != "ent-b" || rows[1].Entity != "ent-c" {
		t.Errorf("rows out of order: %q, %q; want ent-b, ent-c", rows[0].Entity, rows[1].Entity)
	}
	for _, r := range rows {
		if r.Peer != net_id {
			t.Errorf("selected foreign row %q peer=%q", r.Entity, r.Peer)
		}
	}
}

// TestDirectoryPushRowsWatermarkExcludesDelivered: a watermark at the
// newest row yields nothing — the steady-state no-op between hourly
// re-attests — and one at a row sharing its seen with a later one yields that
// one.
func TestDirectoryPushRowsWatermarkExcludesDelivered(t *testing.T) {
	setup_directory_test(t)

	t0 := now()
	add_entry(t, "ent-a", net_id, t0-100)
	add_entry(t, "ent-b", net_id, t0-50)
	add_entry(t, "ent-c", net_id, t0-50)

	if rows := directory_push_rows(directory_push_mark{seen: t0 - 50, entity: "ent-c"}, directory_sync_page); len(rows) != 0 {
		t.Errorf("selected %d rows past an up-to-date watermark, want 0", len(rows))
	}
	if rows := directory_push_rows(directory_push_mark{seen: t0 - 50, entity: "ent-b"}, directory_sync_page); len(rows) != 1 || rows[0].Entity != "ent-c" {
		t.Errorf("a watermark at a row sharing its seen selected %v, want ent-c", rows)
	}
	if rows := directory_push_rows(directory_push_mark{}, directory_sync_page); len(rows) != 3 {
		t.Errorf("zero watermark selected %d rows, want all 3", len(rows))
	}
}

// TestDirectoryPushEventStoresVerifiedRows: the push receiver runs every
// streamed row through the entry_store gate — verified rows land, a
// tampered row is dropped, and the loop survives it.
func TestDirectoryPushEventStoresVerifiedRows(t *testing.T) {
	setup_directory_test(t)

	entity, ek := test_identity(t)
	entity2, ek2 := test_identity(t)
	peer, hk := test_host(t)
	good := test_entry(t, entity, ek, peer, hk, "Alice", 100, 50, now())
	bad := test_entry(t, entity2, ek2, peer, hk, "Mallory", 100, 50, now())
	bad.Name = "Tampered" // breaks the content signature

	r, w := io.Pipe()
	go func() {
		enc := cbor.NewEncoder(w)
		_ = enc.Encode(good)
		_ = enc.Encode(bad)
		w.Close()
	}()

	directory_push_event(&Event{peer: peer, stream: &Stream{reader: r}})

	db := db_open("db/directory.db")
	if n := db.integer("select count(*) from entries where entity=?", entity); n != 1 {
		t.Errorf("verified pushed row not stored")
	}
	if n := db.integer("select count(*) from entries where entity=?", entity2); n != 0 {
		t.Errorf("tampered pushed row was stored")
	}
}

// directory_answer_fresh empties the budgets directory answers draw on, and
// opens a window of the server's that lasts out the test, so a second ending
// between two requests does not refill it.
func directory_answer_fresh() {
	for _, limiter := range []*rate_limiter{rate_limit_directory_answer, rate_limit_directory_answers} {
		limiter.lock.Lock()
		clear(limiter.entries)
		limiter.lock.Unlock()
	}
	rate_limit_directory_answers.lock.Lock()
	rate_limit_directory_answers.entries["server"] = &rate_limit_entry{reset: now() + 60}
	rate_limit_directory_answers.lock.Unlock()
}

// directory_answer_test stands in for the answer, counting the answers made
// for each entity, each reported as gone out while *sent holds, with the
// answer budgets fresh.
func directory_answer_test(t *testing.T) (map[string]int, *bool) {
	t.Helper()
	answered := map[string]int{}
	sent := true
	saved := directory_answer
	directory_answer = func(e *Entity) bool {
		answered[e.ID]++
		return sent
	}
	directory_answer_fresh()
	t.Cleanup(func() {
		directory_answer = saved
		directory_answer_fresh()
	})
	return answered, &sent
}

// directory_request_test is a directory request for id.
func directory_request_test(id string) *Event {
	return &Event{content: map[string]any{"entity": id}}
}

// TestDirectoryRequestAnsweredOnceAWindow: every request for a public entity
// here was answered with a fresh broadcast, so K servers each asking had its
// row flood the network K times, where one answer reaches every one of them
// that asked before it.
func TestDirectoryRequestAnsweredOnceAWindow(t *testing.T) {
	setup_directory_test(t)
	id, _ := new_entity_keys(t)
	answered, _ := directory_answer_test(t)

	directory_request_event(directory_request_test(id))
	if answered[id] != 1 {
		t.Fatalf("CONTROL: the first request was answered %d times", answered[id])
	}
	directory_request_event(directory_request_test(id))
	if answered[id] != 1 {
		t.Error("THE POINT: a second request within the window was answered with another broadcast")
	}
	rate_limit_directory_answer.reset(id)
	directory_request_event(directory_request_test(id))
	if answered[id] != 2 {
		t.Error("a request the window after was not answered")
	}
}

// TestDirectoryAnswerComesBackToARequestAskedAgain: a caller asks again five
// seconds on (rate_limit_entity_lookup), but the host answered each entity
// once a minute, so when the answer was what was lost, every request asked
// again within the minute reached the host and was refused: "not found" stood
// for the minute, and each request was a wasted flood. The host answers as
// often as a caller asks again.
func TestDirectoryAnswerComesBackToARequestAskedAgain(t *testing.T) {
	setup_directory_test(t)
	id, _ := new_entity_keys(t)
	answered, _ := directory_answer_test(t)
	asked, _ := entity_locate_test(t)
	// The network carries each request to the host, which answers it; the
	// answer is lost on its way back.
	entity_request = func(entity string) bool {
		asked[entity]++
		directory_request_event(directory_request_test(entity))
		return true
	}

	entity_locate(id, "user one")
	if asked[id] != 1 || answered[id] != 1 {
		t.Fatalf("CONTROL: the first request was asked %d times and answered %d", asked[id], answered[id])
	}
	// Five seconds on, the caller asks again.
	entity_locate_age(rate_limit_entity_lookup, id, rate_limit_entity_lookup.window)
	entity_locate_age(rate_limit_directory_answer, id, rate_limit_entity_lookup.window)
	entity_locate_second()
	directory_answer_fresh_second()
	entity_locate(id, "user one")
	if asked[id] != 2 {
		t.Fatalf("CONTROL: the caller asked %d times, five seconds apart; want 2", asked[id])
	}
	if answered[id] != 2 {
		t.Errorf("THE POINT: a request asked again five seconds after an answer was lost was answered %d times in all; want 2", answered[id])
	}
}

// directory_answer_fresh_second opens a fresh window of the server's answers
// that lasts out the test.
func directory_answer_fresh_second() {
	rate_limit_directory_answers.lock.Lock()
	rate_limit_directory_answers.entries["server"] = &rate_limit_entry{reset: now() + 60}
	rate_limit_directory_answers.lock.Unlock()
}

// TestDirectoryRequestAnswersKeepToTheServerBudget: answers were limited per
// entity alone, so a peer asking after each of a host's N public entities had
// it broadcast N answers at once, past what neighbours meter its application
// plane at, its own announcements with them. The server answers within one
// budget, and an entity that budget refuses keeps its minute, answered once
// there is budget again.
func TestDirectoryRequestAnswersKeepToTheServerBudget(t *testing.T) {
	setup_directory_test(t)
	limit := rate_limit_directory_answers.limit
	ids := make([]string, limit+1)
	for i := range ids {
		ids[i], _ = new_entity_keys(t)
	}
	answered, _ := directory_answer_test(t)

	for _, id := range ids {
		directory_request_event(directory_request_test(id))
	}
	if len(answered) != limit {
		t.Errorf("THE POINT: requests for %d entities were answered for %d; want the server's budget of %d", len(ids), len(answered), limit)
	}
	late := ids[limit]
	if answered[late] != 0 {
		t.Fatal("CONTROL: the request past the budget was answered")
	}

	// The next window: the entity refused is answered at once.
	rate_limit_directory_answers.lock.Lock()
	rate_limit_directory_answers.entries["server"] = &rate_limit_entry{reset: now() + 60}
	rate_limit_directory_answers.lock.Unlock()
	directory_request_event(directory_request_test(late))
	if answered[late] != 1 {
		t.Error("THE POINT: refused by the server's budget, the entity's minute was spent, and it was not answered when there was budget again")
	}
}

// TestDirectoryRequestGivesBackAnAnswerThatDidNotGo: an answer that found too
// few peers to flood it to - as at startup - went nowhere, but spent the
// entity's minute and the server's budget, so the servers asking again within
// the minute got no answer at all.
func TestDirectoryRequestGivesBackAnAnswerThatDidNotGo(t *testing.T) {
	setup_directory_test(t)
	id, _ := new_entity_keys(t)
	answered, sent := directory_answer_test(t)

	*sent = false
	directory_request_event(directory_request_test(id))
	directory_request_event(directory_request_test(id))
	if answered[id] != 2 {
		t.Errorf("THE POINT: an answer that did not go out kept the entity's minute: %d answers tried for two requests", answered[id])
	}

	// The answer itself: with no mesh to flood to, nothing goes out, and
	// nothing is spent.
	directory_answer = saved_directory_answer
	directory_answer_fresh()
	directory_request_event(directory_request_test(id))
	if found, _ := db_open("db/directory.db").exists("select 1 from entries where entity=? and peer=?", id, net_id); !found {
		t.Fatal("CONTROL: the answer did not reach directory_publish, which lays the host's row")
	}
	if rate_limit_directory_answer.exhausted(id) {
		t.Error("THE POINT: an answer with no peers to flood it to spent the entity's minute")
	}
	rate_limit_directory_answers.lock.Lock()
	spent := rate_limit_directory_answers.entries["server"].count
	rate_limit_directory_answers.lock.Unlock()
	if spent != 0 {
		t.Errorf("THE POINT: an answer with no peers to flood it to spent %d of the server's budget", spent)
	}
}

// saved_directory_answer is the answer directory_answer makes, before any test
// stands in for it.
var saved_directory_answer = directory_answer

// TestQueueChecksStopForTheDirectoryToGo: the test helper waited for
// entry_store's background checks with a WaitGroup, which panics, ending the
// whole test binary, when a check starts as the wait wakes, and a check
// started after the wait still opened queue.db in the directory being removed.
// Stopping waits for the checks running, refuses one starting meanwhile or
// after, and resuming lets them start again.
func TestQueueChecksStopForTheDirectoryToGo(t *testing.T) {
	t.Cleanup(queue_checks.resume)
	if !queue_checks.start() {
		t.Fatal("CONTROL: a check did not start")
	}
	stopped := make(chan struct{})
	go func() {
		queue_checks.stop()
		close(stopped)
	}()
	select {
	case <-stopped:
		t.Fatal("THE POINT: stopping did not wait for the check running")
	case <-time.After(100 * time.Millisecond):
	}
	if queue_checks.start() {
		queue_checks.end()
		t.Error("THE POINT: a check started while checks were stopping")
	}
	queue_checks.end()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("stopping did not end once the check running ended")
	}
	if queue_checks.start() {
		queue_checks.end()
		t.Error("THE POINT: a check started once checks were stopped")
	}
	queue_checks.resume()
	if !queue_checks.start() {
		t.Error("THE POINT: checks did not start again once resumed")
	} else {
		queue_checks.end()
	}
}

// TestEntryStoreChecksNothingWhileStopped: a row entry_store stores wakes the
// rows queued for its entity in the background, except while checks are
// stopped, when there is no queue.db of the test's to wake them in.
func TestEntryStoreChecksNothingWhileStopped(t *testing.T) {
	setup_directory_test(t)
	db := queue_test_table()
	entity, key := test_identity(t)
	db.exec(`insert into queue (id, target, from_entity, to_entity, service, event, status, next_retry, created)
		values ('waiting', '', '', ?, 's', 'e', 'parked', ?, ?)`, entity, now()+3600, now())
	status := func() string {
		queue_checks.stop()
		queue_checks.resume()
		row, _ := db.row("select status from queue where id='waiting'")
		return fmt.Sprint(row["status"])
	}

	first, _ := test_host(t)
	second, _ := test_host(t)
	queue_checks.stop()
	stored := entry_store(withdraw_test_row_for(t, entity, key, first), "test")
	queue_checks.resume()
	if !stored {
		t.Fatal("CONTROL: the row was not stored")
	}
	if got := status(); got != "parked" {
		t.Errorf("THE POINT: a row stored while checks were stopped woke its entity's queued rows: %s", got)
	}

	if !entry_store(withdraw_test_row_for(t, entity, key, second), "test") {
		t.Fatal("CONTROL: the second row was not stored")
	}
	if got := status(); got != "pending" {
		t.Errorf("CONTROL: a row stored with checks running left its entity's queued row %s", got)
	}
}

// queue_checks_watch stands in for the checker the queue_checks worker calls,
// holding its first batch until hold closes and counting the batches it is
// given and how many ran at once.
type queue_checks_watch struct {
	lock     sync.Mutex
	batches  []int
	running  int
	most     int
	hold     chan struct{}
	received chan struct{}
}

func queue_checks_watching(t *testing.T) *queue_checks_watch {
	w := &queue_checks_watch{hold: make(chan struct{}), received: make(chan struct{})}
	saved := queue_checker
	queue_checker = func(entities ...string) {
		w.lock.Lock()
		w.running++
		w.most = max(w.most, w.running)
		w.batches = append(w.batches, len(entities))
		first := len(w.batches) == 1
		w.lock.Unlock()
		if first {
			close(w.received)
			<-w.hold
		}
		saved(entities...)
		w.lock.Lock()
		w.running--
		w.lock.Unlock()
	}
	t.Cleanup(func() { queue_checker = saved })
	return w
}

// TestQueueChecksCoalesce is the Medium finding against 41d8818d: entry_store
// started a goroutine and a queue.db write for every row it stored, so a
// directory sync catching up, or minted entities publishing, queued thousands
// at once against queue.db's write lock. The entities wait for one worker,
// which checks them a batch at a time.
func TestQueueChecksCoalesce(t *testing.T) {
	setup_replication_test(t)
	queue_test_table()
	watch := queue_checks_watching(t)
	queue_checks.add("entity-first")
	select {
	case <-watch.received:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the first check never ran")
	}
	for i := 0; i < 2*queue_checks_batch+10; i++ {
		queue_checks.add(fmt.Sprintf("entity-%d", i))
	}
	close(watch.hold)
	queue_checks.stop()
	queue_checks.resume()

	watch.lock.Lock()
	defer watch.lock.Unlock()
	if watch.most != 1 {
		t.Errorf("THE POINT: %d checks ran at once, want one worker", watch.most)
	}
	total := 0
	for _, n := range watch.batches {
		total += n
	}
	if total != 2*queue_checks_batch+11 || len(watch.batches) != 4 {
		t.Errorf("THE POINT: %d entities checked in batches %v, want %d in 4", total, watch.batches, 2*queue_checks_batch+11)
	}
}

// TestQueueChecksPastTheirBoundCheckEveryRow: queue_checks holds at most
// queue_checks_maximum entities. One arriving past that is not dropped, which
// would leave its parked rows waiting until they aged out: the next pass makes
// every waiting row with no target due.
func TestQueueChecksPastTheirBoundCheckEveryRow(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	db.exec(`insert into queue (id, target, from_entity, to_entity, service, event, status, next_retry, created)
		values ('unchecked', '', '', 'entity-past-the-bound', 's', 'e', 'parked', ?, ?)`, now()+3600, now())
	watch := queue_checks_watching(t)
	queue_checks.add("entity-first")
	select {
	case <-watch.received:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the first check never ran")
	}
	for i := 0; i < queue_checks_maximum; i++ {
		queue_checks.add(fmt.Sprintf("entity-%d", i))
	}
	queue_checks.add("entity-past-the-bound")
	close(watch.hold)
	queue_checks.stop()
	queue_checks.resume()

	row, _ := db.row("select status from queue where id='unchecked'")
	if status := fmt.Sprint(row["status"]); status != "pending" {
		t.Errorf("THE POINT: a row of an entity added past the bound is %s, want due", status)
	}
}

// TestDirectoryHelperResumesChecksOnceItsDirectoryIsGone: the helper stops
// the background checks before a test's databases close, and starts them
// again only once its directory is removed, so a check between the two opens
// nothing there, and the tests after it, which may not use the helper, see
// checks run.
func TestDirectoryHelperResumesChecksOnceItsDirectoryIsGone(t *testing.T) {
	var directory string
	resumed, present, stopped := false, false, false
	saved := test_checks_resume
	test_checks_resume = func() {
		resumed = true
		_, err := os.Stat(directory)
		present = err == nil
		queue_checks.lock.Lock()
		stopped = queue_checks.stopped
		queue_checks.lock.Unlock()
		saved()
	}
	t.Cleanup(func() { test_checks_resume = saved })

	t.Run("directory", func(t *testing.T) {
		directory = test_bare_directory(t)
		if !queue_checks.start() {
			t.Fatal("CONTROL: a check did not start during the test")
		}
		queue_checks.end()
	})
	if !resumed {
		t.Fatal("THE POINT: the helper did not start checks again")
	}
	if !stopped {
		t.Error("THE POINT: the helper did not stop checks while its databases went")
	}
	if present {
		t.Error("THE POINT: checks started again while the test's directory was still there")
	}
	if !queue_checks.start() {
		t.Error("THE POINT: checks stayed stopped after the test that stopped them")
	} else {
		queue_checks.end()
	}
}

// TestDirectoryRepublishKeepsToItsPace: the startup and hourly republishes
// broadcast a row every 50 ms, 20 a second, the meter neighbours hold this
// host's application plane to, so a large host's republish left nothing of it
// for its answers and requests, and two republishes overlapping went at twice
// that. Each row now waits out its share of directory_republish_rate, one
// republish at a time across the host. Counted by the waits asked for, not
// timed.
func TestDirectoryRepublishKeepsToItsPace(t *testing.T) {
	setup_directory_test(t)
	users := db_open("db/users.db")
	entities := make([]Entity, 5)
	for i := range entities {
		id, _ := new_entity_keys(t)
		if !users.scan(&entities[i], "select * from entities where id=?", id) {
			t.Fatalf("CONTROL: entity %q is not in users.db", id)
		}
	}
	var waits []time.Duration
	overlapped := 0
	saved := directory_pause
	directory_pause = func(wait time.Duration) {
		waits = append(waits, wait)
		// Another republish starting during this one's wait would broadcast
		// within its share.
		if directory_republishing.TryLock() {
			directory_republishing.Unlock()
			overlapped++
		}
	}
	t.Cleanup(func() { directory_pause = saved })

	for i := range entities {
		directory_republish(&entities[i], false)
	}
	laid := db_open("db/directory.db").integer("select count(*) from entries where peer=?", net_id)
	if laid != len(entities) {
		t.Fatalf("CONTROL: the republish laid %d of %d rows", laid, len(entities))
	}
	var waited time.Duration
	for _, wait := range waits {
		waited += wait
	}
	if len(waits) != len(entities) || waited < time.Duration(len(entities))*time.Second/directory_republish_rate {
		t.Errorf("THE POINT: %d rows republished with %d waits of %v in all; want a wait after each, at most %d rows a second", len(entities), len(waits), waited, directory_republish_rate)
	}
	if overlapped != 0 {
		t.Errorf("THE POINT: another republish could start during %d of the waits", overlapped)
	}
}

// TestDirectoryRepublishLaysTheEntityAsItIsNow: the republishes read every
// public entity once and laid each row from that copy in its turn, minutes
// later on a large host, so a rename in between was laid again under the old
// name, at a version newer than the rename's, announced to every peer, and
// stood for an hour. The row is laid from the entity as it is when its turn
// comes, and a rename already laid keeps its own version and created.
func TestDirectoryRepublishLaysTheEntityAsItIsNow(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	entities := withdrawals_test_entities(t, 1)
	stale, renamed := entities[0], entities[0]
	if err := entity_name_set(&renamed, "Renamed"); err != nil {
		t.Fatal(err)
	}
	directory := db_open("db/directory.db")
	// The rename was laid a while before the republish reaches the entity.
	directory.exec("update entries set version=version-100, created=created-100 where entity=? and peer=?", stale.ID, net_id)
	var before Entry
	if !directory.scan(&before, "select * from entries where entity=? and peer=?", stale.ID, net_id) || before.Name != "Renamed" {
		t.Fatalf("CONTROL: the rename laid %+v", before)
	}

	directory_republish(&stale, false)
	var after Entry
	if !directory.scan(&after, "select * from entries where entity=? and peer=?", stale.ID, net_id) {
		t.Fatal("CONTROL: the republish left no row")
	}
	if after.Name != "Renamed" {
		t.Errorf("THE POINT: a republish of a copy read before a rename laid the name %q again", after.Name)
	}
	if after.Version != before.Version || after.Created != before.Created {
		t.Errorf("THE POINT: the republish laid version %d created %d over the rename's %d and %d", after.Version, after.Created, before.Version, before.Created)
	}
	if after.Seen < before.Seen {
		t.Errorf("CONTROL: the republish did not refresh the row's seen: %d, was %d", after.Seen, before.Seen)
	}
}

// TestDirectoryStartupKeepsItsRepublishToThePace: the startup republish
// queued each row's broadcast while no peers were up, for the queue to send
// every one at once when they came, past what neighbours meter this host at;
// and the first sync, which pushes this host's rows to its bootstrap peer, and
// the daily cleanup waited out the whole paced loop, twenty minutes on a host
// with ten thousand public entities. The start lays every row at once and
// returns, and announces them in the background once peers are up, each in
// its share of the pace, queueing nothing.
func TestDirectoryStartupKeepsItsRepublishToThePace(t *testing.T) {
	setup_directory_test(t)
	setup_queue_test_schema()
	const count = 5
	for range count {
		new_entity_keys(t)
	}
	var lock sync.Mutex
	waits := 0
	paced := func() int {
		lock.Lock()
		defer lock.Unlock()
		return waits
	}
	up := make(chan struct{})
	saved_pause, saved_wait := directory_pause, directory_peers_wait
	directory_pause = func(time.Duration) {
		lock.Lock()
		waits++
		lock.Unlock()
	}
	directory_peers_wait = func() { <-up }
	t.Cleanup(func() { directory_pause, directory_peers_wait = saved_pause, saved_wait })
	queued := func() int {
		return db_open("db/queue.db").integer("select count(*) from queue")
	}

	started := make(chan struct{})
	go func() {
		defer close(started)
		directory_startup()
	}()
	select {
	case <-started:
	case <-time.After(30 * time.Second):
		close(up)
		t.Fatal("THE POINT: the start waited for peers before going on to the first sync")
	}
	if laid := db_open("db/directory.db").integer("select count(*) from entries where peer=?", net_id); laid != count {
		t.Errorf("THE POINT: the start laid %d of %d rows before the first sync", laid, count)
	}
	if n := paced(); n != 0 {
		t.Errorf("THE POINT: the start waited out %d shares of the pace before the first sync", n)
	}
	if n := queued(); n != 0 {
		t.Errorf("THE POINT: with no peers up the start queued %d broadcasts, for the queue to send at once", n)
	}

	// Peers come up: each row is announced in its share of the pace.
	close(up)
	deadline := time.Now().Add(30 * time.Second)
	for paced() < count {
		if time.Now().After(deadline) {
			t.Fatalf("THE POINT: once peers were up %d of %d rows were announced", paced(), count)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n := queued(); n != 0 {
		t.Errorf("THE POINT: the announcements queued %d broadcasts", n)
	}
}

// TestDirectoryOriginatesUnderTheMeter pins the arithmetic at
// directory_republish_rate: what this host originates on the application
// plane - republishes, answers to directory requests and its own requests,
// each bounded a second - stays under the 20 a second neighbours meter it at,
// with room for what no budget paces.
func TestDirectoryOriginatesUnderTheMeter(t *testing.T) {
	meter := rate_limit_pubsub_in.limit / int(rate_limit_pubsub_in.window)
	for _, limiter := range []*rate_limiter{rate_limit_directory_answers, rate_limit_directory_burst} {
		if limiter.window != 1 {
			t.Errorf("THE POINT: a budget the sum counts is a %d s window, which a burst spends within a second", limiter.window)
		}
	}
	originated := directory_republish_rate + rate_limit_directory_answers.limit + rate_limit_directory_burst.limit
	if originated > meter-4 {
		t.Errorf("THE POINT: this host originates up to %d a second on a plane neighbours meter at %d, leaving less than 4 for the rest", originated, meter)
	}
}

// test_entry_signed signs en again as its entity, after a test changed a field
// the signature covers, so only the gate's own checks can refuse it.
func test_entry_signed(t *testing.T, en *Entry, key ed25519.PrivateKey) *Entry {
	t.Helper()
	signable, err := pubsub_signable(en.Message, en.Entity, "directory", "publish", en.Expires, entry_content(en))
	if err != nil {
		t.Fatalf("pubsub_signable: %v", err)
	}
	en.Signature = base58_encode(ed25519.Sign(key, signable))
	return en
}

// directory_test_peer is a string shaped as a peer id, for rows a test writes
// straight into the table.
func directory_test_peer(i int) string {
	const letters = "ABCDEFGHJKLMNPQRSTUVWXYZ"
	return "12D3KooWDirectoryTestPeer" + strings.Repeat(letters[i%len(letters):i%len(letters)+1], 27)
}

// TestEntryStoreBoundsThePeersOfAnEntity is #190. One entity signing rows for
// many peers made every message sent to it a queue row per peer: entry_store
// keeps the entity's freshest entry_peers_maximum, refuses a staler new one,
// and the routing readers hand out no more even from rows laid before.
func TestEntryStoreBoundsThePeersOfAnEntity(t *testing.T) {
	setup_directory_test(t)
	entity, key := test_identity(t)
	db := db_open("db/directory.db")
	base := now() - 1000
	var peers []string
	for i := range entry_peers_maximum + 2 {
		peer, host := test_host(t)
		peers = append(peers, peer)
		entry_store(test_entry(t, entity, key, peer, host, "Alice", 100, 50, base+int64(i)), "test")
	}
	if n := db.integer("select count(*) from entries where entity=?", entity); n != entry_peers_maximum {
		t.Errorf("THE POINT: the entity lists %d peers, want %d", n, entry_peers_maximum)
	}
	for _, gone := range peers[:2] {
		if have, _ := db.exists("select 1 from entries where entity=? and peer=?", entity, gone); have {
			t.Errorf("THE POINT: a stalest row %q was kept over a fresher one", gone)
		}
	}
	stale, host := test_host(t)
	if entry_store(test_entry(t, entity, key, stale, host, "Alice", 100, 50, base-10), "test") {
		t.Error("THE POINT: a new row staler than the entity's peers was taken")
	}

	// Rows laid before the bound, straight into the table.
	laid := test_entity_id('p')
	for i := range 10 {
		add_entry(t, laid, directory_test_peer(i), now()-int64(i))
	}
	for name, got := range map[string][]string{"entity_peers": entity_peers(laid), "entity_peers_for": entity_peers_for("", laid), "entity_peers_failover": entity_peers_failover(laid)} {
		if len(got) != entry_peers_maximum {
			t.Errorf("THE POINT: %s handed out %d peers, want %d", name, len(got), entry_peers_maximum)
		} else if got[0] != directory_test_peer(0) {
			t.Errorf("%s did not keep the freshest first: %v", name, got)
		}
	}
}

// TestEntryStoreRefusesWhatItCannotBound is #209 and #193's data bound: each
// field a row's signature covers is the signer's choice, so a peer that is no
// peer id, a message, expires or data past their bounds are refused, though the
// row verifies.
func TestEntryStoreRefusesWhatItCannotBound(t *testing.T) {
	setup_directory_test(t)
	peer, host := test_host(t)
	for name, change := range map[string]func(*Entry){
		"a peer that is no peer id": func(en *Entry) { en.Peer = "not-a-peer" },
		"a message too long":        func(en *Entry) { en.Message = strings.Repeat("m", id_length_maximum+1) },
		"an expires not a number":   func(en *Entry) { en.Expires = "tomorrow" },
		"data past its bound":       func(en *Entry) { en.Data = strings.Repeat("d", directory_data_maximum+1) },
	} {
		// An entity each, so no row stored before decides the next.
		entity, key := test_identity(t)
		en := test_entry(t, entity, key, peer, host, "Alice", 100, 50, now()-100)
		change(en)
		if !entry_verify(test_entry_signed(t, en, key)) {
			t.Fatalf("CONTROL: the row with %s does not verify", name)
		}
		if entry_store(en, "test") {
			t.Errorf("THE POINT: a row with %s was stored", name)
		}
	}
	entity, key := test_identity(t)
	at := test_entry(t, entity, key, peer, host, "Alice", 100, 50, now()-100)
	at.Data = strings.Repeat("d", directory_data_maximum)
	if !entry_store(test_entry_signed(t, at, key), "test") {
		t.Error("CONTROL: a row with data at its bound was refused")
	}
}

// TestDirectoryDataIsCutOnACharacter: a local entity's data past the bound is
// listed cut, on a character boundary, rather than refused by every receiver.
func TestDirectoryDataIsCutOnACharacter(t *testing.T) {
	long := strings.Repeat("é", directory_data_maximum)
	cut := directory_data(long)
	if len(cut) > directory_data_maximum || !utf8.ValidString(cut) || len(cut) < directory_data_maximum-1 {
		t.Errorf("cut to %d bytes, valid %t", len(cut), utf8.ValidString(cut))
	}
	if directory_data("short") != "short" {
		t.Error("short data was changed")
	}
}

// TestEntryStoreBoundsTheRowsOfAPeer is #193: a peer lists at most
// directory_peer_rows_maximum entities, so neither a publisher nor a pusher can
// fill directory.db under one peer id. A row of another peer is still taken.
func TestEntryStoreBoundsTheRowsOfAPeer(t *testing.T) {
	setup_directory_test(t)
	full, host := test_host(t)
	db := db_open("db/directory.db")
	db.exec("with recursive n(i) as (select 1 union all select i+1 from n where i<?) insert into entries (entity, peer, name, class, created, seen) select printf('%050d', i), ?, 'n', 'person', 1, ? from n", directory_peer_rows_maximum, full, now())
	entity, key := test_identity(t)
	if entry_store(test_entry(t, entity, key, full, host, "Alice", 100, 50, now()-100), "test") {
		t.Errorf("THE POINT: a peer listing %d entities was given another", directory_peer_rows_maximum)
	}
	other, other_host := test_host(t)
	if !entry_store(test_entry(t, entity, key, other, other_host, "Alice", 100, 50, now()-100), "test") {
		t.Error("CONTROL: a row of another peer was refused")
	}
}

// TestEntryWithdrawnBoundsTheWithdrawalsOfAPeer is #68: a peer's host key
// signs a withdrawal for any entity id, so a peer keeps at most
// directory_peer_rows_maximum withdrawals, flooded or synced alike, while one
// replacing a withdrawal it holds is taken, as is another peer's; and a
// flooded withdrawal is taken only from the peer it names.
func TestEntryWithdrawnBoundsTheWithdrawalsOfAPeer(t *testing.T) {
	setup_directory_test(t)
	full, host := test_host(t)
	db := db_open("db/directory.db")
	db.exec("with recursive n(i) as (select 1 union all select i+1 from n where i<?) insert into tombstones (entity, peer, time, attestation, received) select printf('%050d', i), ?, ?, 'a', 0 from n", directory_peer_rows_maximum, full, now()-1000)
	withdrawn := func(entity, peer string) bool {
		found, _ := db.exists("select 1 from tombstones where entity=? and peer=?", entity, peer)
		return found
	}

	flooded, _ := test_identity(t)
	directory_delete_event(dir_delete_event(t, flooded, full, host, now()-10))
	if withdrawn(flooded, full) {
		t.Errorf("THE POINT: a flooded withdrawal was kept for a peer holding %d", directory_peer_rows_maximum)
	}
	synced, _ := test_identity(t)
	signable, err := entry_delete_signable(synced, full, now()-10)
	if err != nil {
		t.Fatal(err)
	}
	signature, err := host.Sign(signable)
	if err != nil {
		t.Fatal(err)
	}
	var answer bytes.Buffer
	if err := cbor.NewEncoder(&answer).Encode(Entry{Entity: synced, Peer: full, Withdrawn: now() - 10, Attestation: base58_encode(signature)}); err != nil {
		t.Fatal(err)
	}
	directory_sync_read(stream_rw(io.NopCloser(bytes.NewReader(answer.Bytes())), nil), directory_test_peer(9), now())
	if withdrawn(synced, full) {
		t.Errorf("THE POINT: a synced withdrawal was kept for a peer holding %d", directory_peer_rows_maximum)
	}

	held := fmt.Sprintf("%050d", 1)
	directory_delete_event(dir_delete_event(t, held, full, host, now()-10))
	if row, _ := db.row("select time from tombstones where entity=? and peer=?", held, full); row_int(row, "time") < now()-100 {
		t.Errorf("THE POINT: a later withdrawal replacing one the full peer holds was refused: %v", row)
	}
	other, other_host := test_host(t)
	directory_delete_event(dir_delete_event(t, flooded, other, other_host, now()-10))
	if !withdrawn(flooded, other) {
		t.Error("CONTROL: another peer's withdrawal was refused")
	}

	named, named_host := test_host(t)
	relayed := dir_delete_event(t, flooded, named, named_host, now()-10)
	for _, origin := range []string{other, ""} {
		relayed.origin = origin
		directory_delete_event(relayed)
		if withdrawn(flooded, named) {
			t.Errorf("THE POINT: a withdrawal naming %q was taken from originator %q", named, origin)
		}
	}
	relayed.origin = named
	directory_delete_event(relayed)
	if !withdrawn(flooded, named) {
		t.Error("CONTROL: a withdrawal from the peer it names was refused")
	}
}

// TestEntryWithdrawnBoundsUnlistedWithdrawals is #68's bound across keys: a
// host key costs nothing, so withdrawals of rows this node never listed are
// held to directory_unlisted_maximum from all peers together, the oldest
// giving way to a new one, while a withdrawal of a row this node listed is
// kept whatever that count and is not counted in it.
func TestEntryWithdrawnBoundsUnlistedWithdrawals(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	db.exec("with recursive n(i) as (select 1 union all select i+1 from n where i<?) insert into tombstones (entity, peer, time, attestation, received) select printf('%050d', i), 'p' || (i % 1000), ?, 'a', i from n", directory_unlisted_maximum, now()-1000)
	unlisted := func() int { return db.integer("select count(*) from tombstones where listed=0") }
	withdrawn := func(entity, peer string) (bool, int64) {
		row, _ := db.row("select listed from tombstones where entity=? and peer=?", entity, peer)
		if row == nil {
			return false, 0
		}
		return true, row_int(row, "listed")
	}

	minted, minted_host := test_host(t)
	stranger, _ := test_identity(t)
	directory_delete_event(dir_delete_event(t, stranger, minted, minted_host, now()-10))
	if kept, _ := withdrawn(stranger, minted); !kept {
		t.Fatal("CONTROL: a fresh key's first withdrawal was refused")
	}
	if found, _ := db.exists("select 1 from tombstones where entity=?", fmt.Sprintf("%050d", 1)); found {
		t.Error("THE POINT: the oldest unlisted withdrawal did not give way past the bound")
	}
	if n := unlisted(); n != directory_unlisted_maximum {
		t.Errorf("THE POINT: %d unlisted withdrawals held, want the bound %d", n, directory_unlisted_maximum)
	}

	lister, lister_host := test_host(t)
	entity, _ := test_identity(t)
	db.exec("insert into entries (entity, peer, name, class, created, seen) values (?, ?, 'Alice', 'person', ?, ?)", entity, lister, now()-500, now()-500)
	directory_delete_event(dir_delete_event(t, entity, lister, lister_host, now()-10))
	kept, listed := withdrawn(entity, lister)
	if !kept || listed != 1 {
		t.Errorf("THE POINT: the withdrawal of a listed row was not kept as listed: kept %v, listed %d", kept, listed)
	}
	if n := unlisted(); n != directory_unlisted_maximum {
		t.Errorf("THE POINT: a listed withdrawal changed the unlisted count to %d", n)
	}
	if found, _ := db.exists("select 1 from tombstones where entity=?", fmt.Sprintf("%050d", 2)); !found {
		t.Error("THE POINT: a listed withdrawal made an unlisted one give way")
	}
}

// TestDirectoryPushTakesThePushersRowsAndAcknowledges is #193 and #199's
// watermark: a push carries the pusher's own rows, so one naming another peer
// is not taken; a push read to its end is acknowledged with how many rows were
// read, and one refused for its rate is not, so the pusher offers it again.
func TestDirectoryPushTakesThePushersRowsAndAcknowledges(t *testing.T) {
	setup_directory_test(t)
	pusher, host := test_host(t)
	named, named_host := test_host(t)
	rate_limit_directory_push.reset(pusher)
	defer rate_limit_directory_push.reset(pusher)
	entity, key := test_identity(t)
	theirs, their_key := test_identity(t)
	rows := []*Entry{test_entry(t, entity, key, pusher, host, "Alice", 100, 50, now()-100), test_entry(t, theirs, their_key, named, named_host, "Bob", 100, 50, now()-100)}
	push := func() map[string]any {
		var encoded bytes.Buffer
		for _, row := range rows {
			if err := cbor.NewEncoder(&encoded).Encode(row); err != nil {
				t.Fatal(err)
			}
		}
		var answer bytes.Buffer
		directory_push_event(&Event{peer: pusher, stream: stream_rw(io.NopCloser(bytes.NewReader(encoded.Bytes())), remote_buffer{&answer})})
		if answer.Len() == 0 {
			return nil
		}
		var acknowledged map[string]any
		if err := cbor.Unmarshal(answer.Bytes(), &acknowledged); err != nil {
			t.Fatal(err)
		}
		return acknowledged
	}

	acknowledged := push()
	db := db_open("db/directory.db")
	if n := db.integer("select count(*) from entries where entity=?", entity); n != 1 {
		t.Error("CONTROL: the pusher's own row was not taken")
	}
	if n := db.integer("select count(*) from entries where entity=?", theirs); n != 0 {
		t.Errorf("THE POINT: a pushed row naming peer %q, not the pusher, was taken", named)
	}
	if row_int(acknowledged, "read") != 2 {
		t.Errorf("THE POINT: the push was acknowledged with %v, want 2 rows read", acknowledged)
	}

	for rate_limit_directory_push.allow(pusher) {
	}
	if acknowledged := push(); acknowledged != nil {
		t.Errorf("THE POINT: a push refused for its rate was acknowledged: %v", acknowledged)
	}
}

// TestDirectoryPushPagesUnderTheCap is #74: a push carried every row past the
// watermark on one stream, so one the stream's 100 MB cap cut was never
// acknowledged and went again every sync without reaching the rest. A push
// ends a stream at directory_push_bytes, takes the receiver's word and opens
// the next; the watermark moves on to the last row read, and no further when
// the receiver read less than it was sent.
func TestDirectoryPushPagesUnderTheCap(t *testing.T) {
	setup_directory_test(t)
	t0 := now()
	for i := 0; i < 7; i++ {
		add_entry(t, fmt.Sprintf("ent-%d", i), net_id, t0-int64(100-i/2))
	}
	one := len(cbor_encode(directory_push_rows(directory_push_mark{}, 1)[0]))
	saved_bytes, saved_open := directory_push_bytes, directory_push_open
	t.Cleanup(func() {
		directory_push_bytes, directory_push_open = saved_bytes, saved_open
		delete(directory_push_watermark, "receiver")
	})
	directory_push_bytes = 2*one + one/2

	var streams [][]string
	short := -1
	directory_push_open = func(peer string) (*Stream, error) {
		opened, answering := yamux_pair(t)
		streams = append(streams, nil)
		index := len(streams) - 1
		done := make(chan struct{})
		go func() {
			defer close(done)
			far := stream_rw(answering, answering)
			received := []string{}
			for {
				var en Entry
				if err := far.read(&en); err != nil {
					break
				}
				received = append(received, en.Entity)
			}
			streams[index] = received
			read := len(received)
			if index == short {
				read = 1
			}
			_ = far.write(map[string]any{"read": read})
		}()
		return stream_rw(&directory_push_waiter{opened, done}, opened), nil
	}

	directory_push_to_peer("receiver")
	if len(streams) != 4 {
		t.Fatalf("THE POINT: 7 rows under a budget of 2 a stream went on %d streams, want 4: %v", len(streams), streams)
	}
	for i, stream := range streams {
		if len(stream) > 2 {
			t.Errorf("THE POINT: stream %d carried %d rows, past its budget", i, len(stream))
		}
	}
	if mark := directory_push_watermark["receiver"]; mark.entity != "ent-6" {
		t.Errorf("the watermark reached %+v, want the last row", mark)
	}

	// A receiver reading less than it was sent holds the watermark at what it
	// read, and the push stops there for this sync.
	directory_push_watermark["receiver"] = directory_push_mark{}
	streams, short = nil, 0
	directory_push_to_peer("receiver")
	if len(streams) != 1 {
		t.Errorf("a push whose receiver read part of a stream went on to %d streams", len(streams))
	}
	if mark := directory_push_watermark["receiver"]; mark.entity != "ent-0" {
		t.Errorf("the watermark reached %+v, want the one row read", mark)
	}
}

// directory_push_waiter reads the pusher's end of a test push stream once the
// receiver has finished, so what it recorded is in place.
type directory_push_waiter struct {
	stream io.ReadCloser
	done   chan struct{}
}

func (w *directory_push_waiter) Read(p []byte) (int, error) {
	<-w.done
	return w.stream.Read(p)
}

func (w *directory_push_waiter) Close() error { return w.stream.Close() }

// TestEntryStoreRefusesARowPastTheRetention is #192: a row not refreshed
// within the retention is one any node kept a copy of since its entity was
// withdrawn, made private or moved. It is refused on arrival, and a row laid
// before is listed by neither mochi.directory.get nor search.
func TestEntryStoreRefusesARowPastTheRetention(t *testing.T) {
	setup_directory_test(t)
	entity, key := test_identity(t)
	peer, host := test_host(t)
	if entry_store(test_entry(t, entity, key, peer, host, "Alice", 100, 50, now()-directory_retention-10), "test") {
		t.Error("THE POINT: a row past the retention was stored")
	}
	if !entry_store(test_entry(t, entity, key, peer, host, "Alice", 100, 50, now()-100), "test") {
		t.Error("CONTROL: a fresh row was refused")
	}

	old := test_entity_id('r')
	add_entry(t, old, directory_test_peer(1), now()-directory_retention-10)
	thread := &sl.Thread{Name: "test"}
	if got, err := api_directory_get(thread, sl.NewBuiltin("mochi.directory.get", api_directory_get), sl.Tuple{sl.String(old)}, nil); err != nil || got != sl.None {
		t.Errorf("THE POINT: mochi.directory.get listed a row past the retention: %v, %v", got, err)
	}
	found, err := api_directory_search(thread, sl.NewBuiltin("mochi.directory.search", api_directory_search), sl.Tuple{sl.String("person"), sl.String("n"), sl.True}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if list, _ := sl_decode(found).([]any); len(list) != 0 {
		t.Errorf("THE POINT: mochi.directory.search listed a row past the retention: %v", list)
	}
}

// TestDirectoryWithdrawalIsKept is #192's tombstones: a withdrawal received is
// kept, so a copy of the row it withdrew is refused whoever offers it, while a
// row the host lays since is taken; a sync serves it, so a node that missed it
// learns it; and one dated past what a row may be is refused.
func TestDirectoryWithdrawalIsKept(t *testing.T) {
	setup_directory_test(t)
	entity, key := test_identity(t)
	peer, host := test_host(t)
	db := db_open("db/directory.db")
	base := now() - 100
	row := test_entry(t, entity, key, peer, host, "Alice", 100, 50, base)
	if !entry_store(row, "test") {
		t.Fatal("CONTROL: the row was not stored")
	}
	directory_delete_event(dir_delete_event(t, entity, peer, host, base+1))
	if n := db.integer("select count(*) from entries where entity=?", entity); n != 0 {
		t.Fatal("CONTROL: the withdrawal did not remove the row")
	}
	if entry_store(row, "push") {
		t.Error("THE POINT: a copy of a withdrawn row was stored again")
	}

	// A sync serves the withdrawal; a node holding the row that missed the
	// withdrawal learns it there.
	rate_limit_directory_sync.reset("requester")
	defer rate_limit_directory_sync.reset("requester")
	var served bytes.Buffer
	directory_sync_event(&Event{peer: "requester", content: map[string]any{"start": "0"}, stream: stream_rw(nil, remote_buffer{&served})})
	db.exec("delete from tombstones")
	if !entry_store(row, "test") {
		t.Fatal("CONTROL: the row was not stored again for the sync to withdraw")
	}
	directory_sync_read(stream_rw(io.NopCloser(bytes.NewReader(served.Bytes())), nil), directory_test_peer(9), now())
	if n := db.integer("select count(*) from tombstones where entity=? and peer=?", entity, peer); n != 1 {
		t.Errorf("THE POINT: the sync carried no withdrawal: %d kept", n)
	}
	if n := db.integer("select count(*) from entries where entity=?", entity); n != 0 {
		t.Error("THE POINT: the row the synced withdrawal covers was kept")
	}

	if !entry_store(test_entry(t, entity, key, peer, host, "Alice", 100, 50, base+2), "test") {
		t.Error("CONTROL: a row laid since the withdrawal was refused")
	}

	later, _ := test_identity(t)
	directory_delete_event(dir_delete_event(t, later, peer, host, now()+entry_seen_ahead+600))
	if n := db.integer("select count(*) from tombstones where entity=?", later); n != 0 {
		t.Error("THE POINT: a withdrawal dated past what a row may be was kept")
	}
}

// TestDirectoryOrdersOnFirstSeen is #230: equal names sort on when this node
// first saw each entity, not the created its publisher signs, and a fresh
// node takes its sync peer's order once.
func TestDirectoryOrdersOnFirstSeen(t *testing.T) {
	setup_directory_test(t)
	original, original_key := test_identity(t)
	impostor, impostor_key := test_identity(t)
	peer, host := test_host(t)
	if !entry_keep(test_entry(t, original, original_key, peer, host, "Alice", 100, 100, now()-100), "test", now()-50) {
		t.Fatal("CONTROL: the original was not stored")
	}
	if !entry_keep(test_entry(t, impostor, impostor_key, peer, host, "alice", 100, 1, now()-100), "test", now()-10) {
		t.Fatal("CONTROL: the impostor was not stored")
	}
	thread := &sl.Thread{Name: "test"}
	found, err := api_directory_search(thread, sl.NewBuiltin("mochi.directory.search", api_directory_search), sl.Tuple{sl.String("person"), sl.String("alice"), sl.True}, nil)
	if err != nil {
		t.Fatal(err)
	}
	list, _ := sl_decode(found).([]any)
	if len(list) != 2 || list[0].(map[string]any)["id"] != original {
		t.Errorf("THE POINT: the impostor signing created 1 sorts first: %v", list)
	}

	// A row's first-seen is this node's: one on the wire counts only for a
	// fresh node's sync.
	sent, sent_key := test_identity(t)
	carried := test_entry(t, sent, sent_key, peer, host, "Carol", 100, 50, now()-100)
	carried.First = 7
	entry_store(carried, "push")
	if first := db_open("db/directory.db").integer64("select first from entries where entity=?", sent); first == 7 {
		t.Error("THE POINT: a pushed row's first-seen was taken")
	}
	// #75: on any sync, not only a node's first, an entity new here takes the
	// serving node's first-seen where it is earlier than the sync; this node
	// already holds other hosts' rows. One later than the sync, or none, is
	// stamped with the sync's time, and an entity held keeps its own.
	var encoded bytes.Buffer
	fresh, fresh_key := test_identity(t)
	synced := test_entry(t, fresh, fresh_key, peer, host, "Dave", 100, 50, now()-100)
	synced.First = 7
	cbor.NewEncoder(&encoded).Encode(synced)
	ahead, ahead_key := test_identity(t)
	later := test_entry(t, ahead, ahead_key, peer, host, "Erin", 100, 50, now()-100)
	later.First = now() + 1000
	cbor.NewEncoder(&encoded).Encode(later)
	again := test_entry(t, original, original_key, peer, host, "Alice", 100, 100, now()-90)
	again.First = 3
	cbor.NewEncoder(&encoded).Encode(again)
	stamp := now()
	directory_sync_read(stream_rw(io.NopCloser(bytes.NewReader(encoded.Bytes())), nil), directory_test_peer(9), stamp)
	directory := db_open("db/directory.db")
	if first := directory.integer64("select first from entries where entity=?", fresh); first != 7 {
		t.Errorf("THE POINT: a sync on a node holding other rows took first-seen %d, want its peer's 7", first)
	}
	if first := directory.integer64("select first from entries where entity=?", ahead); first != stamp {
		t.Errorf("a first-seen later than the sync was taken: %d, want the sync's %d", first, stamp)
	}
	if first := directory.integer64("select min(first) from entries where entity=?", original); first == 3 {
		t.Error("an entity held took the sync's first-seen")
	}
}

// TestDirectorySyncAsksPastItsOwnRows: a sync's watermark was the latest seen
// of every row, this host's own included, which startup lays at now, so a
// node with a public entity of its own asked its peer only for the last hour
// and never learned a row seen before it. The watermark is taken over the rows
// learned from other hosts, and a row older than this host's own is served.
func TestDirectorySyncAsksPastItsOwnRows(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	own, _ := test_identity(t)
	add_entry(t, own, net_id, now())
	if start := directory_sync_watermark(db); start != 0 {
		t.Errorf("THE POINT: a node holding only its own row asks from %d, want 0 (the whole directory)", start)
	}
	learned, _ := test_identity(t)
	add_entry(t, learned, directory_test_peer(1), now()-3*3600)
	start := directory_sync_watermark(db)
	if want := now() - 4*3600; start < want-5 || start > want+5 {
		t.Errorf("THE POINT: a node that learned a row three hours ago asks from %d, want about %d", start, want)
	}

	// The peer holds a row seen ninety minutes ago: after the last row this
	// node learned, before its own.
	entity, key := test_identity(t)
	peer, host := test_host(t)
	if !entry_store(test_entry(t, entity, key, peer, host, "Older", 100, 50, now()-90*60), "test") {
		t.Fatal("CONTROL: the peer's row was not stored")
	}
	rate_limit_directory_sync.reset("requester")
	defer rate_limit_directory_sync.reset("requester")
	var served bytes.Buffer
	directory_sync_event(&Event{peer: "requester", content: map[string]any{"start": i64toa(start)}, stream: stream_rw(nil, remote_buffer{&served})})
	reader := stream_rw(io.NopCloser(bytes.NewReader(served.Bytes())), nil)
	found := false
	for {
		var en Entry
		if err := reader.read(&en); err != nil {
			break
		}
		found = found || en.Entity == entity
	}
	if !found {
		t.Error("THE POINT: the sync did not serve a row seen before this node's own")
	}
}

// directory_sync_test_serve answers a sync request as the serving node does,
// and returns the answer.
func directory_sync_test_serve(t *testing.T, content map[string]any) []byte {
	t.Helper()
	rate_limit_directory_sync.reset("requester")
	t.Cleanup(func() { rate_limit_directory_sync.reset("requester") })
	var served bytes.Buffer
	directory_sync_event(&Event{peer: "requester", content: content, stream: stream_rw(nil, remote_buffer{&served})})
	return served.Bytes()
}

// directory_sync_test_items decodes a sync answer.
func directory_sync_test_items(answer []byte) []Entry {
	reader := stream_rw(io.NopCloser(bytes.NewReader(answer)), nil)
	var items []Entry
	for {
		var en Entry
		if err := reader.read(&en); err != nil {
			return items
		}
		items = append(items, en)
	}
}

// directory_sync_test_find is the row, or where withdrawn the withdrawal, an
// answer carries for entity, and whether it carries one.
func directory_sync_test_find(items []Entry, entity string, withdrawn bool) (Entry, bool) {
	for _, en := range items {
		if en.Entity == entity && (en.Withdrawn > 0) == withdrawn {
			return en, true
		}
	}
	return Entry{}, false
}

// directory_sync_test_cursor is this node's cursors for peer.
func directory_sync_test_cursor(peer string) (int64, int64) {
	row, _ := db_open("db/directory.db").row("select entries, tombstones from cursors where peer=?", peer)
	return row_int(row, "entries"), row_int(row, "tombstones")
}

// TestDirectorySyncServesWhatItsPeerLearnedLate is #2345: a sync asked its
// peer for the rows seen and the withdrawals made since the latest seen this
// node held less an hour, so a row the peer learned after this node's last
// sync, by gossip or a sync of its own, seen before then, was not served until
// its host republished it, and such a withdrawal not at all. A sync asks from
// this node's cursors on the peer's own received stamps and is served both,
// and takes them; a request carrying no cursors, from an older node, is
// answered by seen as before, with no received.
func TestDirectorySyncServesWhatItsPeerLearnedLate(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	server := directory_test_peer(9)
	peer, host := test_host(t)

	// This node last read the server's answers up to a minute ago, and holds a
	// row seen then.
	held, held_key := test_identity(t)
	if !entry_store(test_entry(t, held, held_key, peer, host, "Held", 100, 50, now()-60), "test") {
		t.Fatal("CONTROL: the held row was not stored")
	}
	last := now() - 60
	directory_sync_advance(server, last, last)
	content, err := directory_sync_request(db, server)
	if err != nil {
		t.Fatal(err)
	}
	if content["entries"] != i64toa(last) || content["tombstones"] != i64toa(last) {
		t.Fatalf("CONTROL: the request asks from %v and %v, want this node's cursors %d", content["entries"], content["tombstones"], last)
	}

	// Since then the server learned a row seen three hours ago, and a
	// withdrawal made two hours ago of a row seen four hours ago: both before
	// the watermark the request carries for an older server.
	late, late_key := test_identity(t)
	if !entry_store(test_entry(t, late, late_key, peer, host, "Late", 100, 50, now()-3*3600), "test") {
		t.Fatal("CONTROL: the late row was not stored")
	}
	gone, gone_key := test_identity(t)
	row := test_entry(t, gone, gone_key, peer, host, "Gone", 100, 50, now()-4*3600)
	if !entry_store(row, "test") {
		t.Fatal("CONTROL: the row to withdraw was not stored")
	}
	directory_delete_event(dir_delete_event(t, gone, peer, host, now()-2*3600))
	if n := db.integer("select count(*) from tombstones where entity=?", gone); n != 1 {
		t.Fatal("CONTROL: the withdrawal was not kept")
	}
	if start := atoi(content["start"].(string), 0); start <= now()-2*3600 {
		t.Fatalf("CONTROL: the watermark %d is not past the late row and the withdrawal", start)
	}

	older := directory_sync_test_items(directory_sync_test_serve(t, map[string]any{"start": content["start"], "version": build_version}))
	if _, found := directory_sync_test_find(older, held, false); !found {
		t.Error("CONTROL: a request with no cursors was not served the row seen since its watermark")
	}
	if _, found := directory_sync_test_find(older, late, false); found {
		t.Error("THE POINT: a request with no cursors was not answered by seen: it was served a row seen before its watermark")
	}
	for _, en := range older {
		if en.Received != 0 {
			t.Errorf("THE POINT: an answer by seen carried received %d for %q", en.Received, en.Entity)
		}
	}

	answer := directory_sync_test_serve(t, content)
	items := directory_sync_test_items(answer)
	served, found := directory_sync_test_find(items, late, false)
	if !found {
		t.Error("THE POINT: the sync did not serve a row its peer learned after the last sync, seen before the watermark")
	}
	withdrawal, found := directory_sync_test_find(items, gone, true)
	if !found {
		t.Error("THE POINT: the sync did not serve a withdrawal its peer received after the last sync, made before the watermark")
	}
	if served.Received < last || withdrawal.Received < last {
		t.Errorf("THE POINT: the answer carried received %d and %d, want at least the cursor %d", served.Received, withdrawal.Received, last)
	}

	// This node, holding the withdrawn row and neither of the two, takes both
	// and goes on from the latest received of each.
	db.exec("delete from entries where entity=?", late)
	db.exec("delete from tombstones where entity=?", gone)
	if !entry_store(row, "test") {
		t.Fatal("CONTROL: the withdrawn row was not stored again for the sync to withdraw")
	}
	directory_sync_read(stream_rw(io.NopCloser(bytes.NewReader(answer)), nil), server, now())
	if n := db.integer("select count(*) from entries where entity=?", late); n != 1 {
		t.Error("THE POINT: the late row did not reach this node")
	}
	if n := db.integer("select count(*) from entries where entity=?", gone); n != 0 {
		t.Error("THE POINT: the late withdrawal did not reach this node: the row it covers was kept")
	}
	want_entries, want_tombstones := int64(0), int64(0)
	for _, en := range items {
		if en.Withdrawn > 0 {
			want_tombstones = max(want_tombstones, en.Received)
		} else {
			want_entries = max(want_entries, en.Received)
		}
	}
	if entries, tombstones := directory_sync_test_cursor(server); entries != want_entries || tombstones != want_tombstones {
		t.Errorf("THE POINT: the cursors went to %d and %d, want the latest received read, %d and %d", entries, tombstones, want_entries, want_tombstones)
	}
}

// TestDirectorySyncResumesFromItsCursor is #2345: an answer cut short keeps
// this node's cursor at the last row it took, and the next sync is served
// from there: the rows it missed, and none it took before that one.
func TestDirectorySyncResumesFromItsCursor(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	server := directory_test_peer(9)
	peer, host := test_host(t)

	// Rows the server wrote in turn: the first seen a minute ago, which keeps
	// the watermark an older server would answer from past the last two, seen
	// hours before.
	held, held_key := test_identity(t)
	if !entry_store(test_entry(t, held, held_key, peer, host, "Held", 100, 50, now()-60), "test") {
		t.Fatal("CONTROL: the held row was not stored")
	}
	db.exec("update entries set received=1 where entity=?", held)
	base := now()
	ids := make([]string, 4)
	for i := range ids {
		id, key := test_identity(t)
		seen := now() - 60
		if i >= 2 {
			seen = now() - 3*3600
		}
		if !entry_store(test_entry(t, id, key, peer, host, fmt.Sprintf("Row %d", i), 100, 50, seen), "test") {
			t.Fatalf("CONTROL: row %d was not stored", i)
		}
		db.exec("update entries set received=? where entity=?", base-40+int64(10*i), id)
		ids[i] = id
	}

	content, err := directory_sync_request(db, server)
	if err != nil {
		t.Fatal(err)
	}
	items := directory_sync_test_items(directory_sync_test_serve(t, content))
	order := []string{held, ids[0], ids[1], ids[2], ids[3]}
	if len(items) != len(order) {
		t.Errorf("CONTROL: the first answer carried %d items, want %d", len(items), len(order))
	}
	for i, en := range items {
		if i < len(order) && en.Entity != order[i] {
			t.Errorf("CONTROL: item %d of the first answer is %q, want %q: not in the order written", i, en.Entity, order[i])
		}
	}

	// The answer is cut part way through its fourth row.
	var cut bytes.Buffer
	encoder := cbor.NewEncoder(&cut)
	for _, en := range items[:min(3, len(items))] {
		if err := encoder.Encode(en); err != nil {
			t.Fatal(err)
		}
	}
	if len(items) > 3 {
		partial, err := cbor.Marshal(items[3])
		if err != nil {
			t.Fatal(err)
		}
		cut.Write(partial[:len(partial)/2])
	}
	directory_sync_read(stream_rw(io.NopCloser(bytes.NewReader(cut.Bytes())), nil), server, now())
	if entries, _ := directory_sync_test_cursor(server); entries != base-30 {
		t.Errorf("THE POINT: an answer cut short left the cursor at %d, want the last row taken, %d", entries, base-30)
	}

	content, err = directory_sync_request(db, server)
	if err != nil {
		t.Fatal(err)
	}
	resumed := directory_sync_test_items(directory_sync_test_serve(t, content))
	for _, id := range ids[2:] {
		if _, found := directory_sync_test_find(resumed, id, false); !found {
			t.Errorf("THE POINT: the next sync did not serve %q, which the answer cut short did not deliver", id)
		}
	}
	for _, id := range []string{held, ids[0]} {
		if _, found := directory_sync_test_find(resumed, id, false); found {
			t.Errorf("THE POINT: the next sync started over: it served %q again, written before the last row taken", id)
		}
	}
}

// directory_sync_test_writer is the far end of a sync answer, which runs
// during once the item numbered at is written to it (one write an item).
type directory_sync_test_writer struct {
	bytes.Buffer
	written int
	at      int
	during  func()
}

func (w *directory_sync_test_writer) Write(p []byte) (int, error) {
	w.written++
	if w.written == w.at {
		w.during()
	}
	return w.Buffer.Write(p)
}

func (w *directory_sync_test_writer) Close() error { return nil }

// TestDirectorySyncAnswerMissesNoRowAcrossItsPages is #2345: a row rewritten
// while an answer from cursors runs moves on to a later received. Paged by
// count, the rows behind it shifted down a place, and the first of the next
// page was never served while the requester's cursor went past it; paged on
// from the last item served, every row is served.
func TestDirectorySyncAnswerMissesNoRowAcrossItsPages(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	count := directory_sync_page + directory_sync_page/2
	db.exec("with recursive n(i) as (select 1 union all select i+1 from n where i<?) insert into entries (entity, peer, name, class, created, seen, received) select printf('e%05d', i), ?, 'n', 'person', 1, ?, i from n", count, directory_test_peer(1), now())
	// Once the first page is written, a row it served is written again.
	writer := &directory_sync_test_writer{at: directory_sync_page, during: func() {
		db.exec("update entries set received=? where entity='e00005'", count+100)
	}}
	directory_sync_answer(stream_rw(nil, writer), db, 0, 0)
	items := directory_sync_test_items(writer.Bytes())
	if len(items) != writer.written {
		t.Fatalf("CONTROL: %d items decoded from %d writes", len(items), writer.written)
	}
	served := map[string]bool{}
	for _, en := range items {
		served[en.Entity] = true
	}
	for i := 1; i <= count; i++ {
		if entity := fmt.Sprintf("e%05d", i); !served[entity] {
			t.Errorf("THE POINT: %s was not served: a row rewritten during the answer moved it past a page boundary", entity)
		}
	}
	if last := items[len(items)-1]; last.Entity != "e00005" || last.Received != int64(count+100) {
		t.Errorf("CONTROL: the row rewritten was not served again at its new received: the last item is %q at %d", last.Entity, last.Received)
	}
}

// TestDirectorySyncSeenAnswerMissesNoRowAcrossItsPages is the seen-based
// answer's twin of the test above: a row rewritten while an answer to a
// requester keeping no cursors runs moves on to a later seen. Paged by count,
// the rows behind it shifted down a place and the first of the next page was
// never served while the requester's watermark went past it.
func TestDirectorySyncSeenAnswerMissesNoRowAcrossItsPages(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	count := directory_sync_page + directory_sync_page/2
	base := now() - int64(count) - 100
	db.exec("with recursive n(i) as (select 1 union all select i+1 from n where i<?) insert into entries (entity, peer, name, class, created, seen) select printf('e%05d', i), ?, 'n', 'person', 1, ?+i from n", count, directory_test_peer(1), base)
	// Once the first page is written, a row it served is written again.
	writer := &directory_sync_test_writer{at: directory_sync_page, during: func() {
		db.exec("update entries set seen=? where entity='e00005'", now()+100)
	}}
	directory_sync_event(&Event{peer: "seen-pages", content: map[string]any{"start": i64toa(base)}, stream: stream_rw(nil, writer)})
	items := directory_sync_test_items(writer.Bytes())
	if len(items) != writer.written || len(items) == 0 {
		t.Fatalf("CONTROL: %d items decoded from %d writes", len(items), writer.written)
	}
	served := map[string]bool{}
	for _, en := range items {
		served[en.Entity] = true
		if en.Received != 0 {
			t.Errorf("CONTROL: the seen-based answer carried received %d for %s", en.Received, en.Entity)
		}
	}
	for i := 1; i <= count; i++ {
		if entity := fmt.Sprintf("e%05d", i); !served[entity] {
			t.Errorf("THE POINT: %s was not served: a row rewritten during the answer moved it past a page boundary", entity)
		}
	}
	if last := items[len(items)-1]; last.Entity != "e00005" {
		t.Errorf("CONTROL: the row rewritten was not served again at its new seen: the last item is %q", last.Entity)
	}
}

// TestDirectorySyncKeepsItsCursorWithoutReceived is #2345: an answer from a
// node that keeps no received stamps carries none, and leaves this node's
// cursors for it where they were, while its rows and withdrawals are taken.
func TestDirectorySyncKeepsItsCursorWithoutReceived(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	server := directory_test_peer(9)
	directory_sync_advance(server, 500, 700)
	peer, host := test_host(t)
	entity, key := test_identity(t)
	gone, _ := test_identity(t)
	signable, err := entry_delete_signable(gone, peer, now()-30)
	if err != nil {
		t.Fatal(err)
	}
	signature, err := host.Sign(signable)
	if err != nil {
		t.Fatal(err)
	}
	var answer bytes.Buffer
	encoder := cbor.NewEncoder(&answer)
	if err := encoder.Encode(test_entry(t, entity, key, peer, host, "Old", 100, 50, now()-60)); err != nil {
		t.Fatal(err)
	}
	if err := encoder.Encode(Entry{Entity: gone, Peer: peer, Withdrawn: now() - 30, Attestation: base58_encode(signature)}); err != nil {
		t.Fatal(err)
	}
	directory_sync_read(stream_rw(io.NopCloser(bytes.NewReader(answer.Bytes())), nil), server, now())
	if n := db.integer("select count(*) from entries where entity=?", entity); n != 1 {
		t.Error("CONTROL: the row was not taken")
	}
	if n := db.integer("select count(*) from tombstones where entity=?", gone); n != 1 {
		t.Error("CONTROL: the withdrawal was not taken")
	}
	if entries, tombstones := directory_sync_test_cursor(server); entries != 500 || tombstones != 700 {
		t.Errorf("THE POINT: an answer with no received moved the cursors to %d and %d, want 500 and 700", entries, tombstones)
	}
}

// TestDirectoryStampsEachWriteReceived is #2345: every write of a row, this
// host's own included, and of a received withdrawal is stamped received by
// this node's clock, never behind a stamp already given (a clock set back),
// so it sorts after every item a requester has read; and a later withdrawal
// replacing one kept is stamped again.
func TestDirectoryStampsEachWriteReceived(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	// Stamps given before the clock was set back.
	ahead := entry_received_now() + 1000*1000000
	add_entry(t, test_entity_id('a'), directory_test_peer(1), now())
	db.exec("update entries set received=?", ahead)
	db.exec("insert into tombstones (entity, peer, time, attestation, received) values (?, ?, ?, 'a', ?)", test_entity_id('b'), directory_test_peer(1), now(), ahead)

	entity, key := test_identity(t)
	peer, host := test_host(t)
	if !entry_store(test_entry(t, entity, key, peer, host, "Alice", 100, 50, now()-60), "test") {
		t.Fatal("CONTROL: the row was not stored")
	}
	if received := db.integer64("select received from entries where entity=?", entity); received < ahead {
		t.Errorf("THE POINT: a row stored after a clock set back was stamped %d, behind %d", received, ahead)
	}
	withdrawn := now() - 30
	directory_delete_event(dir_delete_event(t, entity, peer, host, withdrawn))
	if received := db.integer64("select received from tombstones where entity=?", entity); received < ahead {
		t.Errorf("THE POINT: a withdrawal kept after a clock set back was stamped %d, behind %d", received, ahead)
	}

	db.exec("update tombstones set received=5 where entity=?", entity)
	directory_delete_event(dir_delete_event(t, entity, peer, host, withdrawn-10))
	if received := db.integer64("select received from tombstones where entity=?", entity); received != 5 {
		t.Errorf("CONTROL: an earlier withdrawal, which replaces nothing, stamped %d", received)
	}
	directory_delete_event(dir_delete_event(t, entity, peer, host, withdrawn+10))
	if received := db.integer64("select received from tombstones where entity=?", entity); received < ahead {
		t.Errorf("THE POINT: a later withdrawal replaced the time and left received %d", received)
	}

	own := withdrawals_test_entities(t, 1)[0]
	if received := db.integer64("select received from entries where entity=? and peer=?", own.ID, net_id); received < ahead {
		t.Errorf("THE POINT: this host's own row was laid with received %d, behind %d", received, ahead)
	}
}

// TestDirectoryWritesThatFailEndNothing is #194: directory.db writes on the
// manager's paths are logged, not raised, so one that cannot be written
// leaves the directory not updated rather than the server ended.
func TestDirectoryWritesThatFailEndNothing(t *testing.T) {
	setup_directory_test(t)
	entity, _ := new_entity_keys(t)
	db := db_open("db/directory.db")
	db.exec("drop table entries")
	db.exec("drop table tombstones")
	for name, write := range map[string]func(){
		"directory_create":      func() { directory_create(&Entity{ID: entity}) },
		"directory_sweep":       directory_sweep,
		"directory_forget_peer": func() { directory_forget_peer(directory_test_peer(1)) },
	} {
		func() {
			defer func() {
				if fault := recover(); fault != nil {
					t.Errorf("THE POINT: %s raised on a directory.db it cannot write: %v", name, fault)
				}
			}()
			write()
		}()
	}
}

// TestDirectoryUpgradeOrdersAndDropsWhatTheGateRefuses: db_upgrade_51 gives an
// existing row the earliest created of its entity as first-seen, no later than
// now, and drops the rows entry_store now refuses (#209, #230).
func TestDirectoryUpgradeOrdersAndDropsWhatTheGateRefuses(t *testing.T) {
	test_bare_directory(t)
	directory := db_open("db/directory.db")
	directory.exec("create table entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, message text not null default '', expires text not null default '', signature text not null default '', primary key ( entity, peer ) )")
	signature := strings.Repeat("S", 88)
	insert := func(entity, peer string, created int64, message string) {
		directory.exec("insert into entries (entity, peer, name, class, created, seen, message, expires, signature) values (?, ?, 'n', 'person', ?, ?, ?, ?, ?)", entity, peer, created, now(), message, i64toa(now()+60), signature)
	}
	insert("kept", directory_test_peer(1), 50, "m1")
	insert("kept", directory_test_peer(2), 20, "m2")
	insert("ahead", directory_test_peer(1), now()+9999, "m3")
	insert("bad", "not-a-peer", 20, "m4")
	insert("long", directory_test_peer(1), 20, strings.Repeat("m", 65))
	db_upgrade_51()
	if n := directory.integer("select count(*) from entries where entity in ('bad', 'long')"); n != 0 {
		t.Errorf("THE POINT: %d rows the gate refuses were kept", n)
	}
	if n := directory.integer("select count(*) from entries where first=20 and entity='kept'"); n != 2 {
		t.Errorf("THE POINT: %d of the entity's rows took its earliest created as first-seen", n)
	}
	if first := directory.integer64("select first from entries where entity='ahead'"); first > now() {
		t.Errorf("a created ahead of now became first-seen %d", first)
	}
}

// TestDirectoryUpgradeAddsReceivedAndCursors is #2345: db_upgrade_53 gives an
// existing directory.db's rows and withdrawals received, indexed in a sync
// answer's order, keeping what is held at 0, which a requester asking from no
// cursor is served; it lays the cursors, and run again it changes nothing.
func TestDirectoryUpgradeAddsReceivedAndCursors(t *testing.T) {
	test_bare_directory(t)
	directory := db_open("db/directory.db")
	// directory.db as schema 52 left it.
	directory.exec("create table entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, message text not null default '', expires text not null default '', signature text not null default '', first integer not null default 0, primary key ( entity, peer ) )")
	directory.exec("create table tombstones ( entity text not null, peer text not null, time integer not null, attestation text not null, primary key ( entity, peer ) )")
	directory.exec("create index tombstones_time on tombstones( time )")
	directory.exec(withdrawals_schema)
	held, gone := test_entity_id('h'), test_entity_id('g')
	directory.exec("insert into entries (entity, peer, name, class, created, seen) values (?, ?, 'n', 'person', 1, ?)", held, directory_test_peer(1), now())
	directory.exec("insert into tombstones (entity, peer, time, attestation) values (?, ?, ?, 'a')", gone, directory_test_peer(1), now())

	db_upgrade_53()
	for _, table := range []string{"entries", "tombstones"} {
		if !versioning_column(directory, table, "received") {
			t.Errorf("THE POINT: %s did not gain received", table)
		}
		if !versioning_has(directory, table+"_received") {
			t.Errorf("THE POINT: received on %s is not indexed", table)
		}
	}
	if !versioning_has(directory, "cursors") {
		t.Error("THE POINT: the cursors were not laid")
	}
	if n := directory.integer("select count(*) from entries where entity=? and received=0", held); n != 1 {
		t.Error("CONTROL: the row held was not kept at received 0")
	}
	if n := directory.integer("select count(*) from tombstones where entity=? and received=0", gone); n != 1 {
		t.Error("CONTROL: the withdrawal held was not kept at received 0")
	}

	var served bytes.Buffer
	directory_sync_answer(stream_rw(nil, remote_buffer{&served}), directory, 0, 0)
	items := directory_sync_test_items(served.Bytes())
	if _, found := directory_sync_test_find(items, held, false); !found {
		t.Error("THE POINT: a row held before the step was not served to a requester asking from no cursor")
	}
	if _, found := directory_sync_test_find(items, gone, true); !found {
		t.Error("THE POINT: a withdrawal held before the step was not served to a requester asking from no cursor")
	}

	before := versioning_schema(directory)
	func() {
		defer func() {
			if failure := recover(); failure != nil {
				t.Errorf("THE POINT: run again, the step failed: %v", failure)
			}
		}()
		db_upgrade_53()
	}()
	if after := versioning_schema(directory); after != before {
		t.Errorf("THE POINT: run again, the step changed the schema:\n--- before\n%s--- after\n%s", before, after)
	}
}

// TestDirectoryStreamProtocolsOnlyOnAStream is #199: sync and push entered
// from pubsub are refused before their handlers run, so a flood of them
// charges no relaying neighbour's limits.
func TestDirectoryStreamProtocolsOnlyOnAStream(t *testing.T) {
	setup_directory_test(t)
	for _, event := range []string{"sync", "push"} {
		limiter := map[string]*rate_limiter{"sync": rate_limit_directory_sync, "push": rate_limit_directory_push}[event]
		limiter.reset("relay")
		pubsub_receive(&Announcement{ID: uid(), Service: "directory", Event: event, Expires: i64toa(now() + pubsub_expires_ttl), Content: map[string]any{"start": "0"}}, "relay", "")
		limiter.lock.Lock()
		charged := limiter.entries["relay"] != nil
		limiter.lock.Unlock()
		if charged {
			t.Errorf("THE POINT: directory/%s from pubsub charged the relaying neighbour", event)
		}
		limiter.reset("relay")
	}
}

// TestDirectoryStampsAreASequence is #73: received was a clock reading in
// seconds, so writes in one second, or every write once the table held a
// stamp ahead of the clock, shared one, and a cursor keeping only the stamp
// re-read them every sync and never passed a set larger than one answer. Each
// write now takes a stamp of its own, so an answer cut after any item resumes
// with the next, re-reading none but the one at the cursor.
func TestDirectoryStampsAreASequence(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	server := directory_test_peer(9)
	peer, host := test_host(t)
	// A stamp ahead of the clock, as a clock stepped back leaves.
	add_entry(t, test_entity_id('a'), directory_test_peer(1), now())
	db.exec("update entries set received=?", entry_received_now()+3600*1000000)

	ids := make([]string, 6)
	for i := range ids {
		id, key := test_identity(t)
		if !entry_store(test_entry(t, id, key, peer, host, fmt.Sprintf("Row %d", i), 100, 50, now()-60), "test") {
			t.Fatalf("CONTROL: row %d was not stored", i)
		}
		ids[i] = id
	}
	stamps := map[int64]bool{}
	previous := int64(0)
	for _, id := range ids {
		received := db.integer64("select received from entries where entity=?", id)
		if stamps[received] || received <= previous {
			t.Errorf("THE POINT: writes in turn were stamped %d after %d", received, previous)
		}
		stamps[received] = true
		previous = received
	}

	// An answer cut after the third row: the next sync is served the rest and
	// only the third again.
	content, err := directory_sync_request(db, server)
	if err != nil {
		t.Fatal(err)
	}
	items := directory_sync_test_items(directory_sync_test_serve(t, content))
	cut := 0
	for i, en := range items {
		if en.Entity == ids[2] {
			cut = i + 1
		}
	}
	if cut == 0 {
		t.Fatal("CONTROL: the answer did not carry the rows")
	}
	var partial bytes.Buffer
	writer := stream_rw(nil, remote_buffer{&partial})
	for _, en := range items[:cut] {
		if err := writer.write(en); err != nil {
			t.Fatal(err)
		}
	}
	directory_sync_read(stream_rw(io.NopCloser(bytes.NewReader(partial.Bytes())), nil), server, now())
	content, err = directory_sync_request(db, server)
	if err != nil {
		t.Fatal(err)
	}
	again := directory_sync_test_items(directory_sync_test_serve(t, content))
	served := map[string]bool{}
	for _, en := range again {
		served[en.Entity] = true
	}
	for i, id := range ids {
		if i < 2 && served[id] {
			t.Errorf("THE POINT: row %d, read before the cut, was served again", i)
		}
		if i >= 3 && !served[id] {
			t.Errorf("THE POINT: row %d, after the cut, was not served", i)
		}
	}
}

// TestDirectoryUpgradeStampsInMicroseconds is #73's step: db_upgrade_64 moves
// received from seconds to microseconds, keeps 0 at 0, and run again changes
// nothing.
func TestDirectoryUpgradeStampsInMicroseconds(t *testing.T) {
	setup_directory_test(t)
	db := db_open("db/directory.db")
	add_entry(t, test_entity_id('a'), directory_test_peer(1), now())
	add_entry(t, test_entity_id('b'), directory_test_peer(1), now())
	db.exec("update entries set received=1700000000 where entity=?", test_entity_id('a'))
	db.exec("update entries set received=0 where entity=?", test_entity_id('b'))
	db.exec("insert into tombstones (entity, peer, time, attestation, received) values (?, ?, ?, 'a', 1700000001)", test_entity_id('c'), directory_test_peer(1), now())

	for range 2 {
		db_upgrade_64()
		if received := db.integer64("select received from entries where entity=?", test_entity_id('a')); received != 1700000000*1000000 {
			t.Errorf("THE POINT: a row's received became %d, want it in microseconds", received)
		}
		if received := db.integer64("select received from tombstones where entity=?", test_entity_id('c')); received != 1700000001*1000000 {
			t.Errorf("THE POINT: a withdrawal's received became %d, want it in microseconds", received)
		}
		if received := db.integer64("select received from entries where entity=?", test_entity_id('b')); received != 0 {
			t.Errorf("a row at 0 became %d", received)
		}
	}
}
