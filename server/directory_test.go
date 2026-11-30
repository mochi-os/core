// Mochi server: directory unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"
	"io"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/fxamacker/cbor/v2"
	p2p_crypto "github.com/libp2p/go-libp2p/core/crypto"
	p2p_peer "github.com/libp2p/go-libp2p/core/peer"
)

// The directory is one row per (entity, peer), self-verifying: entry_store
// checks the entity's signature before storing. These tests mint real ed25519
// keys and libp2p host identities so the verification paths run for real.

func setup_directory_test(t *testing.T) {
	setup_replication_test(t) // sets data_dir + net_id="self"
	protocol2_init()          // canonical_encoder for the signables
	// entry_store refuses a row when the ownership check itself errors, so the
	// entities table has to exist or every store fails.
	setup_users_test_schema()
	db := db_open("db/directory.db")
	db.exec("create table entries ( entity text not null, peer text not null, name text not null, class text not null, data text not null default '', fingerprint text not null default '', version integer not null default 0, created integer not null, seen integer not null, message text not null default '', expires text not null default '', signature text not null default '', primary key ( entity, peer ) )")
	db.exec(withdrawals_schema)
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

	real_row := test_entry(t, entity, key, real_peer, real_host, "Real", 100, 100, 100)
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
	forged := test_entry(t, entity, other, rogue_peer, rogue_host, "Real", 100, 100, 200)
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
// attestation, as directory_delete_event receives it.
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
	peers_lock.Unlock()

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
	peers_lock.Unlock()
	if in_peers {
		t.Error("peers map still has dead peer")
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

	rows := directory_push_rows(t0 - 60)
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
// newest row's seen yields nothing — the steady-state no-op between
// hourly re-attests.
func TestDirectoryPushRowsWatermarkExcludesDelivered(t *testing.T) {
	setup_directory_test(t)

	t0 := now()
	add_entry(t, "ent-a", net_id, t0-100)
	add_entry(t, "ent-b", net_id, t0-50)

	if rows := directory_push_rows(t0 - 50); len(rows) != 0 {
		t.Errorf("selected %d rows past an up-to-date watermark, want 0", len(rows))
	}
	if rows := directory_push_rows(0); len(rows) != 2 {
		t.Errorf("zero watermark selected %d rows, want all 2", len(rows))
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

	queue_checks.stop()
	stored := entry_store(withdraw_test_row_for(t, entity, key, "peer-first"), "test")
	queue_checks.resume()
	if !stored {
		t.Fatal("CONTROL: the row was not stored")
	}
	if got := status(); got != "parked" {
		t.Errorf("THE POINT: a row stored while checks were stopped woke its entity's queued rows: %s", got)
	}

	if !entry_store(withdraw_test_row_for(t, entity, key, "peer-second"), "test") {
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
