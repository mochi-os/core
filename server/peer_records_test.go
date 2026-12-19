// Mochi server: signed peer record unit tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Trust and replay properties: a record must carry its own valid libp2p
// signature, name the GossipSub-verified sender, and advance a stored sequence
// that survives a restart.

package main

import (
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	p2p_crypto "github.com/libp2p/go-libp2p/core/crypto"
	p2p_peer "github.com/libp2p/go-libp2p/core/peer"
	p2p_record "github.com/libp2p/go-libp2p/core/record"
	multiaddr "github.com/multiformats/go-multiaddr"
)

// peer_record_envelope reads a stored record's envelope bytes, or nil when
// none is held. Production reads the map directly in peer_record_relay; this
// is the assertion form, and lives here because only tests need it.
func peer_record_envelope(id string) []byte {
	peer_records_lock.Lock()
	defer peer_records_lock.Unlock()
	if r, found := peer_records[id]; found {
		return r.Envelope
	}
	return nil
}

// test_signed_record seals a peer record for id, signed by key, and
// returns it base64-encoded as the publish payload carries it.
func test_signed_record(t *testing.T, key p2p_crypto.PrivKey, id string, addresses []string, sequence uint64) string {
	t.Helper()
	pid, err := p2p_peer.Decode(id)
	if err != nil {
		t.Fatalf("decode id: %v", err)
	}
	var addrs []multiaddr.Multiaddr
	for _, a := range addresses {
		ma, err := multiaddr.NewMultiaddr(a)
		if err != nil {
			t.Fatalf("multiaddr %q: %v", a, err)
		}
		addrs = append(addrs, ma)
	}
	rec := &p2p_peer.PeerRecord{PeerID: pid, Addrs: addrs, Seq: sequence}
	env, err := p2p_record.Seal(rec, key)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	data, err := env.Marshal()
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	return base64.StdEncoding.EncodeToString(data)
}

// test_expires is the Expires an announcement sent now carries.
func test_expires() int64 {
	return now() + pubsub_expires_ttl
}

// test_sequence is the sequence libp2p gives a record signed ago seconds
// before now: the signing time in nanoseconds (TimestampSeq).
func test_sequence(ago int64) uint64 {
	return uint64(now()-ago) * uint64(time.Second)
}

func peer_stored_addresses(id string) []string {
	peers_lock.Lock()
	defer peers_lock.Unlock()
	return peer_address_strings(peers[id].addresses)
}

func TestPeerRecordRoundTrip(t *testing.T) {
	setup_peer_discovery_test(t)

	id, key := test_host(t)
	encoded := test_signed_record(t, key, id, []string{"/ip4/192.0.2.10/tcp/1443", "/ip4/192.0.2.10/udp/1443/quic-v1"}, 100)

	if !peer_record_apply(id, encoded, id, test_expires()) {
		t.Fatal("valid record rejected")
	}
	addresses := peer_stored_addresses(id)
	if len(addresses) != 2 {
		t.Fatalf("applied %d addresses, want 2", len(addresses))
	}
	for _, a := range addresses {
		information, err := p2p_peer.AddrInfoFromP2pAddr(multiaddr.StringCast(a))
		if err != nil || information.ID.String() != id {
			t.Errorf("address %q not suffixed for %q", a, id)
		}
	}
	if peer_record_envelope(id) == nil {
		t.Error("record not cached for relay")
	}
}

// TestPeerRecordRejectsWrongOrigin: a record validly signed for peer A
// must not apply when the GossipSub sender is peer B — the direct-
// announcement origin binding.
func TestPeerRecordRejectsWrongOrigin(t *testing.T) {
	setup_peer_discovery_test(t)

	a, akey := test_host(t)
	b, _ := test_host(t)
	encoded := test_signed_record(t, akey, a, []string{"/ip4/192.0.2.20/tcp/1443"}, 1)

	if peer_record_apply(b, encoded, b, test_expires()) {
		t.Error("record for A applied under origin B")
	}
}

// TestPeerRecordRejectsForgedKey: a record whose signing key does not
// derive to the claimed PeerID must be rejected (ConsumeEnvelope binds
// the signature to env.PublicKey; we bind that key to the PeerID).
func TestPeerRecordRejectsForgedKey(t *testing.T) {
	setup_peer_discovery_test(t)

	victim, _ := test_host(t)
	_, attacker := test_host(t)
	// Attacker seals a record claiming the victim's PeerID with the
	// attacker's own key.
	pid, _ := p2p_peer.Decode(victim)
	ma, _ := multiaddr.NewMultiaddr("/ip4/203.0.113.7/tcp/1443")
	rec := &p2p_peer.PeerRecord{PeerID: pid, Addrs: []multiaddr.Multiaddr{ma}, Seq: 1}
	env, err := p2p_record.Seal(rec, attacker)
	if err != nil {
		t.Fatalf("seal: %v", err)
	}
	data, _ := env.Marshal()
	encoded := base64.StdEncoding.EncodeToString(data)

	if peer_record_apply(victim, encoded, victim, test_expires()) {
		t.Error("record signed by the wrong key was accepted")
	}
}

// TestPeerRecordReplayRejected: only a strictly newer sequence applies.
func TestPeerRecordReplayRejected(t *testing.T) {
	setup_peer_discovery_test(t)

	id, key := test_host(t)

	if !peer_record_apply(id, test_signed_record(t, key, id, []string{"/ip4/192.0.2.30/tcp/1443"}, 100), id, test_expires()) {
		t.Fatal("first record rejected")
	}
	if peer_record_apply(id, test_signed_record(t, key, id, []string{"/ip4/192.0.2.31/tcp/1443"}, 100), id, test_expires()+1) {
		t.Error("same-sequence replay accepted")
	}
	if peer_record_apply(id, test_signed_record(t, key, id, []string{"/ip4/192.0.2.32/tcp/1443"}, 50), id, test_expires()+2) {
		t.Error("older-sequence rollback accepted")
	}
	if !peer_record_apply(id, test_signed_record(t, key, id, []string{"/ip4/192.0.2.33/tcp/1443"}, 101), id, test_expires()+3) {
		t.Error("newer sequence rejected")
	}
}

func TestPeerRecordRejectsGarbage(t *testing.T) {
	setup_peer_discovery_test(t)

	id, _ := test_host(t)
	for _, bad := range []string{"", "not base64 !!!", base64.StdEncoding.EncodeToString([]byte("random bytes not an envelope"))} {
		if peer_record_apply(id, bad, id, test_expires()) {
			t.Errorf("garbage %q accepted", bad)
		}
	}
}

// TestPeerPublishEventPrefersRecord: when a publish carries both a
// signed record and a plain list, the record's addresses win.
func TestPeerPublishEventPrefersRecord(t *testing.T) {
	setup_peer_discovery_test(t)

	id, key := test_host(t)
	encoded := test_signed_record(t, key, id, []string{"/ip4/192.0.2.40/tcp/1443"}, 1)
	e := &Event{origin: id, content: map[string]any{
		"record":    encoded,
		"addresses": "/ip4/203.0.113.9/tcp/1443/p2p/" + id, // would-be plain entry, must be ignored
	}}
	peer_publish_event(e)

	stored := peer_stored_addresses(id)
	if len(stored) != 1 || stored[0] != "/ip4/192.0.2.40/tcp/1443/p2p/"+id {
		t.Errorf("stored %v, want only the record's address", stored)
	}
}

// TestPeerPublishEventFallsBackToList: a publish with no record still
// applies its plain address list (older senders).
func TestPeerPublishEventFallsBackToList(t *testing.T) {
	setup_peer_discovery_test(t)

	id, _ := test_host(t)
	peer_publish_event(publish_event(id, "/ip4/198.51.100.7/tcp/1443/p2p/"+id))
	if n := peer_addresses_count(id); n != 1 {
		t.Errorf("plain-list fallback applied %d addresses, want 1", n)
	}
}

// TestPeerRecordsLoad: the stored sequence survives a restart, so a
// rollback is still rejected after reload.
func TestPeerRecordsLoad(t *testing.T) {
	setup_peer_discovery_test(t)

	id, key := test_host(t)
	if !peer_record_apply(id, test_signed_record(t, key, id, []string{"/ip4/192.0.2.50/tcp/1443"}, 200), id, test_expires()) {
		t.Fatal("record rejected")
	}

	// Simulate a restart: drop the in-memory cache, reload from disk.
	peer_records_lock.Lock()
	peer_records = map[string]SignedRecord{}
	peer_records_lock.Unlock()
	peer_records_load()

	if peer_record_apply(id, test_signed_record(t, key, id, []string{"/ip4/192.0.2.51/tcp/1443"}, 150), id, test_expires()+1) {
		t.Error("rollback accepted after reload — sequence not persisted")
	}
}

// TestPeerRecordEventAppliesRelayed: a relayed record applies to the
// peer it names, regardless of who carried it — the origin-independence
// that makes address-book exchange work. The record self-certifies, so
// the carrier's identity is irrelevant.
func TestPeerRecordEventAppliesRelayed(t *testing.T) {
	setup_peer_discovery_test(t)

	subject, subject_key := test_host(t)
	encoded := test_signed_record(t, subject_key, subject, []string{"/ip4/192.0.2.60/tcp/1443"}, 10)

	// A carrier that is not the subject: a relay isn't bound to its carrier.
	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{"record": encoded}})

	if n := peer_addresses_count(subject); n != 1 {
		t.Errorf("relayed record applied %d addresses, want 1", n)
	}
	if peer_record_envelope(subject) == nil {
		t.Error("relayed record not cached")
	}
}

// TestPeerRecordEventReplayGuard: a relayed record with a stale sequence
// does not roll the peer's addresses back.
func TestPeerRecordEventReplayGuard(t *testing.T) {
	setup_peer_discovery_test(t)

	subject, subject_key := test_host(t)
	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{"record": test_signed_record(t, subject_key, subject, []string{"/ip4/192.0.2.70/tcp/1443"}, 100)}})
	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{"record": test_signed_record(t, subject_key, subject, []string{"/ip4/192.0.2.71/tcp/1443"}, 50)}})

	// Only the seq=100 address should be present.
	addresses := peer_stored_addresses(subject)
	if len(addresses) != 1 || addresses[0] != "/ip4/192.0.2.70/tcp/1443/p2p/"+subject {
		t.Errorf("stored %v, want only the newer record's address", addresses)
	}
}

// TestPeerRecordEventIgnoresOwn: a relay of our own record is ignored
// (we are authoritative for ourselves).
func TestPeerRecordEventIgnoresOwn(t *testing.T) {
	setup_peer_discovery_test(t)

	saved := net_id
	id, key := test_host(t)
	net_id = id
	defer func() { net_id = saved }()

	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{"record": test_signed_record(t, key, id, []string{"/ip4/192.0.2.80/tcp/1443"}, 1)}})
	if peer_record_envelope(id) != nil {
		t.Error("our own relayed record was stored")
	}
}

// TestPeerRecordRelayable: only a held, fresh record for another peer
// is relayable.
func TestPeerRecordRelayable(t *testing.T) {
	setup_peer_discovery_test(t)

	fresh, _ := test_host(t)
	stale, _ := test_host(t)
	unknown, _ := test_host(t)

	peer_records_lock.Lock()
	peer_records[fresh] = SignedRecord{Envelope: []byte("x"), Sequence: 1, Updated: now()}
	peer_records[stale] = SignedRecord{Envelope: []byte("x"), Sequence: 1, Updated: now() - peer_record_relay_maximum_age - 10}
	peer_records_lock.Unlock()

	if !peer_record_relayable(fresh) {
		t.Error("fresh held record not relayable")
	}
	if peer_record_relayable(stale) {
		t.Error("stale record relayable")
	}
	if peer_record_relayable(unknown) {
		t.Error("unknown peer relayable")
	}

	saved := net_id
	net_id = fresh
	if peer_record_relayable(fresh) {
		t.Error("our own record relayable")
	}
	net_id = saved
}

// TestPeerRequestEventRelaysThirdParty: a request naming a peer we hold
// a fresh record for consumes the relay rate limit (the relay path
// fires); a request naming us does not.
func TestPeerRequestEventRelaysThirdParty(t *testing.T) {
	setup_peer_discovery_test(t)

	subject, subject_key := test_host(t)
	asker, _ := test_host(t)
	encoded := test_signed_record(t, subject_key, subject, []string{"/ip4/192.0.2.90/tcp/1443"}, 1)
	if !peer_record_apply(subject, encoded, subject, test_expires()) {
		t.Fatal("seed record rejected")
	}

	// A request for the subject, carried by the asker, triggers a relay
	// (observable via the rate-limit token it consumes).
	peer_request_event(&Event{origin: asker, content: map[string]any{"id": subject}})
	if rate_limit_record_relay.allow(subject) {
		t.Error("relay did not consume the rate-limit token for the subject")
	}
}

// TestPeerRecordEventAdmitsBeforeStoring is #127. A relayed record was stored
// in memory and peers.db, and stamped in the relay-suppression map, before the
// admission ceiling was asked - the ceiling whose own comment names this flood
// - so each minted id left a record behind for fourteen days. A record is kept
// only for a subject the registry takes, and goes with the stranger a newcomer
// displaces, so the records stay as bounded as the strangers.
func TestPeerRecordEventAdmitsBeforeStoring(t *testing.T) {
	setup_peer_discovery_test(t)

	unusable, key := test_host(t)
	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{
		"record": test_signed_record(t, key, unusable, nil, 1),
	}})
	if peer_held(unusable) {
		t.Fatal("CONTROL: a record with no address registered its subject")
	}
	if peer_record_envelope(unusable) != nil || record_answered(unusable) {
		t.Error("THE POINT: a record whose subject the registry did not take was kept, or took an entry in the suppression map")
	}
	if found, _ := db_open("db/peers.db").exists("select 1 from records where id=?", unusable); found {
		t.Error("a record whose subject the registry did not take was written to peers.db")
	}

	first, key := test_host(t)
	carrier := &Event{origin: "12D3KooWSomeCarrier", peer: peer_flood, content: map[string]any{
		"record": test_signed_record(t, key, first, []string{"/ip4/192.0.2.80/tcp/1443"}, 1),
	}}
	peer_record_event(carrier)
	if !peer_held(first) || peer_record_envelope(first) == nil {
		t.Fatal("CONTROL: a relayed record under the ceiling was not taken")
	}
	peers_lock.Lock()
	peer_strangers[first] = peer_stranger{source: peer_flood, seen: 0}
	peers_lock.Unlock()
	peer_discovery_fill(t)

	next, key := test_host(t)
	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", peer: peer_flood, content: map[string]any{
		"record": test_signed_record(t, key, next, []string{"/ip4/192.0.2.81/tcp/1443"}, 1),
	}})
	if !peer_held(next) || peer_record_envelope(next) == nil {
		t.Error("a relayed record at the ceiling was refused")
	}
	if peer_held(first) || peer_record_envelope(first) != nil {
		t.Error("THE POINT: the stranger displaced kept its record")
	}
	if found, _ := db_open("db/peers.db").exists("select 1 from records where id=?", first); found {
		t.Error("the stranger displaced kept its record in peers.db")
	}
}

// TestPeerRecordEventRequiresOrigin: peers/record is broadcast only, and a
// direct stream with an empty From carried one with no rate limit at all.
func TestPeerRecordEventRequiresOrigin(t *testing.T) {
	setup_peer_discovery_test(t)

	subject, key := test_host(t)
	peer_record_event(&Event{content: map[string]any{
		"record": test_signed_record(t, key, subject, []string{"/ip4/192.0.2.81/tcp/1443"}, 1),
	}})
	if peer_held(subject) || peer_record_envelope(subject) != nil {
		t.Error("a record that did not arrive over pubsub was applied")
	}
}

// TestPeerRecordVerifyBoundsTheRecord: a record with thousands of addresses
// verified like any other and was kept whole. Real records are about 1 KB with
// at most a few dozen addresses.
func TestPeerRecordVerifyBoundsTheRecord(t *testing.T) {
	id, key := test_host(t)
	var many []string
	for i := 0; i <= peer_record_addresses_maximum; i++ {
		many = append(many, fmt.Sprintf("/ip4/10.1.%d.%d/tcp/1443", i/256, i%256))
	}
	if _, _, _, _, ok := peer_record_verify(test_signed_record(t, key, id, many, 1)); ok {
		t.Errorf("a record with %d addresses verified", len(many))
	}
	if _, _, _, _, ok := peer_record_verify(test_signed_record(t, key, id, many[:peer_record_addresses_maximum], 1)); !ok {
		t.Errorf("a record with %d addresses, the bound, was refused", peer_record_addresses_maximum)
	}
	long := []string{"/dns/" + strings.Repeat("c", 250) + "/tcp/1443"}
	for len(long)*260 <= peer_record_maximum {
		long = append(long, long[0])
	}
	if _, _, _, _, ok := peer_record_verify(test_signed_record(t, key, id, long, 1)); ok {
		t.Error("a record over peer_record_maximum verified")
	}
}

// TestPeerRecordEventRestoresAnUnheldPeer is #2105: a relayed record as new as
// the one held was refused before its addresses were applied, so a peer whose
// record survived on disk but who had left the registry could not be dialled
// until it published again.
func TestPeerRecordEventRestoresAnUnheldPeer(t *testing.T) {
	setup_peer_discovery_test(t)

	subject, key := test_host(t)
	record := test_signed_record(t, key, subject, []string{"/ip4/192.0.2.82/tcp/1443"}, 5)
	if !peer_record_apply(subject, record, subject, test_expires()) {
		t.Fatal("seed record rejected")
	}
	peers_lock.Lock()
	delete(peers, subject)
	peers_lock.Unlock()

	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{"record": record}})
	if addresses := peer_stored_addresses(subject); len(addresses) != 1 {
		t.Errorf("THE POINT: the relayed record restored %d addresses, want 1", len(addresses))
	}

	// A stale record still restores nothing.
	peers_lock.Lock()
	delete(peers, subject)
	peers_lock.Unlock()
	stale := test_signed_record(t, key, subject, []string{"/ip4/192.0.2.83/tcp/1443"}, 4)
	peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{"record": stale}})
	if peer_held(subject) {
		t.Error("a stale relayed record restored its addresses")
	}
}

// TestPeerRecordAnnouncedAgainStaysFresh is #77: libp2p signs a new record
// only when a host's addresses change, so a server whose addresses hold
// announces the same record every hour, and an equal sequence was refused
// before its time was touched: after the first hour no holder relayed it, and
// the sweep deleted it at fourteen days. The subject's own announcement of the
// record held refreshes it; a different record under the same sequence, or a
// third party's relay, refreshes nothing.
func TestPeerRecordAnnouncedAgainStaysFresh(t *testing.T) {
	setup_peer_discovery_test(t)
	id, key := test_host(t)
	record := test_signed_record(t, key, id, []string{"/ip4/192.0.2.70/tcp/1443"}, 300)
	if !peer_record_apply(id, record, id, test_expires()) || !peer_record_relayable(id) {
		t.Fatal("CONTROL: the first record was not kept")
	}
	stale := func() {
		peer_records_lock.Lock()
		stored := peer_records[id]
		stored.Updated = now() - peer_record_relay_maximum_age - 10
		stored.Saved = stored.Updated
		peer_records[id] = stored
		peer_records_lock.Unlock()
		db_open("db/peers.db").exec("update records set updated=? where id=?", now()-peer_record_relay_maximum_age-10, id)
	}

	stale()
	if peer_record_apply(id, test_signed_record(t, key, id, []string{"/ip4/192.0.2.71/tcp/1443"}, 300), id, test_expires()+1) || peer_record_relayable(id) {
		t.Error("a different record under the held sequence refreshed it")
	}
	if !peer_record_apply(id, record, id, test_expires()+2) {
		t.Error("THE POINT: the subject announcing its record again was refused")
	}
	if !peer_record_relayable(id) {
		t.Error("THE POINT: a record its subject announced again this hour is not relayable")
	}
	if updated := db_open("db/peers.db").integer64("select updated from records where id=?", id); updated < now()-60 {
		t.Errorf("THE POINT: peers.db keeps the record's time at %d, so a restart finds it stale", updated)
	}

	stale()
	peer_record_event(&Event{peer: "12D3KooWRelayingNeighbour", origin: "12D3KooWRelayingNeighbour", expires: i64toa(test_expires() + 3), content: map[string]any{"record": record}})
	if peer_record_relayable(id) {
		t.Error("a third party's relay of the record refreshed it")
	}
}

// TestPeerRecordReplayedAnnouncementRefreshesNothing: a refresh needs an
// announcement signed to expire after the one that last refreshed the record.
// The message dedup that refuses a replay is held in memory, so after a
// restart, or once its ceiling has evicted the announcement, a replay within
// its Expires would keep a dead peer's record relayable for up to three hours.
func TestPeerRecordReplayedAnnouncementRefreshesNothing(t *testing.T) {
	setup_peer_discovery_test(t)
	id, key := test_host(t)
	record := test_signed_record(t, key, id, []string{"/ip4/192.0.2.72/tcp/1443"}, 400)
	first := test_expires()
	if !peer_record_apply(id, record, id, first) {
		t.Fatal("CONTROL: the first record was not kept")
	}
	stale := func() {
		peer_records_lock.Lock()
		stored := peer_records[id]
		stored.Updated = now() - peer_record_relay_maximum_age - 10
		stored.Saved = stored.Updated
		peer_records[id] = stored
		peer_records_lock.Unlock()
		db_open("db/peers.db").exec("update records set updated=? where id=?", now()-peer_record_relay_maximum_age-10, id)
	}

	// The subject goes quiet; its last announcement is replayed in memory.
	stale()
	if peer_record_apply(id, record, id, first) || peer_record_relayable(id) {
		t.Error("THE POINT: a replay of the announcement that stored the record refreshed it")
	}
	announced := func(expires int64) {
		peer_record_event(&Event{peer: id, origin: id, expires: i64toa(expires), content: map[string]any{"record": record}})
	}
	announced(first)
	if peer_record_relayable(id) {
		t.Error("THE POINT: the subject's replayed relay of its own record refreshed it")
	}

	// A later announcement refreshes it and is written down; a replay of it
	// after a restart refreshes nothing.
	second := first + peer_record_relay_maximum_age
	if !peer_record_apply(id, record, id, second) || !peer_record_relayable(id) {
		t.Fatal("CONTROL: a later announcement did not refresh the record")
	}
	if expires := db_open("db/peers.db").integer64("select expires from records where id=?", id); expires != second {
		t.Errorf("THE POINT: peers.db holds Expires %d, want %d", expires, second)
	}
	stale()
	peer_records_lock.Lock()
	peer_records = map[string]SignedRecord{}
	peer_records_lock.Unlock()
	peer_records_load()
	if peer_record_apply(id, record, id, second) || peer_record_relayable(id) {
		t.Error("THE POINT: after a restart, a replay of the announcement that last refreshed the record refreshed it")
	}
	// One refreshed only in memory, inside the interval after that write,
	// is refused after the restart too.
	if peer_record_apply(id, record, id, second+peer_record_refresh_interval) || peer_record_relayable(id) {
		t.Error("THE POINT: after a restart, a replay of an announcement refreshed only in memory refreshed the record")
	}
	// The subject's next routine announcement, an interval on, refreshes it.
	next := second + int64(peers_publish_interval/time.Second)
	if !peer_record_apply(id, record, id, next) || !peer_record_relayable(id) {
		t.Error("CONTROL: after a restart, the subject's next announcement did not refresh the record")
	}
	// That first refresh after the start is written down, so a server
	// restarting more often than the refresh interval keeps its rows fresh.
	if expires := db_open("db/peers.db").integer64("select expires from records where id=?", id); expires != next {
		t.Errorf("THE POINT: the first refresh after a restart was not written: peers.db holds Expires %d, want %d", expires, next)
	}
}

// peer_record_updated is the time the record held for id counts as fresh
// from, in memory and in peers.db.
func peer_record_updated(id string) (int64, int64) {
	peer_records_lock.Lock()
	held := peer_records[id].Updated
	peer_records_lock.Unlock()
	return held, db_open("db/peers.db").integer64("select updated from records where id=?", id)
}

// TestPeerRecordFreshFromItsSignature: a record this host did not hold (never
// held, swept or displaced) counted as fresh from the moment it was learned.
// Signed records never expire, so anyone could relay a dead peer's last
// record, or replay its last announcement within Expires, and make the record
// relayable for another hour after each sweep or displacement. A record is as
// fresh as its subject's own signature shows: when it signed the record, or
// sent the announcement carrying it.
func TestPeerRecordFreshFromItsSignature(t *testing.T) {
	setup_peer_discovery_test(t)
	relay := func(record string) {
		peer_record_event(&Event{origin: "12D3KooWSomeCarrier", content: map[string]any{"record": record}})
	}
	// An announcement sent ninety minutes ago, still within its Expires.
	replayed := now() + pubsub_expires_ttl - 5400

	// A third party relays a record its subject signed two hours ago.
	dead, key := test_host(t)
	relay(test_signed_record(t, key, dead, []string{"/ip4/192.0.2.100/tcp/1443"}, test_sequence(7200)))
	if peer_record_envelope(dead) == nil {
		t.Fatal("CONTROL: the relayed record was not kept")
	}
	if peer_record_relayable(dead) {
		t.Error("THE POINT (relayed): a record signed two hours ago is relayable once a third party relays it")
	}
	if _, saved := peer_record_updated(dead); saved > now()-7200+60 {
		t.Errorf("THE POINT (saved): peers.db counts the relayed record fresh from %d, not from its signing, so a restart finds it fresh", saved)
	}
	// The sweep takes a record signed past the expiry, and a relay of it
	// after the sweep brings it back no fresher.
	ancient, key := test_host(t)
	ancient_record := test_signed_record(t, key, ancient, []string{"/ip4/192.0.2.101/tcp/1443"}, test_sequence(peer_expiry+3600))
	for range 2 {
		relay(ancient_record)
		if peer_record_envelope(ancient) == nil {
			t.Fatal("CONTROL: the relayed record was not kept")
		}
		peer_records_sweep(now() - peer_expiry)
		if peer_record_envelope(ancient) != nil {
			t.Error("THE POINT (swept): a record signed past the expiry survived the sweep once relayed")
		}
	}

	// One its subject signed just now relays.
	live, key := test_host(t)
	relay(test_signed_record(t, key, live, []string{"/ip4/192.0.2.102/tcp/1443"}, test_sequence(0)))
	if !peer_record_relayable(live) {
		t.Error("CONTROL: a record signed just now is not relayable once relayed")
	}

	// The subject's own announcement replayed: a record signed twenty days ago,
	// as libp2p keeps one while the addresses hold, sent ninety minutes ago.
	quiet, key := test_host(t)
	stable := test_signed_record(t, key, quiet, []string{"/ip4/192.0.2.103/tcp/1443"}, test_sequence(20*86400))
	if !peer_record_apply(quiet, stable, quiet, replayed) || peer_record_envelope(quiet) == nil {
		t.Fatal("CONTROL: the announced record was not kept")
	}
	if peer_record_relayable(quiet) {
		t.Error("THE POINT (replayed): the subject's announcement replayed ninety minutes on made its record relayable")
	}
	// Its announcement sent now refreshes it, though the record is old.
	if !peer_record_apply(quiet, stable, quiet, test_expires()) || !peer_record_relayable(quiet) {
		t.Error("CONTROL: the subject announcing its unchanged record now did not make it relayable")
	}

	// A record held from a third party's relay, which carries no Expires,
	// refreshed by a replay of the subject's announcement.
	held, key := test_host(t)
	old := test_signed_record(t, key, held, []string{"/ip4/192.0.2.104/tcp/1443"}, test_sequence(20*86400))
	relay(old)
	if peer_record_envelope(held) == nil || peer_record_relayable(held) {
		t.Fatal("CONTROL: the relayed record was not kept, or is relayable")
	}
	if !peer_record_apply(held, old, held, replayed) {
		t.Fatal("CONTROL: the subject's announcement did not refresh a record held with no Expires")
	}
	if peer_record_relayable(held) {
		t.Error("THE POINT (refreshed): the subject's announcement replayed ninety minutes on refreshed its record to now")
	}

	// A record signed by a clock running further ahead than pubsub allows
	// counts as signed at no known time; one a little ahead counts as now.
	ahead, key := test_host(t)
	relay(test_signed_record(t, key, ahead, []string{"/ip4/192.0.2.105/tcp/1443"}, test_sequence(-(pubsub_expires_maximum - pubsub_expires_ttl + 3600))))
	if peer_record_envelope(ahead) == nil {
		t.Fatal("CONTROL: the relayed record was not kept")
	}
	if peer_record_relayable(ahead) {
		t.Error("THE POINT (ahead): a record signed three hours ahead of this host's clock is relayable")
	}
	fast, key := test_host(t)
	relay(test_signed_record(t, key, fast, []string{"/ip4/192.0.2.106/tcp/1443"}, test_sequence(-600)))
	if updated, _ := peer_record_updated(fast); updated > now() || !peer_record_relayable(fast) {
		t.Errorf("CONTROL: a record signed ten minutes ahead counts from %d, want now and relayable", updated)
	}
}

// TestPeerRecordRelayableOnASlowClock: a record is as fresh as its subject's
// own clock says it signed or announced it, so a subject whose clock runs
// slow is relayable for that much less of the relay age after each
// announcement. Announcing once in the whole age, a subject twenty minutes
// slow went unrelayable for the last twenty minutes before each announcement,
// and one a whole age slow was never relayable. A subject announces twice in
// the age (peers_publish_interval), so one up to half the age slow is still
// relayable as its next announcement falls due. The age itself stands: an
// announcement its subject's clock puts further back than that counts for
// nothing.
func TestPeerRecordRelayableOnASlowClock(t *testing.T) {
	setup_peer_discovery_test(t)
	interval := int64(peers_publish_interval / time.Second)
	// due is how long ago a subject last announced when its next
	// announcement falls due a second from now.
	due := interval - 1
	// announce applies the announcement a subject sent due ago by a clock
	// running slow seconds behind, of a record it signed as it sent it.
	announce := func(address string, slow int64) string {
		t.Helper()
		subject, key := test_host(t)
		record := test_signed_record(t, key, subject, []string{address}, test_sequence(due+slow))
		if !peer_record_apply(subject, record, subject, now()-due-slow+pubsub_expires_ttl) || peer_record_envelope(subject) == nil {
			t.Fatal("CONTROL: the announced record was not kept")
		}
		return subject
	}

	if !peer_record_relayable(announce("/ip4/192.0.2.110/tcp/1443", 20*60)) {
		t.Errorf("THE POINT: a subject whose clock runs twenty minutes slow is not relayable %d seconds after it announced, with its next announcement not yet due", due)
	}
	if !peer_record_relayable(announce("/ip4/192.0.2.111/tcp/1443", 0)) {
		t.Error("CONTROL: a subject whose clock is right is not relayable as its next announcement falls due")
	}
	// Past the room the interval leaves in the age, the record is as old as
	// its subject's signature says.
	if room := peer_record_relay_maximum_age - interval; peer_record_relayable(announce("/ip4/192.0.2.112/tcp/1443", room+60)) {
		t.Errorf("CONTROL: a subject whose clock runs %d seconds slow, past the %d the interval leaves, is relayable as its next announcement falls due", room+60, room)
	}
}
