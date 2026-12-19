// Mochi server: Signed peer records - self-certifying address claims. Trust is
// in the record's own libp2p signature rather than the transport, so any holder
// can verify it and relay it on the subject's behalf, and the monotonic
// sequence rejects replays. We announce the envelope libp2p already keeps for
// our host.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"encoding/base64"
	"math/rand/v2"
	"sync"
	"time"

	p2p_peer "github.com/libp2p/go-libp2p/core/peer"
	p2p_peerstore "github.com/libp2p/go-libp2p/core/peerstore"
	p2p_record "github.com/libp2p/go-libp2p/core/record"
)

// SignedRecord is a peer's latest self-certifying address record: the
// marshalled libp2p envelope (relayable verbatim) and the record's
// monotonic sequence number, which gates replays.
type SignedRecord struct {
	Envelope []byte
	Sequence uint64
	// Updated is when the subject last stood behind the record by its own
	// signature (peer_record_issued), never when this host learned it.
	Updated int64
	// Expires is the signed Expires of the subject's own announcement that
	// last stored or refreshed the record, 0 when none has: an announcement
	// refreshes the record only with a later one (peer_record_refresh), so a
	// replay of the last one refreshes nothing.
	Expires int64
	// Saved is when this run of the server last wrote peers.db's row, 0 for
	// a record loaded at start.
	Saved int64
}

// peer_record_row is the sqlx scan target for the peers.db records table.
// Sequence is a libp2p uint64; sqlite's signed integer holds its
// nanosecond-timestamp values losslessly.
type peer_record_row struct {
	ID       string
	Record   []byte
	Sequence int64
	Updated  int64
	Expires  int64
}

var (
	peer_records      = map[string]SignedRecord{}
	peer_records_lock = &sync.Mutex{}

	// peer_records_answered tracks when we last saw any server relay a
	// record for a given peer, so a thundering herd of holders answering
	// one peers/request can suppress itself down to a handful.
	peer_records_answered      = map[string]int64{}
	peer_records_answered_lock = &sync.Mutex{}
)

const (
	// peer_record_relay_maximum_age — only relay a record fresh enough
	// that its addresses are likely still good. A live peer announces its
	// record twice in this long (peers_publish_interval), so it bounds relay
	// to currently-active peers, and one whose clock runs up to half of it
	// slow stays relayable.
	peer_record_relay_maximum_age = 3600

	// peer_record_refresh_interval is how long after peers.db's row for a
	// record was last written its subject's announcing it again goes unwritten;
	// the time and Expires held in memory are refreshed on every announcement.
	// A restart finds only the row, so peer_records_load takes its Expires to
	// be twice this later, and a replay of an announcement refreshed only in
	// memory before the restart refreshes nothing after it.
	peer_record_refresh_interval = 600

	// peer_record_relay_jitter — relaying waits a random fraction of
	// this (seconds) before answering, so simultaneous holders spread
	// out and the suppression below can take effect.
	peer_record_relay_jitter = 3

	// peer_record_answered_window — treat a peer as already answered if
	// another server relayed its record within this many seconds.
	peer_record_answered_window = 5

	// peer_record_maximum bounds a record's envelope, which is kept whole in
	// memory and peers.db; it is applied to the base64 a record arrives as,
	// before anything is decoded. Real ones are a few hundred bytes, the largest
	// seen about 1 KB with 26 addresses; libp2p's identify holds a signed record
	// to the same 8 KB.
	peer_record_maximum = 8192

	// peer_record_addresses_maximum bounds the addresses a record may carry.
	// A server's record lists every address its host listens on, more than the
	// peers_publish_addresses_maximum a receiver applies, so the bound is
	// generous.
	peer_record_addresses_maximum = 64
)

// peer_record_announce returns this server's own signed peer record as
// a base64 string for the peers/publish payload, or "" when libp2p has
// not yet produced one (briefly true at startup before identify
// settles, in which case the plain address list carries the publish).
func peer_record_announce() string {
	if net_me == nil {
		return ""
	}
	cab, ok := p2p_peerstore.GetCertifiedAddrBook(net_me.Peerstore())
	if !ok {
		return ""
	}
	pid, err := p2p_peer.Decode(net_id)
	if err != nil {
		return ""
	}
	env := cab.GetPeerRecord(pid)
	if env == nil {
		return ""
	}
	data, err := env.Marshal()
	if err != nil {
		return ""
	}
	return base64.StdEncoding.EncodeToString(data)
}

// peer_record_verify returns a signed record's self-asserted peer id, its
// /p2p-suffixed addresses, sequence and envelope bytes. The signature must
// validate and its key derive to the embedded PeerID, which is what makes a
// third party's record safe to relay, and the record must be within
// peer_record_maximum and peer_record_addresses_maximum. ok=false on any
// failure.
func peer_record_verify(encoded string) (id string, addresses []string, sequence uint64, data []byte, ok bool) {
	if encoded == "" || len(encoded) > base64.StdEncoding.EncodedLen(peer_record_maximum) {
		return "", nil, 0, nil, false
	}
	data, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return "", nil, 0, nil, false
	}
	env, raw, err := p2p_record.ConsumeEnvelope(data, p2p_peer.PeerRecordEnvelopeDomain)
	if err != nil {
		return "", nil, 0, nil, false
	}
	rec, ok := raw.(*p2p_peer.PeerRecord)
	if !ok || env.PublicKey == nil || len(rec.Addrs) > peer_record_addresses_maximum {
		return "", nil, 0, nil, false
	}
	derived, err := p2p_peer.IDFromPublicKey(env.PublicKey)
	if err != nil || derived != rec.PeerID {
		return "", nil, 0, nil, false
	}
	id = rec.PeerID.String()
	suffix := "/p2p/" + id
	addresses = make([]string, 0, len(rec.Addrs))
	for _, a := range rec.Addrs {
		addresses = append(addresses, a.String()+suffix)
	}
	return id, addresses, rec.Seq, data, true
}

// peer_record_issued is when a record's subject is known, by its own
// signature, to have stood behind the record: the later of when it signed the
// record (libp2p's sequence is the signing time in nanoseconds, TimestampSeq)
// and, for its own announcement (expires above 0), when it sent that (the
// announcement's signed Expires less pubsub_expires_ttl), never later than
// now. A record is as fresh as this, not as the moment this host learned it:
// signed records never expire, so counting from that moment let anyone relay
// a dead peer's last record, or replay its last announcement within Expires,
// and make the record relayable for another hour after each sweep or
// displacement. A signing time further ahead than the clock skew pubsub_fresh
// allows counts for nothing, or a record signed by a clock running far ahead
// would count as fresh for as long.
func peer_record_issued(sequence uint64, expires int64) int64 {
	issued := int64(0)
	if signed := sequence / uint64(time.Second); signed <= uint64(now()+pubsub_expires_maximum-pubsub_expires_ttl) {
		issued = int64(signed)
	}
	if expires > 0 {
		issued = max(issued, expires-pubsub_expires_ttl)
	}
	return min(issued, now())
}

// peer_record_store keeps a verified record only when its sequence is strictly
// newer than the stored one, and reports whether it was - the replay guard.
// expires is the signed Expires of the subject's own announcement carrying it,
// 0 when a third party relayed it; the later of it and the one held is kept,
// so the subject's announcements are refreshed only past both. The record is
// as fresh as its subject's signature shows (peer_record_issued).
func peer_record_store(id string, sequence uint64, data []byte, expires int64) bool {
	peer_records_lock.Lock()
	stored, found := peer_records[id]
	if found && sequence <= stored.Sequence {
		peer_records_lock.Unlock()
		return false
	}
	issued := peer_record_issued(sequence, expires)
	expires = max(expires, stored.Expires)
	peer_records[id] = SignedRecord{Envelope: data, Sequence: sequence, Updated: issued, Expires: expires, Saved: now()}
	peer_records_lock.Unlock()
	peer_record_save(id, data, sequence, issued, expires)
	return true
}

// peer_record_newer reports whether a record's sequence is strictly newer than
// the one held for its peer, or none is held.
func peer_record_newer(id string, sequence uint64) bool {
	peer_records_lock.Lock()
	defer peer_records_lock.Unlock()
	stored, found := peer_records[id]
	return !found || sequence > stored.Sequence
}

// peer_record_apply applies a record announced by its own subject: the record's
// PeerID must equal the GossipSub-verified origin, the binding that separates
// this from a relayed record, which any peer may carry. A record newer than the
// one held has its addresses applied, as source introduced them, and is kept
// once they have made its subject a peer the registry holds, so a record counts
// under the same ceiling as its peer. The record held, announced again by its
// subject, is refreshed (peer_record_refresh) and its addresses applied:
// libp2p signs a new record only when the addresses change, so a server whose
// addresses hold announces the same one every time. expires is the
// announcement's signed Expires. Reports whether the record was valid and
// newer, or the one held refreshed.
func peer_record_apply(origin, encoded, source string, expires int64) bool {
	id, addresses, sequence, data, ok := peer_record_verify(encoded)
	if !ok || id != origin {
		return false
	}
	if !peer_record_newer(id, sequence) {
		if !peer_record_refresh(id, sequence, data, expires) {
			return false
		}
		peer_apply_addresses(id, addresses, source)
		return true
	}
	peer_apply_addresses(id, addresses, source)
	if peer_held(id) {
		peer_record_store(id, sequence, data, expires)
	}
	return true
}

// peer_record_refresh marks the record held for id as announced again, where
// data is that very record, so it stays relayable (peer_record_relayable) and
// the sweep keeps it, and reports whether it was. Only for the subject's own
// announcement (peer_record_apply): a third party's relay of a record
// refreshes nothing, or a replayed relay would keep a dead peer's record fresh.
// Only an announcement signed to expire after the one that last refreshed it
// refreshes it, so a replay of that one refreshes nothing: the message dedup
// that would otherwise refuse the replay lives in memory, and a restart or its
// ceiling forgets it while the replay's Expires still stands, which kept a
// dead peer's record relayable for up to three hours, not one. The record is
// fresh from when the announcement was sent (peer_record_issued), not from
// when it arrived, so a replay of an older one, past a record held with no
// Expires (a third party's relay, or a row from before Expires was kept),
// refreshes it only to that older time.
func peer_record_refresh(id string, sequence uint64, data []byte, expires int64) bool {
	peer_records_lock.Lock()
	stored, found := peer_records[id]
	if !found || stored.Sequence != sequence || !bytes.Equal(stored.Envelope, data) || expires <= stored.Expires {
		peer_records_lock.Unlock()
		return false
	}
	stored.Updated = max(stored.Updated, peer_record_issued(sequence, expires))
	stored.Expires = expires
	write := stored.Saved < now()-peer_record_refresh_interval
	if write {
		stored.Saved = now()
	}
	peer_records[id] = stored
	peer_records_lock.Unlock()
	if write {
		peer_record_save(id, data, sequence, stored.Updated, expires)
	}
	return true
}

// peer_record_relay answers a peers/request for another peer by broadcasting
// that peer's signed record - safe because the record self-certifies. Bounded
// by a rate limit, a freshness floor, and jitter-plus-suppression.
func peer_record_relay(id string) {
	if !peer_record_relayable(id) {
		return
	}
	if !rate_limit_record_relay.allow(id) {
		return
	}

	peer_records_lock.Lock()
	encoded := base64.StdEncoding.EncodeToString(peer_records[id].Envelope)
	peer_records_lock.Unlock()

	go func() {
		time.Sleep(time.Duration(rand.Int64N(peer_record_relay_jitter*1000)) * time.Millisecond)
		// Suppress if another server already answered for this peer
		// during the wait.
		peer_records_answered_lock.Lock()
		seen := peer_records_answered[id]
		peer_records_answered_lock.Unlock()
		if seen >= now()-peer_record_answered_window {
			return
		}
		debug("Relaying signed record for peer %q", id)
		message("", "", "peers", "record").set("record", encoded).publish(false)
	}()
}

// peer_record_relayable reports whether we hold a record for id fresh
// enough to relay on its behalf — never our own id, and only a record its
// subject signed or announced within the freshness floor (peer_record_issued)
// so we don't reintroduce a peer at a stale address.
func peer_record_relayable(id string) bool {
	if id == "" || id == net_id {
		return false
	}
	peer_records_lock.Lock()
	defer peer_records_lock.Unlock()
	r, found := peer_records[id]
	return found && r.Updated >= now()-peer_record_relay_maximum_age
}

// peer_record_current reports whether a relayed record is at least as new as
// the one we hold. peer_record_store's return cannot answer this: it is false
// for an EQUAL sequence too, and equal is the ordinary case. Holding no record
// reports current, since we cannot relay what we do not have.
func peer_record_current(id string, sequence uint64) bool {
	peer_records_lock.Lock()
	defer peer_records_lock.Unlock()
	stored, found := peer_records[id]
	return !found || sequence >= stored.Sequence
}

// peer_record_seen marks that we observed a relayed record for a peer,
// feeding peer_record_relay's suppression.
func peer_record_seen(id string) {
	peer_records_answered_lock.Lock()
	peer_records_answered[id] = now()
	peer_records_answered_lock.Unlock()
}

// peer_record_save persists a peer's latest record, replacing any
// earlier one, with when its subject last stood behind it (the record's
// Updated) and the Expires of the subject's announcement that last stored or
// refreshed it. Upsert so a refresh keeps the row's identity.
func peer_record_save(id string, data []byte, sequence uint64, updated int64, expires int64) {
	db := db_open("db/peers.db")
	db.exec_bg("peer record save", "insert into records ( id, record, sequence, updated, expires ) values ( ?, ?, ?, ?, ? ) on conflict ( id ) do update set record=excluded.record, sequence=excluded.sequence, updated=excluded.updated, expires=excluded.expires", id, data, int64(sequence), updated, expires)
}

// peer_records_load fills the in-memory record cache from peers.db at
// startup so replay rejection survives restarts. A row's Expires is that of
// the announcement last written; the announcements that refreshed the record
// in the peer_record_refresh_interval after it were refreshed in memory only,
// each signed up to that much (and its delivery time) later, so the Expires an
// announcement must pass is taken as twice that past the row's. A replay of
// one of them then refreshes nothing, and the subject's next routine
// announcement, peers_publish_interval after its last, still passes before
// the record goes stale. A record loaded counts as never saved, so its first
// refresh after the start writes its row: a server restarting more often
// than the refresh interval still keeps its rows fresh for the sweep.
func peer_records_load() {
	var rows []peer_record_row
	db := db_open("db/peers.db")
	if err := db.scans(&rows, "select id, record, sequence, updated, expires from records"); err != nil {
		warn("Database error loading peer records: %v", err)
		return
	}
	peer_records_lock.Lock()
	for _, r := range rows {
		peer_records[r.ID] = SignedRecord{Envelope: r.Record, Sequence: uint64(r.Sequence), Updated: r.Updated, Expires: r.Expires + 2*peer_record_refresh_interval}
	}
	peer_records_lock.Unlock()
}

// peer_records_sweep drops records for peers gone quiet, with the same
// expiry as the address prune. A live peer republishes every
// peers_publish_interval, keeping its record fresh.
func peer_records_sweep(expiry int64) {
	db := db_open("db/peers.db")
	db.exec_bg("peer records sweep", "delete from records where updated<?", expiry)

	peer_records_lock.Lock()
	for id, r := range peer_records {
		if r.Updated < expiry {
			delete(peer_records, id)
		}
	}
	peer_records_lock.Unlock()

	// The suppression map only matters within its few-second window;
	// drop everything older so it can't grow unbounded.
	stale := now() - peer_record_answered_window
	peer_records_answered_lock.Lock()
	for id, t := range peer_records_answered {
		if t < stale {
			delete(peer_records_answered, id)
		}
	}
	peer_records_answered_lock.Unlock()
}
