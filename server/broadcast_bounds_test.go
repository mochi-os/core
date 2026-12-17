// Mochi server: the gap path's state is bounded against an unsigned key.
//
// The pending table, broadcast_stalls and broadcast_resync_inflight are all
// written before any app handler runs, from a stream key nothing signs.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// broadcast_bounds_reset empties the maps so a test starts from a known size.
func broadcast_bounds_reset() {
	broadcast_stall_lock.Lock()
	broadcast_stalls = map[string]*broadcast_stall{}
	broadcast_stall_lock.Unlock()

	broadcast_resync_lock.Lock()
	broadcast_resync_inflight = broadcast_resync_table_new[broadcast_resync_flag]()
	broadcast_resync_requests = broadcast_resync_table_new[broadcast_resync_request]()
	broadcast_resync_lock.Unlock()
}

func broadcast_stall_size() int {
	broadcast_stall_lock.Lock()
	defer broadcast_stall_lock.Unlock()
	return len(broadcast_stalls)
}

func broadcast_resync_size() int {
	broadcast_resync_lock.Lock()
	defer broadcast_resync_lock.Unlock()
	return len(broadcast_resync_inflight.entries)
}

// TestBroadcastStallMapIsBounded. The key is attacker-chosen, so the ceiling
// is what stands between one peer and a map that grows for the life of the
// process.
func TestBroadcastStallMapIsBounded(t *testing.T) {
	broadcast_bounds_reset()
	defer broadcast_bounds_reset()

	for i := 0; i < broadcast_stall_maximum+500; i++ {
		broadcast_stall_note("u1", "feeds", "peer-x", "entity-x", fmt.Sprintf("invented-%d", i), 100, 500)
	}
	if n := broadcast_stall_size(); n > broadcast_stall_maximum {
		t.Errorf("stall map holds %d entries, above the ceiling of %d", n, broadcast_stall_maximum)
	}
}

// TestBroadcastStallCeilingKeepsTrackedStreams. Refusing past the ceiling
// must only refuse NEW streams. A stream already being tracked has to keep
// getting its watermark reset, or a flood would freeze a real stall's state
// at a stale watermark and warn about a stream that has since moved.
func TestBroadcastStallCeilingKeepsTrackedStreams(t *testing.T) {
	broadcast_bounds_reset()
	defer broadcast_bounds_reset()

	broadcast_stall_note("u1", "feeds", "peer-real", "entity-real", "key-real", 100, 500)
	for i := 0; i < broadcast_stall_maximum+500; i++ {
		broadcast_stall_note("u1", "feeds", "peer-x", "entity-x", fmt.Sprintf("invented-%d", i), 100, 500)
	}

	broadcast_stall_note("u1", "feeds", "peer-real", "entity-real", "key-real", 175, 600)
	broadcast_stall_lock.Lock()
	stall := broadcast_stalls[broadcast_stream_tag("u1", "feeds", "peer-real", "entity-real", "key-real")]
	broadcast_stall_lock.Unlock()
	if stall == nil {
		t.Fatal("the tracked stream was evicted by the flood")
	}
	if stall.watermark != 175 {
		t.Errorf("tracked stream's watermark is %d, want the reset to 175", stall.watermark)
	}
}

// TestBroadcastStallSweepDropsOnlyIdleEntries - the sweep is on last-note, not
// stall age: sweeping on age would evict exactly the long stall it warns about.
func TestBroadcastStallSweepDropsOnlyIdleEntries(t *testing.T) {
	broadcast_bounds_reset()
	defer broadcast_bounds_reset()

	idle := broadcast_stream_tag("u1", "feeds", "peer-x", "entity-x", "idle")
	live := broadcast_stream_tag("u1", "feeds", "peer-x", "entity-x", "live")
	broadcast_stall_note("u1", "feeds", "peer-x", "entity-x", "idle", 100, 500)
	broadcast_stall_note("u1", "feeds", "peer-x", "entity-x", "live", 100, 500)

	broadcast_stall_lock.Lock()
	broadcast_stalls[idle].seen = now() - broadcast_stall_idle - 1
	// A long-running stall: first is old, but it is still being re-noted.
	broadcast_stalls[live].first = now() - 9*86400
	broadcast_stall_lock.Unlock()

	broadcast_stall_sweep()

	broadcast_stall_lock.Lock()
	_, kept_idle := broadcast_stalls[idle]
	_, kept_live := broadcast_stalls[live]
	broadcast_stall_lock.Unlock()

	if kept_idle {
		t.Error("an entry idle past broadcast_stall_idle survived the sweep")
	}
	if !kept_live {
		t.Error("a stream still being re-noted was swept; a nine-day stall is what this map exists to report")
	}
}

// TestBroadcastAdvanceClearsStallTracking drives the real heal path rather
// than calling the clear directly: broadcast_advance_local is the only place
// that knows a stream moved, and it has to reach the map through db.app,
// which nothing read before.
func TestBroadcastAdvanceClearsStallTracking(t *testing.T) {
	setup_replication_test(t)
	broadcast_bounds_reset()
	defer broadcast_bounds_reset()

	user := &User{UID: "u-heal"}
	app := &App{id: "feeds"}
	db := db_app_system(user, app)
	if db == nil {
		t.Fatal("no system database")
	}
	defer db.close()

	broadcast_stall_note("u-heal", "feeds", "peer-h", "entity-h", "key-h", 100, 500)
	broadcast_stall_note("u-heal", "feeds", "peer-h", "entity-other", "key-h", 100, 500)
	if broadcast_stall_size() != 2 {
		t.Fatal("stalls were not tracked")
	}

	broadcast_advance_local(db, "peer-h", "entity-h", "key-h", 101)

	if n := broadcast_stall_size(); n != 1 {
		t.Errorf("%d stall entr(ies) after one stream's advance, want the other sender's alone", n)
	}
	broadcast_stall_lock.Lock()
	_, other := broadcast_stalls[broadcast_stream_tag("u-heal", "feeds", "peer-h", "entity-other", "key-h")]
	broadcast_stall_lock.Unlock()
	if !other {
		t.Error("THE POINT: one sender's advance cleared another sender's stall under the same key and peer")
	}
}

// TestBroadcastResyncInflightIsBounded. Past the ceiling a new tag is refused
// rather than admitted-but-untracked: admitting would send a resync back to
// the peer for every gap event, which is the amplification the throttle
// exists to prevent.
func TestBroadcastResyncInflightIsBounded(t *testing.T) {
	broadcast_bounds_reset()
	defer broadcast_bounds_reset()

	refused := 0
	for i := 0; i < broadcast_resync_maximum+500; i++ {
		if !broadcast_resync_throttle("u1", "feeds", "peer-x", "entity-x", fmt.Sprintf("invented-%d", i)) {
			refused++
		}
	}
	if n := broadcast_resync_size(); n > broadcast_resync_maximum {
		t.Errorf("in-flight map holds %d entries, above the ceiling of %d", n, broadcast_resync_maximum)
	}
	if refused == 0 {
		t.Error("no request was refused past the ceiling, so every invented key still drew a resync")
	}
}

// TestBroadcastResyncSweepDropsExpired. An entry past the timeout is already
// ignored by the throttle, so reclaiming it changes no decision - but nothing
// reclaimed it, because the delete only ran on an advance a deliberately
// gapped stream never makes.
func TestBroadcastResyncSweepDropsExpired(t *testing.T) {
	broadcast_bounds_reset()
	defer broadcast_bounds_reset()

	timeout := int64(broadcast_resync_timeout / time.Second)
	expired := broadcast_stream_tag("u1", "feeds", "peer-x", "entity-x", "expired")
	fresh := broadcast_stream_tag("u1", "feeds", "peer-x", "entity-x", "fresh")
	broadcast_resync_lock.Lock()
	broadcast_resync_inflight.set(expired, broadcast_resync_flag{peer: "peer-x", at: time.Now().Unix() - timeout - 1})
	broadcast_resync_inflight.set(fresh, broadcast_resync_flag{peer: "peer-x", at: time.Now().Unix()})
	broadcast_resync_lock.Unlock()

	broadcast_resync_sweep()

	broadcast_resync_lock.Lock()
	_, kept_expired := broadcast_resync_inflight.entries[expired]
	_, kept_fresh := broadcast_resync_inflight.entries[fresh]
	broadcast_resync_lock.Unlock()

	if kept_expired {
		t.Error("an entry past the timeout survived the sweep")
	}
	if !kept_fresh {
		t.Error("a live in-flight entry was swept, so its stream would re-request immediately")
	}
}

// TestBroadcastPendingStreamCap. broadcast_pending_maximum is per stream, so
// it bounds nothing while the key is chosen by the sender: each invented key
// draws its own thousand-row budget.
func TestBroadcastPendingStreamCap(t *testing.T) {
	setup_replication_test(t)

	db := test_system_database("db/bounds.db")
	if db == nil {
		t.Fatal("no database")
	}
	defer db.close()

	insert := func(key string, sequence int64) bool {
		return broadcast_pending_insert(db, "peer-x", key, sequence,
			"from", "to", "service", "event", "", "", "", []byte("{}"))
	}

	for i := 0; i < broadcast_pending_streams_maximum; i++ {
		if !insert(fmt.Sprintf("stream-%d", i), 5) {
			t.Fatalf("stream %d was refused below the cap", i)
		}
	}
	if insert("one-too-many", 5) {
		t.Errorf("a %dth distinct stream from one peer was buffered", broadcast_pending_streams_maximum+1)
	}
	// An established stream is unaffected: the cap gates opening a stream,
	// not appending to one, so a real subscriber at the cap still catches up.
	if !insert("stream-0", 6) {
		t.Error("an already-buffered stream was refused; the cap must gate new streams only")
	}
	// And a different peer has its own budget - one flooding peer must not
	// deny buffering to everyone else on the same app database.
	if !broadcast_pending_insert(db, "peer-other", "stream-0", 5,
		"from", "to", "service", "event", "", "", "", []byte("{}")) {
		t.Error("a different peer was refused; the cap must be per peer")
	}
}

// TestBroadcastPendingByteCaps. The row caps say nothing about disk: at
// broadcast_pending_maximum rows across broadcast_pending_streams_maximum
// streams, a peer sending frame-sized payloads writes terabytes to a subscriber
// it has no relationship with. And one peer may hold only its share of the
// table's ceiling, or a peer that filled it would leave every other stream's
// out-of-order events refused.
func TestBroadcastPendingByteCaps(t *testing.T) {
	setup_replication_test(t)

	db := test_system_database("db/bytes.db")
	if db == nil {
		t.Fatal("no database")
	}
	defer db.close()

	insert := func(peer, key string, sequence int64, size int) bool {
		return broadcast_pending_insert(db, peer, key, sequence,
			"from", "to", "service", "event", "", "", "", make([]byte, size))
	}

	// Per row: at the cap it buffers, one byte over it does not.
	if !insert("peer-x", "sized", 1, broadcast_pending_content_maximum) {
		t.Error("a row exactly at the content cap was refused")
	}
	if insert("peer-x", "sized", 2, broadcast_pending_content_maximum+1) {
		t.Errorf("a row over the %d-byte content cap was buffered", broadcast_pending_content_maximum)
	}
	// Refusing it must not have written anything.
	if got := broadcast_pending_count(db, "peer-x", "from", "sized"); got != 1 {
		t.Errorf("after the refusal the stream holds %d rows, want 1", got)
	}

	// One peer: fill its share using a fresh stream per row, so neither row
	// cap can be what stops it.
	share := broadcast_pending_peer_bytes_maximum / broadcast_pending_content_maximum
	for i := 1; i < share; i++ {
		if !insert("peer-x", fmt.Sprintf("fill-%d", i), 1, broadcast_pending_content_maximum) {
			held, _ := broadcast_pending_bytes(db, "peer-x")
			t.Fatalf("row %d refused below the peer's share (%d bytes held)", i, held)
		}
	}
	if insert("peer-x", "over-the-share", 1, broadcast_pending_content_maximum) {
		t.Error("THE POINT: one peer buffered past its share of the table's ceiling")
	}
	if !insert("peer-y", "beside-it", 1, broadcast_pending_content_maximum) {
		t.Error("THE POINT: one peer's full share refused another peer's event")
	}

	// The whole table: enough peers, each within its share, reach the
	// ceiling together, and past it nothing buffers.
	peers := broadcast_pending_bytes_maximum / broadcast_pending_peer_bytes_maximum
	for p := 1; p < peers; p++ {
		peer := fmt.Sprintf("peer-%d", p)
		for i := 0; i < share; i++ {
			insert(peer, fmt.Sprintf("fill-%d", i), 1, broadcast_pending_content_maximum)
		}
	}
	if _, total := broadcast_pending_bytes(db, "peer-x"); total > broadcast_pending_bytes_maximum {
		t.Errorf("the buffer holds %d bytes, over the %d cap", total, broadcast_pending_bytes_maximum)
	}
	if insert("peer-fresh", "over-the-cap", 1, broadcast_pending_content_maximum) {
		t.Error("a row was buffered past the whole-table byte cap")
	}

	// Draining recovers the budget: the cap is a running total, not a latch
	// that shuts the buffer for good once it is first reached.
	broadcast_pending_delete(db, "peer-x", "from", "fill-1", 1)
	if !insert("peer-x", "after-the-drain", 1, 16) {
		t.Error("a small row was refused after a drain freed room for it")
	}
}

// TestBroadcastPendingBytesKeptByTriggers: buffered holds exactly what pending
// does, per peer, through every way a row comes and goes - an insert, one the
// buffer already holds, a drained row, and a sweep below the watermark.
func TestBroadcastPendingBytesKeptByTriggers(t *testing.T) {
	setup_replication_test(t)
	db := test_system_database("db/buffered.db")
	defer db.close()

	check := func(stage string) {
		t.Helper()
		for _, peer := range []string{"peer-a", "peer-b"} {
			want := db.integer("select coalesce(sum(length(content)), 0) from pending where peer=?", peer)
			if held, _ := broadcast_pending_bytes(db, peer); held != want {
				t.Errorf("%s: buffered says %s holds %d bytes, pending holds %d", stage, peer, held, want)
			}
		}
		if _, total := broadcast_pending_bytes(db, ""); total != db.integer("select coalesce(sum(length(content)), 0) from pending") {
			t.Errorf("%s: the total in buffered is %d, pending holds %d", stage, total, db.integer("select coalesce(sum(length(content)), 0) from pending"))
		}
	}

	for sequence := int64(2); sequence <= 6; sequence++ {
		broadcast_pending_insert(db, "peer-a", "k", sequence, "e", "to", "s", "v", "", "", "", make([]byte, 100*int(sequence)))
	}
	broadcast_pending_insert(db, "peer-b", "k", 3, "e", "to", "s", "v", "", "", "", make([]byte, 7))
	check("after the inserts")
	if held, _ := broadcast_pending_bytes(db, "peer-a"); held != 2000 {
		t.Errorf("peer-a holds %d bytes, want 2000", held)
	}

	// A copy the buffer already holds is ignored, and counts nothing.
	broadcast_pending_insert(db, "peer-a", "k", 2, "e", "to", "s", "v", "", "", "", make([]byte, 5000))
	check("after a duplicate")

	broadcast_pending_delete(db, "peer-a", "e", "k", 2)
	check("after a drained row")

	broadcast_advance_local_simple(db, "peer-a", "e", "k", 4)
	broadcast_pending_sweep(db, "peer-a", "e", "k")
	check("after a sweep")

	db.exec("delete from pending where peer='peer-b'")
	check("after the peer's last row")
	if n := db.integer("select count(*) from buffered where peer='peer-b'"); n != 0 {
		t.Errorf("a peer holding nothing keeps %d row(s) in buffered", n)
	}
}

// TestBroadcastPendingBytesReadNoBuffer: the budget is read without scanning
// pending. Every out-of-order event checks it, from any peer, so a scan of a
// buffer one peer filled would make every other peer's events pay for it.
func TestBroadcastPendingBytesReadNoBuffer(t *testing.T) {
	setup_replication_test(t)
	db := test_system_database("db/plan.db")
	defer db.close()

	for _, query := range []string{broadcast_pending_bytes_peer, broadcast_pending_bytes_total} {
		rows, err := db.rows("explain query plan "+query, "peer-a")
		if err != nil {
			rows, err = db.rows("explain query plan " + query)
		}
		if err != nil {
			t.Fatalf("explain %q: %v", query, err)
		}
		for _, row := range rows {
			if detail := row_string(row, "detail"); strings.Contains(detail, "pending") {
				t.Errorf("THE POINT: the budget query %q reads pending: %s", query, detail)
			}
		}
	}
}

// broadcast_received_fill gives peer count positions in db's received table.
func broadcast_received_fill(t *testing.T, db *DB, peer string, count int) {
	t.Helper()
	db.exec("with recursive n(i) as (select 1 union all select i+1 from n where i<?) insert into received (sender, entity, key, last, seen) select ?, 'sender', 'stream-' || i, 1, ? from n", count, peer, now())
	if n := db.integer("select count(*) from received where sender=?", peer); n != count {
		t.Fatalf("CONTROL: %d positions filled, want %d", n, count)
	}
}

// TestBroadcastReceivedStreamCap is #67: a position is written before any app
// handler has accepted its sender - a floor answering the resync a gapped event
// asked for - and nothing deleted one, so a peer naming a new key each time
// added a row a cycle for good. One peer may hold only so many streams' positions.
func TestBroadcastReceivedStreamCap(t *testing.T) {
	setup_replication_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	db := test_system_database("db/received.db")
	defer db.close()
	broadcast_received_fill(t, db, "peer-x", broadcast_received_streams_maximum)

	// The floor path: a gapped event of an invented stream asked its start, and
	// its sender answers.
	e := &Event{from: "sender", to: "receiver", peer: "peer-x", user: &User{UID: "u-cap"}, db: db,
		content: map[string]any{"key": "invented", "peer": "peer-x", "floor": int64(3), "start": int64(2)}}
	if err := floor_answer(t, e, "appA", 1, true); err != nil {
		t.Fatalf("broadcast_floor: %v", err)
	}
	if broadcast_received_anchored(db, "peer-x", "sender", "invented") {
		t.Error("THE POINT: a floor gave a position to a peer's stream past its cap")
	}
	// A member of a stream whose key the peer already holds a position under.
	db.exec("update received set entity='chat', key='chat', last=5 where key='stream-1'")
	if last := broadcast_received_inbound(db, "peer-x", "member", "chat", 7); last != 0 || broadcast_received_anchored(db, "peer-x", "member", "chat") {
		t.Errorf("THE POINT: a new member's stream inherited a position past the peer's cap (%d)", last)
	}
	// A stream the peer already holds moves on.
	broadcast_advance_local_simple(db, "peer-x", "sender", "stream-2", 9)
	if last := broadcast_received_get(db, "peer-x", "sender", "stream-2"); last != 9 {
		t.Errorf("a held stream at the cap did not advance: %d, want 9", last)
	}
	// Another peer has its own room.
	broadcast_advance_local_simple(db, "peer-other", "sender", "invented", 1)
	if !broadcast_received_anchored(db, "peer-other", "sender", "invented") {
		t.Error("another peer was refused a position: the cap must be per peer")
	}
}

// TestBroadcastReceivedCeiling: the bound on a peer's positions is per peer,
// and a peer id costs nothing to mint, so the positions from every peer
// together are bounded too. A position that goes asks its start afresh and is
// replayed what the app has already applied, so room for a new one is made
// from the peer holding the most, never from the app's subscriptions (the
// key's own stream of a key it touched), its own touches, or a peer holding
// fewer, however long ago they were stamped; and a subscription past the bound
// takes no one's place.
func TestBroadcastReceivedCeiling(t *testing.T) {
	setup_replication_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	db := test_system_database("db/ceiling.db")
	defer db.close()

	// Subscriptions touched before their first event and after it, a chat
	// member's stream from the same host, and a touch: all stamped before
	// anything minted.
	broadcast_touch_local(db, "feed")
	broadcast_advance_local_simple(db, "host", "feed", "feed", 3)
	broadcast_advance_local_simple(db, "host", "forum", "forum", 2)
	broadcast_touch_local(db, "forum")
	broadcast_advance_local_simple(db, "host", "member", "chat", 4)
	db.exec("update received set seen=1")
	for i := range broadcast_received_maximum / broadcast_received_streams_maximum {
		count := broadcast_received_streams_maximum
		if i == 0 {
			count-- // the chat member's position fills the bound
		}
		broadcast_received_fill(t, db, fmt.Sprintf("minted-%d", i), count)
	}

	loose := func() int { return db.integer("select count(*) from received where sender<>'' and kept=0") }
	check := func(path string) {
		t.Helper()
		if n := loose(); n > broadcast_received_maximum {
			t.Errorf("THE POINT: after %s the app holds %d positions not kept, over the %d bound", path, n, broadcast_received_maximum)
		}
		for _, stream := range [][3]string{{"host", "feed", "feed"}, {"host", "forum", "forum"}, {"host", "member", "chat"}, {"", "", "feed"}, {"", "", "forum"}} {
			if !broadcast_received_anchored(db, stream[0], stream[1], stream[2]) {
				t.Errorf("THE POINT: room for %s was made from (%q, %q, %q)", path, stream[0], stream[1], stream[2])
			}
		}
		if total, n := db.integer(broadcast_received_held_total), loose(); total != n {
			t.Errorf("after %s held counts %d positions not kept, the table holds %d", path, total, n)
		}
		if n := db.integer("select count(*) from held h where sender<>'' and positions <> (select count(*) from received r where r.sender=h.sender and r.kept=0)"); n != 0 {
			t.Errorf("after %s held miscounts %d peer(s)", path, n)
		}
	}
	if n := loose(); n != broadcast_received_maximum {
		t.Fatalf("CONTROL: %d positions not kept, want the %d bound", n, broadcast_received_maximum)
	}
	check("the fill")

	// A held stream moving on takes no room and counts once.
	broadcast_advance_local_simple(db, "host", "member", "chat", 5)
	if last := broadcast_received_get(db, "host", "member", "chat"); last != 5 {
		t.Fatalf("CONTROL: a held stream at the bound moved to %d, want 5", last)
	}
	check("a held stream's advance")

	// A new stream of a new peer: room is made from a minted peer holding the most.
	broadcast_advance_local_simple(db, "minted-new", "sender", "stream-1", 1)
	if !broadcast_received_anchored(db, "minted-new", "sender", "stream-1") {
		t.Fatal("CONTROL: a new peer's first stream was refused a position")
	}
	check("an advance")
	if n := db.integer("select count(*) from received where sender like 'minted-_'"); n != broadcast_received_maximum-2 {
		t.Errorf("%d positions of the minted peers after the advance, want %d", n, broadcast_received_maximum-2)
	}

	// A member's stream taking its position from its key's own: stamped as it
	// is written.
	broadcast_advance_local_simple(db, "minted-new", "room", "room", 5)
	if last := broadcast_received_inbound(db, "minted-new", "member", "room", 7); last != 5 {
		t.Fatalf("CONTROL: the member's stream took position %d, want 5", last)
	}
	check("a member's first event")
	if seen := db.integer64("select seen from received where sender='minted-new' and entity='member'"); seen == 0 {
		t.Error("an inherited position was never stamped")
	}

	// A subscription's first event past the bound takes no one's place.
	broadcast_touch_local(db, "late")
	before := db.integer("select count(*) from received")
	broadcast_advance_local_simple(db, "host", "late", "late", 1)
	if n := db.integer("select count(*) from received"); n != before+1 {
		t.Errorf("a subscription's first event changed the positions held from %d to %d, want %d", before, n, before+1)
	}
	check("a subscription's first event")

	// Neither query scans received or sorts anything: held is walked down its
	// index, which the limit ends at the first peer.
	for _, query := range []string{broadcast_received_held_total, broadcast_received_evict} {
		rows, err := db.rows("explain query plan " + query)
		if err != nil {
			t.Fatalf("explain %q: %v", query, err)
		}
		for _, row := range rows {
			if detail := row_string(row, "detail"); strings.HasPrefix(detail, "SCAN received") || strings.Contains(detail, "TEMP B-TREE") {
				t.Errorf("THE POINT: %q reads the table whole: %s", query, detail)
			}
		}
	}
}

// TestSystemUpgrade7KeepsSubscriptions: the step marks as kept the positions of
// the key's own stream under a key the app touched, no other, and counts the
// rest per peer; run again it changes nothing.
func TestSystemUpgrade7KeepsSubscriptions(t *testing.T) {
	test_data_directory(t)
	db := db_open("db/kept.db")
	db_upgrade_file(db, "db/kept.db", db_system_steps[:6])
	db.exec("insert into received (sender, entity, key, last, seen) values ('', '', 'feed', 0, 5), ('host', 'feed', 'feed', 3, 5), ('host', 'member', 'feed', 2, 5), ('host', 'chat', 'chat', 4, 5), ('other', 'member', 'chat', 1, 5)")
	db.versioned.Store(false)

	db_upgrade_file(db, "db/kept.db", db_system_steps)
	if version := db.integer("pragma user_version"); version != len(db_system_steps) {
		t.Fatalf("the file is at version %d, want %d", version, len(db_system_steps))
	}
	if kept := db.integer("select count(*) from received where kept=1 and sender='host' and entity='feed' and key='feed'"); kept != 1 {
		t.Error("THE POINT: a subscription's position was not kept")
	}
	if n := db.integer("select count(*) from received where kept<>0"); n != 1 {
		t.Errorf("%d positions kept, want only the subscription's", n)
	}
	if err := system_upgrade_7(db); err != nil {
		t.Errorf("the step run again: %v", err)
	}
	for sender, want := range map[string]int{"": 3, "host": 2, "other": 1} {
		if got := db.integer("select coalesce(max(positions), 0) from held where sender=?", sender); got != want {
			t.Errorf("held counts %d for %q, want %d", got, sender, want)
		}
	}
}

// TestBroadcastReceivedExpires is #67: positions nothing has stamped for the
// log's hard cap, and touches nothing has stamped for broadcast_touch_kept,
// go on the hourly pass; those stamped since stay.
func TestBroadcastReceivedExpires(t *testing.T) {
	setup_replication_test(t)
	rel := "users/u-expire/appA/app.db"
	if err := os.MkdirAll(filepath.Join(data_dir, filepath.Dir(rel)), 0755); err != nil {
		t.Fatal(err)
	}
	db := test_system_database(rel)
	stale := now() - broadcast_log_age_maximum - 60
	db.exec("insert into received (sender, entity, key, last, seen) values ('peer', 'gone', 'gone', 4, ?), ('peer', 'live', 'live', 4, ?), ('', '', 'gone', 0, ?), ('', '', 'held', 0, ?), ('', '', 'live', 0, ?), ('peer', 'never', 'chat', 2, 0)", stale, now(), now()-broadcast_touch_kept-60, stale, now())
	db.close()

	broadcast_pending_gc(false)

	db = db_open(rel)
	for _, row := range []struct {
		sender, entity, key string
		want                bool
	}{{"peer", "gone", "gone", false}, {"peer", "live", "live", true}, {"", "", "gone", false}, {"", "", "held", true}, {"", "", "live", true}, {"peer", "never", "chat", false}} {
		if got := broadcast_received_anchored(db, row.sender, row.entity, row.key); got != row.want {
			t.Errorf("THE POINT: position (%q, %q, %q) kept=%v after the hourly pass, want %v", row.sender, row.entity, row.key, got, row.want)
		}
	}
}

// TestBroadcastKeyIsBounded is #67: the key is unsigned and a receiver keeps a
// position under it, so one over broadcast_key_maximum is refused wherever a
// stream's key arrives.
func TestBroadcastKeyIsBounded(t *testing.T) {
	setup_replication_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	db := test_system_database("db/keys.db")
	defer db.close()
	long := strings.Repeat("k", broadcast_key_maximum+1)

	e := &Event{from: "sender", to: "receiver", peer: "peer-x", user: &User{UID: "u-keys"}, db: db,
		content: map[string]any{"key": long, "peer": "peer-x", "floor": int64(3), "start": int64(2)}}
	if err := floor_answer(t, e, "appA", 1, true); err == nil {
		t.Error("THE POINT: a floor with an over-long key was taken")
	}
	if n := db.integer("select count(*) from received"); n != 0 {
		t.Errorf("a floor with an over-long key left %d position(s)", n)
	}
	resync := &Event{from: "sender", to: "origin", peer: "peer-x", user: &User{UID: "u-keys"}, db: db,
		content: map[string]any{"key": long, "peer": "self", "after": int64(0)}}
	if err := resync.broadcast_resync(&App{id: "appA"}, nil); err == nil {
		t.Error("a resync with an over-long key was answered")
	}

	// At the bound, a floor is taken.
	e.content["key"] = long[:broadcast_key_maximum]
	if err := floor_answer(t, e, "appA", 1, true); err != nil || !broadcast_received_anchored(db, "peer-x", "sender", long[:broadcast_key_maximum]) {
		t.Errorf("a floor with a key at the bound was refused: %v", err)
	}
}

// TestBroadcastResyncShareIsPerPeer is #71: both resync maps were capped for
// the whole server alone, so one peer inventing a key per event held them full
// and no other stream's gap was asked about until the hourly sweep. A peer
// holds at most its share; at the ceiling the expired go first, then the
// oldest of the peer holding the most, never the few another peer holds.
func TestBroadcastResyncShareIsPerPeer(t *testing.T) {
	broadcast_bounds_reset()
	defer broadcast_bounds_reset()

	for i := 0; i < broadcast_resync_share+50; i++ {
		key := fmt.Sprintf("invented-%d", i)
		broadcast_resync_throttle("u1", "feeds", "peer-x", "entity-x", key)
		broadcast_resync_ask("u1", "feeds", "peer-x", "entity-x", key, 1, true)
	}
	broadcast_resync_lock.Lock()
	held, asked := broadcast_resync_inflight.held["peer-x"], broadcast_resync_requests.held["peer-x"]
	broadcast_resync_lock.Unlock()
	if held != broadcast_resync_share || asked != broadcast_resync_share {
		t.Errorf("one peer holds %d in flight and %d asked, want its share of %d in each", held, asked, broadcast_resync_share)
	}
	if !broadcast_resync_throttle("u1", "feeds", "peer-honest", "feed", "feed") || !broadcast_resync_ask("u1", "feeds", "peer-honest", "feed", "feed", 1, false) {
		t.Fatal("THE POINT: one peer's invented streams kept another peer's gap from being asked")
	}

	// Peers minted to fill the ceiling between them displace one another.
	for peer := 1; len(broadcast_resync_requests.entries) < broadcast_resync_maximum; peer++ {
		for i := 0; i < broadcast_resync_share && len(broadcast_resync_requests.entries) < broadcast_resync_maximum; i++ {
			broadcast_resync_ask("u1", "feeds", fmt.Sprintf("minted-%d", peer), "entity-x", fmt.Sprintf("invented-%d", i), 1, true)
		}
	}
	if !broadcast_resync_ask("u1", "feeds", "peer-newcomer", "feed", "feed", 1, false) {
		t.Error("THE POINT: a full map refused a new peer's request")
	}
	broadcast_resync_lock.Lock()
	_, kept := broadcast_resync_requests.entries[broadcast_stream_tag("u1", "feeds", "peer-honest", "feed", "feed")]
	size := len(broadcast_resync_requests.entries)
	broadcast_resync_lock.Unlock()
	if !kept {
		t.Error("THE POINT: a newcomer displaced the one request a peer with a real gap held")
	}
	if size > broadcast_resync_maximum {
		t.Errorf("the requests map holds %d, over its ceiling of %d", size, broadcast_resync_maximum)
	}

	// At the ceiling the expired go before anything is displaced.
	broadcast_resync_lock.Lock()
	for tag, request := range broadcast_resync_requests.entries {
		if request.peer != "peer-honest" {
			request.asked = now() - broadcast_resync_expiry - 1
			broadcast_resync_requests.set(tag, request)
		}
	}
	broadcast_resync_lock.Unlock()
	broadcast_resync_ask("u1", "feeds", "peer-later", "feed", "feed", 1, false)
	broadcast_resync_lock.Lock()
	size = len(broadcast_resync_requests.entries)
	broadcast_resync_lock.Unlock()
	if size != 2 {
		t.Errorf("a full map of expired requests holds %d after a new one, want the 2 live", size)
	}
}

// TestBroadcastRefusedFreshStreamAsksNothing is #71's last part: a gapped
// event of a stream with no position asked where the stream starts even when
// the buffer refused it, so a sender inventing streams past its buffer share
// still filled the resync maps. One with nothing held asks nothing.
func TestBroadcastRefusedFreshStreamAsksNothing(t *testing.T) {
	user, _ := broadcast_entity_receiver(t, "refusedfeeds")
	db := db_app_system(user, app_by_id("refusedfeeds"))
	defer db.close()
	for i := 0; i < broadcast_pending_streams_maximum; i++ {
		broadcast_pending_insert(db, "origin", fmt.Sprintf("held-%d", i), 5, fmt.Sprintf("held-%d", i), "receiver", "refusedfeeds", "message", "", "", "", []byte{1})
	}
	inflight := func(key string) bool {
		tag := broadcast_stream_tag(user.UID, "refusedfeeds", "origin", key, key)
		deadline := time.Now().Add(time.Second)
		for time.Now().Before(deadline) {
			broadcast_resync_lock.Lock()
			_, found := broadcast_resync_inflight.entries[tag]
			broadcast_resync_lock.Unlock()
			if found {
				return true
			}
			time.Sleep(20 * time.Millisecond)
		}
		return false
	}

	e := &Event{id: event_id(), from: "fresh", to: "receiver", user: user, service: "refusedfeeds", event: "message", peer: "origin",
		content: map[string]any{broadcast_content_key: "fresh", broadcast_content_sequence: int64(8)}}
	if err := e.route(); err == nil {
		t.Fatal("CONTROL: the buffer took a stream past the peer's share")
	}
	if inflight("fresh") {
		t.Error("THE POINT: a fresh stream the buffer refused asked a resync")
	}

	db.exec("delete from pending where key=?", "held-0")
	e = &Event{id: event_id(), from: "fresh", to: "receiver", user: user, service: "refusedfeeds", event: "message", peer: "origin",
		content: map[string]any{broadcast_content_key: "fresh", broadcast_content_sequence: int64(8)}}
	if err := e.route(); err != nil {
		t.Fatalf("route: %v", err)
	}
	if !inflight("fresh") {
		t.Error("a fresh stream whose event was held asked no resync")
	}
}

// TestBroadcastTouchOutlivesItsStream: a key the app touched once, as it
// subscribed, keeps its own stream however long after the touch the stream
// keeps arriving, each kept advance renewing the touch at most once a day
// and with the stamp its position has, and through a silence past a
// position's life: the position goes, and the stream comes back kept. A touch
// neither the app nor its stream has stamped for broadcast_touch_kept goes.
func TestBroadcastTouchOutlivesItsStream(t *testing.T) {
	setup_replication_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	db := test_system_database("db/touch.db")
	defer db.close()
	const day = int64(86400)
	touch := func() int64 {
		return db.integer64("select coalesce(max(seen), -1) from received where sender='' and entity='' and key='feed'")
	}
	kept := func() bool {
		found, _ := db.exists("select 1 from received where sender='host' and entity='feed' and key='feed' and kept<>0")
		return found
	}

	// Subscribed seventy days ago; the stream arrived until forty days ago.
	broadcast_touch_local(db, "feed")
	broadcast_advance_local_simple(db, "host", "feed", "feed", 1)
	db.exec("update received set seen=seen-? where key='feed'", 70*day)
	broadcast_advance_local_simple(db, "host", "feed", "feed", 2)
	if stamp := touch(); stamp != broadcast_seen_get(db, "feed") {
		t.Errorf("THE POINT: a kept advance stamped the touch %d, want its position's stamp %d", stamp, broadcast_seen_get(db, "feed"))
	}
	db.exec("update received set seen=seen-3600 where sender='' and key='feed'")
	stamp := touch()
	broadcast_advance_local_simple(db, "host", "feed", "feed", 3)
	if touch() != stamp {
		t.Errorf("a touch renewed an hour before was written again: %d, was %d", touch(), stamp)
	}
	db.exec("update received set seen=seen-? where key='feed'", 40*day)

	broadcast_received_expire(db)
	if broadcast_received_anchored(db, "host", "feed", "feed") {
		t.Fatal("CONTROL: a position silent past its life was not expired")
	}
	if touch() < 0 {
		t.Error("THE POINT: the touch of a stream silent forty days went with its position")
	}
	broadcast_advance_local_simple(db, "host", "feed", "feed", 9)
	if !kept() {
		t.Error("THE POINT: the stream came back after forty days' silence not kept")
	}

	// Neither the app nor the stream stamping it past broadcast_touch_kept,
	// the touch goes.
	db.exec("update received set seen=seen-? where key='feed'", broadcast_touch_kept+day)
	broadcast_received_expire(db)
	if stamp := touch(); stamp >= 0 {
		t.Errorf("a touch stamped longer ago than broadcast_touch_kept was kept: %d", stamp)
	}
}

// TestBroadcastReceivedPeerTotal: a peer's bound counts every position it
// holds, those kept with the rest, reading those not kept from held and
// counting only those kept, never walking the positions not kept that a peer
// adds by naming new keys.
func TestBroadcastReceivedPeerTotal(t *testing.T) {
	setup_replication_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	db := test_system_database("db/total.db")
	defer db.close()
	broadcast_received_fill(t, db, "host", broadcast_received_streams_maximum-2)
	broadcast_touch_local(db, "feed")
	broadcast_advance_local_simple(db, "host", "feed", "feed", 1)

	broadcast_advance_local_simple(db, "host", "sender", "last", 1)
	if !broadcast_received_anchored(db, "host", "sender", "last") {
		t.Fatal("CONTROL: a peer one short of its bound was refused a position")
	}
	broadcast_advance_local_simple(db, "host", "sender", "past", 1)
	if broadcast_received_anchored(db, "host", "sender", "past") {
		t.Error("THE POINT: a peer holding its bound, one of its positions kept, was given another")
	}

	// What held says the peer holds is what the bound reads.
	broadcast_advance_local_simple(db, "other", "sender", "first", 1)
	db.exec("update held set positions=? where sender='other'", broadcast_received_streams_maximum)
	broadcast_advance_local_simple(db, "other", "sender", "second", 1)
	if broadcast_received_anchored(db, "other", "sender", "second") {
		t.Error("THE POINT: a peer's bound was not read from held")
	}

	rows, err := db.rows("explain query plan "+broadcast_received_peer_total, "host", "host")
	if err != nil {
		t.Fatal(err)
	}
	searched := 0
	for _, row := range rows {
		detail := row_string(row, "detail")
		if strings.HasPrefix(detail, "SCAN held") || strings.HasPrefix(detail, "SCAN received") || (strings.Contains(detail, " received ") && !strings.Contains(detail, "kept>?")) {
			t.Errorf("THE POINT: a peer's bound walks its positions not kept: %s", detail)
		}
		if strings.HasPrefix(detail, "SEARCH held") || strings.HasPrefix(detail, "SEARCH received") {
			searched++
		}
	}
	if searched != 2 {
		t.Errorf("CONTROL: a peer's bound searches held and received %d times, want once each: %v", searched, rows)
	}
}
