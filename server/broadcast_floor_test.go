// Mochi server: unfillable-gap escape hatch regressions - the looping
// pending-GC skip, the ack-floor-aware log trim, and the broadcast/floor skip
// handler.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"slices"
	"strings"
	"testing"
)

// TestBroadcastSkipEscalation - one skip is a log line; the email fires on
// recurrence or on breadth, and stale records are pruned in passing.
func TestBroadcastSkipEscalation(t *testing.T) {
	breadth := broadcast_skip_breadth
	broadcast_skip_breadth = 3
	defer func() {
		broadcast_skip_breadth = breadth
		broadcast_skip_breadth_warned.Delete("breadth")
		broadcast_skip_state.Range(func(k, _ any) bool {
			if strings.HasPrefix(k.(string), "u-skip|") {
				broadcast_skip_state.Delete(k)
			}
			return true
		})
	}()

	record := func(id string) broadcast_skip_record {
		t.Helper()
		v, ok := broadcast_skip_state.Load(id)
		if !ok {
			t.Fatalf("expected a skip record for %q", id)
		}
		return v.(broadcast_skip_record)
	}

	// First skip: recorded, no recurrence warn.
	stream := broadcast_stream_tag("u-skip", "feeds", "p1", "e1", "k1")
	broadcast_skip_warn("u-skip", "feeds", "p1", "e1", "k1", 2, 3)
	if r := record(stream); r.warned != 0 {
		t.Fatal("a first skip must not warn")
	}

	// A repeat inside the recurrence window warns.
	broadcast_skip_warn("u-skip", "feeds", "p1", "e1", "k1", 4, 5)
	first := record(stream).warned
	if first == 0 {
		t.Fatal("a repeat skip inside the recurrence window must warn")
	}

	// Same-day repeats keep the stamp: one recurrence warn per day.
	broadcast_skip_warn("u-skip", "feeds", "p1", "e1", "k1", 6, 7)
	if record(stream).warned != first {
		t.Error("recurrence warn must throttle to one per day")
	}

	// Another sender of the same key on the same peer is its own stream: its
	// first skip is not a recurrence of the first sender's.
	broadcast_skip_warn("u-skip", "feeds", "p1", "e2", "k1", 2, 3)
	if r := record(broadcast_stream_tag("u-skip", "feeds", "p1", "e2", "k1")); r.warned != 0 {
		t.Error("a second sender's first skip warned as a recurrence of the first sender's")
	}

	// A prior skip past the recurrence window does not escalate.
	stale := broadcast_stream_tag("u-skip", "feeds", "p2", "e2", "k2")
	broadcast_skip_state.Store(stale, broadcast_skip_record{last: now() - broadcast_skip_recurrence - 10})
	broadcast_skip_warn("u-skip", "feeds", "p2", "e2", "k2", 2, 2)
	if record(stale).warned != 0 {
		t.Error("a skip after the recurrence window must not warn")
	}

	// Breadth: a further distinct stream within a day trips the aggregate.
	broadcast_skip_breadth_warned.Delete("breadth")
	broadcast_skip_warn("u-skip", "feeds", "p3", "e3", "k3", 2, 2)
	if _, ok := broadcast_skip_breadth_warned.Load("breadth"); !ok {
		t.Fatal("breadth threshold must warn")
	}

	// Records older than the recurrence window are pruned in passing.
	dead := broadcast_stream_tag("u-skip", "feeds", "p4", "e4", "k4")
	broadcast_skip_state.Store(dead, broadcast_skip_record{last: now() - broadcast_skip_recurrence - 10})
	broadcast_skip_warn("u-skip", "feeds", "p5", "e5", "k5", 2, 2)
	if _, ok := broadcast_skip_state.Load(dead); ok {
		t.Error("stale records must be pruned")
	}
}

// TestBroadcastPendingSkipStreamConverges — a sparse buffer with many holes
// unsticks in ONE pass: the loop skips each hole, the drain applies the run
// behind it, and the stream ends at the buffer's top.
func TestBroadcastPendingSkipStreamConverges(t *testing.T) {
	setup_broadcast_pending_gc_test(t)

	original := broadcast_pending_dispatch
	defer func() { broadcast_pending_dispatch = original }()
	var dispatched []int64
	broadcast_pending_dispatch = func(row *broadcast_pending_row, db *DB) bool {
		dispatched = append(dispatched, row.Sequence)
		return true
	}

	rel := stage_stalled_stream(t, "u1", "appA", "peer1", "key1", 5, 10, 1, now()-1000)
	db := db_open(rel)
	// Add more buffered rows with holes between them: 10 (staged), 12, 15, 16, 20.
	for _, seq := range []int64{12, 15, 16, 20} {
		db.exec("insert into pending (peer, key, sequence, source, target, service, event, content, received) values ('peer1', 'key1', ?, 'key1', '', '', '', x'01', ?)", seq, now()-1000)
	}

	last := broadcast_pending_skip_stream(db, "u1", "appA", "peer1", "key1", "key1", 5, now()-10, false)
	if last != 20 {
		t.Errorf("converged watermark: got %d, want 20", last)
	}
	if len(dispatched) != 5 {
		t.Errorf("dispatched %d buffered events, want 5: %v", len(dispatched), dispatched)
	}
	if n := db.integer("select count(*) from pending where peer='peer1' and key='key1'"); n != 0 {
		t.Errorf("pending rows remaining: %d, want 0", n)
	}
}

// TestBroadcastPendingSkipStreamRespectsAge — holes younger than the cutoff
// are left to wait out their own TTL (they may still fill via resync).
func TestBroadcastPendingSkipStreamRespectsAge(t *testing.T) {
	setup_broadcast_pending_gc_test(t)

	original := broadcast_pending_dispatch
	defer func() { broadcast_pending_dispatch = original }()
	broadcast_pending_dispatch = func(row *broadcast_pending_row, db *DB) bool { return true }

	rel := stage_stalled_stream(t, "u2", "appA", "peer1", "key1", 5, 10, 1, now())
	db := db_open(rel)

	// Cutoff is in the past; the staged row was received just now, so the
	// hole is too young to skip.
	last := broadcast_pending_skip_stream(db, "u2", "appA", "peer1", "key1", "key1", 5, now()-3600, false)
	if last != 5 {
		t.Errorf("young hole must not skip: got %d, want 5", last)
	}

	// force bypasses the age gate.
	last = broadcast_pending_skip_stream(db, "u2", "appA", "peer1", "key1", "key1", 5, now()-3600, true)
	if last != 10 {
		t.Errorf("force skip: got %d, want 10", last)
	}
}

// TestBroadcastLogAgeTrimRespectsAckFloor — aged rows a lagging subscriber
// still needs survive the normal trim and fall only at the hard cap; a
// floor the eviction leaves unreplayable falls with them.
func TestBroadcastLogAgeTrimRespectsAckFloor(t *testing.T) {
	db := setup_broadcast_log_test(t)

	broadcast_log_table_create(db)
	broadcast_acknowledged_table_create(db)
	// Ten aged rows; the laggard subscriber has acked through 3.
	for i := int64(1); i <= 10; i++ {
		db.exec("insert into log (key, peer, sequence, event, data, created) values ('k', 'p', ?, 'e', '', ?)", i, now()-broadcast_log_age-100)
	}
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k', 'p', 'laggard', 3)")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k', 'p', 'edge', 6)")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k', 'p', 'current', 9)")

	broadcast_log_age_trim(db, "k", "p")
	if low := db.integer("select min(sequence) from log where key='k' and peer='p'"); low != 4 {
		t.Errorf("after floor-aware trim: min sequence %d, want 4 (rows the laggard needs survive)", low)
	}
	if n := db.integer("select count(*) from acknowledged where key='k' and peer='p'"); n != 3 {
		t.Errorf("the normal trim must not touch acknowledged: %d rows, want 3", n)
	}

	// Rows past the hard cap fall regardless of the floor, and the floor
	// the eviction strands falls with them; a floor the surviving log can
	// still replay to (edge needs 7, the new oldest row) is kept.
	db.exec("update log set created=? where key='k' and peer='p' and sequence <= 6", now()-broadcast_log_age_maximum-100)
	broadcast_log_age_trim(db, "k", "p")
	if low := db.integer("select min(sequence) from log where key='k' and peer='p'"); low != 7 {
		t.Errorf("after hard cap: min sequence %d, want 7", low)
	}
	if n := db.integer("select count(*) from acknowledged where subscriber='laggard'"); n != 0 {
		t.Error("an unreplayable floor must fall with the hard-cap eviction")
	}
	for _, kept := range []string{"edge", "current"} {
		if n := db.integer("select count(*) from acknowledged where subscriber=?", kept); n != 1 {
			t.Errorf("a replayable floor (%s) must survive the hard-cap eviction", kept)
		}
	}

	// A hard-cap eviction that empties the log strands every floor.
	db.exec("update log set created=? where key='k' and peer='p'", now()-broadcast_log_age_maximum-100)
	broadcast_log_age_trim(db, "k", "p")
	if n := db.integer("select count(*) from log where key='k' and peer='p'"); n != 0 {
		t.Errorf("emptied log: %d rows remain", n)
	}
	if n := db.integer("select count(*) from acknowledged where key='k' and peer='p'"); n != 0 {
		t.Errorf("no floor is replayable from an empty log: %d rows remain", n)
	}
}

// TestBroadcastLogAgeTrimWarnsOnlyForReachable — a hard-cap eviction warns,
// naming them, when subscribers losing rows are reachable; when every one is
// suspended as unreachable it is an info line. A floor at or past the newest
// evicted row loses nothing and does not count.
func TestBroadcastLogAgeTrimWarnsOnlyForReachable(t *testing.T) {
	db := setup_broadcast_log_test(t)
	queue := db_open("db/queue.db")
	queue.exec(health_schema)
	capture := log_captured(t)

	broadcast_log_table_create(db)
	broadcast_acknowledged_table_create(db)
	// Six rows past the hard cap and one fresh row, so the log survives.
	stage := func(key string) {
		for i := int64(1); i <= 6; i++ {
			db.exec("insert into log (key, peer, sequence, event, data, created) values (?, 'p', ?, 'e', '', ?)", key, i, now()-broadcast_log_age_maximum-100)
		}
		db.exec("insert into log (key, peer, sequence, event, data, created) values (?, 'p', 7, 'e', '', ?)", key, now())
	}
	logged := func(key string) (warning string, information bool) {
		for _, line := range capture.lines {
			if !strings.Contains(line, key) {
				continue
			}
			if strings.Contains(line, "reachable subscribers still need") {
				warning = line
			}
			if strings.Contains(line, "is suspended as unreachable") {
				information = true
			}
		}
		return warning, information
	}
	queue.exec("insert into health (recipient, suspended, since) values ('dead', ?, ?)", now()-86400, now()-86400)

	// Only the suspended subscriber needs the evicted rows; the reachable one
	// has acknowledged the newest of them.
	stage("k-dead")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k-dead', 'p', 'dead', 3)")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k-dead', 'p', 'current', 6)")
	broadcast_log_age_trim(db, "k-dead", "p")
	if warning, information := logged("k-dead"); warning != "" || !information {
		t.Errorf("eviction needed only by a suspended subscriber: warning=%q information=%v, want an info line", warning, information)
	}

	// A reachable subscriber losing rows is warned about by name; the
	// suspended one beside it is not named.
	stage("k-live")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k-live', 'p', 'dead', 3)")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k-live', 'p', 'stuck', 4)")
	broadcast_log_age_trim(db, "k-live", "p")
	warning, information := logged("k-live")
	if warning == "" || information {
		t.Fatalf("eviction a reachable subscriber needs: warning=%q information=%v, want a warning", warning, information)
	}
	if !strings.Contains(warning, "stuck") || strings.Contains(warning, "dead") {
		t.Errorf("the warning must name the reachable subscriber only: %q", warning)
	}
}

// floor_answer hands e, a floor, to the handler as the answer to a resync of
// its stream asked after `after`.
func floor_answer(t *testing.T, e *Event, app string, after int64, start bool) error {
	t.Helper()
	t.Cleanup(broadcast_bounds_reset)
	key, _ := e.content["key"].(string)
	if !broadcast_resync_ask(e.user.UID, app, e.peer, e.from, key, after, start) {
		t.Fatal("CONTROL: the resync was not recorded")
	}
	return e.broadcast_floor(&App{id: app})
}

// TestBroadcastFloorSkips — a broadcast/floor event from the stream's own
// peer advances the watermark to floor-1; one from any other peer is
// refused (only the origin is authoritative about its own log).
func TestBroadcastFloorSkips(t *testing.T) {
	setup_broadcast_pending_gc_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)

	rel := stage_stalled_stream(t, "u4", "appA", "peer1", "key1", 5, 100, 1, now()-1000)
	db := db_open(rel)

	e := &Event{
		from:    "key1",
		to:      "receiver",
		peer:    "peer1",
		user:    &User{UID: "u4"},
		db:      db,
		content: map[string]any{"key": "key1", "peer": "peer1", "floor": int64(50)},
	}
	if err := floor_answer(t, e, "appA", 5, false); err != nil {
		t.Fatalf("broadcast_floor: %v", err)
	}
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 49 {
		t.Errorf("watermark after floor skip: got %d, want 49", last)
	}

	// A floor event arriving from a different peer than it names is refused.
	forged := &Event{
		from:    "key1",
		peer:    "peer2",
		user:    &User{UID: "u4"},
		db:      db,
		content: map[string]any{"key": "key1", "peer": "peer1", "floor": int64(90)},
	}
	if err := forged.broadcast_floor(&App{id: "appA"}); err == nil {
		t.Error("floor event from a mismatched peer must be refused")
	}
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 49 {
		t.Errorf("watermark after forged floor: got %d, want 49 (unchanged)", last)
	}

	// A floor at or below the watermark is a no-op.
	e.content["floor"] = int64(30)
	if err := floor_answer(t, e, "appA", 49, false); err != nil {
		t.Fatalf("broadcast_floor below watermark: %v", err)
	}
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 49 {
		t.Errorf("watermark after stale floor: got %d, want 49 (unchanged)", last)
	}

	// A floor past the buffered rows sweeps them: the skipped events are
	// stale duplicates the chain-drain never dispatches, and without the
	// sweep they linger below the cursor forever.
	e.content["floor"] = int64(150)
	if err := floor_answer(t, e, "appA", 49, false); err != nil {
		t.Fatalf("broadcast_floor sweep: %v", err)
	}
	if n := db.integer("select count(*) from pending where peer='peer1' and key='key1'"); n != 0 {
		t.Errorf("floor skip must sweep below-cursor pending rows; %d remain", n)
	}
}

// TestBroadcastFloorKeepsTheEventAtTheFloor: the floor skips what the origin
// no longer holds and nothing else. The event buffered at the floor itself is
// applied by the drain behind the skip, and the stream applies what follows:
// a skip that advanced to the floor, or swept before draining, would throw it
// away with the span and leave a watermark that looks healed.
func TestBroadcastFloorKeepsTheEventAtTheFloor(t *testing.T) {
	setup_broadcast_pending_gc_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	original := broadcast_pending_dispatch
	defer func() { broadcast_pending_dispatch = original }()
	var applied []int64
	broadcast_pending_dispatch = func(row *broadcast_pending_row, _ *DB) bool {
		applied = append(applied, row.Sequence)
		return true
	}

	// Watermark 1; sequence 4 buffered; 2 and 3 are gone from the origin.
	rel := stage_stalled_stream(t, "u7", "appA", "peer1", "key1", 1, 4, 1, now())
	db := db_open(rel)
	e := &Event{from: "key1", to: "receiver", peer: "peer1", user: &User{UID: "u7"}, db: db,
		content: map[string]any{"key": "key1", "peer": "peer1", "floor": int64(4)}}
	if err := floor_answer(t, e, "appA", 1, false); err != nil {
		t.Fatalf("broadcast_floor: %v", err)
	}
	if len(applied) != 1 || applied[0] != 4 {
		t.Errorf("THE POINT: the event buffered at the floor was not applied: %v", applied)
	}
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 4 {
		t.Errorf("watermark after the floor: %d, want 4", last)
	}
	if n := broadcast_pending_count(db, "peer1", "key1", "key1"); n != 0 {
		t.Errorf("%d row(s) left buffered after the floor", n)
	}
	// The skip and the drain behind it are acknowledged at the watermark they
	// left, as an applied event's are: unacknowledged, the origin's log kept
	// rows for this subscriber past their trim.
	broadcast_acknowledge_lock.Lock()
	pending := broadcast_acknowledge_pending_map[broadcast_stream_tag("u7", "appA", "peer1", "key1", "key1")+"|receiver"]
	broadcast_acknowledge_lock.Unlock()
	if pending == nil || pending.sequence != 4 {
		t.Errorf("THE POINT: the floor's skip was not acknowledged at the drained watermark 4: %+v", pending)
	}
}

// TestBroadcastFloorMovesOnlyItsSendersStream: a floor speaks for the stream
// of the entity that sends it and no other. A second user on the stream
// owner's server, or a second member of a chat there, sending a floor from
// its own entity under the owner's key cannot move the owner's watermark.
func TestBroadcastFloorMovesOnlyItsSendersStream(t *testing.T) {
	setup_broadcast_pending_gc_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	rel := stage_stalled_stream(t, "u5", "appA", "peer1", "key1", 5, 100, 1, now())
	db := db_open(rel)

	tenant := &Event{from: "tenant", to: "receiver", peer: "peer1", user: &User{UID: "u5"}, db: db,
		content: map[string]any{"key": "key1", "peer": "peer1", "floor": int64(1000000000000)}}
	// Asked of the owner's stream as well, so the floor finds a request
	// whichever stream it is taken for.
	broadcast_resync_ask("u5", "appA", "peer1", "key1", "key1", 5, false)
	if err := floor_answer(t, tenant, "appA", 0, false); err != nil {
		t.Fatalf("broadcast_floor: %v", err)
	}
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 5 {
		t.Errorf("THE POINT: a co-tenant's floor moved the owner's watermark to %d, want 5", last)
	}
	if n := broadcast_pending_count(db, "peer1", "key1", "key1"); n != 1 {
		t.Errorf("THE POINT: a co-tenant's floor swept %d of the owner's buffered rows", 1-n)
	}
	if last := broadcast_received_get(db, "peer1", "tenant", "key1"); last != 1000000000000-1 {
		t.Errorf("the co-tenant's own stream is at %d, want its floor's predecessor", last)
	}
}

// TestBroadcastFloorStartIsSilent: a floor carrying start, the point a
// subscriber's reading of a stream begins, moves the watermark there without
// telling the app anything was lost - nothing was, the span was never its to
// have - while a span past start that the log no longer holds is still a gap.
func TestBroadcastFloorStartIsSilent(t *testing.T) {
	setup_broadcast_pending_gc_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	original := broadcast_pending_dispatch
	defer func() { broadcast_pending_dispatch = original }()
	broadcast_pending_dispatch = func(row *broadcast_pending_row, _ *DB) bool { return true }
	capture := log_captured(t)

	rel := stage_stalled_stream(t, "u6", "appA", "peer1", "key1", 0, 41, 1, now())
	db := db_open(rel)
	e := &Event{from: "key1", to: "receiver", peer: "peer1", user: &User{UID: "u6"}, db: db,
		content: map[string]any{"key": "key1", "peer": "peer1", "floor": int64(41), "start": int64(40)}}
	if err := floor_answer(t, e, "appA", 0, false); err != nil {
		t.Fatalf("broadcast_floor: %v", err)
	}
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 41 {
		t.Errorf("watermark after a start: %d, want 41 (40, then the buffered 41 drained)", last)
	}
	for _, line := range capture.lines {
		if strings.Contains(line, "skipped unfillable") {
			t.Errorf("THE POINT: a start was reported as a lost span: %s", line)
		}
	}

	// Past start, a span the log no longer holds is lost, and said to be.
	rel = stage_stalled_stream(t, "u8", "appA", "peer1", "key1", 0, 61, 1, now())
	db = db_open(rel)
	e = &Event{from: "key1", to: "receiver", peer: "peer1", user: &User{UID: "u8"}, db: db,
		content: map[string]any{"key": "key1", "peer": "peer1", "floor": int64(61), "start": int64(40)}}
	if err := floor_answer(t, e, "appA", 0, false); err != nil {
		t.Fatalf("broadcast_floor: %v", err)
	}
	reported := false
	for _, line := range capture.lines {
		if strings.Contains(line, "skipped unfillable sequences 41..60") {
			reported = true
		}
	}
	if !reported {
		t.Error("a span past start the log no longer holds was not reported as lost")
	}
}

// floor_lost is the line in the capture reporting a span of user's lost, if
// any.
func floor_lost(capture *log_capture, user string) string {
	for _, line := range capture.lines {
		if strings.Contains(line, "skipped unfillable") && strings.Contains(line, `user "`+user+`"`) {
			return line
		}
	}
	return ""
}

// TestBroadcastFloorOnlyAnswersAResync: a floor is taken only as the answer
// to a resync this server asked of its stream, and once. Unasked, the stream's
// sender could have this receiver skip its stream, and its app re-fetch, as
// often as it sent one.
func TestBroadcastFloorOnlyAnswersAResync(t *testing.T) {
	setup_broadcast_pending_gc_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	t.Cleanup(broadcast_bounds_reset)
	broadcast_bounds_reset()
	capture := log_captured(t)
	rel := stage_stalled_stream(t, "u9", "appA", "peer1", "key1", 5, 100, 1, now())
	db := db_open(rel)
	floor := func(value int64) {
		t.Helper()
		e := &Event{from: "key1", to: "receiver", peer: "peer1", user: &User{UID: "u9"}, db: db,
			content: map[string]any{"key": "key1", "peer": "peer1", "floor": value}}
		if err := e.broadcast_floor(&App{id: "appA"}); err != nil {
			t.Fatalf("broadcast_floor: %v", err)
		}
	}

	floor(50)
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 5 {
		t.Errorf("THE POINT: a floor nothing asked for moved the watermark to %d, want 5", last)
	}
	if line := floor_lost(capture, "u9"); line != "" {
		t.Errorf("THE POINT: a floor nothing asked for reported a lost span: %s", line)
	}

	broadcast_resync_ask("u9", "appA", "peer1", "key1", "key1", 5, false)
	floor(50)
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 49 {
		t.Fatalf("the floor answering a resync left the watermark at %d, want 49", last)
	}
	floor(90)
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 49 {
		t.Errorf("THE POINT: a second floor to one resync moved the watermark to %d, want 49", last)
	}

	// A request past its expiry is not answered.
	broadcast_resync_ask("u9", "appA", "peer1", "key1", "key1", 49, false)
	broadcast_resync_lock.Lock()
	tag := broadcast_stream_tag("u9", "appA", "peer1", "key1", "key1")
	request := broadcast_resync_requests.entries[tag]
	request.asked = now() - broadcast_resync_expiry - 1
	broadcast_resync_requests.set(tag, request)
	broadcast_resync_lock.Unlock()
	floor(90)
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 49 {
		t.Errorf("THE POINT: a floor answering an expired resync moved the watermark to %d, want 49", last)
	}
}

// TestBroadcastFloorStartsAStreamWithNoPosition: a stream with no position
// asks where it starts, after the first event it holds. A floor with a start
// puts it there, 0 included, so nothing is reported lost below it. One with
// none comes from an origin that answers no start (2.0.24 and before), and the
// stream starts where its first held event put it: from 0, the skip reported
// the span before the subscriber joined as lost and threw away the event it
// held at the floor's predecessor unapplied.
func TestBroadcastFloorStartsAStreamWithNoPosition(t *testing.T) {
	setup_broadcast_pending_gc_test(t)
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	original := broadcast_pending_dispatch
	defer func() { broadcast_pending_dispatch = original }()
	var applied []int64
	broadcast_pending_dispatch = func(row *broadcast_pending_row, _ *DB) bool {
		applied = append(applied, row.Sequence)
		return true
	}
	capture := log_captured(t)
	// stage_stalled_stream with its position taken away: 8 and 9 held.
	stage := func(uid string) *DB {
		t.Helper()
		db := db_open(stage_stalled_stream(t, uid, "appA", "peer1", "key1", 0, 8, 2, now()))
		db.exec("delete from received where sender='peer1'")
		if broadcast_received_anchored(db, "peer1", "key1", "key1") {
			t.Fatal("CONTROL: the stream has a position")
		}
		return db
	}
	answer := func(uid string, db *DB, content map[string]any) {
		t.Helper()
		content["key"], content["peer"] = "key1", "peer1"
		e := &Event{from: "key1", to: "receiver", peer: "peer1", user: &User{UID: uid}, db: db, content: content}
		if err := floor_answer(t, e, "appA", 7, true); err != nil {
			t.Fatalf("broadcast_floor: %v", err)
		}
	}

	// An origin answering no start, whose log begins at 9.
	db := stage("u10")
	answer("u10", db, map[string]any{"floor": int64(9)})
	if !slices.Equal(applied, []int64{8, 9}) {
		t.Errorf("THE POINT: applied %v, want the held 8 and 9", applied)
	}
	if line := floor_lost(capture, "u10"); line != "" {
		t.Errorf("THE POINT: what was sent before the stream's first held event was reported lost: %s", line)
	}
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 9 {
		t.Errorf("watermark %d, want 9", last)
	}

	// An event sent to the stream before the one it asked after, held since,
	// is its own: the stream starts before it.
	applied = nil
	db = stage("u13")
	broadcast_pending_insert(db, "peer1", "key1", 5, "key1", "receiver", "", "", "", "", "", []byte{1})
	answer("u13", db, map[string]any{"floor": int64(9)})
	if len(applied) == 0 || applied[0] != 5 {
		t.Errorf("THE POINT: applied %v, want the held 5 first", applied)
	}

	// An origin answering a start below what the stream holds.
	applied = nil
	db = stage("u11")
	answer("u11", db, map[string]any{"floor": int64(6), "start": int64(5)})
	if last := broadcast_received_get(db, "peer1", "key1", "key1"); last != 5 || len(applied) != 0 {
		t.Errorf("THE POINT: a start of 5 left the watermark at %d having applied %v, want 5 and nothing yet", last, applied)
	}
	if n := broadcast_pending_count(db, "peer1", "key1", "key1"); n != 2 {
		t.Errorf("%d held rows left, want 8 and 9 still held", n)
	}

	// A start of 0 is a position.
	db = stage("u12")
	answer("u12", db, map[string]any{"floor": int64(1), "start": int64(0)})
	if !broadcast_received_anchored(db, "peer1", "key1", "key1") {
		t.Error("THE POINT: a start of 0 left the stream with no position, to ask again")
	}
	if line := floor_lost(capture, "u12"); line != "" {
		t.Errorf("a start reported a lost span: %s", line)
	}
}
