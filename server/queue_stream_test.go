// Mochi server: per-stream delivery order tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"
)

// The stream the tests queue on: one sender's messages to one recipient for one
// service, as a game's moves are.
const (
	stream_test_peer      = "12D3KooWStreamPeer-aaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	stream_test_other     = "12D3KooWStreamOther-bbbbbbbbbbbbbbbbbbbbbbbbbbb"
	stream_test_sender    = "stream-sender"
	stream_test_recipient = "stream-recipient"
)

// stream_test_add queues a message of the stream for target, as a send does.
func stream_test_add(t *testing.T, id, target string, priority int) {
	t.Helper()
	stream_test_add_to(t, id, target, stream_test_recipient, "games", priority)
}

// stream_test_add_to queues a message from the stream's sender to another
// recipient or for another service.
func stream_test_add_to(t *testing.T, id, target, to, service string, priority int) {
	t.Helper()
	if err := queue_add_direct_priority(id, target, stream_test_sender, to, service, "move", "", nil, []byte("move"), nil, "", 0, priority); err != nil {
		t.Fatalf("queueing %q: %v", id, err)
	}
}

// stream_test_claim claims what target's Sender, or the self-loop drain, would.
func stream_test_claim(target string) []string {
	ids := []string{}
	for _, q := range queue_claim_for_peer(target, 10) {
		ids = append(ids, q.ID)
	}
	return ids
}

// stream_test_due makes id due again, as its hold running out would.
func stream_test_due(db *DB, id string) {
	db.exec("update queue set next_retry=? where id=?", now()-1, id)
}

// stream_test_row reads one row back.
func stream_test_row(t *testing.T, db *DB, id string) QueueEntry {
	t.Helper()
	var q QueueEntry
	if !db.scan(&q, "select * from queue where id=?", id) {
		t.Fatalf("row %q is gone", id)
	}
	return q
}

// TestStreamBackedOffRowHoldsTheRowsBehindIt is the defect: a frame whose send
// failed waits out its retry, and every path that sends took the frame queued
// behind it in the meantime - a game's first move overtaking the game it is
// for. Each path refuses it, for a peer and for this server alike, and still
// takes the other streams to the same peer: another recipient's, and another
// service's.
func TestStreamBackedOffRowHoldsTheRowsBehindIt(t *testing.T) {
	for _, target := range []string{stream_test_peer, "self"} {
		t.Run(target, func(t *testing.T) {
			setup_replication_test(t)
			db := queue_test_table()
			stream_test_add(t, "first", target, priority_interactive)
			stream_test_add(t, "second", target, priority_interactive)
			stream_test_add_to(t, "other-recipient", target, "someone-else", "games", priority_interactive)
			stream_test_add_to(t, "other-service", target, stream_test_recipient, "chat", priority_interactive)
			queue_fail("first", "test")
			first := stream_test_row(t, db, "first")
			if first.Status != "pending" || first.NextRetry <= now() {
				t.Fatalf("CONTROL: the first row is %s due at %d; want it pending and waiting for its retry", first.Status, first.NextRetry)
			}

			heads := queue_test_ids(queue_heads(db, now()))
			if heads["second"] || !heads["other-recipient"] || !heads["other-service"] {
				t.Errorf("THE POINT: the heads are %v; want the other streams' rows and not the one behind the waiting row", heads)
			}
			if second := stream_test_row(t, db, "second"); second.NextRetry < first.NextRetry {
				t.Errorf("the row behind is due at %d, before the row ahead of it at %d: every pass would read it again", second.NextRetry, first.NextRetry)
			}

			stream_test_due(db, "second")
			var stepped []QueueEntry
			if err := db.scans(&stepped, queue_heads_query, now()); err != nil {
				t.Fatal(err)
			}
			if ids := queue_test_ids(stepped); ids["second"] || len(ids) != 1 {
				t.Errorf("THE POINT: stepping target by target picks %v; want one row of another stream", ids)
			}

			stream_test_due(db, "second")
			if queue_sending("second") {
				t.Error("THE POINT: an inline send claimed the row behind the waiting one")
			}
			if second := stream_test_row(t, db, "second"); second.Status != "pending" || second.NextRetry <= now() {
				t.Errorf("the row an inline send passed over is %s due at %d; want it pending and put off, or the pass would fail it as a send it left untouched", second.Status, second.NextRetry)
			}

			stream_test_due(db, "second")
			claimed := stream_test_claim(target)
			slices.Sort(claimed)
			if fmt.Sprint(claimed) != "[other-recipient other-service]" {
				t.Errorf("THE POINT: the claim took %v; want the other streams' rows alone", claimed)
			}
		})
	}
}

// TestStreamGoesInOrderOnceTheRowAheadIsSettled: the row being sent holds the
// rows behind it too - the receiver answers a frame once its handler has run,
// and one sent behind a frame it then refuses would be applied first - and
// however the row ahead ends, the next goes, one at a time, in the order
// queued. An acknowledgement, a refusal or the failure that parks it lets the
// next row go at once; a row that expired or parked otherwise holds nothing
// from the next look.
func TestStreamGoesInOrderOnceTheRowAheadIsSettled(t *testing.T) {
	for _, end := range []string{"acknowledged", "dropped", "spent", "expired", "parked"} {
		t.Run(end, func(t *testing.T) {
			setup_replication_test(t)
			db := queue_test_table()
			for _, id := range []string{"first", "second", "third"} {
				stream_test_add(t, id, stream_test_peer, priority_interactive)
			}
			if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[first]" {
				t.Fatalf("THE POINT: the first claim took %v; want the first row alone", claimed)
			}
			stream_test_due(db, "second")
			if claimed := stream_test_claim(stream_test_peer); len(claimed) != 0 {
				t.Fatalf("THE POINT: a claim while the first row is being sent took %v", claimed)
			}
			if second := stream_test_row(t, db, "second"); second.NextRetry <= now() {
				t.Error("the row a claim passed over is still due: every claim would read it again")
			}
			switch end {
			case "acknowledged":
				queue_ack("first")
			case "dropped":
				queue_drop("first", fail_unsupported)
			case "spent":
				db.exec("update queue set attempts=? where id='first'", queue_park_attempts-1)
				queue_fail("first", "test")
				if first := stream_test_row(t, db, "first"); first.Status != "parked" {
					t.Fatalf("CONTROL: the failure left the first row %s; want it parked", first.Status)
				}
			case "expired":
				db.exec("update queue set status='pending', expires=? where id='first'", now()-1)
				stream_test_due(db, "second")
			case "parked":
				db.exec("update queue set status='parked' where id='first'")
				stream_test_due(db, "second")
			}
			if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[second]" {
				t.Fatalf("THE POINT: once the first row was %s the claim took %v; want the second alone", end, claimed)
			}
			queue_ack("second")
			if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[third]" {
				t.Errorf("after the second row the claim took %v; want the third", claimed)
			}
		})
	}
}

// TestStreamLanesKeepTheirOwnOrder: a lane is a stream of its own. A resync
// reply fills a gap the live rows queued ahead of it may be waiting on at the
// receiver, so it is not held behind them and goes first in a claim; within
// each lane the rows still go one at a time, in the order queued.
func TestStreamLanesKeepTheirOwnOrder(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_add(t, "live-1", stream_test_peer, priority_interactive)
	stream_test_add(t, "live-2", stream_test_peer, priority_interactive)
	stream_test_add(t, "replay-1", stream_test_peer, priority_replay)
	stream_test_add(t, "replay-2", stream_test_peer, priority_replay)

	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[replay-1 live-1]" {
		t.Fatalf("THE POINT: the claim took %v; want the head of each lane, the replay first", claimed)
	}
	queue_fail("live-1", "test")
	queue_ack("replay-1")
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[replay-2]" {
		t.Fatalf("THE POINT: with the live lane waiting for a retry the claim took %v; want the replay lane's next row", claimed)
	}
	queue_ack("replay-2")
	stream_test_due(db, "live-1")
	stream_test_due(db, "live-2")
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[live-1]" {
		t.Fatalf("the live lane's claim took %v; want its first row alone", claimed)
	}
	queue_ack("live-1")
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[live-2]" {
		t.Errorf("after the first live row the claim took %v; want the second", claimed)
	}
}

// TestStreamSiblingsOfOneMessage: a message spread over its recipient's routes
// is one row a peer, and its rows share the message's place. Each peer keeps
// its own order: a copy for a live route goes while its sibling for a silent
// one waits for its retry, and so does the next message's row for the live
// route, while the next message's row for the silent one waits behind the
// first message's there.
func TestStreamSiblingsOfOneMessage(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	send := func(id string) {
		t.Helper()
		m := &Message{ID: id, From: stream_test_sender, To: stream_test_recipient, Service: "games", Event: "move", data: []byte{}}
		if err := queue_add_routes(time.Second, m, []byte("move "+id), []queue_route{{id: id, target: stream_test_peer}, {id: queue_sibling(id, stream_test_other), target: stream_test_other}}); err != nil {
			t.Fatalf("queueing %q: %v", id, err)
		}
	}
	send("first")
	send("second")
	if a, b := stream_test_row(t, db, "first"), stream_test_row(t, db, queue_sibling("first", stream_test_other)); a.Sequence == 0 || a.Sequence != b.Sequence {
		t.Errorf("THE POINT: the message's rows are at places %d and %d; want the one place", a.Sequence, b.Sequence)
	}
	if a, b := stream_test_row(t, db, "first"), stream_test_row(t, db, "second"); b.Sequence <= a.Sequence {
		t.Errorf("the second message is at place %d, not after the first's %d", b.Sequence, a.Sequence)
	}
	queue_fail("first", "test")

	if claimed := stream_test_claim(stream_test_other); fmt.Sprint(claimed) != fmt.Sprint([]string{queue_sibling("first", stream_test_other)}) {
		t.Fatalf("THE POINT: the live route's claim took %v; want the first message's copy, whose sibling's retry is no wait of its", claimed)
	}
	queue_ack(queue_sibling("first", stream_test_other))
	if claimed := stream_test_claim(stream_test_other); fmt.Sprint(claimed) != fmt.Sprint([]string{queue_sibling("second", stream_test_other)}) {
		t.Errorf("THE POINT: the live route's next claim took %v; want the second message's copy", claimed)
	}
	stream_test_due(db, "second")
	if claimed := stream_test_claim(stream_test_peer); len(claimed) != 0 {
		t.Errorf("THE POINT: the silent route's claim took %v ahead of the first message waiting there", claimed)
	}
}

// TestStreamCopyTakesItsMessagesPlace: a message whose recipient was not yet
// found holds the stream on every peer, and when it is spread over the peers
// found its copies take its place, in its lane, ahead of the messages queued
// behind it.
func TestStreamCopyTakesItsMessagesPlace(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	setup_directory_test_schema().exec("insert into entries (entity, peer, created, seen) values (?, ?, ?, ?)", stream_test_recipient, stream_test_peer, now(), now())
	db := queue_test_table()
	stream_test_add(t, "unrouted", "", priority_replay)
	stream_test_add(t, "later", stream_test_peer, priority_replay)
	if claimed := stream_test_claim(stream_test_peer); len(claimed) != 0 {
		t.Fatalf("THE POINT: the claim took %v ahead of the message not yet routed", claimed)
	}

	q := stream_test_row(t, db, "unrouted")
	queue_expand_empty_target(&q)
	copy := queue_sibling("unrouted", stream_test_peer)
	if c := stream_test_row(t, db, copy); c.Sequence != q.Sequence || c.Priority != q.Priority {
		t.Errorf("THE POINT: the copy is at place %d in lane %d; want its message's, %d in lane %d", c.Sequence, c.Priority, q.Sequence, q.Priority)
	}
	stream_test_due(db, "later")
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != fmt.Sprint([]string{copy}) {
		t.Fatalf("THE POINT: once spread the claim took %v; want the copy alone, ahead of the message queued after it", claimed)
	}
	queue_ack(copy)
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[later]" {
		t.Errorf("after the copy the claim took %v; want the later message", claimed)
	}
}

// TestStreamPlacesFollowTheQueue: each message takes a place after every row
// queued before it, a message queued again under its id included, so its rows
// do not jump the rows queued in between.
func TestStreamPlacesFollowTheQueue(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_add(t, "a", stream_test_peer, priority_interactive)
	stream_test_add(t, "b", stream_test_peer, priority_interactive)
	stream_test_add(t, "a", stream_test_peer, priority_interactive)
	a, b := stream_test_row(t, db, "a"), stream_test_row(t, db, "b")
	if b.Sequence == 0 || a.Sequence <= b.Sequence {
		t.Errorf("THE POINT: queued again, a is at place %d and b at %d; want a after b", a.Sequence, b.Sequence)
	}
	db.exec("delete from queue where id='a'")
	stream_test_add(t, "c", stream_test_peer, priority_interactive)
	if c := stream_test_row(t, db, "c"); c.Sequence <= b.Sequence {
		t.Errorf("THE POINT: after the last row went, c is at place %d, not after b's %d", c.Sequence, b.Sequence)
	}
	stream_test_add(t, "c", stream_test_peer, priority_interactive)
	stream_test_add(t, "d", stream_test_peer, priority_interactive)
	if c, d := stream_test_row(t, db, "c"), stream_test_row(t, db, "d"); d.Sequence <= c.Sequence {
		t.Errorf("THE POINT: after the last row was queued again at place %d, d is at %d, not after it", c.Sequence, d.Sequence)
	}
}

// TestStreamAcknowledgementWakesTheSender: a stream sends one row at a time, so
// the next must not wait for its Sender's next tick: the acknowledgement of the
// row ahead wakes the Sender that takes it.
func TestStreamAcknowledgementWakesTheSender(t *testing.T) {
	setup_replication_test(t)
	queue_test_table()
	s := new_test_sender(t, stream_test_peer)
	s.wake = make(chan struct{}, 1)
	defer stash_sender(t, stream_test_peer, s)()
	stream_test_add(t, "first", stream_test_peer, priority_interactive)
	stream_test_add(t, "second", stream_test_peer, priority_interactive)
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[first]" {
		t.Fatalf("CONTROL: the claim took %v; want the first row", claimed)
	}
	queue_ack("first")
	select {
	case <-s.wake:
	default:
		t.Error("THE POINT: the acknowledgement left the Sender to its next tick for the second row")
	}
}

// TestStreamResurrectKeepsHeldRowsHeld: a peer coming back brings its deferred
// rows forward, but not a row held behind an earlier one of its stream, which
// would only be read and passed over again.
func TestStreamResurrectKeepsHeldRowsHeld(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_add(t, "first", stream_test_peer, priority_interactive)
	stream_test_add(t, "second", stream_test_peer, priority_interactive)
	queue_defer_target(stream_test_peer, now()+3600)
	queue_resurrect_peer(stream_test_peer)
	if first := stream_test_row(t, db, "first"); first.NextRetry > now() {
		t.Errorf("CONTROL: the peer's first row is still put off until %d", first.NextRetry)
	}
	if second := stream_test_row(t, db, "second"); second.NextRetry <= now() {
		t.Error("THE POINT: the row behind the first was brought forward with it")
	}
}

// TestStreamDeferAndResurrectGoInBatches: a silent peer's deferral and its
// resurrection on reconnect were one UPDATE each over every pending row of the
// target, holding queue.db's write lock while a large backlog was walked and
// rewritten. Each now goes lane by lane, a batch at a time, and still reaches
// every row: a run of held rows longer than a batch is read past, not again.
func TestStreamDeferAndResurrectGoInBatches(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	saved := queue_batch
	queue_batch = 2
	t.Cleanup(func() { queue_batch = saved })

	// One stream of five, its head and four held behind it; three streams of
	// one, parked; and in another lane a stream of two and one of one.
	for _, id := range []string{"a1", "a2", "a3", "a4", "a5"} {
		stream_test_add_to(t, id, stream_test_peer, "a", "games", priority_interactive)
	}
	for _, id := range []string{"b1", "c1", "d1"} {
		stream_test_add_to(t, id, stream_test_peer, id, "games", priority_interactive)
	}
	db.exec("update queue set status='parked' where id in ('b1', 'c1', 'd1')")
	for _, id := range []string{"e1", "e2"} {
		stream_test_add_to(t, id, stream_test_peer, "e", "games", priority_replay)
	}
	stream_test_add_to(t, "f1", stream_test_peer, "f", "games", priority_replay)
	pending := []string{"a1", "a2", "a3", "a4", "a5", "e1", "e2", "f1"}

	defers := stream_test_statements(t, db, queue_defer_query)
	until := now() + 3600
	queue_defer_target(stream_test_peer, until)
	for _, id := range pending {
		if row := stream_test_row(t, db, id); row.NextRetry < until {
			t.Errorf("THE POINT: %s was not put off: due at %d, want %d", id, row.NextRetry, until)
		}
	}
	if count := defers(); count < 4 {
		t.Errorf("THE POINT: the deferral of eight rows in batches of two ran %d statements, want one per batch", count)
	}

	reads := stream_test_statements(t, db, queue_resurrect_batch_query)
	queue_resurrect_peer(stream_test_peer)
	for _, id := range []string{"a1", "b1", "c1", "d1", "e1", "f1"} {
		if row := stream_test_row(t, db, id); row.Status != "pending" || row.NextRetry > now() {
			t.Errorf("THE POINT: %s was not brought forward: %s, due at %d", id, row.Status, row.NextRetry)
		}
	}
	for _, id := range []string{"a2", "a3", "a4", "a5", "e2"} {
		if row := stream_test_row(t, db, id); row.NextRetry <= now() {
			t.Errorf("%s, held behind its stream's head, was brought forward with it", id)
		}
	}
	if count := reads(); count < 4 {
		t.Errorf("THE POINT: the resurrection read the lanes in %d batches, want one per batch", count)
	}
}

// TestSelfLoopDispatchWaitsBehindAQueuedRow: a message to a recipient of this
// server's own goes to its worker directly, but not past a row of its stream
// still queued here - one the worker had no room for, or one being retried -
// which it would overtake.
func TestSelfLoopDispatchWaitsBehindAQueuedRow(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	reset_workers(t)
	defer reset_workers(t)
	gate := make(chan struct{})
	defer close(gate)
	test_service(t, "streamapp", "arrive", func(*Event) { <-gate })
	recipient, _ := new_entity_keys(t)
	queue_test_table()
	if err := queue_add_direct("queued", net_id, "", recipient, "streamapp", "arrive", "", nil, []byte{}, nil, "", 0); err != nil {
		t.Fatal(err)
	}
	if message_self_loop_dispatch(&Message{ID: "direct", To: recipient, Service: "streamapp", Event: "arrive", target: net_id}, nil, priority_interactive) {
		t.Error("THE POINT: the message went to its worker ahead of the row of its stream still queued")
	}
	db_open("db/queue.db").exec("update queue set attempts=? where id='queued'", queue_order_attempts)
	if !message_self_loop_dispatch(&Message{ID: "direct-2", To: recipient, Service: "streamapp", Event: "arrive", target: net_id}, nil, priority_interactive) {
		t.Errorf("THE POINT: a row failed %d times, which holds its stream no longer, still kept the message from its worker", queue_order_attempts)
	}
}

// TestStreamRowStopsHoldingAfterItsAttempts: a row its receiver keeps failing
// holds its stream through queue_order_attempts-1 failures and no further, so a
// message whose handler fails every time does not hold the rest of its stream
// until it parks. The failure that brings it to the limit lets the row behind
// it go at once, as an acknowledgement would.
func TestStreamRowStopsHoldingAfterItsAttempts(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_add(t, "failing", stream_test_peer, priority_interactive)
	stream_test_add(t, "behind", stream_test_peer, priority_interactive)
	db.exec("update queue set attempts=? where id='failing'", queue_order_attempts-2)
	stepped := func() map[string]bool {
		t.Helper()
		var rows []QueueEntry
		if err := db.scans(&rows, queue_heads_query, now()); err != nil {
			t.Fatal(err)
		}
		return queue_test_ids(rows)
	}

	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[failing]" {
		t.Fatalf("CONTROL: the claim took %v; want the failing row", claimed)
	}
	queue_fail("failing", "test")
	if failing := stream_test_row(t, db, "failing"); failing.Attempts != queue_order_attempts-1 {
		t.Fatalf("CONTROL: the failing row has %d attempts, want %d", failing.Attempts, queue_order_attempts-1)
	}
	stream_test_due(db, "behind")
	if heads := queue_test_ids(queue_heads(db, now())); heads["behind"] {
		t.Errorf("THE POINT: at %d failed attempts the row behind is a head; want it still held", queue_order_attempts-1)
	}
	stream_test_due(db, "behind")
	if heads := stepped(); heads["behind"] {
		t.Errorf("THE POINT: at %d failed attempts stepping target by target picks the row behind", queue_order_attempts-1)
	}
	stream_test_due(db, "behind")
	if claimed := stream_test_claim(stream_test_peer); len(claimed) != 0 {
		t.Errorf("THE POINT: at %d failed attempts the claim took %v; want the row behind still held", queue_order_attempts-1, claimed)
	}

	stream_test_due(db, "failing")
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[failing]" {
		t.Fatalf("CONTROL: the second claim took %v; want the failing row", claimed)
	}
	if behind := stream_test_row(t, db, "behind"); behind.NextRetry <= now() {
		t.Fatal("CONTROL: the row behind was not put off while the failing row was sent")
	}
	queue_fail("failing", "test")
	if behind := stream_test_row(t, db, "behind"); behind.NextRetry > now() {
		t.Errorf("THE POINT: the failure that ended the hold left the row behind put off until %d", behind.NextRetry)
	}
	if heads := queue_test_ids(queue_heads(db, now())); !heads["behind"] {
		t.Errorf("THE POINT: at %d failed attempts the heads are %v; want the row behind", queue_order_attempts, heads)
	}
	if heads := stepped(); !heads["behind"] {
		t.Errorf("THE POINT: at %d failed attempts stepping target by target picks %v; want the row behind", queue_order_attempts, heads)
	}
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[behind]" {
		t.Errorf("THE POINT: at %d failed attempts the claim took %v; want the row behind", queue_order_attempts, claimed)
	}
}

// TestStreamUnroutedRowStopsHoldingAfterItsAttempts: a message whose recipient
// is never found held its stream on every peer; the failure that brings it to
// queue_order_attempts lets the rows behind it go on all of them.
func TestStreamUnroutedRowStopsHoldingAfterItsAttempts(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_add(t, "unrouted", "", priority_interactive)
	stream_test_add(t, "here", stream_test_peer, priority_interactive)
	stream_test_add(t, "there", stream_test_other, priority_interactive)
	db.exec("update queue set attempts=? where id='unrouted'", queue_order_attempts-1)
	if heads := queue_test_ids(queue_heads(db, now())); heads["here"] || heads["there"] {
		t.Fatalf("CONTROL: the heads are %v; want both rows held behind the unrouted one", heads)
	}
	queue_fail("unrouted", "test")
	for _, id := range []string{"here", "there"} {
		if row := stream_test_row(t, db, id); row.NextRetry > now() {
			t.Errorf("THE POINT: the failure that ended the unrouted row's hold left %q put off until %d", id, row.NextRetry)
		}
	}
}

// stream_test_plan answers the details of query's plan.
func stream_test_plan(t *testing.T, db *DB, query string, values ...any) []string {
	t.Helper()
	plan, err := db.rows("explain query plan "+query, values...)
	if err != nil {
		t.Fatalf("planning %q: %v", query, err)
	}
	details := []string{}
	for _, row := range plan {
		details = append(details, row_string(row, "detail"))
	}
	return details
}

// TestStreamStatementsSeekTheirRows: a queue with no statistics, as every
// queue.db is, has the planner guess, and it took the status index for an
// id list it was given beside status='pending', reading every pending row to
// claim or put off a handful: a claim took over a second on a quarter of a
// million rows, a pass sixteen, and sends timed out behind them. Each
// statement over rows by id seeks the primary key, and each check that a row
// is held seeks queue_holders, on a table as db_create lays it.
func TestStreamStatementsSeekTheirRows(t *testing.T) {
	test_bare_directory(t)
	db_create("queue")
	db := db_open("db/queue.db")
	ids := []any{"a", "b", "c"}
	for _, c := range []struct {
		name    string
		query   string
		values  []any
		key     bool
		holders int
		// bound, for a read of due rows, is the range its seek must be bounded
		// by: a seek on its leading columns alone reads every row past the due
		// ones, the put-off rows behind each lane's due ones included.
		bound string
	}{
		{"claim", queue_claim_query(3), append([]any{now()}, ids...), true, 2, ""},
		{"put off", queue_wait_query(3), ids, true, 4, ""},
		{"positions", queue_positions_query(3), ids, true, 0, ""},
		{"inline send", queue_sending_query, []any{now(), "a"}, true, 2, ""},
		{"next holder", queue_advance_query, []any{"f", "t", "s", 20, "p", 1}, false, 3, ""},
		{"next holders, no target", queue_advance_unrouted_query, []any{"f", "t", "s", 20, 1}, false, 3, ""},
		{"released stream", queue_release_query, []any{"f", "t", "s", "p"}, false, 3, ""},
		{"claim's lanes", queue_claim_lane_query, []any{"p", 30}, false, 0, "priority<"},
		{"claim's due rows", queue_claim_due_query, []any{"p", 20, now(), now(), 10}, false, 2, "next_retry<"},
		{"due rows", queue_due_query, []any{20, now(), 10}, false, 2, "next_retry<"},
		{"due count", queue_due_count, []any{20, now(), 10}, false, 0, "next_retry<"},
		{"due held", queue_due_held, []any{20, now(), 10}, false, 2, "next_retry<"},
		{"defer", queue_defer_query, []any{now(), "p", 20, now(), 10}, false, 0, "next_retry<"},
		{"revive parked", queue_revive_query, []any{now(), "p", 10}, false, 0, "target=?"},
		{"resurrect's batch", queue_resurrect_batch_query, []any{"p", 20, now(), 0, 10}, false, 0, "(next_retry,rowid)>"},
		{"resurrect", queue_resurrect_query(3), append(append([]any{now()}, ids...), now()), true, 2, ""},
		{"direct dispatch", queue_stream_waiting_query, []any{"f", "t", "s", "p"}, false, 1, ""},
	} {
		details := stream_test_plan(t, db, c.query, c.values...)
		t.Logf("%s: %q", c.name, details)
		holders := 0
		for _, detail := range details {
			// A subquery's own rows, read in full, are not the table's.
			if strings.HasPrefix(detail, "SCAN") && !strings.HasPrefix(detail, "SCAN (subquery") {
				t.Errorf("THE POINT: %s reads a table whole: %q", c.name, detail)
			}
			if strings.Contains(detail, "queue_holders") {
				holders++
			}
		}
		if c.key && !strings.Contains(details[0], "sqlite_autoindex_queue_1") {
			t.Errorf("THE POINT: %s does not find its rows by id: %v", c.name, details)
		}
		if holders < c.holders {
			t.Errorf("THE POINT: %s seeks queue_holders %d times, want %d: %v", c.name, holders, c.holders, details)
		}
		if c.bound != "" && !slices.ContainsFunc(details, func(detail string) bool {
			return strings.HasPrefix(detail, "SEARCH queue ") && strings.Contains(detail, c.bound)
		}) {
			t.Errorf("THE POINT: %s does not bound its seek by %q: %v", c.name, c.bound, details)
		}
	}
}

// TestQueueSchemaCarriesSequence: db_create lays queue.sequence and the
// holders' index for a new install; db_upgrade_41 adds the column to an
// existing queue, whose rows keep their data and take place 0, which holds
// none of them behind another, and db_upgrade_44 replaces the stream index it
// laid with the holders'.
func TestQueueSchemaCarriesSequence(t *testing.T) {
	test_bare_directory(t)
	db_create("queue")
	fresh := db_open("db/queue.db")
	if !versioning_column(fresh, "queue", "sequence") || !queue_test_index(fresh, "queue_holders") || queue_test_index(fresh, "queue_stream") {
		t.Error("THE POINT: db_create does not lay queue.sequence and the holders' index alone")
	}
	db_purge_prefix("db")

	test_bare_directory(t)
	old := db_open("db/queue.db")
	old.exec("create table queue ( id text primary key, type text not null default 'direct', target text not null, from_entity text not null, to_entity text not null, service text not null, event text not null, from_app text not null default '', from_services text not null default '', content blob not null default '', data blob not null default '', file text not null default '', expires integer not null default 0, status text not null default 'pending', attempts integer not null default 0, next_retry integer not null, last_error text not null default '', created integer not null, priority integer not null default 20, claimed integer not null default 0 )")
	old.exec("insert into queue (id, target, from_entity, to_entity, service, event, content, next_retry, created) values ('kept', 'peer', 'a', 'b', 's', 'e', 'body', 0, 0)")
	db_upgrade_41()
	if !versioning_column(old, "queue", "sequence") || !queue_test_index(old, "queue_stream") {
		t.Fatal("THE POINT: db_upgrade_41 does not add queue.sequence and its index")
	}
	if row, _ := old.row("select cast(content as text) as content, sequence from queue where id='kept'"); row == nil || row_string(row, "content") != "body" || row_int(row, "sequence") != 0 {
		t.Errorf("the queued row came through the upgrade as %v; want its content and place 0", row)
	}
	db_upgrade_44()
	if !queue_test_index(old, "queue_holders") || queue_test_index(old, "queue_stream") {
		t.Error("THE POINT: db_upgrade_44 does not replace the stream index with the holders'")
	}
	db_upgrade_44()
	if !queue_test_index(old, "queue_holders") {
		t.Error("db_upgrade_44 run again lost the holders' index")
	}
}

// queue_test_index reports whether db holds the named index.
func queue_test_index(db *DB, name string) bool {
	found, _ := db.exists("select 1 from sqlite_master where type='index' and name=?", name)
	return found
}

// stream_test_route makes peer the recipient's route in the directory.
func stream_test_route(peer string) {
	setup_users_test_schema()
	directory := setup_directory_test_schema()
	directory.exec("delete from entries where entity=?", stream_test_recipient)
	directory.exec("insert into entries (entity, peer, created, seen) values (?, ?, ?, ?)", stream_test_recipient, peer, now(), now())
}

// stream_test_held puts id off behind the row ahead of it, as a claim does,
// and fails the test unless that held it.
func stream_test_held(t *testing.T, db *DB, id string) {
	t.Helper()
	stream_test_due(db, id)
	queue_wait(db, []any{id})
	if row := stream_test_row(t, db, id); row.NextRetry <= now() {
		t.Fatalf("CONTROL: %q was not held behind the row ahead of it", id)
	}
}

// TestStreamSendLaterKeepsCallOrder: mochi.message.send from an event handler,
// or from an action past its budget, goes by send_later, which queued each
// message on a goroutine of its own, so two sent one after the other took their
// places in whichever order the goroutines ran: the second came first in most
// runs. A stream's messages are queued in the order sent, and a send made
// while earlier ones still wait joins them rather than going ahead.
func TestStreamSendLaterKeepsCallOrder(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_route(stream_test_peer)
	previous := message_attempt_send
	message_attempt_send = func(*Message, string, []byte) {}
	t.Cleanup(func() { message_attempt_send = previous })
	settled := func(ids ...string) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			message_lines_lock.Lock()
			idle := len(message_lines) == 0
			message_lines_lock.Unlock()
			if idle && db.integer("select count(*) from queue where id in ("+queue_marks(len(ids))+")", queue_any(ids)...) == len(ids) {
				return
			}
			time.Sleep(time.Millisecond)
		}
		t.Fatalf("CONTROL: %v were not all queued", ids)
	}
	place := func(id string) int { return db.integer("select sequence from queue where id=?", id) }

	reversed := 0
	for i := 0; i < 100; i++ {
		first := message(stream_test_sender, stream_test_recipient, "games", "new")
		first.ID = fmt.Sprintf("first-%d", i)
		second := message(stream_test_sender, stream_test_recipient, "games", "move")
		second.ID = fmt.Sprintf("second-%d", i)
		first.send_later()
		second.send_later()
		settled(first.ID, second.ID)
		if place(second.ID) < place(first.ID) {
			reversed++
		}
	}
	if reversed > 0 {
		t.Errorf("THE POINT: in %d of 100 runs the second message sent took the earlier place", reversed)
	}

	// A send made behind a message still waiting in the line joins it, and
	// returns once the line has queued it.
	key, waited := stream_test_line(t)
	waiting := message(stream_test_sender, stream_test_recipient, "games", "new")
	waiting.ID = "waiting"
	waiting.send_later()
	direct := message(stream_test_sender, stream_test_recipient, "games", "move")
	direct.ID = "direct"
	result := make(chan error, 1)
	go func() { result <- direct.send(5 * time.Second) }()
	deadline := time.Now().Add(5 * time.Second)
	for waited() < 2 {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the send did not join the line")
		}
		time.Sleep(time.Millisecond)
	}
	go message_line_run(key)
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	settled("waiting", "direct")
	if place("direct") < place("waiting") {
		t.Error("THE POINT: a send made while an earlier message of its stream waited to be queued went ahead of it")
	}
}

// TestStreamReleaseFindsTheHolder: when the row ahead is settled, the row let
// go is the next that holds the stream - not one past it that has given up
// its place, which waits on its own retry and was left backing off, while the
// held row behind both waited its whole hold.
func TestStreamReleaseFindsTheHolder(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	for _, id := range []string{"head", "spent", "held"} {
		stream_test_add(t, id, stream_test_peer, priority_interactive)
	}
	db.exec("update queue set status='sending' where id='head'")
	db.exec("update queue set attempts=?, next_retry=? where id='spent'", queue_order_attempts, now()+3600)
	stream_test_held(t, db, "held")
	queue_settle(db, []string{"head"})
	if held := stream_test_row(t, db, "held"); held.NextRetry > now() {
		t.Errorf("THE POINT: the held row is still put off until %d once the row ahead was acknowledged", held.NextRetry)
	}
	if spent := stream_test_row(t, db, "spent"); spent.NextRetry <= now() {
		t.Error("the row past its attempts was made due before its own retry")
	}
}

// TestStreamHoldEndsAtTheHoldersExpiry: a row held behind one that expires
// sooner than it would next be tried is put off only until that expiry, when
// the holder holds nothing: chat's typing frame, which expires in eight
// seconds, failed once and held the receipt behind it for five minutes.
func TestStreamHoldEndsAtTheHoldersExpiry(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	if err := queue_add_direct_priority("typing", stream_test_peer, stream_test_sender, stream_test_recipient, "chat", "typing", "", nil, []byte("x"), nil, "", now()+8, priority_interactive); err != nil {
		t.Fatal(err)
	}
	stream_test_add_to(t, "receipt", stream_test_peer, stream_test_recipient, "chat", priority_interactive)
	queue_fail("typing", "dial failed")
	stream_test_held(t, db, "receipt")
	if receipt := stream_test_row(t, db, "receipt"); receipt.NextRetry > now()+8 {
		t.Errorf("THE POINT: the receipt is put off %d s, past the typing frame's expiry in 8 s", receipt.NextRetry-now())
	}
}

// TestStreamEndedHoldersLetGo: whichever way the row ahead of a held row ends
// or leaves its target - expired or its sender deleted as a pass screens it,
// aged out by the cleanup or by its own failure, moved to another route, or
// spread over its recipient's routes from no target - the held row goes at
// once, not when its hold runs out.
func TestStreamEndedHoldersLetGo(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(t *testing.T, db *DB)
		end   func(t *testing.T, db *DB)
	}{
		{"expired", nil, func(t *testing.T, db *DB) {
			db.exec("update queue set expires=? where id='head'", now()-1)
			head := stream_test_row(t, db, "head")
			queue_screen(db, db_open("db/users.db"), &head)
		}},
		{"sender deleted", func(t *testing.T, db *DB) { setup_users_test_schema() }, func(t *testing.T, db *DB) {
			head := stream_test_row(t, db, "head")
			queue_screen(db, db_open("db/users.db"), &head)
		}},
		{"aged out", nil, func(t *testing.T, db *DB) {
			db.exec("update queue set created=? where id='head'", now()-queue_age_maximum-10)
			queue_cleanup()
		}},
		{"aged out failing", nil, func(t *testing.T, db *DB) {
			db.exec("update queue set created=? where id='head'", now()-queue_age_maximum-10)
			queue_fail("head", "test")
		}},
		{"moved", func(t *testing.T, db *DB) { stream_test_route(stream_test_other) }, func(t *testing.T, db *DB) {
			queue_fail("head", "test")
			if head := stream_test_row(t, db, "head"); head.Target != stream_test_other {
				t.Fatalf("CONTROL: the row ahead is aimed at %q, want it moved", head.Target)
			}
		}},
		{"spread", func(t *testing.T, db *DB) {
			stream_test_route(stream_test_other)
			db.exec("update queue set target='' where id='head'")
		}, func(t *testing.T, db *DB) {
			head := stream_test_row(t, db, "head")
			queue_expand_empty_target(&head)
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			setup_replication_test(t)
			db := queue_test_table()
			stream_test_add(t, "head", stream_test_peer, priority_interactive)
			stream_test_add(t, "held", stream_test_peer, priority_interactive)
			if c.setup != nil {
				c.setup(t, db)
			}
			db.exec("update queue set next_retry=? where id='head'", now()+600)
			stream_test_held(t, db, "held")
			c.end(t, db)
			if held := stream_test_row(t, db, "held"); held.NextRetry > now() {
				t.Errorf("THE POINT: once the row ahead was %s the held row is still put off for %d s", c.name, held.NextRetry-now())
			}
		})
	}
}

// TestStreamLocalDispatchKeepsOrder: two users on one server playing a game.
// A message to a recipient here goes to its worker directly; while it is with
// the worker the stream's next message waits in the queue, unsent, and if the
// first then fails it is queued again ahead of the one waiting, which goes
// after it. Handed to the worker behind the first, the second ran first.
func TestStreamLocalDispatchKeepsOrder(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	reset_workers(t)
	defer reset_workers(t)
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	defer release()
	test_service(t, "orderapp", "arrive", func(e *Event) {
		<-gate
		panic("handler failure")
	})
	recipient, _ := new_entity_keys(t)
	db := queue_test_table()
	send := func(id string) *Message {
		return &Message{ID: id, From: stream_test_sender, To: recipient, Service: "orderapp", Event: "arrive", target: net_id}
	}
	if !message_self_loop_dispatch(send("first"), nil, priority_interactive) {
		t.Fatal("CONTROL: the first message did not go to its worker directly")
	}
	if message_self_loop_dispatch(send("second"), nil, priority_interactive) {
		t.Fatal("THE POINT: the second message went to the worker behind the first, unanswered")
	}
	if err := queue_add_direct("second", net_id, stream_test_sender, recipient, "orderapp", "arrive", "", nil, []byte{}, nil, "", 0); err != nil {
		t.Fatal(err)
	}
	self_loop_pass()
	if second := stream_test_row(t, db, "second"); second.Status != "pending" || second.NextRetry <= now() {
		t.Fatalf("THE POINT: the self-loop drain left the second message %s due at %d while the first was with the worker; want it put off", second.Status, second.NextRetry)
	}
	release()
	deadline := time.Now().Add(5 * time.Second)
	for db.integer("select count(*) from queue where id='first'") == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	first := stream_test_row(t, db, "first")
	second := stream_test_row(t, db, "second")
	if first.Sequence >= second.Sequence {
		t.Fatalf("THE POINT: the first message, failed and queued again, is at place %d, not ahead of the second's %d", first.Sequence, second.Sequence)
	}
	if local_outstanding(stream_test_sender, recipient, "orderapp") {
		t.Error("the stream is still counted with the worker after its answer")
	}
	stream_test_due(db, "second")
	if claimed := stream_test_claim(net_id); fmt.Sprint(claimed) != "[first]" {
		t.Errorf("THE POINT: the self-loop claim took %v; want the first message alone", claimed)
	}
}

// TestStreamLocalFailureDuringPassKeepsOrder: the self-loop drain's pass
// claimed a stream's next row while the message ahead of it was with its
// worker outside the queue, and before the pass reached the row the message
// failed, was queued again ahead of it and let its stream go. Handed over then,
// the row ran first. It is put off, and runs after the message's retry.
func TestStreamLocalFailureDuringPassKeepsOrder(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	reset_workers(t)
	defer reset_workers(t)
	gate := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(gate) }) }
	defer release()
	// Ids of their own: a message's dedup record outlives its test, and one
	// applied already is answered from it rather than handled.
	first, second := uid(), uid()
	names := map[string]string{first: "first", second: "second"}
	var lock sync.Mutex
	handled := []string{}
	test_service(t, "raceapp", "arrive", func(e *Event) {
		lock.Lock()
		handled = append(handled, names[e.message])
		fail := e.message == first && len(handled) == 1
		lock.Unlock()
		if fail {
			<-gate
			panic("handler failure")
		}
	})
	// order waits, up to wait, for n messages to have been handled, and
	// answers those handled. A frame handed to a worker waiting on its inbox
	// leaves the inbox empty before the worker counts it in flight, so
	// workers_drain_test alone can return before it is handled.
	order := func(n int, wait time.Duration) string {
		deadline := time.Now().Add(wait)
		for time.Now().Before(deadline) {
			lock.Lock()
			count := len(handled)
			lock.Unlock()
			if count >= n {
				break
			}
			time.Sleep(5 * time.Millisecond)
		}
		workers_drain_test(5 * time.Second)
		lock.Lock()
		defer lock.Unlock()
		return fmt.Sprint(handled)
	}
	recipient, _ := new_entity_keys(t)
	db := queue_test_table()
	outstanding := func() bool { return local_outstanding(stream_test_sender, recipient, "raceapp") }
	requeued := func() bool { return db.integer("select count(*) from queue where id=?", first) == 1 }
	if !message_self_loop_dispatch(&Message{ID: first, From: stream_test_sender, To: recipient, Service: "raceapp", Event: "arrive", target: net_id}, nil, priority_interactive) {
		t.Fatal("CONTROL: the first message did not go to its worker directly")
	}
	if err := queue_add_direct(second, net_id, stream_test_sender, recipient, "raceapp", "arrive", "", nil, []byte{}, nil, "", 0); err != nil {
		t.Fatal(err)
	}

	// Between the pass's claim and its hand-over the first message fails, is
	// queued again and lets its stream go.
	claim := queue_claim_for_self
	t.Cleanup(func() { queue_claim_for_self = claim })
	queue_claim_for_self = func(limit int) []QueueEntry {
		queue_claim_for_self = claim
		rows := claim(limit)
		release()
		deadline := time.Now().Add(5 * time.Second)
		for (!requeued() || outstanding()) && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		return rows
	}
	if claimed := self_loop_pass(); claimed != 1 {
		t.Fatalf("CONTROL: the pass claimed %d rows; want the second message", claimed)
	}
	if !requeued() || outstanding() {
		t.Fatal("CONTROL: the first message was not failed and queued again during the pass")
	}
	if row := stream_test_row(t, db, second); row.Status != "pending" || row.NextRetry <= now() {
		t.Errorf("THE POINT: the pass left the second message %s due at %d; want it put off", row.Status, row.NextRetry)
	}
	if got := order(2, 300*time.Millisecond); got != "[first]" {
		t.Fatalf("THE POINT: handled %s while the first message waited to be retried; want [first]", got)
	}

	// The next pass runs the first message again, the second held behind it;
	// its delivery lets the second go, and the pass after runs it.
	self_loop_pass()
	if got := order(2, 5*time.Second); got != "[first first]" {
		t.Fatalf("the pass after handled %s; want the first message again", got)
	}
	queue_ack_drain()
	if row := stream_test_row(t, db, second); row.Status != "pending" || row.NextRetry > now() {
		t.Errorf("the first message's delivery left the second %s and put off for %d s; want it let go", row.Status, row.NextRetry-now())
	}
	self_loop_pass()
	if got := order(3, 5*time.Second); got != "[first first second]" {
		t.Errorf("handled %s; want the second message after the first's retry", got)
	}
}

// TestStreamCutIsAboutAnHour: a failing row stops holding its stream after
// about an hour of retries, as decided: the waits before its last held
// attempt come to an hour at the least.
func TestStreamCutIsAboutAnHour(t *testing.T) {
	waited := int64(0)
	for _, delay := range retry_delays[:queue_order_attempts-1] {
		waited += delay
	}
	if waited < 3600 || waited > 2*3600 {
		t.Errorf("THE POINT: a row stops holding its stream %d s after its first failure; want about an hour", waited)
	}
}

// TestSenderHandsBackOnTransportFailure: a row in flight when its Sender's
// stream closes, or whose answer does not come in time, was neither applied
// nor refused as far as this side knows: it goes back due, with no attempt
// counted and no backoff, rather than holding its stream a minute or more
// behind a retry and counting towards the cut.
func TestSenderHandsBackOnTransportFailure(t *testing.T) {
	for _, c := range []struct {
		name string
		fail func(s *Sender)
	}{
		{"stream closed", func(s *Sender) { s.shutdown() }},
		{"no answer", func(s *Sender) { senders_sweep_all() }},
	} {
		t.Run(c.name, func(t *testing.T) {
			setup_replication_test(t)
			db := queue_test_table()
			s := new_test_sender(t, stream_test_peer)
			defer stash_sender(t, stream_test_peer, s)()
			stream_test_add(t, "flight", stream_test_peer, priority_interactive)
			if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[flight]" {
				t.Fatalf("CONTROL: the claim took %v", claimed)
			}
			s.inflight["flight"] = &pending{queue: "flight", sent: now() - int64(peer_inflight_timeout()) - 5}
			c.fail(s)
			flight := stream_test_row(t, db, "flight")
			if flight.Status != "pending" || flight.Attempts != 0 || flight.NextRetry > now() {
				t.Errorf("THE POINT: after %s the row is %s with %d attempts, due in %d s; want it pending, due, no attempt counted", c.name, flight.Status, flight.Attempts, flight.NextRetry-now())
			}
		})
	}
}

// stream_test_return claims id, puts it in flight, written, on a Sender of the
// stream's peer, and closes that Sender's stream without an answer.
func stream_test_return(t *testing.T, db *DB, id string) {
	t.Helper()
	s := new_test_sender(t, stream_test_peer)
	defer stash_sender(t, stream_test_peer, s)()
	stream_test_due(db, id)
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != fmt.Sprint([]string{id}) {
		t.Fatalf("CONTROL: the claim took %v; want %q", claimed, id)
	}
	s.inflight[id] = &pending{queue: id, sent: now()}
	s.shutdown()
}

// stream_test_progress forgets the stream's peer's progress record, before and
// after the test.
func stream_test_progress(t *testing.T) {
	forget := func() {
		peer_progress_lock.Lock()
		delete(peer_progress, stream_test_peer)
		peer_progress_lock.Unlock()
	}
	forget()
	t.Cleanup(forget)
}

// TestSenderReturnsCountAfterTheFirst: a row handed back unanswered the first
// time since its receiver last answered it goes back due with no attempt
// counted - one stream closing must not back off every stream it carried - but
// handed back again with no answer between, it is counted and backed off, as a
// receiver that resets its stream on the frame, or dies on it, would otherwise
// have it sent at the speed of the network for ever.
func TestSenderReturnsCountAfterTheFirst(t *testing.T) {
	setup_replication_test(t)
	stream_test_progress(t)
	db := queue_test_table()
	stream_test_add(t, "flight", stream_test_peer, priority_interactive)

	stream_test_return(t, db, "flight")
	if flight := stream_test_row(t, db, "flight"); flight.Status != "pending" || flight.Attempts != 0 || flight.NextRetry > now() {
		t.Errorf("THE POINT: returned once the row is %s with %d attempts, due in %d s; want it pending, due, none counted", flight.Status, flight.Attempts, flight.NextRetry-now())
	}
	stream_test_return(t, db, "flight")
	if flight := stream_test_row(t, db, "flight"); flight.Status != "pending" || flight.Attempts != 1 || flight.NextRetry <= now() {
		t.Errorf("THE POINT: returned again unanswered the row is %s with %d attempts, due in %d s; want one attempt and a backoff", flight.Status, flight.Attempts, flight.NextRetry-now())
	}

	// Its receiver answering - here refusing it - makes the next return free.
	s := new_test_sender(t, stream_test_peer)
	s.resolve_fail(&pending{queue: "flight"}, fail_transient)
	stream_test_return(t, db, "flight")
	if flight := stream_test_row(t, db, "flight"); flight.Attempts != 2 || flight.NextRetry > now() {
		t.Errorf("THE POINT: returned once after an answer the row has %d attempts, due in %d s; want the refusal's two and due", flight.Attempts, flight.NextRetry-now())
	}
}

// TestStreamReturnedRowReachesTheCut: a row its receiver never answers, only
// ever closing the stream on it, counts towards queue_order_attempts from its
// second return, reaches it, and stops holding its stream, so the row behind
// it goes, as the user decided a failing row must after about an hour.
func TestStreamReturnedRowReachesTheCut(t *testing.T) {
	setup_replication_test(t)
	stream_test_progress(t)
	db := queue_test_table()
	stream_test_add(t, "poison", stream_test_peer, priority_interactive)
	stream_test_add(t, "behind", stream_test_peer, priority_interactive)
	for range queue_order_attempts + 1 {
		stream_test_return(t, db, "poison")
	}
	if poison := stream_test_row(t, db, "poison"); poison.Attempts != queue_order_attempts {
		t.Fatalf("THE POINT: returned %d times the row has %d attempts; want %d", queue_order_attempts+1, poison.Attempts, queue_order_attempts)
	}
	if claimed := stream_test_claim(stream_test_peer); fmt.Sprint(claimed) != "[behind]" {
		t.Errorf("THE POINT: the claim took %v; want the row behind the one past the cut", claimed)
	}
}

// TestSenderStreamCloseIsNoProgress: a stream that closes with frames it took
// and never answered is evidence the peer is not making progress, as an
// inflight timeout is, so a peer that does it to every frame is stalled and its
// backlog put off; a close this server began, draining for its own shutdown,
// is none.
func TestSenderStreamCloseIsNoProgress(t *testing.T) {
	setup_replication_test(t)
	stream_test_progress(t)
	db := queue_test_table()
	stream_test_add(t, "flight", stream_test_peer, priority_interactive)
	marked := func() bool {
		peer_progress_lock.Lock()
		defer peer_progress_lock.Unlock()
		return peer_progress[stream_test_peer].Since != 0
	}

	draining := new_test_sender(t, stream_test_peer)
	draining.draining.Store(true)
	stream_test_due(db, "flight")
	stream_test_claim(stream_test_peer)
	draining.inflight["flight"] = &pending{queue: "flight", sent: now()}
	draining.shutdown()
	if marked() {
		t.Error("THE POINT: a close this server began while draining was taken as the peer making no progress")
	}

	stream_test_return(t, db, "flight")
	if !marked() {
		t.Error("THE POINT: a stream closed on an unanswered frame was not taken as the peer making no progress")
	}
}

// TestStreamControlLane: a subscriber's resync request and acknowledgements
// ride a lane of their own, so they never wait behind the app's own events to
// the publisher, one of which the publisher may be refusing while the
// publisher's stream to the subscriber is held by refusals of its own.
func TestStreamControlLane(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	db := queue_test_table()
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	test_service(t, "laneapp", "post", func(*Event) {})
	from, _ := new_entity_keys(t)
	user := user_owning_entity(from)
	a := app_by_id("laneapp")
	if user == nil || a == nil {
		t.Fatal("CONTROL: no user or app")
	}
	if err := queue_add_direct("event", stream_test_peer, from, stream_test_recipient, "laneapp", "post", "", nil, []byte("x"), nil, "", 0); err != nil {
		t.Fatal(err)
	}
	queue_fail("event", "refused")
	key := "lane-" + uid()
	broadcast_resync_send(user, a, from, stream_test_recipient, key, stream_test_peer, 3, false)
	broadcast_acknowledge_enqueue(user.UID, a.id, from, stream_test_recipient, key, stream_test_peer, 4)
	broadcast_acknowledge_flush(broadcast_stream_tag(user.UID, a.id, stream_test_peer, stream_test_recipient, key) + "|" + from)
	for _, event := range []string{"broadcast/resync", "broadcast/acknowledge"} {
		if priority := db.integer("select priority from queue where event=?", event); priority != priority_control {
			t.Errorf("THE POINT: %s was queued in lane %d; want the control lane, %d", event, priority, priority_control)
		}
	}
	rows := queue_claim_for_peer(stream_test_peer, 10)
	if len(rows) != 1 || rows[0].Event != "broadcast/resync" {
		t.Errorf("THE POINT: with the app's event waiting for its retry the claim took %v; want the resync request", rows)
	}
}

// TestStreamClaimReachesPastHeldRows: a stream's held rows whose put-off ran
// out together sort ahead of the row let go behind them and of another
// stream's row; a claim reads past thousands of them to the free ones, where
// it took one pass for every few dozen, and puts them all off.
func TestStreamClaimReachesPastHeldRows(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	tx, err := db.internal.Begin()
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2000; i++ {
		if _, err := tx.Exec("insert into queue (id, type, target, from_entity, to_entity, service, event, next_retry, created, priority, sequence, status) values (?, 'direct', ?, 'feed', 'subscriber', 'feeds', 'post', ?, ?, 20, ?, ?)",
			fmt.Sprintf("held-%04d", i), stream_test_peer, now()-100, now(), i+10, map[bool]string{true: "sending", false: "pending"}[i == 0]); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	stream_test_add(t, "other", stream_test_peer, priority_interactive)
	claimed := stream_test_claim(stream_test_peer)
	if fmt.Sprint(claimed) != "[other]" {
		t.Errorf("THE POINT: the claim took %v past two thousand held rows; want the other stream's row", claimed)
	}
	if due := db.integer("select count(*) from queue where status='pending' and next_retry<=?", now()); due != 0 {
		t.Errorf("the claim left %d held rows due for the next to read again", due)
	}
}

// TestStreamSendingPutsOffAnUnheldRefusal: a row an inline send was refused
// because a row ahead held it, where that row ended before the refused one
// could be put off behind it, is put off a moment all the same: left due,
// queue_process would count a failed attempt against a send never made.
func TestStreamSendingPutsOffAnUnheldRefusal(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_add(t, "head", stream_test_peer, priority_interactive)
	stream_test_add(t, "refused", stream_test_peer, priority_interactive)
	db.exec("update queue set status='sending' where id='head'")
	if queue_sending("refused") {
		t.Fatal("CONTROL: the row behind the one in flight was claimed")
	}
	db.exec("delete from queue where id='head'")
	stream_test_due(db, "refused")
	queue_sending_refused(db, "refused")
	if queue_untouched("refused") {
		t.Error("THE POINT: the refused row, its holder gone, was left due for queue_process to fail")
	}
}

// TestStreamPassPutsOffHeldRowsPastItsLimit: with more due rows than a pass
// reads one by one, it counts them from the index instead of reading them, and
// still puts off the held rows among the earliest, so they stop filling the due
// set and the target-by-target step walks fewer of them.
func TestStreamPassPutsOffHeldRowsPastItsLimit(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_add(t, "first", stream_test_peer, priority_interactive)
	stream_test_add(t, "second", stream_test_peer, priority_interactive)
	stream_test_add_to(t, "other", stream_test_peer, "someone-else", "games", priority_interactive)
	saved := queue_heads_due_limit
	queue_heads_due_limit = 1
	defer func() { queue_heads_due_limit = saved }()
	if _, ok := queue_heads_due(db, now()); ok {
		t.Fatal("CONTROL: three due rows were not too many to read")
	}
	if second := stream_test_row(t, db, "second"); second.NextRetry <= now() {
		t.Error("THE POINT: past its limit the pass left the held row due")
	}
	if heads := queue_test_ids(queue_heads(db, now())); heads["second"] || len(heads) != 1 {
		t.Errorf("past its limit the heads are %v; want one stream's first row", heads)
	}
}

// TestStreamSpentRowsAreHeldByNothing: a row past queue_order_attempts holds
// nothing and has given up its place, so no row holds it either: a peer's
// parked rows revived together go as a batch, not one at a time behind each
// other.
func TestStreamSpentRowsAreHeldByNothing(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	for _, id := range []string{"a", "b", "c"} {
		stream_test_add(t, id, stream_test_peer, priority_interactive)
	}
	db.exec("update queue set status='parked', attempts=? where id in ('b', 'c')", queue_park_attempts)
	db.exec("update queue set next_retry=? where id='a'", now()+600)
	queue_resurrect_peer(stream_test_peer)
	db.exec("update queue set next_retry=? where id='a'", now()+600)
	claimed := stream_test_claim(stream_test_peer)
	slices.Sort(claimed)
	if fmt.Sprint(claimed) != "[b c]" {
		t.Errorf("THE POINT: the claim took %v; want both revived rows past their attempts", claimed)
	}
}

// stream_test_statements counts the statements db runs whose text is query,
// from now to the end of the test: db's pool is cut to one connection, which a
// trace watches.
func stream_test_statements(t *testing.T, db *DB, query string) func() int {
	t.Helper()
	var count atomic.Int64
	stream_test_watch(t, db, query, func() { count.Add(1) })
	return func() int { return int(count.Load()) }
}

// stream_test_watch has action run as each statement db runs whose text is
// query begins, from now to the end of the test, on the connection running
// it: action must not use db.
func stream_test_watch(t *testing.T, db *DB, query string, action func()) {
	t.Helper()
	limit := db_connections["db/queue.db"]
	db.internal.SetMaxOpenConns(1)
	db.internal.SetMaxIdleConns(1)
	watch := func(callback func(sqlite3.TraceEvent, any, any) error) {
		conn, err := db.internal.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := conn.Raw(func(driver any) error {
			raw := driver.(interface{ Raw() *sqlite3.Conn }).Raw()
			if callback == nil {
				return raw.Trace(0, nil)
			}
			return raw.Trace(sqlite3.TRACE_STMT, callback)
		}); err != nil {
			t.Fatal(err)
		}
	}
	watch(func(_ sqlite3.TraceEvent, _ any, text any) error {
		if text, _ := text.(string); text == query {
			action()
		}
		return nil
	})
	t.Cleanup(func() {
		watch(nil)
		db.internal.SetMaxOpenConns(limit)
		db.internal.SetMaxIdleConns(limit)
	})
}

// stream_test_queued waits for each of ids to be queued.
func stream_test_queued(t *testing.T, db *DB, ids ...string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for db.integer("select count(*) from queue where id in ("+queue_marks(len(ids))+")", queue_any(ids)...) != len(ids) {
		if time.Now().After(deadline) {
			t.Fatalf("CONTROL: %v were not all queued", ids)
		}
		time.Sleep(time.Millisecond)
	}
}

// stream_test_place is a queued row's place in its stream.
func stream_test_place(db *DB, id string) int {
	return db.integer("select sequence from queue where id=?", id)
}

// stream_test_line gives the stream's sender, recipient and service a line
// with no runner, as one still queueing its first message has, and answers its
// key and a count of the messages in it.
func stream_test_line(t *testing.T) (string, func() int) {
	t.Helper()
	key := message_line_key(&Message{From: stream_test_sender, To: stream_test_recipient, Service: "games"})
	message_lines_lock.Lock()
	message_lines[key] = []*message_waiting{}
	message_lines_lock.Unlock()
	// The runner a test starts answers a waiting send before it takes the
	// message off the line, and takes the line away as it ends: the line is
	// taken away here only once it has, or five seconds on, so the runner
	// never takes a message off a line that is gone.
	t.Cleanup(func() {
		for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(time.Millisecond) {
			message_lines_lock.Lock()
			_, found := message_lines[key]
			message_lines_lock.Unlock()
			if !found {
				return
			}
		}
		message_lines_lock.Lock()
		delete(message_lines, key)
		message_lines_lock.Unlock()
	})
	return key, func() int {
		message_lines_lock.Lock()
		defer message_lines_lock.Unlock()
		return len(message_lines[key])
	}
}

// stream_test_stub_sends stands in for the inline send and the fan-out's
// Sender open, answering the peers opened.
func stream_test_stub_sends(t *testing.T) chan string {
	opened := make(chan string, 16)
	attempt, open := message_attempt_send, messages_fanout_open
	message_attempt_send = func(*Message, string, []byte) {}
	messages_fanout_open = func(peer string) (*Sender, error) {
		select {
		case opened <- peer:
		default:
		}
		return nil, error_sender_unreachable
	}
	t.Cleanup(func() { message_attempt_send, messages_fanout_open = attempt, open })
	return opened
}

// TestStreamLocalAnswerReleasesOnlyWhatWasPutOff: a message handed to its
// worker here ran a release of its stream on queue.db when it was answered,
// on the worker goroutine that runs every handler of its user and app, whether
// or not anything waited behind it: in the common case, a message alone in its
// stream, a write transaction for every local delivery, waiting on queue.db's
// write lock. Only an answer the self-loop drain put a row off for releases,
// on the drain's next pass, which takes that row.
func TestStreamLocalAnswerReleasesOnlyWhatWasPutOff(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	reset_workers(t)
	defer reset_workers(t)
	proceed := make(chan struct{})
	defer close(proceed)
	test_service(t, "answerapp", "arrive", func(*Event) { <-proceed })
	recipient, _ := new_entity_keys(t)
	db := queue_test_table()
	releases := stream_test_statements(t, db, queue_release_query)
	send := func(id string) *Message {
		return &Message{ID: id, From: stream_test_sender, To: recipient, Service: "answerapp", Event: "arrive", target: net_id}
	}
	answer := func() {
		t.Helper()
		proceed <- struct{}{}
		workers_drain_test(5 * time.Second)
		if local_outstanding(stream_test_sender, recipient, "answerapp") {
			t.Fatal("CONTROL: the message was not answered")
		}
	}

	if !message_self_loop_dispatch(send("alone"), nil, priority_interactive) {
		t.Fatal("CONTROL: the message did not go to its worker directly")
	}
	answer()
	self_loop_pass()
	if n := releases(); n != 0 {
		t.Errorf("THE POINT: the answer to a message nothing waited behind ran %d releases of its stream", n)
	}

	if !message_self_loop_dispatch(send("first"), nil, priority_interactive) {
		t.Fatal("CONTROL: the first message did not go to its worker directly")
	}
	if err := queue_add_direct("second", net_id, stream_test_sender, recipient, "answerapp", "arrive", "", nil, []byte{}, nil, "", 0); err != nil {
		t.Fatal(err)
	}
	self_loop_pass()
	if second := stream_test_row(t, db, "second"); second.NextRetry <= now() {
		t.Fatal("CONTROL: the self-loop drain did not put the second message off")
	}
	answer()
	if n := releases(); n != 0 {
		t.Errorf("THE POINT: the worker ran %d releases of its stream itself", n)
	}
	if claimed := self_loop_pass(); claimed != 1 || stream_test_row(t, db, "second").Status != "sending" {
		t.Errorf("THE POINT: the drain's pass after the answer claimed %d rows; want the row it put off behind the message", claimed)
	}
	if n := releases(); n != 1 {
		t.Errorf("the drain ran %d releases of the stream, want 1", n)
	}
}

// TestStreamLocalFailureKeepsItsLane: a message for a recipient here sent in a
// lane of its own, as a broadcast resync's request and replies are, goes to its
// worker directly, and a transient failure there queued it again in the
// default lane, ahead of the app's events and no longer ahead of its own
// lane's rows. It is queued again in its own lane.
func TestStreamLocalFailureKeepsItsLane(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	reset_workers(t)
	defer reset_workers(t)
	proceed := make(chan struct{})
	defer close(proceed)
	test_service(t, "laneapp", "arrive", func(*Event) {
		<-proceed
		panic("handler failure")
	})
	recipient, _ := new_entity_keys(t)
	db := queue_test_table()
	m := message(stream_test_sender, recipient, "laneapp", "arrive")
	m.ID = "control"
	if err := m.send_peer_priority(net_id, priority_control); err != nil {
		t.Fatal(err)
	}
	if db.integer("select count(*) from queue where id='control'") != 0 {
		t.Fatal("CONTROL: the message was queued, not handed to its worker")
	}
	proceed <- struct{}{}
	stream_test_queued(t, db, "control")
	if priority := db.integer("select priority from queue where id='control'"); priority != priority_control {
		t.Errorf("THE POINT: the message sent in lane %d failed and was queued again in lane %d", priority_control, priority)
	}
}

// TestStreamAdvanceKeepsAFailedRowsBackoff: a row of a stream that ends -
// acknowledged, dropped, screened - let go the next row of its stream however
// that row came to wait, so a head waiting out the backoff of its own failure
// was made due at once and spent its attempts towards the cut faster than
// retry_delays means to. The row ahead here held nothing - spent past
// queue_order_attempts, or expired - so the head was never waiting on it. A
// stream's release, after a local answer, keeps the backoff too.
func TestStreamAdvanceKeepsAFailedRowsBackoff(t *testing.T) {
	for _, c := range []struct {
		name    string
		ahead   string
		head    string
		expires int64
		end     func(t *testing.T, db *DB)
	}{
		{"spent acknowledged", stream_test_peer, stream_test_peer, 0, func(t *testing.T, db *DB) {
			db.exec("update queue set status='sending', attempts=? where id='ahead'", queue_order_attempts)
			queue_settle(db, []string{"ahead"})
		}},
		{"spent dropped", stream_test_peer, stream_test_peer, 0, func(t *testing.T, db *DB) {
			db.exec("update queue set status='sending', attempts=? where id='ahead'", queue_order_attempts)
			queue_drop("ahead", fail_unsupported)
		}},
		{"expired screened", stream_test_peer, stream_test_peer, now() - 1, func(t *testing.T, db *DB) {
			ahead := stream_test_row(t, db, "ahead")
			queue_screen(db, db_open("db/users.db"), &ahead)
		}},
		{"unrouted expired screened", "", stream_test_peer, now() - 1, func(t *testing.T, db *DB) {
			ahead := stream_test_row(t, db, "ahead")
			queue_screen(db, db_open("db/users.db"), &ahead)
		}},
		{"released", "", "self", 0, func(t *testing.T, db *DB) {
			db.exec("delete from queue where id='ahead'")
			queue_release_stream(stream_test_sender, stream_test_recipient, "games", "self")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			setup_replication_test(t)
			db := queue_test_table()
			if err := queue_add_direct_priority("ahead", c.ahead, stream_test_sender, stream_test_recipient, "games", "move", "", nil, []byte("move"), nil, "", c.expires, priority_interactive); err != nil {
				t.Fatal(err)
			}
			stream_test_add(t, "head", c.head, priority_interactive)
			queue_fail("head", "refused")
			before := stream_test_row(t, db, "head")
			if before.Attempts != 1 || before.NextRetry <= now() {
				t.Fatalf("CONTROL: the head has %d attempts, due in %d s; want one and its backoff", before.Attempts, before.NextRetry-now())
			}
			c.end(t, db)
			if head := stream_test_row(t, db, "head"); head.NextRetry != before.NextRetry {
				t.Errorf("THE POINT: once the row ahead was %s the head waiting out its own failure is due in %d s, not %d", c.name, head.NextRetry-now(), before.NextRetry-now())
			}
		})
	}
}

// TestStreamSendPeerJoinsTheLine: mochi.message.send.peer queued its message
// at once, ahead of a message of its stream still waiting in send_later's line
// to be queued, so the one sent second was delivered first. It joins the line,
// and returns once it is queued.
func TestStreamSendPeerJoinsTheLine(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_route(stream_test_peer)
	stream_test_stub_sends(t)
	key, waiting := stream_test_line(t)
	first := message(stream_test_sender, stream_test_recipient, "games", "new")
	first.ID = "first"
	first.send_later()
	pinned := message(stream_test_sender, stream_test_recipient, "games", "move")
	pinned.ID = "pinned"
	result := make(chan error, 1)
	go func() { result <- pinned.send_peer(stream_test_peer) }()
	deadline := time.Now().Add(5 * time.Second)
	for waiting() < 2 && db.integer("select count(*) from queue where id='pinned'") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the pinned message was neither queued nor put in the line")
		}
		time.Sleep(time.Millisecond)
	}
	go message_line_run(key)
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("the pinned send failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the pinned send did not return")
	}
	if db.integer("select count(*) from queue where id='pinned'") == 0 {
		t.Error("THE POINT: the pinned send reported its message queued before it was")
	}
	stream_test_queued(t, db, "first", "pinned")
	if stream_test_place(db, "pinned") < stream_test_place(db, "first") {
		t.Error("THE POINT: a message sent to a peer took a place ahead of the message of its stream sent before it, still in its line")
	}
}

// TestStreamPinnedFanoutJoinsTheLine: a broadcast's recipient pinned to a peer
// was queued at once, ahead of a message of its stream still waiting in
// send_later's line. It joins the line.
func TestStreamPinnedFanoutJoinsTheLine(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_route(stream_test_peer)
	stream_test_stub_sends(t)
	key, _ := stream_test_line(t)
	first := message(stream_test_sender, stream_test_recipient, "games", "new")
	first.ID = "first"
	first.send_later()
	pinned := message(stream_test_sender, stream_test_recipient, "games", "post")
	pinned.ID = "pinned"
	pinned.target = stream_test_peer
	messages_fanout([]*Message{pinned}, cbor_encode(map[string]any{}))
	go message_line_run(key)
	stream_test_queued(t, db, "first", "pinned")
	if stream_test_place(db, "pinned") < stream_test_place(db, "first") {
		t.Error("THE POINT: a pinned fan-out row took a place ahead of the message of its stream sent before it, still in its line")
	}
}

// TestStreamLineWakesWhatItQueues: a fan-out row that joined its stream's line
// was queued there with nothing woken: no wake-up for the Senders and no
// Sender opened for its peer, so it waited for the next tick, and for the queue
// manager to open one. The line wakes the queue and opens the peer's Sender.
func TestStreamLineWakesWhatItQueues(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_route(stream_test_peer)
	opened := stream_test_stub_sends(t)
	key, _ := stream_test_line(t)
	joined := message(stream_test_sender, stream_test_recipient, "games", "post")
	joined.ID = "joined"
	messages_fanout([]*Message{joined}, cbor_encode(map[string]any{}))
	select {
	case <-queue_wake_ch:
	default:
	}
	select {
	case peer := <-opened:
		t.Fatalf("CONTROL: the fan-out opened %q for a row it left to the line", peer)
	default:
	}
	go message_line_run(key)
	stream_test_queued(t, db, "joined")
	select {
	case peer := <-opened:
		if peer != stream_test_peer {
			t.Errorf("the line opened a Sender for %q, want %q", peer, stream_test_peer)
		}
	case <-time.After(2 * time.Second):
		t.Error("THE POINT: no Sender was opened for the peer of the row the line queued")
	}
	select {
	case <-queue_wake_ch:
	case <-time.After(2 * time.Second):
		t.Error("THE POINT: the queue was not woken for the row the line queued")
	}
}

// TestStreamSendInALineIsQueuedWhenItReturns: an action's send is queued
// before it returns, so the message is held once the request ends. One that
// joined its stream's line returned at once, with the message held only in
// memory: lost with the process, or dropped by the line after
// message_send_patience, the action told it had gone. It returns once the
// message is queued; when the line does not reach it in time, an error, with
// the message taken out of the line for the caller's send_later.
func TestStreamSendInALineIsQueuedWhenItReturns(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_route(stream_test_peer)
	stream_test_stub_sends(t)
	key, _ := stream_test_line(t)
	first := message(stream_test_sender, stream_test_recipient, "games", "new")
	first.ID = "first"
	first.send_later()

	late := message(stream_test_sender, stream_test_recipient, "games", "move")
	late.ID = "late"
	err := late.send(200 * time.Millisecond)
	if err == nil && db.integer("select count(*) from queue where id='late'") == 0 {
		t.Error("THE POINT: send reported its message queued while it waited in its stream's line")
	}
	if err != nil {
		message_lines_lock.Lock()
		for _, w := range message_lines[key] {
			if w.message.ID == "late" {
				t.Error("THE POINT: the message send gave up on is still in its line, for the caller's send_later to queue a second time")
			}
		}
		message_lines_lock.Unlock()
	}

	moving := message(stream_test_sender, stream_test_recipient, "games", "move")
	moving.ID = "moving"
	result := make(chan error, 1)
	go func() { result <- moving.send(5 * time.Second) }()
	deadline := time.Now().Add(5 * time.Second)
	for {
		message_lines_lock.Lock()
		joined := slices.ContainsFunc(message_lines[key], func(w *message_waiting) bool { return w.message.ID == "moving" })
		message_lines_lock.Unlock()
		if joined || db.integer("select count(*) from queue where id='moving'") == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the message was neither queued nor put in the line")
		}
		time.Sleep(time.Millisecond)
	}
	go message_line_run(key)
	select {
	case err := <-result:
		if err != nil {
			t.Errorf("THE POINT: with its line moving, send failed: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("send did not return")
	}
	if db.integer("select count(*) from queue where id='moving'") == 0 {
		t.Error("THE POINT: send returned before its message was queued")
	}
	stream_test_queued(t, db, "first", "moving")
	if stream_test_place(db, "moving") < stream_test_place(db, "first") {
		t.Error("a send that joined its line took a place ahead of the message before it")
	}
}

// TestStreamCleanupAdvancesEachStreamOnce: the hourly cleanup let go the row
// behind each aged row with a write of its own, a thousand to a page, though
// the aged rows of one stream all lead to the same next row: a week's backlog
// aging out together after downtime cost a write transaction a row. Each
// stream is advanced once, from its earliest aged row, which still lets go a
// younger row at a place among the aged ones - a copy keeps its message's
// place - and not the row held behind that one.
func TestStreamCleanupAdvancesEachStreamOnce(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	insert := func(id string, sequence int, created int64) {
		t.Helper()
		db.exec("insert into queue (id, type, target, from_entity, to_entity, service, event, next_retry, created, priority, sequence) values (?, 'direct', ?, ?, ?, 'games', 'move', ?, ?, ?, ?)",
			id, stream_test_peer, stream_test_sender, stream_test_recipient, now(), created, priority_interactive, sequence)
	}
	for i := range 20 {
		insert(fmt.Sprintf("aged-%02d", i), 10*(i+1), now()-queue_age_maximum-10)
	}
	insert("young", 15, now())
	insert("held", 1000, now())
	stream_test_held(t, db, "young")
	stream_test_held(t, db, "held")
	advances := stream_test_statements(t, db, queue_advance_query)
	queue_cleanup()
	if n := db.integer("select count(*) from queue where id like 'aged-%'"); n != 0 {
		t.Fatalf("CONTROL: %d aged rows are left", n)
	}
	if young := stream_test_row(t, db, "young"); young.NextRetry > now() {
		t.Errorf("THE POINT: the young row at a place among the aged ones is still put off for %d s", young.NextRetry-now())
	}
	if held := stream_test_row(t, db, "held"); held.NextRetry <= now() {
		t.Error("the row held behind the young one was let go")
	}
	if n := advances(); n != 1 {
		t.Errorf("THE POINT: the cleanup of one stream's aged rows ran %d advances, want 1", n)
	}
}

// TestStreamIdenticalMerged: a message the same as the newest still waiting in
// its stream is merged into it, so a recipient that has gone away is owed one
// row however often an app answers it alike; a message sent between two the
// same keeps all three in their order, and a row being sent, or one carrying
// data, takes no merge.
func TestStreamIdenticalMerged(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	send := func(id string, content string, data []byte, expires int64) {
		t.Helper()
		m := &Message{ID: id, From: stream_test_sender, To: stream_test_recipient, Service: "repositories", Event: "unsubscribe", data: data, expires: expires}
		if err := queue_add_routes(time.Second, m, []byte(content), []queue_route{{id: id, target: stream_test_peer}}); err != nil {
			t.Fatalf("queueing %q: %v", id, err)
		}
	}
	rows := func() int {
		return db.integer("select count(*) from queue where from_entity=? and to_entity=?", stream_test_sender, stream_test_recipient)
	}
	send("one", "{}", nil, now()+100)
	send("two", "{}", nil, now()+500)
	send("three", "{}", nil, now()+200)
	if n := rows(); n != 1 {
		t.Errorf("THE POINT: three of the same message left %d rows; want 1", n)
	}
	if expires := db.integer64("select expires from queue where id='one'"); expires < now()+400 {
		t.Errorf("the merged row expires at %d; want the later expiry", expires)
	}
	send("like", "like", nil, 0)
	send("unlike", "unlike", nil, 0)
	send("again", "like", nil, 0)
	if n := db.integer("select count(*) from queue where id in ('like', 'unlike', 'again')"); n != 3 {
		t.Errorf("THE POINT: a message the same as one sent before another was merged past it: %d rows of 3", n)
	}
	send("data", "again", []byte("x"), 0)
	send("data2", "again", []byte("x"), 0)
	if n := db.integer("select count(*) from queue where id in ('data', 'data2')"); n != 2 {
		t.Errorf("messages carrying data were merged: %d rows of 2", n)
	}
	send("sent", "{}", nil, 0)
	db.exec("update queue set status='sending' where id='sent'")
	send("after", "{}", nil, 0)
	if n := db.integer("select count(*) from queue where id in ('sent', 'after')"); n != 2 {
		t.Errorf("THE POINT: a message was merged into a row being sent: %d rows of 2", n)
	}
}
