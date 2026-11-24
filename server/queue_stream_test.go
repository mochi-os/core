// Mochi server: per-stream delivery order tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"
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
			if err := db.scans(&stepped, queue_heads_query, now(), now()); err != nil {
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
		if err := queue_add_routes(time.Second, m, []byte("move"), []queue_route{{id: id, target: stream_test_peer}, {id: queue_sibling(id, stream_test_other), target: stream_test_other}}); err != nil {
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
	if message_self_loop_dispatch(&Message{ID: "direct", To: recipient, Service: "streamapp", Event: "arrive", target: net_id}, nil) {
		t.Error("THE POINT: the message went to its worker ahead of the row of its stream still queued")
	}
	db_open("db/queue.db").exec("update queue set attempts=? where id='queued'", queue_order_attempts)
	if !message_self_loop_dispatch(&Message{ID: "direct-2", To: recipient, Service: "streamapp", Event: "arrive", target: net_id}, nil) {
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
		if err := db.scans(&rows, queue_heads_query, now(), now()); err != nil {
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

// TestStreamCheckSeeksTheStreamIndex: the check runs for every row a claim or a
// pass reads, on a queue that has held rows by the million, so it must seek the
// stream's earlier rows, not read the table.
func TestStreamCheckSeeksTheStreamIndex(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	for _, c := range []struct {
		query  string
		values []any
	}{
		{"select 1 from queue where id=? and " + queue_earlier, []any{"x", now()}},
		{"select " + queue_until + " from queue where id=?", []any{now(), now(), "x"}},
	} {
		plan, err := db.rows("explain query plan "+c.query, c.values...)
		if err != nil {
			t.Fatal(err)
		}
		seeks := false
		for _, row := range plan {
			detail, _ := row["detail"].(string)
			if strings.HasPrefix(detail, "SCAN") {
				t.Errorf("THE POINT: the check reads a table whole: %q", detail)
			}
			if strings.Contains(detail, "queue_stream") {
				seeks = true
			}
		}
		if !seeks {
			t.Errorf("THE POINT: the check does not seek queue_stream: %v", plan)
		}
	}
}

// TestQueueSchemaCarriesSequence: db_create lays queue.sequence and the stream
// index for a new install, and db_upgrade_41 adds them to an existing queue,
// whose rows keep their data and take place 0, which holds none of them behind
// another.
func TestQueueSchemaCarriesSequence(t *testing.T) {
	test_bare_directory(t)
	db_create("queue")
	fresh := db_open("db/queue.db")
	if !versioning_column(fresh, "queue", "sequence") || !queue_test_index(fresh, "queue_stream") {
		t.Error("THE POINT: db_create does not lay queue.sequence and its index")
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
}

// queue_test_index reports whether db holds the named index.
func queue_test_index(db *DB, name string) bool {
	found, _ := db.exists("select 1 from sqlite_master where type='index' and name=?", name)
	return found
}
