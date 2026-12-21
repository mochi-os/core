// Mochi server: a subscriber's broadcast state is keyed on the entity that
// sends each stream as well as the peer it comes from.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// broadcast_entity_receiver registers an app whose one event records what it
// was sent, and returns the receiving user and the record.
func broadcast_entity_receiver(t *testing.T, service string) (*User, *[]string) {
	t.Helper()
	setup_replication_test(t)
	setup_users_test_schema()
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	t.Cleanup(broadcast_bounds_reset)
	broadcast_bounds_reset()
	var lock sync.Mutex
	applied := []string{}
	test_service(t, service, "message", func(e *Event) {
		lock.Lock()
		defer lock.Unlock()
		applied = append(applied, e.from+"#"+i64toa(event_int64(e.content[broadcast_content_sequence])))
	})
	user := &User{UID: "u-" + service}
	test_account(user.UID)
	return user, &applied
}

// broadcast_entity_deliver hands the receive wrapper one sequenced event of
// the stream from sends under key from peer.
func broadcast_entity_deliver(t *testing.T, user *User, service, peer, from, key string, sequence int64) {
	t.Helper()
	e := &Event{id: event_id(), from: from, to: "receiver", user: user, service: service, event: "message", peer: peer,
		content: map[string]any{broadcast_content_key: key, broadcast_content_sequence: sequence}}
	if err := e.route(); err != nil {
		t.Fatalf("route %s#%d: %v", from, sequence, err)
	}
}

// TestBroadcastStreamsKeyedOnTheirSender is the defect: every member of a chat
// sends its own stream under the chat's key, each numbered from 1 in its own
// database. Two members on one server - this receiver's own server included,
// since a local delivery carries this server's peer - landed on one watermark,
// and whichever had sent fewer events was dropped as a duplicate, messages,
// edits and roster changes alike, with no gap ever seen.
func TestBroadcastStreamsKeyedOnTheirSender(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "keyedchat")
	a := app_by_id("keyedchat")
	for _, step := range []struct {
		from     string
		sequence int64
	}{{"member-a", 1}, {"member-b", 1}, {"member-a", 2}, {"member-b", 2}, {"member-b", 3}} {
		broadcast_entity_deliver(t, user, "keyedchat", "shared-peer", step.from, "chat-1", step.sequence)
	}
	want := "member-a#1 member-b#1 member-a#2 member-b#2 member-b#3"
	if got := strings.Join(*applied, " "); got != want {
		t.Errorf("THE POINT: applied %q, want every member's every event: %q", got, want)
	}
	db := db_app_system(user, a)
	defer db.close()
	if last := broadcast_received_get(db, "shared-peer", "member-a", "chat-1"); last != 2 {
		t.Errorf("member-a's watermark is %d, want 2", last)
	}
	if last := broadcast_received_get(db, "shared-peer", "member-b", "chat-1"); last != 3 {
		t.Errorf("member-b's watermark is %d, want 3", last)
	}
}

// TestBroadcastWrapperRefusesAnOverlongKey is #67: the receive wrapper keeps a
// position under the key of every stream it is sent, so an event whose key is
// over broadcast_key_maximum is refused before its handler or any position.
func TestBroadcastWrapperRefusesAnOverlongKey(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "longkeys")
	long := strings.Repeat("k", broadcast_key_maximum+1)
	e := &Event{id: event_id(), from: "sender", to: "receiver", user: user, service: "longkeys", event: "message", peer: "peer-x",
		content: map[string]any{broadcast_content_key: long, broadcast_content_sequence: int64(1)}}
	if err := e.route(); err == nil {
		t.Error("THE POINT: an event with an over-long broadcast key was taken")
	}
	db := db_app_system(user, app_by_id("longkeys"))
	defer db.close()
	if len(*applied) != 0 || db.integer("select count(*) from received") != 0 {
		t.Errorf("an event with an over-long key ran (%v) or left a position", *applied)
	}
	broadcast_entity_deliver(t, user, "longkeys", "peer-x", "sender", long[:broadcast_key_maximum], 1)
	if len(*applied) != 1 || broadcast_received_get(db, "peer-x", "sender", long[:broadcast_key_maximum]) != 1 {
		t.Errorf("an event with a key at the bound was not applied: %v", *applied)
	}
}

// TestBroadcastCoTenantCannotMoveAnotherStream: an entity on the same server
// as a stream's owner, sending an event under the owner's key at the owner's
// next sequence, advances only its own stream. The owner's own event at that
// sequence still applies.
func TestBroadcastCoTenantCannotMoveAnotherStream(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "tenantfeeds")
	broadcast_entity_deliver(t, user, "tenantfeeds", "owner-peer", "feed-1", "feed-1", 1)
	broadcast_entity_deliver(t, user, "tenantfeeds", "owner-peer", "tenant", "feed-1", 1)
	broadcast_entity_deliver(t, user, "tenantfeeds", "owner-peer", "feed-1", "feed-1", 2)
	if got := strings.Join(*applied, " "); got != "feed-1#1 tenant#1 feed-1#2" {
		t.Errorf("THE POINT: a co-tenant's event under the owner's key moved the owner's stream: applied %q", got)
	}
}

// TestBroadcastFreshStreamBuffersBeforeItsFirst: a subscriber whose first
// event failed and whose second arrived meanwhile kept the second as its
// anchor, and the retry of the first was then a duplicate, dropped unseen. A
// stream with no watermark now buffers anything past 1, and the first, when it
// comes, applies with the rest drained behind it.
func TestBroadcastFreshStreamBuffersBeforeItsFirst(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "freshfeeds")
	// The resync the gap asks for is already in flight, so the request
	// goroutine returns at once rather than queueing after the test.
	broadcast_resync_throttle(user.UID, "freshfeeds", "origin", "feed-2", "feed-2")
	broadcast_entity_deliver(t, user, "freshfeeds", "origin", "feed-2", "feed-2", 2)
	if len(*applied) != 0 {
		t.Fatalf("THE POINT: a fresh stream's second event applied before its first: %v", *applied)
	}
	broadcast_entity_deliver(t, user, "freshfeeds", "origin", "feed-2", "feed-2", 1)
	if got := strings.Join(*applied, " "); got != "feed-2#1 feed-2#2" {
		t.Errorf("applied %q, want the first then the buffered second", got)
	}
}

// TestBroadcastAcknowledgesTheDrainedWatermark: an event that lets the drain
// apply what was buffered behind it is acknowledged at the watermark the drain
// left, not at its own sequence. Acknowledging less kept rows in the origin's
// log past its trim that this subscriber no longer needed.
func TestBroadcastAcknowledgesTheDrainedWatermark(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "ackfeeds")
	broadcast_entity_deliver(t, user, "ackfeeds", "origin", "feed-3", "feed-3", 1)
	// Armed after the first event's advance, which clears it, so the gaps
	// below find a resync in flight and queue nothing after the test.
	broadcast_resync_throttle(user.UID, "ackfeeds", "origin", "feed-3", "feed-3")
	for _, sequence := range []int64{3, 4} {
		broadcast_entity_deliver(t, user, "ackfeeds", "origin", "feed-3", "feed-3", sequence)
	}
	broadcast_entity_deliver(t, user, "ackfeeds", "origin", "feed-3", "feed-3", 2)
	if got := strings.Join(*applied, " "); got != "feed-3#1 feed-3#2 feed-3#3 feed-3#4" {
		t.Fatalf("applied %q", got)
	}
	broadcast_acknowledge_lock.Lock()
	defer broadcast_acknowledge_lock.Unlock()
	pending := broadcast_acknowledge_pending_map[broadcast_stream_tag(user.UID, "ackfeeds", "origin", "feed-3", "feed-3")+"|receiver"]
	if pending == nil {
		t.Fatal("no acknowledgement pending")
	}
	if pending.sequence != 4 {
		t.Errorf("THE POINT: acknowledged %d, want the drained watermark 4", pending.sequence)
	}
}

// TestBroadcastGapAsksTheThrottleAsItIsSeen: a gap's resync request asked the
// throttle on the goroutine the gap started, whenever that ran. Run after the
// drain's advance had cleared the flag a test armed to hold it off, it went
// out after its jitter, up to five seconds on, opening the user's databases
// in whichever test came next as they were closed and removed: "upgrade to
// version 5 failed: sql: database is closed" and a directory left not empty.
// The throttle is asked before the gap's route returns, so a gap it holds off
// starts nothing.
func TestBroadcastGapAsksTheThrottleAsItIsSeen(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "gapfeeds")
	broadcast_entity_deliver(t, user, "gapfeeds", "origin", "feed-5", "feed-5", 1)
	broadcast_resync_throttle(user.UID, "gapfeeds", "origin", "feed-5", "feed-5")

	// Held, so a route that asks the throttle cannot return until it is let go.
	broadcast_resync_lock.Lock()
	held := true
	defer func() {
		if held {
			broadcast_resync_lock.Unlock()
		}
	}()
	routed := make(chan struct{})
	var failure error
	go func() {
		defer close(routed)
		e := &Event{id: event_id(), from: "feed-5", to: "receiver", user: user, service: "gapfeeds", event: "message", peer: "origin",
			content: map[string]any{broadcast_content_key: "feed-5", broadcast_content_sequence: int64(3)}}
		failure = e.route()
	}()
	select {
	case <-routed:
		t.Error("THE POINT: the gap's route returned without asking the throttle, leaving it to a goroutine that asks whenever it runs")
	case <-time.After(200 * time.Millisecond):
	}
	broadcast_resync_lock.Unlock()
	held = false
	select {
	case <-routed:
		if failure != nil {
			t.Fatalf("route of the gap: %v", failure)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the gap's route did not return once the throttle could answer")
	}
	if got := strings.Join(*applied, " "); got != "feed-5#1" {
		t.Errorf("CONTROL: applied %q, want the event past the gap held", got)
	}
}

// TestBroadcastAcknowledgeResetWaitsForAFlush: a flush whose timer fired as its
// test ran past the coalesce window took its entry before the test's reset
// cleared the map, and went on opening the user's databases while they were
// closed and removed. The reset waits for a flush that has taken its entry.
func TestBroadcastAcknowledgeResetWaitsForAFlush(t *testing.T) {
	user, _ := broadcast_entity_receiver(t, "flushfeeds")
	tag := broadcast_stream_tag(user.UID, "flushfeeds", "origin", "feed-6", "feed-6") + "|receiver"

	// Held, so the flush, once its entry is taken, stops short of its databases.
	apps_lock.Lock()
	held := true
	defer func() {
		if held {
			apps_lock.Unlock()
		}
	}()
	broadcast_acknowledge_enqueue(user.UID, "flushfeeds", "receiver", "feed-6", "feed-6", "origin", 1)
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(time.Millisecond) {
		broadcast_acknowledge_lock.Lock()
		_, waiting := broadcast_acknowledge_pending_map[tag]
		broadcast_acknowledge_lock.Unlock()
		if !waiting {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the flush's timer did not take its entry")
		}
	}
	reset := make(chan struct{})
	go func() {
		broadcast_acknowledge_reset_for_test()
		close(reset)
	}()
	select {
	case <-reset:
		t.Error("THE POINT: the reset returned while a flush that had taken its entry was still running")
	case <-time.After(200 * time.Millisecond):
	}
	apps_lock.Unlock()
	held = false
	select {
	case <-reset:
	case <-time.After(10 * time.Second):
		t.Fatal("the reset did not return once the flush could end")
	}
}

// TestBroadcastGapSendGuarded: a peer's gap starts the resync send's
// goroutine, so the send runs inside a guard and a panic in it cannot end the
// server.
func TestBroadcastGapSendGuarded(t *testing.T) {
	text, err := os.ReadFile("broadcast.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(text), "func broadcast_request_resync(")
	if !strings.Contains(body, "broadcast_resync_sending.Go(func() {\n\t\tguard(\"broadcast resync\", nil, func() {\n\t\t\tbroadcast_resync_send(") {
		t.Errorf("THE POINT: the resync send's goroutine runs unguarded:\n%s", body)
	}
}

// TestBroadcastGapSendEndsWithItsTest: a gap delivered with no resync held in
// flight sent its request on a goroutine nothing waited for, after a jitter of
// up to five seconds, by when the test that delivered it had ended: the send
// read and queued in the databases of whichever test came next, or in a
// directory being removed. A gap's send is counted until it ends
// (broadcast_resync_sending), the tests' sends wait no jitter (TestMain), and
// the cleanup every test's data directory has waits for the sends counted
// (test_bare_directory).
func TestBroadcastGapSendEndsWithItsTest(t *testing.T) {
	if broadcast_resync_jitter_maximum != 0 {
		t.Errorf("THE POINT (at once): a gap's send waits a jitter of up to %v in the tests, which each test's cleanup would wait out", broadcast_resync_jitter_maximum)
	}

	// A send counted, as a gap's is, that ends a while after the test's body.
	var ended atomic.Bool
	t.Run("directory", func(t *testing.T) {
		test_bare_directory(t)
		broadcast_resync_sending.Go(func() {
			time.Sleep(300 * time.Millisecond)
			ended.Store(true)
		})
	})
	if !ended.Load() {
		t.Error("THE POINT (waited): a test's data directory went while a resync send was still on its way out")
	}

	user, _ := broadcast_entity_receiver(t, "sendfeeds")
	db := db_app_system(user, app_by_id("sendfeeds"))
	defer db.close()
	// The throttle is held, so the gap's route stops as it asks it, past its
	// last use of the apps. With the apps then held too, the send the route
	// starts once the throttle answers stops short of its databases.
	broadcast_resync_lock.Lock()
	throttled, locked := true, false
	defer func() {
		if throttled {
			broadcast_resync_lock.Unlock()
		}
		if locked {
			apps_lock.Unlock()
		}
	}()
	routed := make(chan error, 1)
	go func() {
		e := &Event{id: event_id(), from: "feed-7", to: "receiver", user: user, service: "sendfeeds", event: "message", peer: "origin",
			content: map[string]any{broadcast_content_key: "feed-7", broadcast_content_sequence: int64(2)}}
		routed <- e.route()
	}()
	for deadline := time.Now().Add(10 * time.Second); db.integer("select count(*) from pending where peer='origin' and source='feed-7' and key='feed-7'") == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("CONTROL: the event past the gap was not held")
		}
	}
	apps_lock.Lock()
	locked = true
	broadcast_resync_lock.Unlock()
	throttled = false
	select {
	case err := <-routed:
		if err != nil {
			t.Fatalf("route of the gap: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the gap's route did not return once the throttle could answer")
	}
	settled := make(chan struct{})
	go func() {
		broadcast_resync_sending.Wait()
		close(settled)
	}()
	select {
	case <-settled:
		t.Error("THE POINT (counted): nothing counts a gap's resync send while it is on its way out")
	case <-time.After(200 * time.Millisecond):
	}
	apps_lock.Unlock()
	locked = false
	select {
	case <-settled:
	case <-time.After(10 * time.Second):
		t.Fatal("the send did not end once it could reach its databases")
	}
	if n := db_open("db/queue.db").integer("select count(*) from queue where event='broadcast/resync' and to_entity='feed-7'"); n != 1 {
		t.Errorf("CONTROL: %d resync requests queued by the time the send ended, want 1", n)
	}
}

// TestBroadcastReceivedInboundTakesTheSharedPosition: a receiver that held one
// position for a key before streams were told apart by their sender carries it
// to the key's own entity. Another sender of the key, seen for the first time,
// starts from it, but never past the event in hand: a member whose own stream
// was behind the shared position resumes where it is.
func TestBroadcastReceivedInboundTakesTheSharedPosition(t *testing.T) {
	setup_replication_test(t)
	db := test_system_database("db/inbound.db")
	defer db.close()
	db.exec("insert into received (sender, entity, key, last) values ('peer', 'chat-9', 'chat-9', 10)")

	if last := broadcast_received_inbound(db, "peer", "ahead", "chat-9", 11); last != 10 {
		t.Errorf("a sender at the shared position starts from %d, want 10", last)
	}
	if last := broadcast_received_inbound(db, "peer", "behind", "chat-9", 4); last != 3 {
		t.Errorf("a sender behind the shared position starts from %d, want 3, so its next event applies", last)
	}
	if last := broadcast_received_get(db, "peer", "behind", "chat-9"); last != 3 {
		t.Errorf("the position taken was not written: %d", last)
	}
	// Taken once: the stream's own row decides from then on.
	if last := broadcast_received_inbound(db, "peer", "behind", "chat-9", 9); last != 3 {
		t.Errorf("a second event re-took the shared position: %d, want the stream's own 3", last)
	}
	// A key with no shared position, or the key's own stream, starts at 0.
	if last := broadcast_received_inbound(db, "peer", "new", "feed-1", 5); last != 0 {
		t.Errorf("a fresh stream starts from %d, want 0", last)
	}
	if last := broadcast_received_inbound(db, "other-peer", "ahead", "chat-9", 5); last != 0 {
		t.Errorf("another peer's sender took this peer's shared position: %d", last)
	}

	// What the stream held from before, at or below the position taken, goes
	// with the taking: the drain never reaches it, and it counted against
	// the peer's share of the buffer for good.
	for _, sequence := range []int64{4, 12} {
		broadcast_pending_insert(db, "peer", "chat-9", sequence, "legacy", "me", "s", "e", "", "", "", []byte{1, 2, 3})
	}
	if last := broadcast_received_inbound(db, "peer", "legacy", "chat-9", 13); last != 10 {
		t.Fatalf("the legacy sender starts from %d, want 10", last)
	}
	if n := broadcast_pending_count(db, "peer", "legacy", "chat-9"); n != 1 {
		t.Errorf("THE POINT: %d rows held for the stream, want only 12, above the position taken", n)
	}
	if held, _ := broadcast_pending_bytes(db, "peer"); held != 3 {
		t.Errorf("the peer is charged %d bytes, want the 3 still held", held)
	}
}

// TestSystemUpgrade3CarriesBroadcastState: the step moves an app.db laid
// before it to the new keys without losing a position, a buffered row, or a
// subscriber's access, and counts what pending holds.
func TestSystemUpgrade3CarriesBroadcastState(t *testing.T) {
	test_data_directory(t)
	db := db_open("db/legacy.db")
	for _, step := range db_system_steps[:2] {
		if err := step(db); err != nil {
			t.Fatal(err)
		}
	}
	db.exec("pragma user_version=2")
	db.exec("insert into received (sender, key, last, seen) values ('peer', 'feed-1', 7, 100), ('', 'feed-1', 0, 200)")
	db.exec("insert into pending (peer, key, sequence, source, target, service, event, content, received) values ('peer', 'chat-1', 5, 'member-a', 'me', 's', 'e', x'0102', 1), ('peer', 'chat-1', 6, 'member-a', 'me', 's', 'e', x'03', 1)")
	db.exec("insert into subscribed (key, peer, subscriber, updated) values ('feed-1', 'self', '', 5), ('feed-1', 'self', 'reader', 5)")

	db_upgrade_file(db, "db/legacy.db", db_system_steps[:3])
	if version := db.integer("pragma user_version"); version != 3 {
		t.Fatalf("the file is at version %d, want 3", version)
	}
	if last := broadcast_received_get(db, "peer", "feed-1", "feed-1"); last != 7 {
		t.Errorf("the feed's position was not carried to its own entity: %d", last)
	}
	if seen := broadcast_seen_get(db, "feed-1"); seen != 200 {
		t.Errorf("seen after the step: %d, want the touch row's 200", seen)
	}
	if n := broadcast_pending_count(db, "peer", "member-a", "chat-1"); n != 2 {
		t.Errorf("%d buffered rows carried to their sender's stream, want 2", n)
	}
	// Another sender's row at the same sequence is now its own row.
	if !broadcast_pending_insert(db, "peer", "chat-1", 5, "member-b", "me", "s", "e", "", "", "", []byte{9}) || broadcast_pending_count(db, "peer", "member-b", "chat-1") != 1 {
		t.Error("THE POINT: a second sender's event at a sequence the first holds was not buffered")
	}
	if held, _ := broadcast_pending_bytes(db, "peer"); held != 4 {
		t.Errorf("buffered counts %d bytes for the peer, want 4", held)
	}
	if !broadcast_subscribed_allowed(db, "feed-1", "self", "reader") || broadcast_subscribed_since(db, "feed-1", "self", "reader") != 0 {
		t.Error("a subscriber recorded before the step lost access, or gained a start")
	}
	// Run again, as a start cut short runs it: nothing changes.
	if err := system_upgrade_3(db); err != nil {
		t.Errorf("the step run again: %v", err)
	}
	if last := broadcast_received_get(db, "peer", "feed-1", "feed-1"); last != 7 {
		t.Errorf("the step run again moved the position: %d", last)
	}
}

// TestSystemUpgrade5ForgetsUnknownStarts: a subscriber recorded before starts
// were kept, given 0 by system_upgrade_3, which is the stream's beginning, is
// marked as starting where its first event puts it. One whose start was kept
// keeps it, and the marker row is left.
func TestSystemUpgrade5ForgetsUnknownStarts(t *testing.T) {
	test_data_directory(t)
	db := db_open("db/starts.db")
	db_upgrade_file(db, "db/starts.db", db_system_steps[:4])
	db.exec("insert into subscribed (key, peer, subscriber, updated, since) values ('chat', 'self', '', 5, 0), ('chat', 'self', 'veteran', 5, 0), ('chat', 'self', 'joiner', 5, 3)")
	db.versioned.Store(false)

	db_upgrade_file(db, "db/starts.db", db_system_steps)
	if version := db.integer("pragma user_version"); version != len(db_system_steps) {
		t.Fatalf("the file is at version %d, want %d", version, len(db_system_steps))
	}
	if since := broadcast_subscribed_since(db, "chat", "self", "veteran"); since != -1 {
		t.Errorf("THE POINT: a subscriber from before starts were kept starts at %d, want -1, not known", since)
	}
	if since := broadcast_subscribed_since(db, "chat", "self", "joiner"); since != 3 {
		t.Errorf("a kept start became %d, want 3", since)
	}
	if since := db.integer64("select since from subscribed where subscriber=''"); since != 0 {
		t.Errorf("the marker row's start became %d", since)
	}
	if !broadcast_subscribed_allowed(db, "chat", "self", "veteran") {
		t.Error("the step took a subscriber's access")
	}
}

// TestSystemUpgrade6MarksStreamsSentBefore is #66: a stream sent before its
// first log row wrote its marker, only to empty lists, has none, and the gate
// now refuses a stream without one. The step marks every stream the file has
// sent, so a joiner recorded on one is admitted and a stranger is not.
func TestSystemUpgrade6MarksStreamsSentBefore(t *testing.T) {
	test_data_directory(t)
	db := db_open("db/marks.db")
	db_upgrade_file(db, "db/marks.db", db_system_steps[:5])
	db.exec("insert into sequence (key, peer, last) values ('trimmed', 'self', 9), ('project', 'self', 2)")
	db.exec("insert into log (key, peer, sequence, event, data, created) values ('project', 'self', 1, 'e', '{}', 1), ('project', 'self', 2, 'e', '{}', 1)")
	db.exec("insert into subscribed (key, peer, subscriber, updated, since) values ('project', 'self', 'joiner', 5, 2), ('trimmed', 'self', 'joiner', 5, 9)")
	db.versioned.Store(false)

	db_upgrade_file(db, "db/marks.db", db_system_steps)
	if version := db.integer("pragma user_version"); version != len(db_system_steps) {
		t.Fatalf("the file is at version %d, want %d", version, len(db_system_steps))
	}
	for _, key := range []string{"project", "trimmed"} {
		if !broadcast_subscribed_allowed(db, key, "self", "joiner") {
			t.Errorf("THE POINT: a joiner of %q, sent before the step, was refused: the stream was not marked", key)
		}
		if broadcast_subscribed_allowed(db, key, "self", "stranger") {
			t.Errorf("a stranger was admitted to %q", key)
		}
	}
	if err := system_upgrade_6(db); err != nil {
		t.Errorf("the step run again: %v", err)
	}
	if n := db.integer("select count(*) from subscribed where subscriber=''"); n != 2 {
		t.Errorf("%d markers after the step ran twice, want 2", n)
	}
}

// TestBroadcastAdvanceTakesTheSendersEntity: mochi.broadcast.advance moves the
// stream of the entity named, the key's own when none is: a re-adding chat
// member's claimed position moves that member's stream and no other.
func TestBroadcastAdvanceTakesTheSendersEntity(t *testing.T) {
	setup_replication_test(t)
	user := &User{UID: "u-advance"}
	a := &App{id: "advanceapp"}
	thread := &sl.Thread{}
	thread.SetLocal("user", user)
	thread.SetLocal("app", a)
	adder := test_entity_id('d')
	builtin := sl.NewBuiltin("mochi.broadcast.advance", api_broadcast_advance)
	if _, err := api_broadcast_advance(thread, builtin, sl.Tuple{sl.String("peer"), sl.String("chat-5"), sl.MakeInt(1000000), sl.String(adder)}, nil); err != nil {
		t.Fatalf("advance: %v", err)
	}
	if _, err := api_broadcast_advance(thread, builtin, sl.Tuple{sl.String("peer"), sl.String("feed-5"), sl.MakeInt(3)}, nil); err != nil {
		t.Fatalf("advance with no entity: %v", err)
	}
	db := db_app_system(user, a)
	defer db.close()
	if last := broadcast_received_get(db, "peer", adder, "chat-5"); last != 1000000 {
		t.Errorf("the adder's stream is at %d, want 1000000", last)
	}
	if n := db.integer("select count(*) from received where key='chat-5' and entity<>?", adder); n != 0 {
		t.Errorf("THE POINT: the adder's claim moved %d other stream(s) under the key", n)
	}
	if last := broadcast_received_get(db, "peer", "feed-5", "feed-5"); last != 3 {
		t.Errorf("an advance naming no entity moved the key's own stream to %d, want 3", last)
	}
}

// TestBroadcastHeadIsTheCallersStream: mochi.broadcast.head answers the last
// sequence the caller sent under a key, and 0 for a key it never sent on.
func TestBroadcastHeadIsTheCallersStream(t *testing.T) {
	setup_replication_test(t)
	user := &User{UID: "u-head"}
	a := &App{id: "headapp"}
	db := db_app_system(user, a)
	defer db.close()
	for range 3 {
		broadcast_append(t, db, "chat-7", net_id, "e", []byte(`{}`))
	}
	broadcast_append(t, db, "chat-7", "elsewhere", "e", []byte(`{}`))
	thread := &sl.Thread{}
	thread.SetLocal("user", user)
	thread.SetLocal("app", a)
	builtin := sl.NewBuiltin("mochi.broadcast.head", api_broadcast_head)
	for key, want := range map[string]int64{"chat-7": 3, "chat-8": 0} {
		value, err := api_broadcast_head(thread, builtin, sl.Tuple{sl.String(key)}, nil)
		if err != nil {
			t.Fatalf("head(%q): %v", key, err)
		}
		if got, _ := sl.AsInt32(value); int64(got) != want {
			t.Errorf("head(%q) = %d, want %d", key, got, want)
		}
	}
}

// TestBroadcastOffersNoSequenceAllocator: mochi.broadcast.next allocated a
// sequence with no log row behind it, a hole in the stream no replay could
// fill, and nothing called it or the two other builtins of the API before the
// log. A joiner learns a stream's head from mochi.broadcast.head, which reads.
func TestBroadcastOffersNoSequenceAllocator(t *testing.T) {
	for _, name := range []string{"next", "received", "replay"} {
		if value, _ := api_broadcast.Attr(name); value != nil {
			t.Errorf("THE POINT: mochi.broadcast.%s is still offered", name)
		}
	}
	if value, _ := api_broadcast.Attr("head"); value == nil {
		t.Error("mochi.broadcast.head is not offered")
	}
}

// TestBroadcastGapDetailNamesTheSender: the broadcast/gap an app hears names
// the stream's sender. Under one key, as a chat's, each member sends a stream
// of its own, and only the sender's entity says whose span was lost. The
// event's entity is the sender too, never the key (#70): any entity may open a
// stream under any key, and apps resync e.entity's container on a gap.
func TestBroadcastGapDetailNamesTheSender(t *testing.T) {
	create_test_apps_db(t)
	capture := log_captured(t)
	user := &User{UID: "u-gap"}
	have := &AppVersion{Version: "1.0", Errors: map[string]AppError{error_code_broadcast_gap: {Function: "error_broadcast_gap"}}}
	have.Architecture.Engine = "starlark"
	path := filepath.Join(t.TempDir(), "gap.star")
	if err := os.WriteFile(path, []byte("def error_broadcast_gap(e):\n    fail('gap from ' + e.detail['entity'] + ' on ' + e.detail['key'] + ' for ' + e.entity)\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	have.Execute = []string{path}
	a := &App{id: "app-gap", versions: map[string]*AppVersion{"1.0": have}}
	a.latest = have
	// As starlark_event_app: a test binary has neither the semaphore nor the
	// compute timeout main() sets, and without them the handler never runs.
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 4)
	}
	timeout := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = timeout })

	broadcast_gap_dispatch(user, a, "peer", "member-b", "chat-3", 4, 9)
	found := false
	for _, line := range capture.lines {
		if strings.Contains(line, "gap from member-b on chat-3 for member-b") {
			found = true
		}
	}
	if !found {
		t.Errorf("THE POINT: the gap the app heard did not name the stream's sender as its entity and in its detail: %v", capture.lines)
	}
}

// TestBroadcastFreshStreamAsksItsStart: a stream with no position asks the
// origin where it starts, after the first event it holds: an origin that
// answers no start (2.0.24 and before) replays from what it is asked after,
// and asked from 0 sent a joiner everything from before it joined. A stream
// with a position asks after it.
func TestBroadcastFreshStreamAsksItsStart(t *testing.T) {
	setup_replication_test(t)
	db := test_system_database("db/point.db")
	defer db.close()

	if after, start := broadcast_resync_point(db, "peer", "feed-1", "feed-1", 0, 8); after != 7 || !start {
		t.Errorf("THE POINT: a stream with no position asks after %d (start %v), want after 7 asking its start", after, start)
	}
	broadcast_pending_insert(db, "peer", "feed-1", 5, "feed-1", "me", "s", "e", "", "", "", []byte{1})
	if after, start := broadcast_resync_point(db, "peer", "feed-1", "feed-1", 0, 8); after != 4 || !start {
		t.Errorf("a stream holding 5 asks after %d (start %v), want 4", after, start)
	}
	db.exec("insert into received (sender, entity, key, last) values ('peer', 'feed-1', 'feed-1', 0)")
	if after, start := broadcast_resync_point(db, "peer", "feed-1", "feed-1", 0, 8); after != 0 || start {
		t.Errorf("a stream at 0 asks after %d (start %v), want after its watermark 0, not asking its start", after, start)
	}
}

// broadcast_entity_send is broadcast_entity_deliver under a message id.
func broadcast_entity_send(t *testing.T, user *User, service, peer, from, key string, sequence int64, message string) {
	t.Helper()
	e := &Event{id: event_id(), message: message, from: from, to: "receiver", user: user, service: service, event: "message", peer: peer,
		content: map[string]any{broadcast_content_key: key, broadcast_content_sequence: sequence}}
	if err := e.route(); err != nil {
		t.Fatalf("route %s#%d: %v", from, sequence, err)
	}
}

// TestBroadcastReplayWithoutAStartStartsTheStream: an origin that answers no
// start (2.0.24 and before) replays what a stream with no position asked
// after, beginning with the first event it holds. That replay, a sequence held
// under another message id, starts the stream before the first event held;
// the live event sent again under its own id does not.
func TestBroadcastReplayWithoutAStartStartsTheStream(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "replayfeeds")
	broadcast_resync_throttle(user.UID, "replayfeeds", "origin", "feed-4", "feed-4")
	broadcast_entity_send(t, user, "replayfeeds", "origin", "feed-4", "feed-4", 8, "live-8")
	broadcast_entity_send(t, user, "replayfeeds", "origin", "feed-4", "feed-4", 8, "live-8")
	if len(*applied) != 0 {
		t.Fatalf("THE POINT: the live event sent again under its own id started the stream: applied %v", *applied)
	}

	broadcast_entity_send(t, user, "replayfeeds", "origin", "feed-4", "feed-4", 8, "replay-8")
	broadcast_entity_send(t, user, "replayfeeds", "origin", "feed-4", "feed-4", 9, "replay-9")
	if got := strings.Join(*applied, " "); got != "feed-4#8 feed-4#9" {
		t.Errorf("THE POINT: applied %q, want the held 8 once, then 9", got)
	}
	db := db_app_system(user, app_by_id("replayfeeds"))
	defer db.close()
	if last := broadcast_received_get(db, "origin", "feed-4", "feed-4"); last != 9 {
		t.Errorf("watermark %d, want 9", last)
	}
}

// TestBroadcastAppliedEventLeavesNoCopyHeld: an event applied in order whose
// copy was held from when it was past a hole, and whose drain failed, takes
// the copy with it. Left, it sat below the cursor, which the drain never
// reaches, against the peer's share of the buffer.
func TestBroadcastAppliedEventLeavesNoCopyHeld(t *testing.T) {
	user, applied := broadcast_entity_receiver(t, "copyfeeds")
	broadcast_entity_deliver(t, user, "copyfeeds", "origin", "feed-5", "feed-5", 1)
	db := db_app_system(user, app_by_id("copyfeeds"))
	defer db.close()
	broadcast_pending_insert(db, "origin", "feed-5", 2, "feed-5", "receiver", "copyfeeds", "message", "held-2", "", "", cbor_encode(map[string]any{}))

	broadcast_entity_send(t, user, "copyfeeds", "origin", "feed-5", "feed-5", 2, "replay-2")
	if got := strings.Join(*applied, " "); got != "feed-5#1 feed-5#2" {
		t.Fatalf("applied %q", got)
	}
	if n := broadcast_pending_count(db, "origin", "feed-5", "feed-5"); n != 0 {
		t.Errorf("THE POINT: %d copy of the applied event left held below the cursor", n)
	}
}
