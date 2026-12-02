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
	db.exec("insert into subscribed (key, peer, subscriber, updated) values ('feed-1', 'self', 'reader', 5)")

	db_upgrade_file(db, "db/legacy.db", db_system_steps)
	if version := db.integer("pragma user_version"); version != len(db_system_steps) {
		t.Fatalf("the file is at version %d, want %d", version, len(db_system_steps))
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
// of its own, and only the sender's entity says whose span was lost.
func TestBroadcastGapDetailNamesTheSender(t *testing.T) {
	create_test_apps_db(t)
	capture := log_captured(t)
	user := &User{UID: "u-gap"}
	have := &AppVersion{Version: "1.0", Errors: map[string]AppError{error_code_broadcast_gap: {Function: "error_broadcast_gap"}}}
	have.Architecture.Engine = "starlark"
	path := filepath.Join(t.TempDir(), "gap.star")
	if err := os.WriteFile(path, []byte("def error_broadcast_gap(e):\n    fail('gap from ' + e.detail['entity'] + ' on ' + e.detail['key'])\n"), 0o600); err != nil {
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
		if strings.Contains(line, "gap from member-b on chat-3") {
			found = true
		}
	}
	if !found {
		t.Errorf("THE POINT: the gap the app heard did not name the stream's sender: %v", capture.lines)
	}
}
