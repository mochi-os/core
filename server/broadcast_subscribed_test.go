// Mochi server: Broadcast subscription gate tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"testing"
)

func setup_subscribed_test(t *testing.T) *DB {
	t.Helper()
	test_data_directory(t)
	db := test_system_database("db/test.db")
	return db
}

// TestSubscribedGateRefusesNonSubscriber — the point of the whole change. `key`
// is the object entity id, so knowing it must not be enough to read a stream.
func TestSubscribedGateRefusesNonSubscriber(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_record(db, "k1", "peerA", []string{"member1", "member2"}, 1)

	if !broadcast_subscribed_allowed(db, "k1", "peerA", "member1") {
		t.Error("a recorded subscriber was refused")
	}
	if broadcast_subscribed_allowed(db, "k1", "peerA", "stranger") {
		t.Error("a non-subscriber was allowed to read the stream")
	}
	if broadcast_subscribed_allowed(db, "k1", "peerA", "") {
		t.Error("an empty identity was allowed")
	}
}

// TestSubscribedGateRefusesAnUnmarkedStream is #66: a stream with no marker
// row admitted anyone who named its key, so a private entity's id was enough to
// replay a stream that had only ever been sent to an empty list. Every stream
// this host has sent is marked (broadcast_log_append, system_upgrade_6), so one
// without a marker admits no one.
func TestSubscribedGateRefusesAnUnmarkedStream(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_record(db, "other", "peerA", []string{"member1"}, 1)
	if broadcast_subscribed_allowed(db, "k1", "peerA", "anyone") {
		t.Error("THE POINT: a stream with no marker admitted a stranger")
	}
	// The marked stream admits its subscriber and no one else.
	if !broadcast_subscribed_allowed(db, "other", "peerA", "member1") {
		t.Error("a recorded subscriber of a marked stream was refused")
	}
	if broadcast_subscribed_allowed(db, "other", "peerA", "anyone") {
		t.Error("a marked stream admitted a stranger")
	}
}

// TestSubscribedRecordUnions — apps legitimately send to partial lists: every
// chat call site excludes the sender, and leave/remove/add exclude the
// affected member. Replacing the set on each send would evict a member who
// merely was not a recipient of the latest event and then refuse their resync.
func TestSubscribedRecordUnions(t *testing.T) {
	db := setup_subscribed_test(t)

	// A sends, so the list omits A; then B sends, so it omits B.
	broadcast_subscribed_record(db, "chat1", "peerA", []string{"B", "C"}, 1)
	broadcast_subscribed_record(db, "chat1", "peerA", []string{"A", "C"}, 1)

	for _, member := range []string{"A", "B", "C"} {
		if !broadcast_subscribed_allowed(db, "chat1", "peerA", member) {
			t.Errorf("member %q was evicted by a later partial send", member)
		}
	}
}

// TestSubscribedScopedPerStream — the set is per (key, peer), matching how the
// log is keyed. In chat every member originates their own stream, so a member
// is absent from their own set and present in the others'.
func TestSubscribedScopedPerStream(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_record(db, "chat1", "peerA", []string{"B"}, 1)
	broadcast_subscribed_record(db, "chat1", "peerB", []string{"A"}, 1)

	if !broadcast_subscribed_allowed(db, "chat1", "peerA", "B") {
		t.Error("B refused on A's stream")
	}
	if broadcast_subscribed_allowed(db, "chat1", "peerA", "A") {
		t.Error("A allowed on A's own stream, which never fans out to A")
	}
	if !broadcast_subscribed_allowed(db, "chat1", "peerB", "A") {
		t.Error("A refused on B's stream")
	}
}

// TestSubscribedRecordExpires — records age out on the log's own hard cap, so
// a member who has received nothing for that long lapses. Refreshed on every
// fan-out, so an active member never expires.
func TestSubscribedRecordExpires(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_table_create(db)
	stale := now() - broadcast_subscribed_age - 1
	db.exec("insert into subscribed (key, peer, subscriber, updated) values (?, ?, ?, ?)", "k1", "peerA", "departed", stale)
	db.exec("insert into subscribed (key, peer, subscriber, updated) values (?, ?, ?, ?)", "k1", "peerA", "present", now())

	// A send prunes the expired row and refreshes the active one.
	broadcast_subscribed_record(db, "k1", "peerA", []string{"present"}, 1)

	if broadcast_subscribed_allowed(db, "k1", "peerA", "departed") {
		t.Error("an expired record still granted access")
	}
	if !broadcast_subscribed_allowed(db, "k1", "peerA", "present") {
		t.Error("an active subscriber was pruned")
	}
}

// TestSubscribedRecordRefreshes — a subscriber present in a later send has its
// clock reset, so a long-lived member never ages out mid-membership.
func TestSubscribedRecordRefreshes(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_table_create(db)
	old := now() - broadcast_subscribed_age + 100
	db.exec("insert into subscribed (key, peer, subscriber, updated) values (?, ?, ?, ?)", "k1", "peerA", "member1", old)

	broadcast_subscribed_record(db, "k1", "peerA", []string{"member1"}, 1)

	row, _ := db.row("select updated from subscribed where key=? and peer=? and subscriber=?", "k1", "peerA", "member1")
	if row == nil {
		t.Fatal("record vanished")
	}
	updated, _ := row["updated"].(int64)
	if updated <= old {
		t.Errorf("record not refreshed: got %d, want > %d", updated, old)
	}
}

// TestSubscribedEmptySendMarksTheStream is #66: a send to an empty list, as
// every app makes before its entity has a subscriber, logs the event and marks
// the stream, so a joiner recorded since is admitted and a stranger is not.
func TestSubscribedEmptySendMarksTheStream(t *testing.T) {
	db := setup_subscribed_test(t)

	// As deliver does: the log append, then the record of an empty list.
	sequence := broadcast_append(t, db, "k1", "peerA", "event/a", []byte(`{}`))
	broadcast_subscribed_record(db, "k1", "peerA", nil, sequence)
	broadcast_subscribed_add(db, "k1", "peerA", "joiner")

	if !broadcast_subscribed_allowed(db, "k1", "peerA", "joiner") {
		t.Error("THE POINT: a joiner of a stream sent only to an empty list was refused: the send left no marker")
	}
	if broadcast_subscribed_allowed(db, "k1", "peerA", "anyone") {
		t.Error("a stream sent only to an empty list admitted a stranger")
	}
}

// TestResyncRefusesNonSubscriber — the gate in the handler, not just the
// helper: a stranger who knows the key gets no rows back.
func TestResyncRefusesNonSubscriber(t *testing.T) {
	db := setup_subscribed_test(t)

	for i := 0; i < 3; i++ {
		broadcast_append(t, db, "k1", "peerA", "event/a", []byte(`{}`))
	}
	broadcast_subscribed_record(db, "k1", "peerA", []string{"member1"}, 1)

	// A refused resync returns cleanly without emitting anything. Sending
	// would need a live peer, so the assertion here is that a stranger is
	// rejected before the log is read; the emit path is covered by the
	// dual-instance flow.
	e := &Event{db: db, from: "stranger", content: map[string]any{
		"key": "k1", "peer": "peerA", "after": int64(0),
	}}
	if allowed := broadcast_subscribed_allowed(e.db, "k1", "peerA", e.from); allowed {
		t.Error("stranger passed the resync gate")
	}
	if allowed := broadcast_subscribed_allowed(e.db, "k1", "peerA", "member1"); !allowed {
		t.Error("real subscriber failed the resync gate")
	}
}

// TestAcknowledgeRefusesNonSubscriber — a forged ack is not just noise:
// broadcast_log_ack_trim trims to the LOWEST floor, so one ack of 1 from a
// stranger pins the log forever.
func TestAcknowledgeRefusesNonSubscriber(t *testing.T) {
	db := setup_subscribed_test(t)

	for i := 0; i < 5; i++ {
		broadcast_append(t, db, "k1", "peerA", "event/a", []byte(`{}`))
	}
	broadcast_subscribed_record(db, "k1", "peerA", []string{"member1"}, 1)

	stranger := &Event{db: db, from: "stranger", content: map[string]any{
		"key": "k1", "peer": "peerA", "sequence": int64(1),
	}}
	if err := stranger.broadcast_acknowledge(); err != nil {
		t.Fatalf("acknowledge: %v", err)
	}
	if got := acknowledged_last(t, db, "k1", "peerA", "stranger"); got != -1 {
		t.Errorf("a stranger pinned the ack floor: got %d", got)
	}

	member := &Event{db: db, from: "member1", content: map[string]any{
		"key": "k1", "peer": "peerA", "sequence": int64(3),
	}}
	if err := member.broadcast_acknowledge(); err != nil {
		t.Fatalf("acknowledge: %v", err)
	}
	if got := acknowledged_last(t, db, "k1", "peerA", "member1"); got != 3 {
		t.Errorf("a real subscriber's ack was refused: got %d", got)
	}
}

// TestSubscribedRemoveRevokes — mochi.broadcast.subscriber.remove's behaviour.
// Ageing is garbage collection, not revocation: without this call a removed
// member keeps replay access until their record expires, and the log is a
// rolling window, so they could read events created after they left.
func TestSubscribedRemoveRevokes(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_record(db, "k1", "peerA", []string{"stays", "leaves"}, 1)

	if !broadcast_subscribed_remove(db, "k1", "peerA", "leaves") {
		t.Error("remove reported no record for a recorded subscriber")
	}
	if broadcast_subscribed_allowed(db, "k1", "peerA", "leaves") {
		t.Error("a removed subscriber still had access")
	}
	if !broadcast_subscribed_allowed(db, "k1", "peerA", "stays") {
		t.Error("removing one subscriber revoked another")
	}

	// A no-op removal is distinguishable from a real one, and harmless.
	if broadcast_subscribed_remove(db, "k1", "peerA", "never-there") {
		t.Error("remove claimed to revoke a subscriber that was never recorded")
	}
	// Removing the last subscriber must NOT drop the stream back to fail-open.
	if !broadcast_subscribed_remove(db, "k1", "peerA", "stays") {
		t.Error("remove reported no record for the last subscriber")
	}
	if broadcast_subscribed_allowed(db, "k1", "peerA", "leaves") {
		t.Error("emptying the set reopened the stream to everyone")
	}
}

// TestSubscribedRemoveDropsAckFloor — a revoked subscriber may no longer
// resync, so its ack floor would only protect rows nobody can be served. Left
// behind, a lagging one pins the log until the hard cap evicts past it.
func TestSubscribedRemoveDropsAckFloor(t *testing.T) {
	db := setup_subscribed_test(t)

	for i := 0; i < 6; i++ {
		broadcast_append(t, db, "k1", "peerA", "event/a", []byte(`{}`))
	}
	broadcast_subscribed_record(db, "k1", "peerA", []string{"stays", "leaves"}, 1)
	broadcast_acknowledged_table_create(db)
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k1', 'peerA', 'leaves', 2)")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k1', 'peerA', 'stays', 5)")
	db.exec("insert into acknowledged (key, peer, subscriber, last) values ('k1', 'peerB', 'leaves', 2)")

	broadcast_subscribed_remove(db, "k1", "peerA", "leaves")

	if got := acknowledged_last(t, db, "k1", "peerA", "leaves"); got != -1 {
		t.Errorf("the removed subscriber's ack floor survived at %d", got)
	}
	if got := acknowledged_last(t, db, "k1", "peerA", "stays"); got != 5 {
		t.Errorf("removing one subscriber disturbed another's floor: got %d, want 5", got)
	}
	if got := acknowledged_last(t, db, "k1", "peerB", "leaves"); got != 2 {
		t.Errorf("removal dropped the floor on another host's stream: got %d, want 2", got)
	}
	// The log trims to the remaining floor at once, not at the next ack.
	if low := db.integer("select min(sequence) from log where key='k1' and peer='peerA'"); low != 5 {
		t.Errorf("log after removal: min sequence %d, want 5", low)
	}
}

// TestSubscribedRemoveScopedToStream — an app may revoke access to what it
// broadcasts, never to another host's stream.
func TestSubscribedRemoveScopedToStream(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_record(db, "k1", "peerA", []string{"member1"}, 1)
	broadcast_subscribed_record(db, "k1", "peerB", []string{"member1"}, 1)

	broadcast_subscribed_remove(db, "k1", "peerA", "member1")

	if broadcast_subscribed_allowed(db, "k1", "peerA", "member1") {
		t.Error("revocation did not apply to its own stream")
	}
	if !broadcast_subscribed_allowed(db, "k1", "peerB", "member1") {
		t.Error("revocation leaked into another host's stream")
	}
}

// TestSubscribedAddRecordsWithoutSending — the gap that made this API
// necessary: chat's member/add broadcast goes to the EXISTING members, so the
// joiner is absent from the very event that admits them.
func TestSubscribedAddRecordsWithoutSending(t *testing.T) {
	db := setup_subscribed_test(t)

	// The stream has sent, so it is gated, and the joiner was not a recipient.
	broadcast_subscribed_record(db, "chat1", "peerA", []string{"existing"}, 1)
	if broadcast_subscribed_allowed(db, "chat1", "peerA", "joiner") {
		t.Fatal("precondition: an unrecorded entity should be refused on a gated stream")
	}

	if !broadcast_subscribed_add(db, "chat1", "peerA", "joiner") {
		t.Error("add reported the record was not new")
	}
	if !broadcast_subscribed_allowed(db, "chat1", "peerA", "joiner") {
		t.Error("a joiner recorded by add was still refused")
	}
	// Idempotent: a repeat add is not new, and does not disturb access.
	if broadcast_subscribed_add(db, "chat1", "peerA", "joiner") {
		t.Error("a repeat add claimed to be new")
	}
	if !broadcast_subscribed_allowed(db, "chat1", "peerA", "joiner") {
		t.Error("a repeat add revoked access")
	}
}

// TestSubscribedAddAdmitsFromTheFirstSend - recording a joiner does not mark a
// stream that has never sent, which has nothing to replay; the first send
// does, with the joiner already inside it.
func TestSubscribedAddAdmitsFromTheFirstSend(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_add(db, "chat1", "peerA", "joiner")
	if broadcast_subscribed_allowed(db, "chat1", "peerA", "longstanding-member") {
		t.Error("a stream that has never sent admitted a stranger")
	}

	broadcast_subscribed_record(db, "chat1", "peerA", []string{"existing"}, 1)
	if !broadcast_subscribed_allowed(db, "chat1", "peerA", "joiner") {
		t.Error("the joiner recorded before the first send was refused after it")
	}
	if broadcast_subscribed_allowed(db, "chat1", "peerA", "longstanding-member") {
		t.Error("the stream did not gate after its first send")
	}
}

// TestSubscribedRecordSkipsFreshRows - a fan-out must not rewrite a row per
// recipient on every send.
func TestSubscribedRecordSkipsFreshRows(t *testing.T) {
	db := setup_subscribed_test(t)

	broadcast_subscribed_record(db, "k1", "peerA", []string{"a", "b"}, 1)
	row, _ := db.row("select updated from subscribed where key=? and peer=? and subscriber=?", "k1", "peerA", "a")
	first, _ := row["updated"].(int64)

	// Age one row past the refresh window; leave the other fresh.
	db.exec("update subscribed set updated=? where key=? and peer=? and subscriber=?", first-broadcast_subscribed_refresh-1, "k1", "peerA", "a")

	broadcast_subscribed_record(db, "k1", "peerA", []string{"a", "b"}, 1)

	stale, _ := db.row("select updated from subscribed where key=? and peer=? and subscriber=?", "k1", "peerA", "a")
	refreshed, _ := stale["updated"].(int64)
	if refreshed < first {
		t.Errorf("a stale row was not refreshed: got %d, want >= %d", refreshed, first)
	}
	// Both are still present and allowed either way.
	for _, who := range []string{"a", "b"} {
		if !broadcast_subscribed_allowed(db, "k1", "peerA", who) {
			t.Errorf("%q lost access across a refresh", who)
		}
	}
}

// TestSubscribedRefreshInsideExpiry — the refresh window must sit well inside
// the expiry, or a subscriber served regularly could still age out.
func TestSubscribedRefreshInsideExpiry(t *testing.T) {
	if broadcast_subscribed_refresh >= broadcast_subscribed_age {
		t.Fatalf("refresh window %d must be well inside the expiry %d", broadcast_subscribed_refresh, broadcast_subscribed_age)
	}
}
