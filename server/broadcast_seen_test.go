// Mochi server: Broadcast seen / idle-resync (#165) tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"testing"
)

// TestBroadcastSeenStampedOnAdvance — every applied broadcast stamps seen=now
// for its stream, readable via broadcast_seen_get, without disturbing last.
func TestBroadcastSeenStampedOnAdvance(t *testing.T) {
	db := setup_broadcast_log_test(t)

	if s := broadcast_seen_get(db, "feed1"); s != 0 {
		t.Errorf("seen before any apply: got %d, want 0", s)
	}

	before := now()
	broadcast_advance_local(db, "peerA", "feed1", "feed1", 3)
	after := now()

	seen := broadcast_seen_get(db, "feed1")
	if seen < before || seen > after {
		t.Errorf("seen after advance: got %d, want within [%d, %d]", seen, before, after)
	}
	if last := broadcast_received_get(db, "peerA", "feed1", "feed1"); last != 3 {
		t.Errorf("received last after advance: got %d, want 3", last)
	}
}

// TestBroadcastSeenMaxOverPeers — seen is the maximum over the peers the
// key's own entity sends from, so an owner moving host reports the freshest
// apply.
func TestBroadcastSeenMaxOverPeers(t *testing.T) {
	db := setup_broadcast_log_test(t)

	broadcast_advance_local(db, "peerA", "feed1", "feed1", 1)
	later := now() + 100
	db.exec("insert into received (sender, entity, key, last, seen) values (?, ?, ?, ?, ?)", "peerB", "feed1", "feed1", 1, later)

	if s := broadcast_seen_get(db, "feed1"); s != later {
		t.Errorf("seen max-over-peers: got %d, want %d (peerB's later stamp)", s, later)
	}
}

// TestBroadcastSeenIgnoresOtherSenders — anyone can send an event, or a floor,
// under any key from an entity of their own, and an advance of that stream is
// stamped like any other. Counted in the key's seen, it would keep a feed the
// subscriber has silently fallen behind on looking fresh, and the idle resync
// this gates would never run.
func TestBroadcastSeenIgnoresOtherSenders(t *testing.T) {
	db := setup_broadcast_log_test(t)

	stale := now() - 30*86400
	db.exec("insert into received (sender, entity, key, last, seen) values (?, ?, ?, ?, ?)", "peerA", "feed1", "feed1", 7, stale)
	broadcast_advance_local(db, "peerA", "stranger", "feed1", 1000000)
	broadcast_advance_local(db, "peerX", "stranger", "feed1", 1000000)

	if s := broadcast_seen_get(db, "feed1"); s != stale {
		t.Errorf("THE POINT: another sender's stream under the key kept it fresh: seen %d, want the owner's %d", s, stale)
	}
}

// TestBroadcastTouchSeedsSeen — touch stamps seen for a key that never received
// a broadcast (empty source), via a sentinel row with an empty sender that
// does NOT leak into a real stream's position, and whose last=0 never shadows
// a later real advance.
func TestBroadcastTouchSeedsSeen(t *testing.T) {
	db := setup_broadcast_log_test(t)

	before := now()
	broadcast_touch_local(db, "feed1")
	after := now()

	seen := broadcast_seen_get(db, "feed1")
	if seen < before || seen > after {
		t.Errorf("seen after touch: got %d, want within [%d, %d]", seen, before, after)
	}
	if last := broadcast_received_get(db, "somepeer", "feed1", "feed1"); last != 0 {
		t.Errorf("touch leaked into a peer position: got last=%d, want 0", last)
	}

	broadcast_advance_local(db, "peerA", "feed1", "feed1", 9)
	if last := broadcast_received_get(db, "peerA", "feed1", "feed1"); last != 9 {
		t.Errorf("real advance after touch: got last=%d, want 9", last)
	}
}

// TestBroadcastSeenColumnMigration — an existing received table without the seen
// column (pre-#165 db) gains it when the file is brought to its current
// version, and the next advance stamps seen without losing last.
func TestBroadcastSeenColumnMigration(t *testing.T) {
	test_data_directory(t)
	db := db_open("db/test.db")

	// Old-schema table: no seen column.
	db.exec("create table received (sender text not null, key text not null, last integer not null default 0, primary key (sender, key))")
	db.exec("insert into received (sender, key, last) values (?, ?, ?)", "peerA", "feed1", 4)

	db_upgrade_file(db, "db/test.db", db_system_steps)
	if found, _ := db.exists("select 1 from pragma_table_info('received') where name='seen'"); !found {
		t.Fatal("THE POINT: the versioned steps left received without seen")
	}
	if last := broadcast_received_get(db, "peerA", "feed1", "feed1"); last != 4 {
		t.Errorf("last carried through the steps: got %d, want 4", last)
	}

	before := now()
	broadcast_advance_local(db, "peerA", "feed1", "feed1", 5)
	after := now()

	if last := broadcast_received_get(db, "peerA", "feed1", "feed1"); last != 5 {
		t.Errorf("last after migrated advance: got %d, want 5", last)
	}
	seen := broadcast_seen_get(db, "feed1")
	if seen < before || seen > after {
		t.Errorf("seen after migrated advance: got %d, want within [%d, %d]", seen, before, after)
	}
}
