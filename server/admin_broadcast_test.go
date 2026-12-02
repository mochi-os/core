// Mochi server: /_/admin/broadcast/* handler tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

//go:build linux

package main

import (
	"path/filepath"
	"testing"
)

func TestBroadcastLagScanDB(t *testing.T) {
	test_data_directory(t)

	rel := filepath.Join("users", "u1", "myapp", "db", "myapp.db")
	db := db_open(rel)
	if db == nil {
		t.Fatal("db_open returned nil")
	}

	// Seed received with two streams: one will have matching log
	// (we're the owner), one won't (we're a pure subscriber).
	broadcast_received_table_create(db)
	db.exec("insert into received (sender, key, last) values (?, ?, ?)", "peer-self", "key-owned", 42)
	db.exec("insert into received (sender, key, last) values (?, ?, ?)", "peer-remote", "key-subscribed", 5)

	// Seed log only for the owned stream.
	broadcast_log_table_create(db)
	db.exec("insert into log (key, peer, sequence, event, data, created) values (?, ?, ?, ?, ?, ?)", "key-owned", "peer-self", 100, "e", "{}", now())

	// Seed pending buffer for the subscribed stream (3 events waiting),
	// sent from the key's own entity, which the scan's steps carry the
	// position to.
	broadcast_pending_table_create(db)
	for seq := int64(7); seq <= 9; seq++ {
		db.exec("insert into pending (peer, key, sequence, source, target, service, event, content, received) values (?, ?, ?, ?, ?, ?, ?, ?, ?)",
			"peer-remote", "key-subscribed", seq, "key-subscribed", "", "", "", []byte{}, now())
	}

	rows := broadcast_lag_scan_db("u1", "myapp", rel)
	if len(rows) != 2 {
		t.Fatalf("scan returned %d rows, want 2", len(rows))
	}

	by_key := map[string]BroadcastLagRow{}
	for _, r := range rows {
		by_key[r.Key] = r
	}

	owned, ok := by_key["key-owned"]
	if !ok {
		t.Fatal("missing key-owned row")
	}
	if owned.ReceivedLast != 42 {
		t.Errorf("key-owned received_last: got %d, want 42", owned.ReceivedLast)
	}
	if owned.OwnerLogMaximum == nil || *owned.OwnerLogMaximum != 100 {
		t.Errorf("key-owned owner_log_maximum: got %v, want 100", owned.OwnerLogMaximum)
	}
	if owned.Lag == nil || *owned.Lag != 58 {
		t.Errorf("key-owned lag: got %v, want 58 (100 - 42)", owned.Lag)
	}

	sub, ok := by_key["key-subscribed"]
	if !ok {
		t.Fatal("missing key-subscribed row")
	}
	if sub.ReceivedLast != 5 {
		t.Errorf("key-subscribed received_last: got %d, want 5", sub.ReceivedLast)
	}
	if sub.OwnerLogMaximum != nil {
		t.Errorf("key-subscribed owner_log_maximum: got %v, want nil (no local log row)", sub.OwnerLogMaximum)
	}
	if sub.Lag != nil {
		t.Errorf("key-subscribed lag: got %v, want nil", sub.Lag)
	}
	if sub.Pending != 3 {
		t.Errorf("key-subscribed pending: got %d, want 3", sub.Pending)
	}
	if owned.Pending != 0 {
		t.Errorf("key-owned pending: got %d, want 0", owned.Pending)
	}
}

// TestBroadcastLagScanDBMemberStreams: every member of a chat sends its own
// stream under the chat's key. The scan lists each with its sender and what it
// holds buffered, not one key twice with every sender's count on each.
func TestBroadcastLagScanDBMemberStreams(t *testing.T) {
	test_data_directory(t)
	rel := filepath.Join("users", "u1", "chatapp", "app.db")
	db := test_system_database(rel)
	db.exec("insert into received (sender, entity, key, last) values ('peer', 'member-a', 'chat-1', 3), ('peer', 'member-b', 'chat-1', 9)")
	for _, row := range []struct {
		source   string
		sequence int64
	}{{"member-a", 5}, {"member-a", 6}, {"member-b", 11}} {
		broadcast_pending_insert(db, "peer", "chat-1", row.sequence, row.source, "me", "s", "e", "", "", "", []byte{1})
	}

	pending := map[string]int{}
	for _, r := range broadcast_lag_scan_db("u1", "chatapp", rel) {
		pending[r.Entity] = r.Pending
	}
	if len(pending) != 2 || pending["member-a"] != 2 || pending["member-b"] != 1 {
		t.Errorf("THE POINT: the scan's buffered counts by sender: %v, want member-a 2 and member-b 1", pending)
	}
}

// TestBroadcastLagScanDBNoReceived returns an empty result when the
// app DB has no broadcast traffic - apps without received are the
// common case across the scan.
func TestBroadcastLagScanDBNoReceived(t *testing.T) {
	test_data_directory(t)

	rel := filepath.Join("users", "u1", "noisyapp", "db", "noisyapp.db")
	db := db_open(rel)
	db.exec("create table posts (id text primary key, body text)")

	rows := broadcast_lag_scan_db("u1", "noisyapp", rel)
	if len(rows) != 0 {
		t.Errorf("expected empty scan (no received table), got %d rows", len(rows))
	}
}
