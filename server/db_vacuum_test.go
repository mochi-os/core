// Mochi server: database vacuum tests
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"testing"

	sqlitedrv "github.com/ncruces/go-sqlite3/driver"
)

// TestDBAutoVacuumDefault: every new database is INCREMENTAL. The pragma must
// run before journal_mode=WAL, or the mode silently stays NONE.
func TestDBAutoVacuumDefault(t *testing.T) {
	db := create_test_db(t)

	db.exec("create table t (x)")
	if av := db.integer("pragma auto_vacuum"); av != 2 {
		t.Fatalf("auto_vacuum = %d, want 2 (INCREMENTAL) - check pragma order in db_setup_conn", av)
	}
}

// TestANewConnectionCommitsNothing: setting auto_vacuum on a database already
// laid rewrites its header, so every new connection committed a write - it
// waited behind every writer for the lock, and a deferred transaction that
// had read before it could no longer write.
func TestANewConnectionCommitsNothing(t *testing.T) {
	db := create_test_db(t)
	db.exec("create table t (x)")

	ctx := context.Background()
	held, err := db.internal.Connx(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	version := func() int64 {
		var value int64
		if err := held.QueryRowContext(ctx, "pragma data_version").Scan(&value); err != nil {
			t.Fatal(err)
		}
		return value
	}
	before := version()

	other, err := sqlitedrv.Open(db.path, db_setup_conn)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := other.Ping(); err != nil {
		t.Fatalf("opening a connection: %v", err)
	}
	if after := version(); after != before {
		t.Errorf("THE POINT: opening a connection committed a write: data_version %d, then %d", before, after)
	}
	if av := db.integer("pragma auto_vacuum"); av != 2 {
		t.Errorf("auto_vacuum = %d after another connection opened, want 2 (INCREMENTAL)", av)
	}
}

// TestDBVacuumReclaims verifies DB.vacuum returns freed pages to the OS
// once a database has churned past the gate, and reports the bytes freed.
func TestDBVacuumReclaims(t *testing.T) {
	db := create_test_db(t)

	db.exec("create table t (x)")
	db.exec("with recursive c(i) as (select 1 union all select i+1 from c where i<60000) insert into t select randomblob(200) from c")
	db.exec("delete from t")

	before := db.integer("pragma page_count")
	if free := db.integer("pragma freelist_count"); free == 0 {
		t.Fatalf("expected free pages after delete, got 0")
	}

	reclaimed := db.vacuum()
	if reclaimed <= 0 {
		t.Fatalf("vacuum reclaimed %d bytes, want > 0", reclaimed)
	}
	if after := db.integer("pragma page_count"); after >= before {
		t.Fatalf("page_count did not drop: before=%d after=%d", before, after)
	}
	if free := db.integer("pragma freelist_count"); free != 0 {
		t.Errorf("freelist_count = %d after vacuum, want 0", free)
	}
}

// TestDBVacuumConvertsLegacy verifies DB.vacuum converts a pre-change
// auto_vacuum=NONE database to INCREMENTAL while reclaiming, so existing
// production databases self-convert on their first bloated pass.
func TestDBVacuumConvertsLegacy(t *testing.T) {
	db := create_test_db(t)

	// Mimic a database created before this change: force it back to NONE.
	db.exec("pragma auto_vacuum=NONE")
	db.exec("vacuum")
	if av := db.integer("pragma auto_vacuum"); av != 0 {
		t.Fatalf("setup: auto_vacuum = %d, want 0 (NONE)", av)
	}

	db.exec("create table t (x)")
	db.exec("with recursive c(i) as (select 1 union all select i+1 from c where i<60000) insert into t select randomblob(200) from c")
	db.exec("delete from t")

	before := db.integer("pragma page_count")
	if r := db.vacuum(); r <= 0 {
		t.Fatalf("vacuum reclaimed %d bytes, want > 0", r)
	}
	if av := db.integer("pragma auto_vacuum"); av != 2 {
		t.Errorf("auto_vacuum = %d after convert, want 2 (INCREMENTAL)", av)
	}
	if after := db.integer("pragma page_count"); after >= before {
		t.Errorf("page_count did not drop: before=%d after=%d", before, after)
	}
}

// TestDBVacuumSkipsUnchurned verifies a database below the gate is left
// untouched (no needless full-file rewrite of stable databases).
func TestDBVacuumSkipsUnchurned(t *testing.T) {
	db := create_test_db(t)

	db.exec("create table t (x)")
	db.exec("insert into t values ('a'), ('b'), ('c')")
	if reclaimed := db.vacuum(); reclaimed != 0 {
		t.Fatalf("vacuum reclaimed %d bytes on an unchurned database, want 0", reclaimed)
	}
}
