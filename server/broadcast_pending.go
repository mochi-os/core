// Mochi server: broadcast pending buffer
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.
//
// Per-app `pending` table buffering out-of-order broadcast events on the
// subscriber side, drained in chain order. A stream is the peer it comes from,
// the entity that sends it and its key (broadcast_stream_tag). Bounded per
// stream at broadcast_pending_maximum; inserts above the cap are refused and
// the sender retries them while the subscriber's resync request re-fetches
// what it can.

package main

import (
	"os"
	"path/filepath"
	"strconv"
	"time"
)

const broadcast_pending_maximum = 1000

// broadcast_pending_streams_maximum bounds how many DISTINCT streams one peer
// may hold buffered for a user and app. broadcast_pending_maximum is per
// stream, and the key is unsigned and buffered before any app handler runs, so
// a peer inventing a key per event draws a fresh budget every time.
const broadcast_pending_streams_maximum = 1000

// The row caps above bound the buffer in rows, which says nothing about disk: a
// frame may carry up to frame_maximum (16 MB), so 1000 rows across 1000 streams
// is 16 TB of somebody else's disk, filled by any identity that can reach the
// subscriber. These bound the same buffer in bytes.
//
// broadcast_pending_content_maximum is the per-row ceiling. Well above any real
// broadcast payload, and small enough that the row cap and the byte cap are the
// same order of magnitude. An event over it is dropped exactly like one over the
// row cap: the resync request re-fetches it, and being unbufferable does not
// make it undeliverable.
//
// broadcast_pending_bytes_maximum is the whole table's ceiling. The database is
// per (user, app), so this is what one app can cost one user in buffered bytes
// however many peers, streams and sequences it is spread across.
//
// broadcast_pending_peer_bytes_maximum is one peer's share of it, so the
// ceiling is reached only by many peers together: one peer that fills its own
// share leaves room for every other peer's streams to buffer.
const (
	broadcast_pending_content_maximum    = 256 * 1024
	broadcast_pending_bytes_maximum      = 64 * 1024 * 1024
	broadcast_pending_peer_bytes_maximum = broadcast_pending_bytes_maximum / 8
)

// broadcast_pending_gc_default_ttl_days is the age above which a stuck-stream
// gap is skipped, the backstop for streams with no inbound traffic to trigger a
// resync floor skip. Overridable via `broadcast.pending.unfillable_ttl_days`.
const broadcast_pending_gc_default_ttl_days = 2

// broadcast_pending_gc_period_seconds is how often broadcast_manager
// wakes to run the GC pass. Hourly - the TTL is days, no point
// checking more often than the staleness signal moves.
const broadcast_pending_gc_period_seconds = 60 * 60

// broadcast_pending_gc_wait is how long the GC waits for one stream's skip on
// the (user, app) worker before going on to the next. A skip still queued
// behind a slow handler runs when it is reached.
var broadcast_pending_gc_wait = 60 * time.Second

// broadcast_pending_table_create lays the table in app.db, part of
// system_upgrade_1; the schema matches the comment block above.
func broadcast_pending_table_create(db *DB) {
	db.create("pending", `create table if not exists pending (
		peer text not null,
		key text not null,
		sequence integer not null,
		source text not null,
		target text not null,
		service text not null,
		event text not null,
		message text not null default '',
		sender_app text not null default '',
		sender_services text not null default '',
		content blob not null,
		received integer not null,
		primary key (peer, key, sequence)
	)`)

	// Installs made before the column was spelled out carry `msg_id`.
	if old, _ := db.exists("select 1 from pragma_table_info('pending') where name='msg_id'"); old {
		db.exec(`alter table pending rename column msg_id to message`)
	}
}

// broadcast_pending_count returns the current row count for one stream. Used
// by the insert path to enforce the per-stream cap and by the operator
// visibility surface.
func broadcast_pending_count(db *DB, peer, entity, key string) int {
	return db.integer("select count(*) from pending where peer=? and source=? and key=?", peer, entity, key)
}

// broadcast_pending_bytes returns how many content bytes the table holds for
// peer, and in all: buffered keeps both as rows are inserted and deleted
// (system_upgrade_3), so neither is a scan of the buffer, which every
// out-of-order event would otherwise pay for, whoever filled it.
func broadcast_pending_bytes(db *DB, peer string) (int, int) {
	return db.integer(broadcast_pending_bytes_peer, peer), db.integer(broadcast_pending_bytes_total)
}

// The queries broadcast_pending_bytes reads the budget with: one row by key,
// and one row per peer holding anything buffered.
const (
	broadcast_pending_bytes_peer  = "select coalesce(max(bytes), 0) from buffered where peer=?"
	broadcast_pending_bytes_total = "select coalesce(sum(bytes), 0) from buffered"
)

// broadcast_pending_streams counts the distinct streams this peer holds
// buffered. Served by the (peer, source, key, sequence) primary key.
func broadcast_pending_streams(db *DB, peer string) int {
	return db.integer("select count(*) from (select distinct source, key from pending where peer=?)", peer)
}

// broadcast_pending_insert buffers one out-of-order event of the stream source
// sends under key from peer, returning false if a cap refused it. Either way
// the caller still fires the resync request for a stream with a position -
// the buffer is an optimisation, not the gap-fill mechanism - but not for one
// without, which has nothing held for the answer to release.
func broadcast_pending_insert(db *DB, peer, key string, sequence int64, source, target, service, event, message, sender_app, sender_services string, content []byte) bool {
	// Byte checks first: each costs one indexed read, and refusing an
	// oversized row before counting anything keeps the counts for payloads
	// that could actually be buffered.
	if len(content) > broadcast_pending_content_maximum {
		debug("Broadcast pending dropping seq=%d for (peer=%s, source=%s, key=%s): content %d bytes over the %d cap", sequence, peer, source, key, len(content), broadcast_pending_content_maximum)
		return false
	}
	held, total := broadcast_pending_bytes(db, peer)
	if held+len(content) > broadcast_pending_peer_bytes_maximum {
		debug("Broadcast pending dropping seq=%d for (peer=%s, source=%s, key=%s): the peer holds %d bytes, over its %d share", sequence, peer, source, key, held, broadcast_pending_peer_bytes_maximum)
		return false
	}
	if total+len(content) > broadcast_pending_bytes_maximum {
		debug("Broadcast pending dropping seq=%d for (peer=%s, source=%s, key=%s): buffer holds %d bytes, over the %d cap", sequence, peer, source, key, total, broadcast_pending_bytes_maximum)
		return false
	}
	count := broadcast_pending_count(db, peer, source, key)
	if count >= broadcast_pending_maximum {
		debug("Broadcast pending dropping seq=%d for (peer=%s, source=%s, key=%s): per-stream buffer full at %d", sequence, peer, source, key, broadcast_pending_maximum)
		return false
	}
	// Only when opening a stream, so an established one never pays for the
	// second query.
	if count == 0 && broadcast_pending_streams(db, peer) >= broadcast_pending_streams_maximum {
		debug("Broadcast pending dropping seq=%d for (peer=%s, source=%s, key=%s): peer already holds %d buffered streams", sequence, peer, source, key, broadcast_pending_streams_maximum)
		return false
	}
	// pending is receiver-side apply-buffer state: it holds what THIS host has
	// received but cannot yet apply in order.
	db.exec(`insert or ignore into pending
		(peer, key, sequence, source, target, service, event, message, sender_app, sender_services, content, received)
		values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		peer, key, sequence, source, target, service, event, message, sender_app, sender_services, content, now())
	return true
}

// broadcast_pending_row holds one buffered event's identity + payload.
// All scalar columns plus the CBOR-encoded content blob.
type broadcast_pending_row struct {
	Peer           string `db:"peer"`
	Key            string `db:"key"`
	Sequence       int64  `db:"sequence"`
	From           string `db:"source"`
	To             string `db:"target"`
	Service        string `db:"service"`
	Event          string `db:"event"`
	Message        string `db:"message"`
	SenderApp      string `db:"sender_app"`
	SenderServices string `db:"sender_services"`
	Content        []byte `db:"content"`
	Received       int64  `db:"received"`
}

// broadcast_pending_next returns the buffered row of the stream at sequence,
// or nil if absent. The drain loop in broadcast_pending_drain_chain calls this
// for last+1 after every advance.
func broadcast_pending_next(db *DB, peer, entity, key string, sequence int64) *broadcast_pending_row {
	var row broadcast_pending_row
	if !db.scan(&row, "select * from pending where peer=? and source=? and key=? and sequence=?", peer, entity, key, sequence) {
		return nil
	}
	return &row
}

// broadcast_pending_lowest is the lowest sequence the stream holds buffered,
// 0 for none.
func broadcast_pending_lowest(db *DB, peer, entity, key string) int64 {
	return db.integer64("select coalesce(min(sequence), 0) from pending where peer=? and source=? and key=?", peer, entity, key)
}

// broadcast_pending_replayed reports whether the stream holds sequence
// buffered under a message id other than message. A live event is resent
// under its own id; another id at a sequence already held is a replay, which
// for a stream with no position answers the resync it asked: an origin that
// replays without first saying where the subscriber starts answers no start.
func broadcast_pending_replayed(db *DB, peer, entity, key string, sequence int64, message string) bool {
	replayed, _ := db.exists("select 1 from pending where peer=? and source=? and key=? and sequence=? and message<>?", peer, entity, key, sequence, message)
	return replayed
}

// broadcast_pending_delete removes one drained row. Caller deletes
// only after the handler ran successfully and received was advanced.
func broadcast_pending_delete(db *DB, peer, entity, key string, sequence int64) {
	db.exec("delete from pending where peer=? and source=? and key=? and sequence=?", peer, entity, key, sequence)
}

// broadcast_pending_sweep deletes the stream's rows at or below its watermark:
// a skip jumps over them, and the drain only deletes rows it dispatches, so
// without this they would linger below the cursor and distort the GC's
// classifier.
func broadcast_pending_sweep(db *DB, peer, entity, key string) {
	db.exec("delete from pending where peer=? and source=? and key=? and sequence<=?", peer, entity, key, broadcast_received_get(db, peer, entity, key))
}

// broadcast_pending_dispatch re-runs a buffered event's handler. events.go sets
// it in init(), so this file does not depend on the routing graph. True means
// applied (delete + advance); false stops the drain and leaves the row.
var broadcast_pending_dispatch func(row *broadcast_pending_row, db *DB) bool

// broadcast_pending_drain_chain applies buffered rows for one stream from
// received.last+1, stopping at the first missing link or dispatch failure.
func broadcast_pending_drain_chain(db *DB, peer, entity, key string) {
	if broadcast_pending_dispatch == nil {
		return
	}
	for i := 0; i < broadcast_pending_maximum; i++ {
		last := broadcast_received_get(db, peer, entity, key)
		row := broadcast_pending_next(db, peer, entity, key, last+1)
		if row == nil {
			return
		}
		if !broadcast_pending_dispatch(row, db) {
			return
		}
		// Dispatch succeeded; advance via the simple-path helper
		// (NOT broadcast_advance_local) so we don't re-enter this
		// drain loop on every iteration.
		broadcast_advance_local_simple(db, peer, entity, key, row.Sequence)
		broadcast_pending_delete(db, peer, entity, key, row.Sequence)
	}
}

// --- pending GC for unfillable gaps -------------------------------
//
// A stream deadlocks when the sequences below its buffered rows are pruned from
// the sender's log: no wait can fill them. The GC skips such a gap by advancing
// received.last to just before the lowest pending sequence, then drains what is
// now contiguous. Losing the gap's events beats losing everything past it.

// BroadcastStalledStream is one (user, app, peer, entity, key) stream whose
// pending buffer cannot drain. Streams that would drain on the next contiguous
// arrival are excluded by the classifier. Target is the entity the stream is
// received by, which its acknowledgement is sent from.
type BroadcastStalledStream struct {
	User    string
	App     string
	Path    string
	Peer    string
	Entity  string
	Key     string
	Target  string
	Last    int64 // received.last
	Minimum int64 // lowest buffered sequence for the stream
	Count   int64
	Oldest  int64 // min(pending.received), unix seconds
}

// broadcast_pending_stalled walks users/<uid>/<app>/app.db and returns streams
// whose pending buffer cannot drain.
func broadcast_pending_stalled() []BroadcastStalledStream {
	var out []BroadcastStalledStream
	users_root := filepath.Join(data_dir, "users")
	users, err := os.ReadDir(users_root)
	if err != nil {
		return out
	}
	for _, u := range users {
		if !u.IsDir() {
			continue
		}
		user := u.Name()
		user_dir := filepath.Join(users_root, user)
		apps, err := os.ReadDir(user_dir)
		if err != nil {
			continue
		}
		for _, a := range apps {
			if !a.IsDir() {
				continue
			}
			app := a.Name()
			path := filepath.Join("users", user, app, "app.db")
			abs := filepath.Join(data_dir, path)
			if !file_exists(abs) {
				continue
			}
			out = append(out, broadcast_pending_stalled_db(user, app, path)...)
		}
	}
	return out
}

// broadcast_pending_stalled_db classifies one app DB's streams: stalled when
// the lowest buffered sequence ABOVE received.last is greater than last+1. The
// filter matters - an orphan row below the cursor would make a genuinely stuck
// stream look like it drains naturally. The file is brought to its current
// version first, and released afterwards unless something else already held
// it: the walk opens every app.db on the host each hour, and a handle it left
// open would stay open for the life of the process. Positions nothing has
// stamped for the log's hard cap go on the same walk (broadcast_received_expire).
func broadcast_pending_stalled_db(user, app, db_path string) []BroadcastStalledStream {
	var out []BroadcastStalledStream
	db, _, reused := db_open_work(db_path)
	if db == nil {
		return out
	}
	defer db_discard(db, reused)
	db_upgrade_file(db, db_path, db_system_steps)
	broadcast_received_expire(db)
	// LEFT JOIN against received (coalesced to 0 if no row for the stream)
	// filters pending to entries above the cursor in a single query.
	rows, err := db.rows(`select p.peer, p.source, p.key,
		count(*) as count,
		min(p.sequence) as minimum,
		min(p.received) as oldest,
		max(p.target) as target,
		coalesce(r.last, 0) as last
		from pending p
		left join received r on r.sender = p.peer and r.entity = p.source and r.key = p.key
		where p.sequence > coalesce(r.last, 0)
		group by p.peer, p.source, p.key, coalesce(r.last, 0)`)
	if err != nil {
		return out
	}
	for _, r := range rows {
		count, _ := r["count"].(int64)
		minimum_sequence, _ := r["minimum"].(int64)
		oldest, _ := r["oldest"].(int64)
		last, _ := r["last"].(int64)
		// Drains naturally on the next arrival of received.last+1.
		if minimum_sequence <= last+1 {
			continue
		}
		out = append(out, BroadcastStalledStream{
			User:    user,
			App:     app,
			Path:    db_path,
			Peer:    row_string(r, "peer"),
			Entity:  row_string(r, "source"),
			Key:     row_string(r, "key"),
			Target:  row_string(r, "target"),
			Last:    last,
			Minimum: minimum_sequence,
			Count:   count,
			Oldest:  oldest,
		})
	}
	return out
}

// broadcast_pending_skip_stream loops skip + drain until the stream has no
// TTL-old unfillable hole left, returning the final received.last. A sparse
// buffer against a large gap means thousands of holes, so skipping one per
// hourly pass never converges. force bypasses the per-hole age gate.
func broadcast_pending_skip_stream(sysdb *DB, user, app, peer, entity, key string, start, cutoff int64, force bool) int64 {
	last := start
	for iterations := 0; iterations < 10000; iterations++ {
		row, _ := sysdb.row("select min(sequence) as low, min(received) as oldest from pending where peer=? and source=? and key=? and sequence > ?", peer, entity, key, last)
		if row == nil {
			break
		}
		low, ok := row["low"].(int64)
		if !ok || low == 0 {
			break // buffer empty above the cursor
		}
		if low <= last+1 {
			break // drains naturally on the next arrival
		}
		if oldest, ok := row["oldest"].(int64); !force && (!ok || oldest >= cutoff) {
			break // younger holes wait out their own TTL
		}
		skip_to := low - 1
		broadcast_advance_local(sysdb, peer, entity, key, skip_to)
		broadcast_pending_sweep(sysdb, peer, entity, key)
		new_last := broadcast_received_get(sysdb, peer, entity, key)
		audit_broadcast_pending_purged(user, app, peer, entity, key, last+1, skip_to, skip_to-last)
		if new_last <= last {
			break // no forward progress; avoid spinning
		}
		last = new_last
	}
	return last
}

// broadcast_pending_gc skips the unfillable gap on every stalled stream stuck
// longer than the TTL, advancing received.last to min(pending.sequence)-1 and
// letting the chain-drain take it from there. Returns gaps skipped, not
// sequences lost. force=true bypasses the TTL gate; operator opt-in only.
//
// The walk writes nothing but the expiry of stale positions, which runs no app
// code. Each skip runs on the stream's (user, app) worker: the
// drain behind it runs the app's handlers, which must never run beside a live
// event of the same user and app, and its writes go through the exec that
// panics on a database error, which the worker recovers from, so one user's
// unwritable app.db costs that stream's pass and not the server.
func broadcast_pending_gc(force bool) int {
	ttl_days := int64(broadcast_pending_gc_default_ttl_days)
	if s := setting_get("broadcast.pending.unfillable_ttl_days", ""); s != "" {
		if v, err := strconv.ParseInt(s, 10, 64); err == nil && v > 0 {
			ttl_days = v
		}
	}
	cutoff := now() - ttl_days*86400
	stalled := broadcast_pending_stalled()
	if len(stalled) == 0 {
		return 0
	}
	skipped := 0
	// A (user, app) whose worker did not finish one stream in time is passed
	// over for the rest of this pass: each of its streams would wait as long
	// again, and the pass is broadcast_manager's, which also runs the stall
	// and resync sweeps of every user.
	late := map[user_app_key]bool{}
	for _, s := range stalled {
		if !force && s.Oldest >= cutoff {
			// Still within the operator window; defer.
			continue
		}
		key := user_app_key{user: s.User, app: s.App}
		if late[key] {
			continue
		}
		// Resolve user + app so broadcast_advance_local has the
		// context it needs (the pending dispatch path runs handlers
		// against the app's data DB, which requires both).
		u := user_by_uid(s.User)
		if u == nil {
			info("Broadcast pending GC: skipping orphan user=%q app=%q (user not found)", s.User, s.App)
			continue
		}
		a := app_by_id(s.App)
		if a == nil {
			info("Broadcast pending GC: skipping orphan user=%q app=%q (app not found)", s.User, s.App)
			continue
		}
		stream := s
		result := make(chan bool, 1)
		if !worker_task(s.User, s.App, broadcast_pending_gc_wait, func() {
			result <- broadcast_pending_gc_stream(u, a, stream, cutoff, force)
		}) {
			info("Broadcast pending GC: stream (peer=%q, entity=%q, key=%q) of user=%q app=%q not skipped this pass, nor the app's other streams: its worker did not finish it in time", s.Peer, s.Entity, s.Key, s.User, s.App)
			late[key] = true
			continue
		}
		select {
		case moved := <-result:
			if moved {
				skipped++
			}
		default:
			// The skip panicked; the worker reported it.
		}
	}
	if skipped > 0 {
		info("Broadcast pending GC: skipped %d unfillable gap(s) older than %d days", skipped, ttl_days)
	}
	return skipped
}

// broadcast_pending_gc_stream skips one stalled stream's unfillable gaps, on
// its (user, app) worker, and reports whether its watermark moved. The
// watermark is read again here: the stream may have moved on since the walk
// classified it. A stream with no position of its own takes the one its key
// held before streams were told apart by their sender, as its next event
// would (broadcast_received_inbound): from 0, rows buffered before that step
// had the stream skip, and its app told it lost, what that position had seen.
func broadcast_pending_gc_stream(u *User, a *App, s BroadcastStalledStream, cutoff int64, force bool) bool {
	sysdb := db_app_system(u, a)
	if sysdb == nil {
		return false
	}
	defer sysdb.close()
	start := broadcast_received_inbound(sysdb, s.Peer, s.Entity, s.Key, s.Minimum)
	last := broadcast_pending_skip_stream(sysdb, s.User, s.App, s.Peer, s.Entity, s.Key, start, cutoff, force)
	if last <= start {
		return false
	}
	info("Broadcast pending GC: skipped gap user=%q app=%q peer=%q entity=%q key=%q from_seq=%d to_seq=%d age=%ds",
		s.User, s.App, s.Peer, s.Entity, s.Key, start+1, last, now()-s.Oldest)
	broadcast_skip_warn(s.User, s.App, s.Peer, s.Entity, s.Key, start+1, last)

	// Tell the subscribing app it permanently lost events so it can re-fetch;
	// resync cannot fill a gap pruned from the owner's log. Best-effort and
	// host-local; a no-op if the app declares no broadcast/gap handler.
	broadcast_gap_dispatch(u, a, s.Peer, s.Entity, s.Key, start+1, last)
	broadcast_acknowledge_watermark(sysdb, u, a, s.Target, s.Entity, s.Key, s.Peer)
	return true
}
