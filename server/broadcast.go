// Mochi server: Durable broadcast log for subscriber fan-out
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"
	"sync"
	"time"

	sl "go.starlark.net/starlark"
	sls "go.starlark.net/starlarkstruct"
)

// Wire content keys for broadcast metadata riding alongside an app's own
// payload fields. Underscore-prefixed so an app field cannot collide; shared
// constants so the sender and the receiver's gap detection cannot diverge.
const (
	broadcast_content_key      = "_key"
	broadcast_content_sequence = "_sequence"
	broadcast_content_exclude  = "_exclude"
)

// Ceiling on one broadcast's recipient list: each subscriber costs one queue.db
// row, and an uncapped list has taken queue.db to SQLite's 1GB limit. Well
// above any real subscriber count.
const broadcast_recipients_maximum = 10000

// broadcast_key_maximum bounds a stream's key in bytes, where it is sent and
// wherever one arrives: a receiver keeps a position row under the key of every
// stream it is sent, and the key is unsigned. Every app keys a stream on an
// entity id or one prefixed, far inside it.
const broadcast_key_maximum = 256

// broadcast_received_streams_maximum bounds how many streams one peer may hold
// a position for in a user's app: a position is written before any app handler
// has accepted its sender (a floor, a skipped event, a handler that returns
// quietly on a sender it ignores), so a peer naming a new key each time would
// otherwise add a row every time. Far above the streams one server hosts for
// one subscriber.
const broadcast_received_streams_maximum = 10000

// broadcast_received_maximum bounds the positions a user's app holds from
// every peer together, those it keeps (received.kept) aside: a peer id costs
// nothing to mint, so the bound per peer alone let one remote add
// broadcast_received_streams_maximum positions for each id it made up. Past it
// a new position takes the place of another (broadcast_received_room), which,
// as one expired (broadcast_received_expire), asks its start afresh if its
// stream returns, and is replayed what the origin still holds from it.
const broadcast_received_maximum = 50000

// broadcast_skip_for reports whether a sequenced broadcast must be acknowledged
// without running the app handler: the receiver owns `from` (their DB is the
// canonical copy a subscriber handler would destroy), or is the excluded actor.
func broadcast_skip_for(user *User, from, to string, content map[string]any) bool {
	if owner := user_owning_entity(from); owner != nil && user != nil && owner.UID == user.UID {
		return true
	}
	if excluded, _ := content[broadcast_content_exclude].(string); excluded != "" && excluded == to {
		return true
	}
	return false
}

// broadcast_inbound_class classifies an inbound sequenced event against the
// receiver's watermark. A stream with no watermark is no exception: its
// sequence 1 applies and anything later is a gap, buffered while a resync asks
// the origin where the subscriber's reading starts, which it answers with a
// floor carrying the start and then the events from it (broadcast_resync).
// Adopting the first event seen as an anchor lost, unseen, whatever came before
// it: a first event that failed once, or what was sent between a snapshot and
// the first delivery. The resync asks after the first event held, not from 0,
// because a core that answers no start (2.0.24 and before) replays from what
// it is asked after: so asked, it never sends what came before the subscriber
// joined, and the stream starts where that first event put it once the origin
// answers without a start (broadcast_floor, broadcast_pending_replayed).
//
// broadcast_inbound_action is what the receiver does with a sequenced event:
// "drop" a duplicate; "buffer" anything past a hole, an event this receiver
// must not apply included, since advancing over the hole hides it from resync
// and classes its replay a duplicate; "skip" (advance and ack, no handler) an
// in-order event this receiver must not apply; else "apply".
func broadcast_inbound_action(class string, skip bool) string {
	switch class {
	case "duplicate":
		return "drop"
	case "gap":
		return "buffer"
	}
	if skip {
		return "skip"
	}
	return "apply"
}

func broadcast_inbound_class(last, bseq int64) string {
	if bseq <= last {
		return "duplicate"
	}
	if bseq > last+1 {
		return "gap"
	}
	return "apply"
}

// broadcast_stall_age is how long a stream may gap on an unmoved watermark
// before warning; a healing stream's advances as resync replies land.
// broadcast_stall_repeat is the re-warn cadence. var so tests can lower them.
var broadcast_stall_age int64 = 6 * 3600
var broadcast_stall_repeat int64 = 86400

// broadcast_stall_maximum bounds the tracking map; broadcast_stall_idle drops
// entries nothing re-notes for that long. The key is unsigned and noted before
// any app handler runs, so an invented-key peer would grow the map unbounded.
const broadcast_stall_maximum = 10000
const broadcast_stall_idle = int64(3600)

type broadcast_stall struct {
	first     int64 // when this watermark value first produced a gap
	watermark int64 // received.last at that moment
	warned    int64 // last warn unix, 0 = not yet warned
	seen      int64 // last note, for the idle sweep
}

// broadcast_stalls tracks gapping streams by broadcast_stream_tag. Entries
// reset whenever the watermark moves, so a healed stream can never cause a
// false warn. Guarded by a lock rather than left to the per-(user, app)
// worker's serialisation, because the sweep runs on the manager goroutine.
var (
	broadcast_stall_lock sync.Mutex
	broadcast_stalls     = map[string]*broadcast_stall{}
)

// broadcast_stream_tag names one stream a user's app receives: the peer it
// comes from, the entity that sends it, and its key. Every member of a chat
// sends its own stream under the chat's key, numbered from 1 in that member's
// own database, so two members on one server are two streams, and every
// in-memory record of a stream is kept under all three.
func broadcast_stream_tag(user, app, peer, entity, key string) string {
	return user + "|" + app + "|" + peer + "|" + entity + "|" + key
}

// broadcast_stall_note is called from the events.go gap branch on every
// buffered or NACKed gap event. It warns once the same watermark has
// been gapping for broadcast_stall_age, then once per repeat window.
func broadcast_stall_note(user, app, peer, entity, key string, watermark, sequence int64) {
	first, should := broadcast_stall_record(broadcast_stream_tag(user, app, peer, entity, key), watermark)
	if !should {
		return
	}
	warn("Broadcast stream stalled: (peer=%q, entity=%q, key=%q) for user %q app %q has been gapping for %.1f hours with the received watermark stuck at %d (incoming sequence %d); resync is not healing it.", peer, entity, key, user, app, float64(now()-first)/3600, watermark, sequence)
}

// broadcast_stall_record updates id's entry and reports the stall's start
// time when this note is the one that should warn.
func broadcast_stall_record(id string, watermark int64) (int64, bool) {
	broadcast_stall_lock.Lock()
	defer broadcast_stall_lock.Unlock()

	now := now()
	stall, tracked := broadcast_stalls[id]
	if !tracked || stall.watermark != watermark {
		// A stream already tracked always gets its reset; a new one only
		// when there is room. Refusing past the ceiling costs the
		// diagnostic for streams that begin stalling mid-flood, which is
		// the right trade against a map that grows without limit.
		if tracked || len(broadcast_stalls) < broadcast_stall_maximum {
			broadcast_stalls[id] = &broadcast_stall{first: now, watermark: watermark, seen: now}
		}
		return 0, false
	}
	stall.seen = now
	if now-stall.first < broadcast_stall_age {
		return 0, false
	}
	if stall.warned != 0 && now-stall.warned < broadcast_stall_repeat {
		return 0, false
	}
	stall.warned = now
	return stall.first, true
}

// broadcast_stall_clear drops a stream's tracking once it demonstrably
// healed. Called from broadcast_advance_local; the watermark reset above
// already prevents a false warn, so this is purely about not retaining an
// entry for a stream that is fine.
func broadcast_stall_clear(user, app, peer, entity, key string) {
	broadcast_stall_lock.Lock()
	defer broadcast_stall_lock.Unlock()
	delete(broadcast_stalls, broadcast_stream_tag(user, app, peer, entity, key))
}

// broadcast_stall_sweep drops entries nothing has re-noted for
// broadcast_stall_idle.
func broadcast_stall_sweep() {
	broadcast_stall_lock.Lock()
	defer broadcast_stall_lock.Unlock()
	cutoff := now() - broadcast_stall_idle
	for id, stall := range broadcast_stalls {
		if stall.seen < cutoff {
			delete(broadcast_stalls, id)
		}
	}
}

// ErrBroadcastPendingFull signals a full receiver pending buffer: transient
// backpressure the sender must retry, never drop (it deletes the queue row on
// ACK). worker_failure_reason matches the sentinel, so a reword cannot flip it.
var ErrBroadcastPendingFull = errors.New("broadcast pending buffer full")

// mochi.broadcast.* - sequenced broadcast with a durable log, so a subscriber
// can have what it missed replayed by the origin. Each builtin's own comment
// below is its documentation; this lists them.
//
// Sender side:
//
//	mochi.broadcast.send(from, key, subscribers, service, event, data, exclude=None) -> int
//	handle.broadcast(...) on a mochi.db.transaction() handle, sent when it commits
//	mochi.broadcast.head(key) -> int
//	mochi.broadcast.subscriber.add(key, subscriber) -> bool
//	mochi.broadcast.subscriber.remove(key, subscriber) -> bool
//
// Receiver side:
//
//	mochi.broadcast.advance(sender, key, sequence, entity=None) -> None
//	mochi.broadcast.seen(key) -> int
//	mochi.broadcast.touch(key) -> None
//
// The receive wrapper in Event.route applies every inbound event carrying
// _key and _sequence against the watermark of its stream - the peer it came
// from, the entity that sent it and its key: a duplicate is dropped, an event
// past a hole is buffered in pending and acknowledged while a resync is asked
// for (only a full buffer refuses it, for the sender to retry), and the
// watermark advances once the handler succeeds.
//
// Tables, in the app's system database (app.db), laid by its versioned steps:
//
//	sequence(key, peer, last)                         the sender's counter per key
//	log(key, peer, sequence, event, data, created)    what the sender can replay
//	acknowledged(key, peer, subscriber, last)         how far each subscriber has applied
//	subscribed(key, peer, subscriber, updated, since) who may replay, and from where (-1: not known)
//	received(sender, entity, key, last, seen, kept)   the receiver's watermark per stream
//	held(sender, positions)                           the positions not kept per peer
//	pending(peer, source, key, sequence, ...)         the receiver's out-of-order buffer
//	buffered(peer, bytes)                             what pending holds per peer
var api_broadcast = sls.FromStringDict(sl.String("mochi.broadcast"), sl.StringDict{
	"head":    sl.NewBuiltin("mochi.broadcast.head", api_broadcast_head),
	"seen":    sl.NewBuiltin("mochi.broadcast.seen", api_broadcast_seen),
	"advance": sl.NewBuiltin("mochi.broadcast.advance", api_broadcast_advance),
	"touch":   sl.NewBuiltin("mochi.broadcast.touch", api_broadcast_touch),
	"send":    sl.NewBuiltin("mochi.broadcast.send", api_broadcast_send),
	"subscriber": sls.FromStringDict(sl.String("mochi.broadcast.subscriber"), sl.StringDict{
		"add":    sl.NewBuiltin("mochi.broadcast.subscriber.add", api_broadcast_subscriber_add),
		"remove": sl.NewBuiltin("mochi.broadcast.subscriber.remove", api_broadcast_subscriber_remove),
	}),
})

const broadcast_log_age = 7 * 86400

func broadcast_sequence_table_create(db *DB) {
	db.create("sequence", "create table if not exists sequence (key text not null, peer text not null, last integer not null default 0, primary key (key, peer))")
}

func broadcast_received_table_create(db *DB) {
	db.create("received", "create table if not exists received (sender text not null, key text not null, last integer not null default 0, seen integer not null default 0, primary key (sender, key))")
	// Idle-resync (#165): seen = host-local time of the last applied broadcast
	// for (sender, key); an app.db laid before it gains it here.
	if exists, _ := db.exists("select 1 from pragma_table_info('received') where name='seen'"); !exists {
		db.exec("alter table received add column seen integer not null default 0")
	}
}

// broadcast_log_table_create lays the log table in app.db, part of
// system_upgrade_1. No backfill: an app adopting broadcast late leaves
// subscribers to the per-app request_resync.
func broadcast_log_table_create(db *DB) {
	db.create("log", "create table if not exists log (key text not null, peer text not null, sequence integer not null, event text not null, data text not null, created integer not null, primary key (key, peer, sequence))")
	db.create("log_created", "create index if not exists log_created on log(created)")
}

func broadcast_acknowledged_table_create(db *DB) {
	db.create("acknowledged", "create table if not exists acknowledged (key text not null, peer text not null, subscriber text not null, last integer not null default 0, primary key (key, peer, subscriber))")
}

func broadcast_subscribed_table_create(db *DB) {
	db.create("subscribed", "create table if not exists subscribed (key text not null, peer text not null, subscriber text not null, updated integer not null default 0, primary key (key, peer, subscriber))")
}

// system_upgrade_3 keys a subscriber's broadcast state on the entity that sends
// each stream as well as the peer it comes from: received gains the entity in
// its key, and pending, which already held it as source, is keyed on it. A row
// laid before names no entity and goes to the key's own, which is exactly the
// stream for every app that broadcasts from the entity it keys on; a stream
// sent from another entity, a chat member's, takes its position from that row
// on first sight (broadcast_received_inbound). The step also records where each
// subscriber's reading of a stream starts (subscribed.since, 0 for those
// recorded before, which leaves them as they were), and keeps what pending
// holds per peer in buffered, by triggers, so the buffer's byte budget is read
// without a scan of the table. One transaction, so a rebuild cut short leaves
// the file as it was; it and the statements in it are frozen.
func system_upgrade_3(db *DB) error {
	tx, err := db.internal.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var done int
	if err := tx.QueryRow("select count(*) from sqlite_master where type='table' and name='buffered'").Scan(&done); err != nil {
		return err
	}
	if done > 0 {
		return nil
	}
	for _, statement := range []string{
		"create table received_entity (sender text not null, entity text not null, key text not null, last integer not null default 0, seen integer not null default 0, primary key (sender, entity, key))",
		"insert into received_entity (sender, entity, key, last, seen) select sender, case when sender='' then '' else key end, key, last, seen from received",
		"drop table received",
		"alter table received_entity rename to received",
		"create table pending_entity (peer text not null, source text not null, key text not null, sequence integer not null, target text not null, service text not null, event text not null, message text not null default '', sender_app text not null default '', sender_services text not null default '', content blob not null, received integer not null, primary key (peer, source, key, sequence))",
		"insert into pending_entity (peer, source, key, sequence, target, service, event, message, sender_app, sender_services, content, received) select peer, source, key, sequence, target, service, event, message, sender_app, sender_services, content, received from pending",
		"drop table pending",
		"alter table pending_entity rename to pending",
		"alter table subscribed add column since integer not null default 0",
		"create table buffered (peer text not null primary key, bytes integer not null default 0)",
		"insert into buffered (peer, bytes) select peer, sum(length(content)) from pending group by peer",
		"create trigger pending_buffered_insert after insert on pending begin insert into buffered (peer, bytes) values (new.peer, length(new.content)) on conflict(peer) do update set bytes = buffered.bytes + excluded.bytes; end",
		"create trigger pending_buffered_delete after delete on pending begin update buffered set bytes = bytes - length(old.content) where peer = old.peer; delete from buffered where peer = old.peer and bytes <= 0; end",
	} {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("%s: %w", statement, err)
		}
	}
	return tx.Commit()
}

// system_upgrade_5 marks where each subscriber recorded before starts were
// kept begins reading as not known (subscribed.since -1), in place of the 0
// system_upgrade_3 gave it, which let a subscriber with no position yet be
// replayed the stream from its first event, what was sent before it joined
// included. A subscriber whose start is not known starts where its own first
// event put it, as every receiver did before, so it is answered the point it
// asks after (broadcast_resync). Not the stream's head: what was queued to a
// subscriber offline at the upgrade is past its start and below the head. The
// marker row (subscriber "") reads from nowhere and is left. It and the
// statement in it are frozen.
func system_upgrade_5(db *DB) error {
	return db.exec_e("update subscribed set since=-1 where subscriber<>'' and since=0")
}

// system_upgrade_6 writes the marker row (subscriber "") of every stream this
// host has sent, which broadcast_log_append now writes with a stream's first
// log row: a send to an empty subscriber list wrote none, and the resync gate
// read a stream with no marker as open to anyone who named its key. The gate
// now refuses a stream with no marker, so each one sent before must have its
// own. It and the statement in it are frozen.
func system_upgrade_6(db *DB) error {
	moment := now()
	return db.exec_e("insert or ignore into subscribed (key, peer, subscriber, updated) select key, peer, '', ? from sequence union select key, peer, '', ? from log", moment, moment)
}

// system_upgrade_7 marks the positions that room for another is never made
// from, and counts the rest per peer. A position is kept (received.kept) when
// its stream is the key's own and the app has touched the key, as every app
// following another's entity does when it subscribes (broadcast_received_kept).
// held counts the positions not kept that each peer holds, and under no sender
// all of them, by triggers, so neither the bound on them nor the peer holding
// the most is a scan of received (broadcast_received_room). received_seen
// finds a peer's position stamped longest ago, and received_key the positions
// of a key its touch marks. One transaction, so a step cut short leaves the
// file as it was; it and the statements in it are frozen.
func system_upgrade_7(db *DB) error {
	tx, err := db.internal.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var done int
	if err := tx.QueryRow("select count(*) from sqlite_master where type='table' and name='held'").Scan(&done); err != nil {
		return err
	}
	if done > 0 {
		return nil
	}
	for _, statement := range []string{
		"alter table received add column kept integer not null default 0",
		"update received set kept=1 where sender<>'' and entity=key and key in (select key from received where sender='' and entity='')",
		"create index received_seen on received(sender, kept, seen)",
		"create index received_key on received(key, entity)",
		"create table held (sender text not null primary key, positions integer not null default 0)",
		"create index held_positions on held(positions, sender)",
		"insert into held (sender, positions) select sender, count(*) from received where sender<>'' and kept=0 group by sender",
		"insert into held (sender, positions) select '', count(*) from received where sender<>'' and kept=0 having count(*) > 0",
		"create trigger received_held_insert after insert on received when new.sender<>'' and new.kept=0 begin insert into held (sender, positions) values (new.sender, 1), ('', 1) on conflict(sender) do update set positions = held.positions + 1; end",
		"create trigger received_held_delete after delete on received when old.sender<>'' and old.kept=0 begin update held set positions = positions - 1 where sender in (old.sender, ''); delete from held where sender in (old.sender, '') and positions <= 0; end",
		"create trigger received_held_kept after update of kept on received when new.sender<>'' and old.kept=0 and new.kept<>0 begin update held set positions = positions - 1 where sender in (new.sender, ''); delete from held where sender in (new.sender, '') and positions <= 0; end",
		"create trigger received_held_released after update of kept on received when new.sender<>'' and old.kept<>0 and new.kept=0 begin insert into held (sender, positions) values (new.sender, 1), ('', 1) on conflict(sender) do update set positions = held.positions + 1; end",
	} {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("%s: %w", statement, err)
		}
	}
	return tx.Commit()
}

// A subscription record expires on the same clock as the hard log cap: the gate
// must never refuse a replay the log can still serve. This is garbage
// collection, not revocation - subscriber.remove is what revokes.
const broadcast_subscribed_age = broadcast_log_age_maximum

// broadcast_subscribed_record unions `subscribers` into the (key, peer) record
// set and drops records past the expiry. Union, never replacement: apps
// legitimately send to a partial list, so replacing would refuse a resync to a
// member merely left out. broadcast_subscribed_refresh throttles the rewrites.
// sequence is the broadcast being sent to them: a subscriber new to the set
// reads the stream from it, and is never replayed what came before it.
const broadcast_subscribed_refresh = 86400

func broadcast_subscribed_record(db *DB, key, peer string, subscribers []string, sequence int64) {
	if key == "" || peer == "" || len(subscribers) == 0 {
		return
	}
	since := max(sequence-1, 0)
	now := now()

	// One read to find what is already fresh, so the steady state writes
	// nothing at all.
	fresh := map[string]bool{}
	rows, _ := db.rows("select subscriber from subscribed where key=? and peer=? and updated > ?", key, peer, now-broadcast_subscribed_refresh)
	for _, row := range rows {
		if name, ok := row["subscriber"].(string); ok {
			fresh[name] = true
		}
	}

	// Marker row, subscriber "": records that this host has sent the stream,
	// written with its first log row (broadcast_log_append) and refreshed here
	// so the expiry below never takes it. The gate refuses an empty subscriber.
	if !fresh[""] {
		db.exec("insert into subscribed (key, peer, subscriber, updated) values (?, ?, '', ?) on conflict(key, peer, subscriber) do update set updated = excluded.updated", key, peer, now)
	}
	for _, subscriber := range subscribers {
		if subscriber == "" || fresh[subscriber] {
			continue
		}
		// since only on the insert: a refresh never moves where a subscriber
		// already in the set starts.
		db.exec("insert into subscribed (key, peer, subscriber, updated, since) values (?, ?, ?, ?, ?) on conflict(key, peer, subscriber) do update set updated = excluded.updated", key, peer, subscriber, now, since)
	}
	db.exec("delete from subscribed where key=? and peer=? and updated < ?", key, peer, now-broadcast_subscribed_age)
}

// broadcast_subscribed_add records a subscriber without sending to them: a
// member/add broadcast goes to the EXISTING members, so the joiner is absent
// from the event that admits them and would be refused a resync. Does not
// write the marker: a stream that has sent nothing has nothing to replay, and
// admits its subscribers from its first send. A new subscriber reads the
// stream from its head now: what was sent before it joined is not replayed to
// it.
func broadcast_subscribed_add(db *DB, key, peer, subscriber string) bool {
	if key == "" || peer == "" || subscriber == "" {
		return false
	}
	existed, _ := db.exists("select 1 from subscribed where key=? and peer=? and subscriber=?", key, peer, subscriber)
	db.exec("insert into subscribed (key, peer, subscriber, updated, since) values (?, ?, ?, ?, ?) on conflict(key, peer, subscriber) do update set updated = excluded.updated", key, peer, subscriber, now(), broadcast_head(db, key, peer))
	return !existed
}

// broadcast_subscribed_since is the sequence after which subscriber reads the
// (key, peer) stream: what it was sent before is not its to replay. -1 for a
// subscriber recorded before this was kept (system_upgrade_5), whose start is
// where its first event put it; 0 for one not recorded at all.
func broadcast_subscribed_since(db *DB, key, peer, subscriber string) int64 {
	return db.integer64("select coalesce(max(since), 0) from subscribed where key=? and peer=? and subscriber=?", key, peer, subscriber)
}

// broadcast_head is the last sequence this host has sent on the (key, peer)
// stream of the user whose system database db is, 0 for none.
func broadcast_head(db *DB, key, peer string) int64 {
	return db.integer64("select coalesce(max(last), 0) from sequence where key=? and peer=?", key, peer)
}

// broadcast_subscribed_allowed reports whether `subscriber` may read the (key,
// peer) stream: one this host has sent, which its marker row records, and that
// fans out to the subscriber. A stream with no marker has sent nothing and
// admits no one, whoever names its key.
func broadcast_subscribed_allowed(db *DB, key, peer, subscriber string) bool {
	if subscriber == "" {
		return false
	}
	marked, _ := db.exists("select 1 from subscribed where key=? and peer=? and subscriber=''", key, peer)
	if !marked {
		return false
	}
	allowed, _ := db.exists("select 1 from subscribed where key=? and peer=? and subscriber=?", key, peer, subscriber)
	return allowed
}

// broadcast_received_get is the receiver's watermark for the stream from
// entity on peer under key: the highest sequence applied, 0 for none.
func broadcast_received_get(db *DB, peer, entity, key string) int64 {
	return db.integer64("select coalesce(max(last), 0) from received where sender=? and entity=? and key=?", peer, entity, key)
}

// broadcast_received_anchored reports whether the stream from entity on peer
// under key has a position, 0 included: one without has applied nothing and
// does not yet know where its reading starts.
func broadcast_received_anchored(db *DB, peer, entity, key string) bool {
	anchored, _ := db.exists("select 1 from received where sender=? and entity=? and key=?", peer, entity, key)
	return anchored
}

// broadcast_received_inbound is the watermark an inbound event of sequence is
// classed against. A stream seen for the first time whose sender is not the
// key's own entity, under a key this receiver already held a position for
// before streams were told apart by their sender (system_upgrade_3), takes its
// position from that row: at most that position, and never past the event in
// hand, since that row was the highest any sender on the peer had reached and
// a member whose stream was behind it would otherwise stay silent until it
// caught up. The position is written, so the classifier and the drain see it,
// and what the stream holds buffered at or below it goes: the drain never
// reaches a row below its cursor, and one left would count against the peer's
// share of the buffer for good. sequence is the event in hand, or for the
// pending GC the lowest the stream holds.
func broadcast_received_inbound(db *DB, peer, entity, key string, sequence int64) int64 {
	if row, _ := db.row("select last from received where sender=? and entity=? and key=?", peer, entity, key); row != nil || entity == key {
		return row_int(row, "last")
	}
	shared := db.integer64("select coalesce(max(last), 0) from received where sender=? and entity=? and key=?", peer, key, key)
	if shared <= 0 || !broadcast_received_room(db, peer, false) {
		return 0
	}
	last := min(shared, sequence-1)
	db.exec("insert or ignore into received (sender, entity, key, last, seen) values (?, ?, ?, ?, ?)", peer, entity, key, last, now())
	broadcast_pending_sweep(db, peer, entity, key)
	return last
}

// broadcast_seen_get returns the host-local time of the most recent applied
// broadcast on the stream key's own entity sends, from whichever peer, so an
// owner moving host needs no special handling, or of the app's own touch for
// key. Another sender's stream under the same key does not count: anyone can
// send an event under any key, and one that kept the key fresh would hold off
// the idle resync this gates.
func broadcast_seen_get(db *DB, key string) int64 {
	return db.integer64("select coalesce(max(seen), 0) from received where key=? and (entity=? or (sender='' and entity=''))", key, key)
}

// broadcast_touch_local stamps seen=now for key without an applied broadcast
// (subscribe / re-subscribe / full resync, and non-broadcast apps). Uses a
// sentinel row with no sender and no entity, so it never collides with a
// stream's position row or the gap detector. The key's own stream is the
// app's from then on, so its positions are kept (broadcast_received_kept),
// those it already holds included.
func broadcast_touch_local(db *DB, key string) {
	db.exec("insert into received (sender, entity, key, last, seen) values ('', '', ?, 0, ?) on conflict(sender, entity, key) do update set seen = excluded.seen", key, now())
	db.exec("update received set kept=1 where key=? and entity=? and sender<>'' and kept=0", key, key)
}

// broadcast_advance_local is the public advance of the stream from entity on
// peer under key: bump received, clear the in-flight resync gate, then drain
// any pending rows that chain onto it.
func broadcast_advance_local(db *DB, peer, entity, key string, sequence int64) {
	broadcast_advance_local_simple(db, peer, entity, key, sequence)
	// Any advance is evidence resync is producing replies, so clear the gate and
	// let the next gap-detection fire immediately. db_app_system binds the user
	// and app to every handle it opens.
	if db.user != nil && db.user.UID != "" && db.app != nil {
		broadcast_resync_clear(db.user.UID, db.app.id, peer, entity, key)
		broadcast_stall_clear(db.user.UID, db.app.id, peer, entity, key)
	}
	// Pull in any buffered events that now chain onto received.last.
	// Common case is "nothing pending" - one indexed SELECT.
	broadcast_pending_drain_chain(db, peer, entity, key)
}

// broadcast_advance_local_simple is the bare advance with no drain recursion,
// called by broadcast_pending_drain_chain so its own advance does not re-enter
// the drain loop. Keep the SQL in sync with the public advance above.
func broadcast_advance_local_simple(db *DB, peer, entity, key string, sequence int64) {
	kept := false
	if !broadcast_received_anchored(db, peer, entity, key) {
		kept = broadcast_received_kept(db, entity, key)
		if !broadcast_received_room(db, peer, kept) {
			debug("Broadcast not keeping a position for (peer=%q, entity=%q, key=%q): the peer holds %d streams", peer, entity, key, broadcast_received_streams_maximum)
			return
		}
	}
	// seen = now() stamps the host-local idle-resync (#165) signal on every
	// applied broadcast - one chokepoint covering every app and event type.
	// now() computed in Go, not in SQL, so tests can control it.
	stamp := now()
	db.exec("insert into received (sender, entity, key, last, seen, kept) values (?, ?, ?, ?, ?, ?) on conflict(sender, entity, key) do update set last = max(received.last, excluded.last), seen = excluded.seen", peer, entity, key, sequence, stamp, kept)
	if entity == key {
		// A kept stream renews the touch that keeps it (broadcast_touch_kept),
		// at most once in broadcast_touch_refresh, with the stamp its position
		// has, so the key reads no fresher (broadcast_seen_get).
		db.exec("insert into received (sender, entity, key, last, seen) select '', '', key, 0, seen from received where sender=? and entity=? and key=? and kept<>0 on conflict(sender, entity, key) do update set seen=excluded.seen where received.seen<excluded.seen-?", peer, entity, key, broadcast_touch_refresh)
	}
}

// broadcast_touch_refresh is the longest a kept stream's advances go without
// renewing the touch that keeps it (broadcast_advance_local_simple), so a
// busy stream writes it once in that time, not with every event.
const broadcast_touch_refresh = 86400

// broadcast_touch_kept is how long the app's touch of a key keeps the key's
// own stream (broadcast_received_kept) once neither the app nor the stream
// has stamped it: twice a position's own life (broadcast_received_expire).
// Apps touch a key they follow when they subscribe, fill or resync it after
// it has been idle, never while its stream keeps arriving, so the stream's
// kept advances renew the touch; and a stream silent past a position's life
// comes back to a position written afresh, which the touch, outliving the
// old one, still keeps. A key neither stamps for this long is followed no
// more as far as the server can tell, and its stream comes back as any other.
const broadcast_touch_kept = 2 * broadcast_log_age_maximum

// broadcast_received_kept reports whether a new position of the stream entity
// sends under key is kept: the key's own stream, of a key the app has touched
// (mochi.broadcast.touch), as every app following another's entity does when
// it subscribes. Anyone may send under any key from an entity of their own, so
// no other stream is.
func broadcast_received_kept(db *DB, entity, key string) bool {
	if entity != key {
		return false
	}
	touched, _ := db.exists("select 1 from received where sender='' and entity='' and key=?", key)
	return touched
}

// The queries broadcast_received_room reads the bounds with and makes room
// by: how many positions a peer holds, those not kept read from held and
// those kept counted, which only the app's touches make; how many positions
// not kept every peer holds together (held, the row with no sender); and the
// deletion of the one stamped longest ago of the peer holding the most of
// them. Each is a lookup by index, never a scan of received or of a peer's
// positions not kept.
const (
	broadcast_received_peer_total = "select coalesce((select positions from held where sender=?), 0) + (select count(*) from received where sender=? and kept>0)"
	broadcast_received_held_total = "select coalesce(max(positions), 0) from held where sender=''"
	broadcast_received_evict      = "delete from received where rowid=(select rowid from received where sender=(select sender from held where sender<>'' order by positions desc, sender desc limit 1) and kept=0 order by seen limit 1)"
)

// broadcast_received_room reports whether a new position may be written for a
// stream from peer, kept as broadcast_received_kept answers for it: not once
// the peer holds broadcast_received_streams_maximum. Past
// broadcast_received_maximum positions not kept, one not kept takes the place
// of the one stamped longest ago of the peer holding the most: peers minting
// ids to hold positions displace one another, never a position kept, the
// app's own touches (no sender), or the streams of a peer holding fewer.
func broadcast_received_room(db *DB, peer string, kept bool) bool {
	if db.integer(broadcast_received_peer_total, peer, peer) >= broadcast_received_streams_maximum {
		return false
	}
	if kept {
		return true
	}
	for over := db.integer(broadcast_received_held_total) - broadcast_received_maximum + 1; over > 0; over-- {
		if err := db.exec_e(broadcast_received_evict); err != nil {
			debug("Broadcast not keeping a position for a stream from %q: no room made: %v", peer, err)
			return false
		}
	}
	return true
}

// broadcast_received_expire deletes the positions that nothing has stamped
// for broadcast_log_age_maximum: past it the origin's log no longer holds
// what came after them, so a stream that returns asks its start afresh
// (broadcast_resync_point), and nothing else ever deletes a position. The
// app's own touches go after broadcast_touch_kept. Run on the hourly walk of
// every app.db (broadcast_pending_stalled).
func broadcast_received_expire(db *DB) {
	moment := now()
	if err := db.exec_e("delete from received where seen<? and (sender<>'' or seen<?)", moment-broadcast_log_age_maximum, moment-broadcast_touch_kept); err != nil {
		debug("Broadcast positions not expired: %v", err)
	}
}

// broadcast_payload_decode reads a stored broadcast-log payload back, keeping
// whole numbers whole: the log is JSON, where a plain Unmarshal makes every
// number a float64 and an app validating an integer field by pattern rejects
// "1.7534e+09". The live path carries CBOR, so this makes replay match
// delivery.
func broadcast_payload_decode(raw string, target any) error {
	decoder := json.NewDecoder(bytes.NewReader([]byte(raw)))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return err
	}
	value = json_integers_restore(value)

	switch out := target.(type) {
	case *any:
		*out = value
	case *map[string]any:
		mapped, _ := value.(map[string]any)
		*out = mapped
	default:
		return fmt.Errorf("unsupported decode target %T", target)
	}
	return nil
}

// json_integers_restore walks a decoded JSON value and turns every
// json.Number back into an int64 where it is integral, a float64 otherwise.
func json_integers_restore(value any) any {
	switch v := value.(type) {
	case json.Number:
		if whole, err := v.Int64(); err == nil {
			return whole
		}
		fractional, err := v.Float64()
		if err != nil {
			return v.String()
		}
		return fractional
	case map[string]any:
		for key, item := range v {
			v[key] = json_integers_restore(item)
		}
		return v
	case []any:
		for i, item := range v {
			v[i] = json_integers_restore(item)
		}
		return v
	}
	return value
}

// broadcast_log_append allocates the next sequence of the (key, peer) stream
// and writes its log row in one transaction, and returns the sequence. A
// sequence that was allocated and never logged would be a hole no replay can
// fill; failing, nothing is allocated and the error is returned, for the send
// to refuse before anything is fanned out. A row already at the sequence means
// the counter and the log disagree, and fails the append too.
func broadcast_log_append(db *DB, key, peer, event string, data []byte) (int64, error) {
	broadcast_log_age_trim(db, key, peer)
	// Immediate (db_transaction_options), so the write lock is taken before
	// the counter is read: a concurrent append waits rather than failing on
	// its first write.
	tx, err := db.internal.BeginTx(context.Background(), db_transaction_options)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var sequence int64
	if err := tx.QueryRow("insert into sequence (key, peer, last) values (?, ?, 1) on conflict(key, peer) do update set last = sequence.last + 1 returning last", key, peer).Scan(&sequence); err != nil {
		return 0, fmt.Errorf("allocating a sequence for (key=%q, peer=%q): %w", key, peer, err)
	}
	if _, err := tx.Exec("insert into log (key, peer, sequence, event, data, created) values (?, ?, ?, ?, ?, ?)", key, peer, sequence, event, string(data), now()); err != nil {
		return 0, fmt.Errorf("logging sequence %d of (key=%q, peer=%q): %w", sequence, key, peer, err)
	}
	// The stream's marker, whatever the send's subscriber list: the resync gate
	// admits no one to a stream without it (broadcast_subscribed_allowed), a
	// joiner recorded by subscriber.add included.
	if _, err := tx.Exec("insert into subscribed (key, peer, subscriber, updated) values (?, ?, '', ?) on conflict(key, peer, subscriber) do nothing", key, peer, now()); err != nil {
		return 0, fmt.Errorf("marking (key=%q, peer=%q): %w", key, peer, err)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return sequence, nil
}

// broadcast_log_age_maximum is the hard retention cap: an ack floor protects
// rows past broadcast_log_age, but only this long, else one dead subscriber
// grows the log forever. Evicting past a floor forces a re-fetch, and warns
// only when a subscriber losing rows is still reachable - one suspended as
// unreachable is already known dead, and this is the expected end of it.
const broadcast_log_age_maximum = 4 * broadcast_log_age

// broadcast_log_age_trim deletes log rows older than the age cap for the given
// (key, peer). Called on send; no-op when nothing's aged out.
func broadcast_log_age_trim(db *DB, key, peer string) {
	// The age trim respects the lowest acknowledged subscriber floor: trimming
	// rows a live subscriber still needs turns its fillable gap into an unfillable
	// one. With no acknowledged subscriber there is no floor.
	floor := int64(0)
	if row, _ := db.row("select min(last) as m from acknowledged where key=? and peer=?", key, peer); row != nil {
		if m, ok := row["m"].(int64); ok && m > 0 {
			floor = m
		}
	}
	if floor == 0 {
		db.exec("delete from log where key=? and peer=? and created < ?", key, peer, now()-broadcast_log_age)
		return
	}
	db.exec("delete from log where key=? and peer=? and created < ? and sequence <= ?", key, peer, now()-broadcast_log_age, floor)
	if pinned, _ := db.exists("select 1 from log where key=? and peer=? and created < ? limit 1", key, peer, now()-broadcast_log_age_maximum); pinned {
		// The subscribers losing rows are those acknowledged below the newest
		// evicted sequence.
		top := db.integer64("select max(sequence) from log where key=? and peer=? and created<?", key, peer, now()-broadcast_log_age_maximum)
		reachable := []string{}
		rows, _ := db.rows("select subscriber from acknowledged where key=? and peer=? and last<?", key, peer, top)
		for _, row := range rows {
			if subscriber, _ := row["subscriber"].(string); subscriber != "" && !health_suspended(subscriber) {
				reachable = append(reachable, subscriber)
			}
		}
		if len(reachable) > 0 {
			warn("Broadcast log for (key=%q, peer=%q) evicting rows past the hard retention cap that reachable subscribers still need (lowest ack floor %d): %s. They will skip the lost span and re-fetch on their next resync.", key, peer, floor, strings.Join(reachable, ", "))
		} else {
			info("Broadcast log for (key=%q, peer=%q) evicting rows past the hard retention cap; every subscriber that still needs them (lowest ack floor %d) is suspended as unreachable", key, peer, floor)
		}
		db.exec("delete from log where key=? and peer=? and created < ?", key, peer, now()-broadcast_log_age_maximum)
		// Drop ack floors the surviving log can no longer replay to. A live
		// subscriber re-inserts its row on the next ack; a floor left by one that is
		// gone for good would pin the trim and this warning forever.
		if row, _ := db.row("select min(sequence) as m from log where key=? and peer=?", key, peer); row != nil {
			if oldest, ok := row["m"].(int64); ok {
				db.exec("delete from acknowledged where key=? and peer=? and last+1 < ?", key, peer, oldest)
			} else {
				// The eviction emptied the log: no floor is replayable.
				db.exec("delete from acknowledged where key=? and peer=?", key, peer)
			}
		}
	}
}

// broadcast_log_ack_trim deletes log rows below the minimum ack across all
// subscribers for (key, peer). Called from the acknowledge handler
// after acknowledged is updated.
func broadcast_log_ack_trim(db *DB, key, peer string) {
	row, _ := db.row("select min(last) as m from acknowledged where key=? and peer=?", key, peer)
	if row == nil {
		return
	}
	last, ok := row["m"].(int64)
	if !ok || last <= 0 {
		return
	}
	db.exec("delete from log where key=? and peer=? and sequence < ?", key, peer, last)
}

// mochi.broadcast.subscriber.add(key, subscriber) -> bool: record a subscriber
// of this host's (key) stream without sending to them. Returns whether the
// record is new. Call this when a member joins: a member/add broadcast goes to
// the existing members, so the joiner is absent from the event admitting them.
func api_broadcast_subscriber_add(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var key, subscriber string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "key", &key, "subscriber", &subscriber); err != nil {
		return nil, err
	}
	if key == "" {
		return sl_error(fn, "key must be non-empty")
	}
	if len(key) > broadcast_key_maximum {
		return sl_error(fn, "key over %d bytes", broadcast_key_maximum)
	}
	if !valid(subscriber, "entity") {
		return sl_error(fn, "subscriber must be an entity")
	}

	user, _ := principal_storage(t)
	app, _ := t.Local("app").(*App)
	if user == nil || app == nil {
		return sl_error(fn, "no user/app context")
	}

	db := db_app_system(user, app)
	defer db.close()
	if db == nil {
		return sl_error(fn, "no system database")
	}
	return sl.Bool(broadcast_subscribed_add(db, key, net_id, subscriber)), nil
}

// mochi.broadcast.subscriber.remove(key, subscriber) -> bool: revoke a
// subscriber's replay access to this host's (key) stream, scoped to (key,
// net_id). Returns whether a record was removed. Dropping someone from the send
// list stops deliveries but not replay; this is what revokes immediately.
func api_broadcast_subscriber_remove(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var key, subscriber string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "key", &key, "subscriber", &subscriber); err != nil {
		return nil, err
	}
	if key == "" {
		return sl_error(fn, "key must be non-empty")
	}
	if len(key) > broadcast_key_maximum {
		return sl_error(fn, "key over %d bytes", broadcast_key_maximum)
	}
	// Not held to valid(entity) as add is: a record add stored before it was
	// checked must still be revocable.
	if subscriber == "" {
		return sl_error(fn, "subscriber must be non-empty")
	}

	user, _ := principal_storage(t)
	app, _ := t.Local("app").(*App)
	if user == nil || app == nil {
		return sl_error(fn, "no user/app context")
	}

	db := db_app_system(user, app)
	defer db.close()
	if db == nil {
		return sl_error(fn, "no system database")
	}
	return sl.Bool(broadcast_subscribed_remove(db, key, net_id, subscriber)), nil
}

// broadcast_subscribed_remove revokes one subscriber's access to (key, peer).
// Returns whether a record was actually removed, so a caller can tell a real
// revocation from a no-op.
func broadcast_subscribed_remove(db *DB, key, peer, subscriber string) bool {
	// Never the marker row, which records the stream, not a subscriber.
	if subscriber == "" {
		return false
	}
	removed, _ := db.exists("select 1 from subscribed where key=? and peer=? and subscriber=?", key, peer, subscriber)
	db.exec("delete from subscribed where key=? and peer=? and subscriber=?", key, peer, subscriber)
	// A revoked subscriber may no longer resync, so its ack floor would only
	// protect rows nobody can be served; left behind, a lagging one pins the log
	// until the hard cap evicts past it.
	db.exec("delete from acknowledged where key=? and peer=? and subscriber=?", key, peer, subscriber)
	broadcast_log_ack_trim(db, key, peer)
	return removed
}

// mochi.broadcast.head(key) -> int: the last sequence the caller has sent on
// its stream under key, 0 for none. A member joining a stream reads it from the
// next one: an app that tells a joiner its head lets the joiner start there
// (mochi.broadcast.advance) without asking for a resync first.
func api_broadcast_head(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var key string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "key", &key); err != nil {
		return nil, err
	}
	if key == "" {
		return sl_error(fn, "key must be non-empty")
	}

	user, _ := principal_storage(t)
	app, _ := t.Local("app").(*App)
	if user == nil || app == nil {
		return sl_error(fn, "no user/app context")
	}

	db := db_app_system(user, app)
	defer db.close()
	if db == nil {
		return sl_error(fn, "no system database")
	}
	return sl.MakeInt64(broadcast_head(db, key, net_id)), nil
}

// mochi.broadcast.seen(key) -> int: host-local time of the most recent applied
// broadcast on the stream key's own entity sends, or of mochi.broadcast.touch
// for key. The idle-resync (#165) gate.
func api_broadcast_seen(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var key string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "key", &key); err != nil {
		return nil, err
	}
	if key == "" {
		return sl_error(fn, "key must be non-empty")
	}

	user, _ := principal_storage(t)
	app, _ := t.Local("app").(*App)
	if user == nil || app == nil {
		return sl.MakeInt(0), nil
	}

	db := db_app_system(user, app)
	defer db.close()
	if db == nil {
		return sl.MakeInt(0), nil
	}
	return sl.MakeInt64(broadcast_seen_get(db, key)), nil
}

// mochi.broadcast.touch(key) -> None: stamp seen=now for key without an applied
// broadcast (subscribe / re-subscribe / full resync, and non-broadcast apps).
func api_broadcast_touch(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var key string
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "key", &key); err != nil {
		return nil, err
	}
	if key == "" {
		return sl_error(fn, "key must be non-empty")
	}
	if len(key) > broadcast_key_maximum {
		return sl_error(fn, "key over %d bytes", broadcast_key_maximum)
	}

	user, _ := principal_storage(t)
	app, _ := t.Local("app").(*App)
	if user == nil || app == nil {
		return sl_error(fn, "no user/app context")
	}

	db := db_app_system(user, app)
	defer db.close()
	if db == nil {
		return sl_error(fn, "no system database")
	}
	broadcast_touch_local(db, key)
	return sl.None, nil
}

// mochi.broadcast.advance(sender, key, sequence, entity=None) -> None: move the
// watermark of the stream entity sends under key from the peer sender to
// sequence, never back. entity defaults to key, the stream an app sends from
// the entity it keys on. Only that stream moves: a value a remote sender
// claimed silences no one but that sender.
func api_broadcast_advance(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	var sender, key, entity string
	var sequence int64
	if err := sl.UnpackArgs(fn.Name(), args, kwargs, "sender", &sender, "key", &key, "sequence", &sequence, "entity?", &entity); err != nil {
		return nil, err
	}
	if sender == "" || key == "" {
		return sl_error(fn, "sender and key must be non-empty")
	}
	if len(key) > broadcast_key_maximum {
		return sl_error(fn, "key over %d bytes", broadcast_key_maximum)
	}
	if entity == "" {
		entity = key
	}
	if !valid(entity, "entity") && entity != key {
		return sl_error(fn, "invalid entity %q", entity)
	}
	if sequence < 0 {
		return sl_error(fn, "sequence must be non-negative")
	}

	user, _ := principal_storage(t)
	app, _ := t.Local("app").(*App)
	if user == nil || app == nil {
		return sl_error(fn, "no user/app context")
	}

	db := db_app_system(user, app)
	defer db.close()
	if db == nil {
		return sl_error(fn, "no system database")
	}
	broadcast_advance_local(db, sender, entity, key, sequence)
	return sl.None, nil
}

// mochi.broadcast.send(from, key, subscribers, service, event, data, exclude=None) -> int
// Allocates a sequence for (key, this_host), logs the event, and fans out one
// mochi.message.send per subscriber carrying _key and _sequence. A subscriber
// is an entity id, or {"id": entity, "peer": peer} to pin delivery when the
// recipient is a private entity the directory cannot resolve. It sends at
// once, so a change a transaction broadcasts this way and then rolls back has
// already reached the subscribers: inside mochi.db.transaction(), broadcast
// with the handle's broadcast, which sends when the transaction commits.
func api_broadcast_send(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (sl.Value, error) {
	broadcast, err := broadcast_prepare(t, fn, args, kwargs)
	if err != nil {
		return sl.None, err
	}

	db := db_app_system(broadcast.user, broadcast.app)
	defer db.close()
	if db == nil {
		return sl_error(fn, "no system database")
	}
	sequence, err := broadcast.send(db)
	if err != nil {
		return sl_error(fn, "not logged: %v", err)
	}
	return sl.MakeInt64(sequence), nil
}

// broadcast_prepared is a broadcast whose arguments are checked and whose rate
// limit is spent, not yet logged or sent: mochi.broadcast.send sends it at
// once, a transaction's broadcast when the transaction commits.
type broadcast_prepared struct {
	user       *User
	app        *App
	from       string
	key        string
	service    string
	event      string
	stream     string
	payload    map[string]any
	body       []byte
	recipients []broadcast_recipient
	recorded   []string
}

// broadcast_recipient is a subscriber a broadcast is sent to, and the peer its
// delivery is pinned to, if any.
type broadcast_recipient struct {
	id   string
	peer string
}

// broadcast_prepare does everything a broadcast does before its log append:
// reads and checks the arguments of mochi.broadcast.send, checks the caller
// owns from, spends the rate limit, encodes the payload and reads the
// subscriber list. A refusal is returned before anything is logged or sent.
func broadcast_prepare(t *sl.Thread, fn *sl.Builtin, args sl.Tuple, kwargs []sl.Tuple) (*broadcast_prepared, error) {
	refuse := func(reason any, values ...any) (*broadcast_prepared, error) {
		_, err := sl_error(fn, reason, values...)
		return nil, err
	}

	var from, key, service, event, exclude string
	var subscribers *sl.List
	var data sl.Value
	if err := sl.UnpackArgs(fn.Name(), args, kwargs,
		"from", &from,
		"key", &key,
		"subscribers", &subscribers,
		"service", &service,
		"event", &event,
		"data", &data,
		"exclude?", &exclude,
	); err != nil {
		return nil, err
	}
	if !valid(from, "entity") {
		return refuse("invalid from %q", from)
	}
	if key == "" {
		return refuse("key must be non-empty")
	}
	if len(key) > broadcast_key_maximum {
		return refuse("key over %d bytes", broadcast_key_maximum)
	}
	if !valid(service, "constant") {
		return refuse("invalid service %q", service)
	}
	if !valid(event, "constant") {
		return refuse("invalid event %q", event)
	}

	user := principal_caller(t)
	app, _ := t.Local("app").(*App)
	if user == nil || app == nil {
		return refuse("no user/app context")
	}

	udb := db_open("db/users.db")
	owned, err := udb.exists("select id from entities where id=? and user=?", from, user.UID)
	if err != nil || !owned {
		return refuse("from %q not owned by caller", from)
	}

	// Cost is the recipient count: this is the only send API that amplifies.
	// Charged on the list length and settled BEFORE the log append - refusing
	// partway would log a sequence only some subscribers received, which resync
	// would replay to the rest as though delivery had happened.
	recipients := subscribers.Len()
	if recipients > broadcast_recipients_maximum {
		return refuse("too many subscribers: %d exceeds %d", recipients, broadcast_recipients_maximum)
	}
	if refusal := broadcast_budget_spend(app.id, user.UID, recipients); refusal != nil {
		return refuse(refusal)
	}

	payload, _ := sl_decode(data).(map[string]any)
	if payload == nil {
		payload = map[string]any{}
	}
	// The exclusion rides IN the payload, before the log append, so the log row,
	// every delivery and every resync replay carry it identically; the receive
	// wrapper skips the handler for the excluded actor. Send-time skipping left a
	// hole that resync, blind to the exclusion, redelivered anyway.
	if exclude != "" {
		payload[broadcast_content_exclude] = exclude
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return refuse("payload not JSON-encodable: %v", err)
	}

	broadcast := &broadcast_prepared{
		user:    user,
		app:     app,
		from:    from,
		key:     key,
		service: service,
		event:   event,
		stream:  from + "\x00" + key,
		payload: payload,
		body:    body,
	}
	// Who this stream fans out to, for the resync gate. Taken from the whole list,
	// not the delivery loop, which skips self-owned and health-suspended
	// recipients - both are still entitled to replay.
	iter := subscribers.Iterate()
	defer iter.Done()
	var item sl.Value
	for iter.Next(&item) {
		sub, _ := sl.AsString(item)
		peer := ""
		if sub == "" {
			if recipient, ok := sl_decode(item).(map[string]any); ok {
				sub, _ = recipient["id"].(string)
				peer, _ = recipient["peer"].(string)
			}
		}
		// An unvalidated subscriber parks a row for a recipient that cannot
		// exist; an unvalidated peer becomes a row that can never deliver and
		// is retried on the backoff ladder for its whole retention.
		// api_message_send_peer guards its own argument the same way.
		if sub != "" && !valid(sub, "entity") {
			info("Broadcast: skipping subscriber with invalid id %q", sub)
			continue
		}
		if peer != "" && !valid(peer, "peer") {
			info("Broadcast: skipping subscriber %q with invalid peer %q", sub, peer)
			continue
		}
		if sub == "" {
			continue
		}
		broadcast.recorded = append(broadcast.recorded, sub)
		broadcast.recipients = append(broadcast.recipients, broadcast_recipient{id: sub, peer: peer})
	}
	return broadcast, nil
}

// broadcast_budget_spend charges a broadcast's recipients to the budget of the
// account sending it, and to its app's far larger circuit breaker, and answers
// the refusal when either was already spent. Per account, so one user's large
// fan-out does not refuse every other user of the app.
func broadcast_budget_spend(app, user string, recipients int) error {
	owner := app + "/" + user
	if rate_limit_broadcast.exhausted(owner) {
		return rate_limit_refuse(rate_limit_broadcast, owner, "broadcast recipients per minute")
	}
	if rate_limit_broadcast_app.exhausted(app) {
		return rate_limit_refuse(rate_limit_broadcast_app, app, "broadcast recipients per minute for the app")
	}
	rate_limit_broadcast.spend(owner, recipients)
	rate_limit_broadcast_app.spend(app, recipients)
	return nil
}

// send logs the broadcast in the system database db and queues its fan-out,
// under its stream's lock, and answers the sequence it was logged at, or why
// it could not be logged, in which case nothing was sent.
func (b *broadcast_prepared) send(db *DB) (int64, error) {
	// One broadcast of a stream at a time, from taking its sequence to its
	// fan-out's place in line, so the stream's rows are queued in sequence order
	// even when two of its broadcasts are sent at once. App code, which may
	// broadcast in turn, runs only once the lock is released.
	lock := broadcast_stream_lock(b.stream)
	lock.Lock()
	locked := true
	defer func() {
		if locked {
			lock.Unlock()
		}
	}()

	sequence, evictions, err := b.deliver(db)
	lock.Unlock()
	locked = false

	b.evict(evictions)
	return sequence, err
}

// deliver logs the broadcast in the system database db and queues its
// fan-out, with its stream's lock already held by the caller. It answers the
// sequence it was logged at and the subscribers past the eviction age, whose
// dispatch the caller makes (evict) once it has released the lock: each runs
// app code, which may broadcast in turn. Nothing here writes the app's own
// database, which is why a transaction can hold the lock across its commit
// (broadcast_commit). A broadcast the log refuses is sent to no one.
func (b *broadcast_prepared) deliver(db *DB) (int64, []string, error) {
	sequence, err := broadcast_log_append(db, b.key, net_id, b.event, b.body)
	if err != nil {
		return 0, nil, err
	}

	// Attach broadcast metadata to outbound content. _peer is implicit
	// via the originating libp2p host (peer header on the receiver
	// side) and doesn't need to ride in content.
	content := map[string]any{}
	for k, v := range b.payload {
		content[k] = v
	}
	content[broadcast_content_key] = b.key
	content[broadcast_content_sequence] = sequence

	// Recorded before delivery, not after: the health gate below can dispatch an
	// eviction whose app handler revokes the subscriber synchronously, and a
	// record written afterwards would restore what the app just removed.
	broadcast_subscribed_record(db, b.key, net_id, b.recorded, sequence)

	// The fan-out is queued from one goroutine, recipient after recipient, with
	// the content encoded once: one goroutine per recipient contended for
	// queue.db and churned its connections, so a 1,000-recipient post took up
	// to 17 s to queue. A recipient pinned to a peer is queued before the call
	// returns, as send_peer queues it, unless messages of its stream wait in
	// send_later's line, which it joins (messages_fanout).
	services := app_services(b.app, b.user)
	encoded := cbor_encode(content)
	var pinned, resolved []*Message
	evictions := []string{}
	for _, recipient := range b.recipients {
		// Never enqueue to a recipient owned by the sending user: their DB is the
		// canonical copy, so delivery is at best a no-op and at worst destructive.
		// The excluded actor IS still sent to when remote - the delivery advances
		// their watermark and the receive wrapper skips their handler.
		if owner := user_owning_entity(recipient.id); owner != nil && owner.UID == b.user.UID {
			continue
		}
		// Recipient health gate: a suspended subscriber gets no fan-out rows beyond
		// one probe per interval and catches up by resync; past the evict age the
		// owning app is told to drop it. Broadcast fan-out only.
		skip, evict := health_gate(recipient.id)
		if evict {
			evictions = append(evictions, recipient.id)
			continue
		}
		if skip {
			continue
		}
		m := message(b.from, recipient.id, b.service, b.event)
		m.FromApp = b.app.id
		m.Services = services
		m.content = content
		m.target = recipient.peer
		if recipient.peer != "" {
			pinned = append(pinned, m)
		} else {
			resolved = append(resolved, m)
		}
	}
	messages_fanout(pinned, encoded)
	if len(resolved) > 0 {
		broadcast_fanout(b.stream, resolved, encoded)
	}
	return sequence, evictions, nil
}

// evict tells the app about each subscriber deliver found past the eviction
// age. It runs app code, so never under a stream's lock.
func (b *broadcast_prepared) evict(recipients []string) {
	for _, recipient := range recipients {
		health_evict_dispatch(b.user, b.app, b.service, recipient)
	}
}

// broadcast_replay_id names the replay of sequence on the stream entity sends
// under key, to subscriber, from the user's app: the same each time, so the
// queue holds one row for it however often it is asked for. It prefixes the
// replay's message id (broadcast_replay_message) rather than being it.
func broadcast_replay_id(user, app, subscriber, entity, key string, sequence int64) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{"broadcast replay", user, app, subscriber, entity, key, i64toa(sequence)}, "\x00")))
	return hex.EncodeToString(sum[:16])
}

// broadcast_replay_message is the message id one resync's replay is sent
// under: the replay's id with a part of its own, and the row any earlier
// resync queued for the same replay is taken out of the queue. A receiver
// answers an id it has already applied or refused from its record, for
// seen_messages_ttl, without routing it: a replay sent each time under one id
// that the receiver had buffered and then failed to drain, or refused once,
// was a no-op for the eight hours after, and the stream behind it stalled.
func broadcast_replay_message(replay string) string {
	var part [8]byte
	if _, err := rand.Read(part[:]); err != nil {
		return uid()
	}
	// Every id of the replay sorts at or after its id and before the id
	// followed by "g", since a part is lowercase hex; the id alone is a row
	// queued before ids had parts. Best effort: a row the delete misses is one
	// duplicate, which the receiver drops.
	if queue := db_open("db/queue.db"); queue != nil {
		if err := queue.exec_e("delete from queue where id>=? and id<?", replay, replay+"g"); err != nil {
			debug("Broadcast replay %q: earlier rows not taken out of the queue: %v", replay, err)
		}
	}
	return replay + hex.EncodeToString(part[:])
}

// broadcast_resync handles an inbound broadcast/resync event: content carries
// {key, peer, after}, and each matching log row is re-emitted to the requester
// via send_peer, applied in order by the gap wrapper at the receiver. A
// requester whose stream has no position yet adds start: it asks where its
// reading starts, and is answered with a floor carrying it, the sequence after
// which it reads, before the events from it. after is then the sequence before
// the first event it holds, for an origin that does not answer a start.
const broadcast_replay_limit = 100

func (e *Event) broadcast_resync(a *App, av *AppVersion) error {
	key, _ := e.content["key"].(string)
	peer, _ := e.content["peer"].(string)
	after := max(event_int64(e.content["after"]), 0)
	asked, _ := e.content["start"].(bool)
	if key == "" || peer == "" {
		return fmt.Errorf("broadcast/resync requires key and peer")
	}
	if len(key) > broadcast_key_maximum {
		return fmt.Errorf("broadcast/resync key over %d bytes", broadcast_key_maximum)
	}

	// The requester must be someone this stream fans out to. `key` is the object
	// entity id, known to every former member and anyone with a share link, so
	// without this an id was enough to replay a private stream. Silent refusal.
	if !broadcast_subscribed_allowed(e.db, key, peer, e.from) {
		info("Broadcast refusing resync of (key=%q, peer=%q) to non-subscriber %q", key, peer, e.from)
		return nil
	}

	// Bounded per subscriber and stream (rate_limit_broadcast_resync), on the
	// origin: the requester's own throttle is no bound, since a hostile one
	// does not run it.
	if !rate_limit_broadcast_resync.allow(broadcast_stream_tag(e.user.UID, a.id, e.from, e.to, key)) {
		debug("Broadcast refusing resync of (key=%q, peer=%q) to %q: over its rate", key, peer, e.from)
		return nil
	}

	// What the requester may read starts where it joined the stream: what was
	// sent before is not its to replay, however far back it asks. A start not
	// known (system_upgrade_5) is where the requester's first event put it,
	// the point it asks after. A requester asking for its start has applied
	// nothing, so is served from the start rather than from after.
	start := broadcast_subscribed_since(e.db, key, peer, e.from)
	if start < 0 {
		start = after
	}
	base := max(after, start)
	if asked {
		base = start
	}

	// Floor signal: the first sequence above base the log still holds, or the
	// head's successor when it holds none. Anything the request asks for below
	// it is not served - before the requester joined (start), trimmed, or a hole
	// - so say so, and the requester moves past it rather than waiting for
	// events no replay will bring. A request for the start is always answered
	// with one, carrying it, since the requester waits for it before applying
	// anything.
	floor := base + 1
	if low := e.db.integer64("select coalesce(min(sequence), 0) from log where key=? and peer=? and sequence > ?", key, peer, base); low > 0 {
		floor = low
	} else if head := broadcast_head(e.db, key, peer); head > base {
		floor = head + 1
	}
	if asked || floor > after+1 {
		content := map[string]any{"key": key, "peer": peer, "floor": floor}
		if asked || start > after {
			content["start"] = start
		}
		m := message(e.to, e.from, e.service, "broadcast/floor")
		m.FromApp = a.id
		m.Services = app_services(a, e.user)
		m.content = content
		if err := m.send_peer_priority(e.peer, priority_replay); err != nil {
			return fmt.Errorf("broadcast floor for %q: %w", key, err)
		}
	}

	rows, _ := e.db.rows("select sequence, event, data from log where key=? and peer=? and sequence > ? order by sequence limit ?", key, peer, base, broadcast_replay_limit)
	if len(rows) == 0 {
		return nil
	}

	services := app_services(a, e.user)
	for _, row := range rows {
		sequence, _ := row["sequence"].(int64)
		event_name, _ := row["event"].(string)
		data_raw, _ := row["data"].(string)
		var payload map[string]any
		_ = broadcast_payload_decode(data_raw, &payload)
		if payload == nil {
			payload = map[string]any{}
		}
		content := map[string]any{}
		for k, v := range payload {
			content[k] = v
		}
		content[broadcast_content_key] = key
		// Same wire keys as the live send path: replayed events must engage
		// the receiver's gap detection so broadcast_advance_local moves the
		// watermark and the pending buffer drains behind it.
		content[broadcast_content_sequence] = sequence

		m := message(e.to, e.from, e.service, event_name)
		// A request repeated replaces what an earlier one queued rather than
		// adding to it, one queued row per subscriber and sequence at most,
		// under an id the receiver has not seen.
		m.ID = broadcast_replay_message(broadcast_replay_id(e.user.UID, a.id, e.from, e.to, key, sequence))
		m.FromApp = a.id
		m.Services = services
		m.content = content
		// Replay messages ride priority_replay so they overtake the live backlog in
		// the requester's outbound queue bucket; behind it the per-bucket cap=1
		// drains catch-up at roughly one event per second.
		// A replay cut short here is asked for again: the requester's next
		// resync starts after the last event it applied.
		if err := m.send_peer_priority(e.peer, priority_replay); err != nil {
			return fmt.Errorf("broadcast replay for %q at %d: %w", key, sequence, err)
		}
	}
	return nil
}

// broadcast_acknowledge handles an inbound broadcast/acknowledge event.
// The subscriber's content has {key, peer, sequence}: we update
// acknowledged for (key, peer, subscriber=e.from) and run the
// log-trim step.
func (e *Event) broadcast_acknowledge() error {
	key, _ := e.content["key"].(string)
	peer, _ := e.content["peer"].(string)
	sequence := event_int64(e.content["sequence"])
	if key == "" || peer == "" || sequence <= 0 {
		return fmt.Errorf("broadcast/acknowledge requires key, peer, and sequence")
	}

	// Clamp to what this host allocated: the sequence arrives over the network and
	// feeds broadcast_log_ack_trim, which deletes every row below the lowest
	// floor. Clamping rather than refusing keeps a subscriber merely ahead of our
	// view from wedging. No sequence row means we never originated the stream.
	head := int64(0)
	if row, _ := e.db.row("select last from sequence where key=? and peer=?", key, peer); row != nil {
		head, _ = row["last"].(int64)
	}
	if head <= 0 {
		return nil
	}
	if sequence > head {
		sequence = head
	}

	// Same membership gate as resync. An acknowledged row from a stranger is
	// not merely noise: broadcast_log_ack_trim trims to the LOWEST floor, so
	// one forged ack of 1 pins the log forever, and each distinct sender adds
	// a row keyed on an id anyone can mint.
	if !broadcast_subscribed_allowed(e.db, key, peer, e.from) {
		return nil
	}

	e.db.exec("insert into acknowledged (key, peer, subscriber, last) values (?, ?, ?, ?) on conflict(key, peer, subscriber) do update set last = max(acknowledged.last, excluded.last)", key, peer, e.from, sequence)
	broadcast_log_ack_trim(e.db, key, peer)
	// A subscriber acking is alive: clear any failure streak.
	health_success(e.from)
	return nil
}

// A skipped unfillable gap is self-healing, so one skip is a log line, not an
// email. The operator signals are recurrence (the same stream within
// broadcast_skip_recurrence) and breadth (broadcast_skip_breadth distinct
// streams in a day). var so tests can lower them.
var broadcast_skip_recurrence int64 = 7 * 86400
var broadcast_skip_breadth int64 = 25

// broadcast_skip_record tracks skips per stream: `last` backs the
// recurrence check, `warned` throttles its warn to one per day. State is
// in-memory — a restart forgets prior skips, delaying escalation by at
// most one recurrence window.
type broadcast_skip_record struct {
	last   int64
	warned int64
}

var broadcast_skip_state sync.Map // broadcast_stream_tag -> broadcast_skip_record

// broadcast_skip_breadth_warned is the last unix time the breadth warn
// fired, stored under a fixed key in its own map so concurrent floor
// handlers race benignly at worst (a duplicate email, which
// warn_email_allow absorbs).
var broadcast_skip_breadth_warned sync.Map // "breadth" -> last warn unix

// broadcast_skip_warn records a skipped unfillable gap, logs it, and
// escalates to an operator email only on recurrence or breadth. Shared
// by the floor handler and the pending GC.
func broadcast_skip_warn(user, app, peer, entity, key string, first, last int64) {
	id := broadcast_stream_tag(user, app, peer, entity, key)
	moment := now()
	info("Broadcast stream skipped unfillable sequences %d..%d on (peer=%q, entity=%q, key=%q) for user %q app %q: the origin's replay log no longer holds them; the app was told to re-fetch.", first, last, peer, entity, key, user, app)

	record := broadcast_skip_record{}
	if v, ok := broadcast_skip_state.Load(id); ok {
		record = v.(broadcast_skip_record)
	}
	if record.last != 0 && moment-record.last < broadcast_skip_recurrence && moment-record.warned >= 86400 {
		record.warned = moment
		warn("Broadcast stream skipped unfillable sequences %d..%d on (peer=%q, entity=%q, key=%q) for user %q app %q again within %d days: re-fetch is not settling this stream; the origin trims its replay log faster than this subscriber catches up.", first, last, peer, entity, key, user, app, broadcast_skip_recurrence/86400)
	}
	record.last = moment
	broadcast_skip_state.Store(id, record)

	// Breadth across distinct streams in the past day, pruning entries
	// past the recurrence window in the same pass so churn (dev test
	// runs mint fresh streams constantly) cannot grow the map without
	// bound.
	streams := int64(0)
	broadcast_skip_state.Range(func(k, v any) bool {
		r := v.(broadcast_skip_record)
		switch {
		case moment-r.last < 86400:
			streams++
		case moment-r.last >= broadcast_skip_recurrence:
			broadcast_skip_state.Delete(k)
		}
		return true
	})
	if streams < broadcast_skip_breadth {
		return
	}
	if v, ok := broadcast_skip_breadth_warned.Load("breadth"); ok && moment-v.(int64) < 86400 {
		return
	}
	broadcast_skip_breadth_warned.Store("breadth", moment)
	warn("Broadcast streams skipped unfillable sequences on %d distinct streams within a day (threshold %d): origins are trimming replay logs faster than subscribers catch up; per-stream re-fetch will not fix this.", streams, broadcast_skip_breadth)
}

// broadcast_floor handles an inbound broadcast/floor event: the origin's answer
// to a resync that asked for what it does not serve. The stream is the one the
// floor's sender sends, and the floor must arrive from the peer it names: only
// the origin is authoritative about its log, and an entity speaks for no
// stream but its own. start, when present, is where this subscriber's reading
// of the stream begins: what came before was never its to have, so the
// watermark moves there and the app hears nothing. Past it, the sequences
// below floor are gone from the origin's log, provably unfillable: skip them,
// drain what chains on, and hand the app a broadcast/gap re-fetch.
//
// A floor is taken only as the answer to a resync this server asked of the
// stream (broadcast_resync_answered), once: unasked, any sender could have its
// stream's receivers skip and their apps re-fetch at the rate it sent floors.
// A stream with no position when it asked starts at the floor's start; with
// none, its origin answers no start (2.0.24 and before), and it starts where
// its first event held put it, as receivers on those cores did.
func (e *Event) broadcast_floor(a *App) error {
	key, _ := e.content["key"].(string)
	peer, _ := e.content["peer"].(string)
	floor := event_int64(e.content["floor"])
	_, started := e.content["start"]
	start := min(event_int64(e.content["start"]), floor-1)
	if key == "" || peer == "" || floor < 1 {
		return fmt.Errorf("broadcast/floor requires key, peer, and floor")
	}
	if len(key) > broadcast_key_maximum {
		return fmt.Errorf("broadcast/floor key over %d bytes", broadcast_key_maximum)
	}
	if peer != e.peer {
		info("Event dropping broadcast/floor for peer %q arriving from %q", peer, e.peer)
		return fmt.Errorf("floor event must arrive from its own peer")
	}
	entity := e.from
	request, asked := broadcast_resync_answered(e.user.UID, a.id, peer, entity, key)
	if !asked {
		debug("Event dropping broadcast/floor for (peer=%q, entity=%q, key=%q): no resync of it is outstanding", peer, entity, key)
		return nil
	}
	moved := false
	if !broadcast_received_anchored(e.db, peer, entity, key) {
		anchor := request.after
		if started {
			anchor = start
		} else if lowest := broadcast_pending_lowest(e.db, peer, entity, key); lowest > 0 {
			anchor = min(anchor, lowest-1)
		}
		broadcast_advance_local(e.db, peer, entity, key, max(anchor, 0))
		broadcast_pending_sweep(e.db, peer, entity, key)
		moved = true
	} else if started && start > broadcast_received_get(e.db, peer, entity, key) {
		broadcast_advance_local(e.db, peer, entity, key, start)
		broadcast_pending_sweep(e.db, peer, entity, key)
		moved = true
	}
	if last := broadcast_received_get(e.db, peer, entity, key); floor-1 > last {
		first := last + 1
		broadcast_advance_local(e.db, peer, entity, key, floor-1)
		// The drain only deletes rows it dispatches, so the rows the skip jumped
		// over would linger below the cursor.
		broadcast_pending_sweep(e.db, peer, entity, key)
		moved = true
		audit_broadcast_pending_purged(e.user.UID, a.id, peer, entity, key, first, floor-1, floor-1-last)
		broadcast_skip_warn(e.user.UID, a.id, peer, entity, key, first, floor-1)
		broadcast_gap_dispatch(e.user, a, peer, entity, key, first, floor-1)
	}
	if moved {
		broadcast_acknowledge_watermark(e.db, e.user, a, e.to, entity, key, peer)
	}
	return nil
}

// broadcast_gap_dispatch tells the app that the span first..last of the stream
// entity sends under key from peer is lost for good, so it can fetch again
// what it needs. The event's entity is the stream's sender, never the key: any
// entity may open a stream of its own under any key, so naming the key would
// let a stranger's gap stand for the container's own stream. The detail
// carries the key beside the sender; under one key, as a chat's, every member
// sends a stream of its own.
func broadcast_gap_dispatch(user *User, a *App, peer, entity, key string, first, last int64) {
	service := ""
	if services := app_services(a, user); len(services) > 0 {
		service = services[0]
	}
	error_dispatch(user, a, error_code_broadcast_gap, "unfillable", service, entity, nil, func() map[string]any {
		return map[string]any{"peer": peer, "entity": entity, "key": key, "first": first, "last": last}
	})
}

// broadcast_acknowledge_watermark acknowledges to the stream's sender entity
// the stream's watermark as it now stands, from the receiving entity from:
// after an advance and the drain behind it, which may have applied far past
// the event that set it going. Acknowledging less held rows in the origin's
// log that this subscriber no longer needs.
func broadcast_acknowledge_watermark(db *DB, user *User, a *App, from, entity, key, peer string) {
	broadcast_send_ack(user, a, from, entity, key, peer, broadcast_received_get(db, peer, entity, key))
}

// broadcast_resync_throttle gates resync requests per stream
// (broadcast_stream_tag) to one
// IN FLIGHT, not one per time window: the flag clears on any received.last
// advance, so a multi-round catch-up is not serialised behind a fixed wait. It
// still dedups bursts, and a timeout fallback covers a reply that never
// arrives.
const broadcast_resync_timeout = 30 * time.Second

// broadcast_resync_maximum bounds each resync map: an entry is deleted on an
// advance or an answer that a deliberately-gapped stream never makes, so the
// ceiling is what bounds it. Matched to broadcast_stall_maximum - same unsigned
// key.
const broadcast_resync_maximum = 10000

// broadcast_resync_share is the most entries one peer holds in each resync
// map. The tag carries an unsigned key noted before any app handler, so a peer
// inventing a key per event would otherwise fill a map and leave every other
// peer's gaps unasked.
const broadcast_resync_share = broadcast_resync_maximum / 10

// broadcast_resync_entry is what a resync map holds of a stream: the peer it
// comes from and when the entry was made.
type broadcast_resync_entry interface {
	source() string
	made() int64
}

// broadcast_resync_table is one of the resync maps: entries by
// broadcast_stream_tag, and how many each peer holds. Guarded by
// broadcast_resync_lock.
type broadcast_resync_table[V broadcast_resync_entry] struct {
	entries map[string]V
	held    map[string]int
}

func broadcast_resync_table_new[V broadcast_resync_entry]() *broadcast_resync_table[V] {
	return &broadcast_resync_table[V]{entries: map[string]V{}, held: map[string]int{}}
}

func (t *broadcast_resync_table[V]) set(tag string, value V) {
	if old, found := t.entries[tag]; found {
		t.release(old.source())
	}
	t.entries[tag] = value
	t.held[value.source()]++
}

func (t *broadcast_resync_table[V]) remove(tag string) {
	if old, found := t.entries[tag]; found {
		delete(t.entries, tag)
		t.release(old.source())
	}
}

func (t *broadcast_resync_table[V]) release(peer string) {
	if t.held[peer] <= 1 {
		delete(t.held, peer)
	} else {
		t.held[peer]--
	}
}

// expire removes the entries made before cutoff.
func (t *broadcast_resync_table[V]) expire(cutoff int64) {
	for tag, value := range t.entries {
		if value.made() < cutoff {
			t.remove(tag)
		}
	}
}

// admit makes room for a new entry of peer and reports whether there is: none
// once peer holds its share, as its own streams are all it may crowd out; at
// the ceiling the expired go first, then the oldest of the peer holding the
// most, so peers inventing streams under many ids displace one another and not
// the few a peer with a real gap holds.
func (t *broadcast_resync_table[V]) admit(peer string, cutoff int64) bool {
	if t.held[peer] >= broadcast_resync_share || len(t.entries) >= broadcast_resync_maximum {
		t.expire(cutoff)
	}
	if t.held[peer] >= broadcast_resync_share {
		return false
	}
	if len(t.entries) < broadcast_resync_maximum {
		return true
	}
	largest, most := "", 0
	for other, count := range t.held {
		if count > most || (count == most && other < largest) {
			largest, most = other, count
		}
	}
	victim, oldest := "", int64(0)
	for tag, value := range t.entries {
		if value.source() == largest && (victim == "" || value.made() < oldest || (value.made() == oldest && tag < victim)) {
			victim, oldest = tag, value.made()
		}
	}
	t.remove(victim)
	return true
}

// broadcast_resync_flag is a stream's resync in flight: the peer it was asked
// of and when.
type broadcast_resync_flag struct {
	peer string
	at   int64
}

func (f broadcast_resync_flag) source() string { return f.peer }
func (f broadcast_resync_flag) made() int64    { return f.at }

var (
	broadcast_resync_lock     sync.Mutex
	broadcast_resync_inflight = broadcast_resync_table_new[broadcast_resync_flag]()
)

func broadcast_resync_throttle(user, app, peer, entity, key string) bool {
	broadcast_resync_lock.Lock()
	defer broadcast_resync_lock.Unlock()
	tag := broadcast_stream_tag(user, app, peer, entity, key)
	now_ts := time.Now().Unix()
	timeout := int64(broadcast_resync_timeout / time.Second)
	flag, inflight := broadcast_resync_inflight.entries[tag]
	if inflight {
		// Timeout fallback: if the resync reply never arrived
		// (link flapped, owner offline at the moment), clear the
		// in-flight flag so the next gap-detection can retry. Keeps
		// the subsystem from wedging on a lost reply.
		if now_ts-flag.at < timeout {
			return false
		}
	}
	// A new stream past the peer's share is refused rather than admitted
	// untracked: admitting would draw a resync request back for every event of
	// a stream the peer invents.
	if !inflight && !broadcast_resync_inflight.admit(peer, now_ts-timeout) {
		return false
	}
	broadcast_resync_inflight.set(tag, broadcast_resync_flag{peer: peer, at: now_ts})
	return true
}

// broadcast_resync_request is a resync this server asked of a stream: the peer
// it was asked of, the sequence it asked after, whether it asked where its
// reading starts, and when. Kept apart from the throttle's flag, which an
// advance clears, so that a floor still finds the request it answers when a
// live event lands first.
type broadcast_resync_request struct {
	peer  string
	after int64
	start bool
	asked int64
}

func (r broadcast_resync_request) source() string { return r.peer }
func (r broadcast_resync_request) made() int64    { return r.asked }

// broadcast_resync_expiry is how long a resync request may be answered. An
// answer later than this is dropped, and the gap, still there, is asked again.
const broadcast_resync_expiry = int64(3600)

// broadcast_resync_requests holds the outstanding requests by
// broadcast_stream_tag, bounded like the throttle it is written beside.
// Guarded by broadcast_resync_lock.
var broadcast_resync_requests = broadcast_resync_table_new[broadcast_resync_request]()

// broadcast_resync_ask records a resync about to be asked of a stream, the
// one before it replaced, and reports whether there was room to: one that
// could not be recorded is not asked, since no answer to it would be taken.
func broadcast_resync_ask(user, app, peer, entity, key string, after int64, start bool) bool {
	broadcast_resync_lock.Lock()
	defer broadcast_resync_lock.Unlock()
	tag := broadcast_stream_tag(user, app, peer, entity, key)
	if _, tracked := broadcast_resync_requests.entries[tag]; !tracked && !broadcast_resync_requests.admit(peer, now()-broadcast_resync_expiry) {
		return false
	}
	broadcast_resync_requests.set(tag, broadcast_resync_request{peer: peer, after: after, start: start, asked: now()})
	return true
}

// broadcast_resync_answered takes the outstanding request of a stream that a
// floor answers, if there is one: an origin sends at most one floor a request,
// so a second, or one nothing asked for, finds none.
func broadcast_resync_answered(user, app, peer, entity, key string) (broadcast_resync_request, bool) {
	broadcast_resync_lock.Lock()
	defer broadcast_resync_lock.Unlock()
	tag := broadcast_stream_tag(user, app, peer, entity, key)
	request, ok := broadcast_resync_requests.entries[tag]
	if !ok {
		return request, false
	}
	broadcast_resync_requests.remove(tag)
	return request, now()-request.asked <= broadcast_resync_expiry
}

// broadcast_resync_sweep drops throttle entries past the timeout, which the
// throttle above already ignores, and requests past their expiry, which no
// answer would find.
func broadcast_resync_sweep() {
	broadcast_resync_lock.Lock()
	defer broadcast_resync_lock.Unlock()
	broadcast_resync_inflight.expire(time.Now().Unix() - int64(broadcast_resync_timeout/time.Second))
	broadcast_resync_requests.expire(now() - broadcast_resync_expiry)
}

// broadcast_resync_clear marks the stream's in-flight resync complete. Called
// on every advance; idempotent when no flag is set.
func broadcast_resync_clear(user, app, peer, entity, key string) {
	broadcast_resync_lock.Lock()
	defer broadcast_resync_lock.Unlock()
	broadcast_resync_inflight.remove(broadcast_stream_tag(user, app, peer, entity, key))
}

// broadcast_resync_jitter_maximum bounds the random delay before a resync
// request leaves the subscriber, spreading a restart's simultaneous gap
// detections so the owner does not take every request in one second. A
// variable so tests can send at once: at zero there is no delay.
var broadcast_resync_jitter_maximum = 5 * time.Second

// broadcast_resync_sending counts the resync requests on their way out
// (broadcast_request_resync), each on a goroutine of its own, so that what
// removes the databases a send reads and queues in (a test's cleanup) can wait
// for them.
var broadcast_resync_sending sync.WaitGroup

// broadcast_resync_jitter returns a uniform random delay in
// [0, broadcast_resync_jitter_maximum). Uses crypto/rand because it's
// the rand source the rest of the package already imports; the jitter
// only needs randomness, not unpredictability.
func broadcast_resync_jitter() time.Duration {
	maximum := broadcast_resync_jitter_maximum
	if maximum <= 0 {
		return 0
	}
	var buffer [2]byte
	if _, err := rand.Read(buffer[:]); err != nil {
		return 0
	}
	return time.Duration(int(buffer[0])<<8|int(buffer[1])) * time.Millisecond % maximum
}

// broadcast_resync_point is what a gap in the stream from entity on peer under
// key asks a resync after, last being its watermark and sequence the event in
// hand past the gap, and whether it asks where the stream starts: a stream
// with no position asks its start, after the first event it holds.
func broadcast_resync_point(db *DB, peer, entity, key string, last, sequence int64) (int64, bool) {
	if broadcast_received_anchored(db, peer, entity, key) {
		return last, false
	}
	after := sequence - 1
	if lowest := broadcast_pending_lowest(db, peer, entity, key); lowest > 0 {
		after = min(after, lowest-1)
	}
	return after, true
}

// broadcast_request_resync sends a fire-and-forget broadcast/resync to the
// entity `to` that sends the stream, asking for replay of (key, peer) after
// last, the receiver's watermark. start asks where the receiver's reading of
// the stream starts, for a stream with no position yet; last is then the
// sequence before the first event it holds. Called from the gap-detection
// wrapper in events.go. peer is the originating libp2p host, matching e.peer
// on the inbound event.
//
// The throttle is asked here, as the gap is seen, and only a request it lets
// through goes on, to broadcast_resync_send on a goroutine of its own: asked on
// that goroutine, it would answer for whenever the goroutine ran, which may be
// after a drain's advance has cleared the flag that holds the request off. The
// send is counted until it ends (broadcast_resync_sending).
func broadcast_request_resync(user *User, a *App, from, to, key, peer string, last int64, start bool) {
	if user == nil || a == nil {
		return
	}
	if !broadcast_resync_throttle(user.UID, a.id, peer, to, key) {
		return
	}
	// A peer's gap starts this goroutine, so a panic in it must not end the
	// server.
	broadcast_resync_sending.Go(func() {
		guard("broadcast resync", nil, func() {
			broadcast_resync_send(user, a, from, to, key, peer, last, start)
		})
	})
}

// broadcast_resync_send sends a resync request the throttle let through
// (broadcast_request_resync), after its jitter.
func broadcast_resync_send(user *User, a *App, from, to, key, peer string, last int64, start bool) {
	// Jitter the send to spread simultaneous gap detections across
	// subscribers - see broadcast_resync_jitter_maximum's comment. This runs
	// on a goroutine of its own, so the sleep doesn't block the apply path.
	time.Sleep(broadcast_resync_jitter())
	if !broadcast_resync_ask(user.UID, a.id, peer, to, key, last, start) {
		return
	}
	services := app_services(a, user)
	service := ""
	if len(services) > 0 {
		service = services[0]
	}
	m := message(from, to, service, "broadcast/resync")
	m.FromApp = a.id
	m.Services = services
	m.content = map[string]any{
		"key":   key,
		"peer":  peer,
		"after": last,
	}
	if start {
		m.content["start"] = true
	}
	// The gap stays and is detected again, so a lost request is asked again.
	// In a lane of its own, so it never waits behind the app's own events to
	// the publisher, whose head may be waiting out a refusal while the gap it
	// asks to fill holds the publisher's stream here.
	if err := m.send_peer_priority(peer, priority_control); err != nil {
		info("Broadcast unable to queue resync for %q from peer %q: %v", key, peer, err)
	}
}

// broadcast_send_ack delivers a broadcast/acknowledge back to the originating
// host after an applied broadcast; the owner upserts acknowledged and trims its
// log. Self-loops are skipped. Bursts coalesce per stream: each ack carries the
// latest applied sequence, not a delta, so one ack at seq N is equivalent to N.
// Fire-and-forget - the next applied event re-acks. `to` is the entity that
// sends the stream.
func broadcast_send_ack(user *User, a *App, from, to, key, peer string, sequence int64) {
	if user == nil || a == nil {
		return
	}
	if from == "" || to == "" || key == "" || peer == "" || sequence <= 0 {
		return
	}
	if peer == net_id {
		return
	}
	broadcast_acknowledge_enqueue(user.UID, a.id, from, to, key, peer, sequence)
}

// broadcast_acknowledge_coalesce_window bounds how long a pending ack is held
// before flushing: larger batches more, smaller lowers latency to the owner's
// log trim. An idle stream sees no extra latency - the first apply starts it.
const broadcast_acknowledge_coalesce_window = 250 * time.Millisecond

// broadcast_acknowledge_pending holds one pending ack between its
// first scheduling and the timer flush. The pending entry's sequence
// is bumped by later inbound applies to the same stream within the
// coalesce window; the timer always sends the latest.
type broadcast_acknowledge_pending struct {
	user     string
	app      string
	from     string
	to       string
	key      string
	peer     string
	sequence int64
}

var (
	broadcast_acknowledge_lock        sync.Mutex
	broadcast_acknowledge_pending_map = map[string]*broadcast_acknowledge_pending{}

	// broadcast_acknowledge_flushing counts the flushes that have taken their
	// entry and not yet ended, so that what removes the databases a flush
	// reads and writes (a test's cleanup) can wait for them. Added to under
	// the lock as the entry is taken, so clearing the entries under the lock
	// and then waiting leaves no flush running.
	broadcast_acknowledge_flushing sync.WaitGroup
)

// broadcast_acknowledge_enqueue accumulates the latest applied seq for one
// stream, as one receiving entity holds it, and starts a flush timer if none
// exists. Subsequent enqueues within the window bump the sequence and ride the
// existing timer. Two senders of one key on one peer are two streams, each
// numbered from 1: a tag without the sender would send one the other's
// sequence, and its origin would trim rows it still has to replay.
func broadcast_acknowledge_enqueue(user, app, from, to, key, peer string, sequence int64) {
	tag := broadcast_stream_tag(user, app, peer, to, key) + "|" + from
	broadcast_acknowledge_lock.Lock()
	pending, exists := broadcast_acknowledge_pending_map[tag]
	if exists {
		if sequence > pending.sequence {
			pending.sequence = sequence
		}
		broadcast_acknowledge_lock.Unlock()
		return
	}
	broadcast_acknowledge_pending_map[tag] = &broadcast_acknowledge_pending{
		user:     user,
		app:      app,
		from:     from,
		to:       to,
		key:      key,
		peer:     peer,
		sequence: sequence,
	}
	broadcast_acknowledge_lock.Unlock()
	time.AfterFunc(broadcast_acknowledge_coalesce_window, func() {
		broadcast_acknowledge_flush(tag)
	})
}

// broadcast_acknowledge_flush sends the coalesced ack for one tag and
// clears the pending entry. Called from the timer goroutine.
func broadcast_acknowledge_flush(tag string) {
	broadcast_acknowledge_lock.Lock()
	pending := broadcast_acknowledge_pending_map[tag]
	if pending == nil {
		broadcast_acknowledge_lock.Unlock()
		return
	}
	delete(broadcast_acknowledge_pending_map, tag)
	broadcast_acknowledge_flushing.Add(1)
	broadcast_acknowledge_lock.Unlock()
	defer broadcast_acknowledge_flushing.Done()

	user := user_by_uid(pending.user)
	a := app_by_id(pending.app)
	if user == nil || a == nil {
		return
	}
	services := app_services(a, user)
	service := ""
	if len(services) > 0 {
		service = services[0]
	}
	m := message(pending.from, pending.to, service, "broadcast/acknowledge")
	m.FromApp = pending.app
	m.Services = services
	m.content = map[string]any{
		"key":      pending.key,
		"peer":     pending.peer,
		"sequence": pending.sequence,
	}
	// In the resync request's lane, apart from the app's events.
	if err := m.send_peer_priority(pending.peer, priority_control); err != nil {
		info("Broadcast unable to queue acknowledgement for %q to peer %q: %v", pending.key, pending.peer, err)
	}
}

// broadcast_manager runs the periodic pending GC for unfillable gaps. Hourly:
// the TTL is days, so a tighter loop just walks per-app DBs for nothing. Always
// force=false - force-skip is an operator-only path via the admin endpoint.
func broadcast_manager() {
	for range time.Tick(time.Duration(broadcast_pending_gc_period_seconds) * time.Second) {
		broadcast_pending_gc(false)
		broadcast_stall_sweep()
		broadcast_resync_sweep()
	}
}

// broadcast_streams serialises each stream's broadcasts, striped so the locks
// do not grow with the number of streams.
var broadcast_streams [64]sync.Mutex

// broadcast_stream_stripe is the index in broadcast_streams of the lock a
// stream's broadcasts take.
func broadcast_stream_stripe(stream string) int {
	hash := fnv.New32a()
	hash.Write([]byte(stream))
	return int(hash.Sum32() % uint32(len(broadcast_streams)))
}

// broadcast_stream_lock is the lock a stream's broadcasts take.
func broadcast_stream_lock(stream string) *sync.Mutex {
	return &broadcast_streams[broadcast_stream_stripe(stream)]
}

// broadcast_streams_hold takes the locks of every stream given and answers the
// function that releases them, which does nothing after its first call. Streams
// share locks, so each lock is taken once, and in index order, so two holders of
// overlapping sets cannot each wait on the other.
func broadcast_streams_hold(streams []string) func() {
	var held [len(broadcast_streams)]bool
	for _, stream := range streams {
		held[broadcast_stream_stripe(stream)] = true
	}
	for i := range held {
		if held[i] {
			broadcast_streams[i].Lock()
		}
	}
	released := false
	return func() {
		if released {
			return
		}
		released = true
		for i := len(held) - 1; i >= 0; i-- {
			if held[i] {
				broadcast_streams[i].Unlock()
			}
		}
	}
}

// broadcast_commit commits a transaction through commit and then sends the
// broadcasts queued on it, in the order they were queued; a failed commit sends
// nothing. The locks of their streams are taken before the commit and released
// once every one is logged, so a stream's order is the order its transactions
// committed in: the next transaction broadcasting on one of these streams can
// neither commit before this one releases its database's write lock nor log
// before this one's broadcasts are logged. Delivery writes only the app's
// system database, never the database being committed, and the evictions it
// finds run app code, so they are dispatched after the locks are released.
func broadcast_commit(commit func() error, broadcasts []*broadcast_prepared) error {
	if len(broadcasts) == 0 {
		return commit()
	}

	// Opened before the locks are taken, so that they are held only for the
	// commit and the deliveries.
	databases := make([]*DB, len(broadcasts))
	streams := make([]string, len(broadcasts))
	for i, broadcast := range broadcasts {
		databases[i] = db_app_system(broadcast.user, broadcast.app)
		streams[i] = broadcast.stream
	}
	defer func() {
		for _, db := range databases {
			db.close()
		}
	}()

	release := broadcast_streams_hold(streams)
	defer release()
	if err := commit(); err != nil {
		return err
	}

	// The transaction has committed, so a broadcast that fails here cannot fail
	// it: it is reported, and the rest are still sent.
	evictions := make([][]string, len(broadcasts))
	for i, broadcast := range broadcasts {
		if databases[i] == nil {
			warn("Broadcast %s/%s on key %q not sent after its transaction committed: no system database", broadcast.service, broadcast.event, broadcast.key)
			continue
		}
		guard("broadcast delivery", nil, func() {
			var err error
			if _, evictions[i], err = broadcast.deliver(databases[i]); err != nil {
				warn("Broadcast %s/%s on key %q not sent after its transaction committed: %v", broadcast.service, broadcast.event, broadcast.key, err)
			}
		})
	}
	release()

	for i, broadcast := range broadcasts {
		broadcast.evict(evictions[i])
	}
	return nil
}

// broadcast_fanouts holds the latest fan-out started for each stream, which the
// next one for that stream waits on.
var (
	broadcast_fanouts      = map[string]chan struct{}{}
	broadcast_fanouts_lock sync.Mutex
)

// broadcast_fanouts_wait waits, until the deadline, for the fan-outs in
// progress on every stream an entity broadcasts on, so what it broadcast just
// before is in the queue by the time its deletion drains it.
func broadcast_fanouts_wait(entity string, deadline time.Time) {
	prefix := entity + "\x00"
	broadcast_fanouts_lock.Lock()
	var pending []chan struct{}
	for stream, done := range broadcast_fanouts {
		if strings.HasPrefix(stream, prefix) {
			pending = append(pending, done)
		}
	}
	broadcast_fanouts_lock.Unlock()
	for _, done := range pending {
		select {
		case <-done:
		case <-time.After(time.Until(deadline)):
			return
		}
	}
}

// broadcast_fanout queues a broadcast's resolved recipients in the background,
// after every earlier fan-out of the same stream: two broadcasts sent back to
// back otherwise race, and the later one's rows can be queued, and so
// delivered, first. Streams fan out in parallel with each other.
func broadcast_fanout(stream string, list []*Message, content []byte) {
	done := make(chan struct{})
	broadcast_fanouts_lock.Lock()
	previous := broadcast_fanouts[stream]
	broadcast_fanouts[stream] = done
	broadcast_fanouts_lock.Unlock()
	go func() {
		defer func() {
			broadcast_fanouts_lock.Lock()
			if broadcast_fanouts[stream] == done {
				delete(broadcast_fanouts, stream)
			}
			broadcast_fanouts_lock.Unlock()
			close(done)
		}()
		if previous != nil {
			<-previous
		}
		// Off the broadcasting call's thread, so a panic here has no recover
		// above it but this one; the deferred close still lets the stream's
		// next fan-out run.
		guard("broadcast fan-out", nil, func() {
			messages_fanout(list, content)
		})
	}()
}
