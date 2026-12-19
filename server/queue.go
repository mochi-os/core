// Mochi server: Message queue with reliable delivery
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand"
	rd "runtime/debug"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cbor "github.com/fxamacker/cbor/v2"
)

// queue_per_peer_concurrency caps the broadcasts queue_process publishes at
// once in a pass; direct rows run one at a time per (target, sender).
const queue_per_peer_concurrency = 8

// How long a row may stay claimed before the safety net assumes the sender
// holding it is gone. Long enough that a slow but live send is never taken
// away from its sender; short enough that a row lost to a dead process comes
// back without waiting for a restart.
const queue_claim_timeout = 60

// Message priority tiers, stored in queue.priority and used by
// queue_process to order delivery — higher is more urgent. Spaced by 10
// so a tier can be inserted between two existing ones (or below bulk)
// without renumbering, since the values are purely ordinal.
const (
	// 10 was priority_bulk, produced only by queue_priority's replication
	// branch. Priority orders the queue only; nothing of it is sent. Each tier
	// is a lane of its own in every stream (queue_earlier).
	priority_control     = 40 // broadcast resync requests and acknowledgements: never behind app events
	priority_replay      = 30 // broadcast resync replies: jump live broadcast queue
	priority_interactive = 20 // normal app and entity messages (the default)
)

// queue_silent_defer is how far a row's next_retry moves when its target is in
// the silent-failure cache. queue_resurrect_peer pulls it back on reconnect.
const queue_silent_defer = 3600 // 1 hour

// queue_priority classifies an outbound message into a priority tier. Every
// message is interactive; the function stays as the seam any future tiering
// goes through. A caller that knows its lane uses queue_add_direct_priority
// instead.
func queue_priority(service, event string) int {
	return priority_interactive
}

// Queue entry for outgoing messages
type QueueEntry struct {
	ID           string `db:"id"`
	Type         string `db:"type"`
	Target       string `db:"target"`
	FromEntity   string `db:"from_entity"`
	ToEntity     string `db:"to_entity"`
	Service      string `db:"service"`
	Event        string `db:"event"`
	FromApp      string `db:"from_app"`
	FromServices string `db:"from_services"`
	Content      []byte `db:"content"`
	Data         []byte `db:"data"`
	File         string `db:"file"`
	Expires      int64  `db:"expires"`
	Status       string `db:"status"`
	Attempts     int    `db:"attempts"`
	NextRetry    int64  `db:"next_retry"`
	LastError    string `db:"last_error"`
	Created      int64  `db:"created"`
	Priority     int    `db:"priority"`
	// When the row was last marked 'sending'. Created is the enqueue time and
	// never changes, so it cannot answer "how long has a sender held this",
	// which is the only question the stuck-sending safety net is asking.
	Claimed int64 `db:"claimed"`
	// The message's place in its stream (queue_earlier): the row's own rowid
	// when its message was queued, shared by every row of the message, so a
	// copy spread or moved to a peer later takes the place its message had.
	// 0 on a row queued before streams were kept, which waits behind none.
	Sequence int64 `db:"sequence"`
}

// A stream is one sender's direct rows to one recipient for one service at one
// priority, on one target: queue_earlier holds a row while an earlier row of
// its stream is still to be delivered, so a recipient's handlers see one
// sender's messages in the order they were sent. Priority is part of it
// because a lane exists to overtake: broadcast_resync's replies fill a gap
// that the live rows queued ahead of them may be waiting on at the receiver.
// A row with no target yet is the exception: its message has not been routed,
// its copies will take its place on every peer, so it holds the stream on all
// of them.
//
// An earlier row holds the stream while it is pending, due or put off, and
// while it is being sent: the receiver acknowledges a frame once its handler
// has run, and a frame sent behind one it then refuses - a full worker inbox,
// a transient handler error - would be applied first. A row parked, expired,
// dropped or gone holds nothing, and nor does one that has failed
// queue_order_attempts times (queue_holds); such a row has given up its place,
// and is held by nothing either.
//
// The check seeks queue_holders, which carries only rows that can hold, on the
// row's own target and again on no target, so it costs two seeks however long
// the stream and whatever else of it the table holds.
var queue_earlier = `(queue.attempts<` + fmt.Sprint(queue_order_attempts) + ` and (exists (` + queue_holder("queue.target") + `)
	or (queue.target!='' and exists (` + queue_holder("''") + `))))`

// queue_order_attempts is how many failed attempts a row makes before it stops
// holding the rows of its stream behind it: retry_delays' first six steps, about
// an hour of retries. A handler error is retried as transient, so a message its
// receiver fails on every time would otherwise hold its stream until it parked
// after queue_park_attempts, about two days. Past this the row keeps its
// retries and the rows behind it go: the stream gives up its order until the
// row clears, rather than its delivery. A row retargeted starts its attempts
// again, and holds again. queue_holders' condition names it, so a change to it
// is a schema step.
const queue_order_attempts = 7

// queue_holds is the condition that the queue row named earlier holds the rows
// of its stream behind it. Its first three terms are queue_holders' condition,
// so a query carrying them may seek that index.
var queue_holds = `earlier.type='direct' and earlier.status in ('pending', 'sending') and earlier.attempts<` + fmt.Sprint(queue_order_attempts) + `
	and (earlier.expires=0 or earlier.expires>unixepoch())`

// queue_holder is a holder of the queue row's stream earlier than it, on target.
func queue_holder(target string) string {
	return `select 1 from queue earlier
		where earlier.from_entity=queue.from_entity and earlier.to_entity=queue.to_entity
			and earlier.service=queue.service and earlier.priority=queue.priority
			and earlier.target=` + target + ` and earlier.sequence<queue.sequence and ` + queue_holds
}

// queue_wait_interval is the longest a row held behind an earlier one goes
// unlooked at while the earlier one is being sent: its acknowledgement lets
// the row go at once, so this only bounds the wait when that is missed.
const queue_wait_interval = 300

// queue_until is when a row held behind an earlier one of its stream is
// looked at again: for the earliest holder on its target, and on no target,
// when that holder is next due, or queue_wait_interval from now if it is due
// or being sent, and never past the holder's expiry, at which it holds nothing.
// A held row is let go sooner when the row ahead of it is settled, moved or
// spent (queue_advance).
var queue_until = `coalesce(nullif(min(
	coalesce((` + queue_hold_end("queue.target") + `), 9223372036854775807),
	coalesce((` + queue_hold_end("''") + `), 9223372036854775807)), 9223372036854775807), unixepoch()+` + fmt.Sprint(queue_wait_interval) + `)`

// queue_hold_end is when the earliest holder on target of the queue row's
// stream may stop holding it.
func queue_hold_end(target string) string {
	return `select min(case when earlier.status='pending' and earlier.next_retry>unixepoch() then earlier.next_retry else unixepoch()+` + fmt.Sprint(queue_wait_interval) + ` end,
			case when earlier.expires>0 then earlier.expires else 9223372036854775807 end)
		from queue earlier
		where earlier.from_entity=queue.from_entity and earlier.to_entity=queue.to_entity
			and earlier.service=queue.service and earlier.priority=queue.priority
			and earlier.target=` + target + ` and earlier.sequence<queue.sequence and ` + queue_holds + `
		order by earlier.sequence limit 1`
}

// queue_wait puts off each of ids that is pending and held behind an earlier
// row of its stream until queue_until, without counting an attempt: a held row
// left due would be read, and passed over, by every claim and every pass. The
// ids are found by the primary key: "+status" keeps the planner, which has no
// statistics on queue.db, from reading every pending row by the status index.
func queue_wait(db *DB, ids []any) {
	if db == nil || len(ids) == 0 {
		return
	}
	for start := 0; start < len(ids); start += queue_ack_batch {
		page := ids[start:min(start+queue_ack_batch, len(ids))]
		db.exec_bg("queue wait", queue_wait_query(len(page)), page...)
	}
}

// queue_wait_query puts off n rows by id (queue_wait).
func queue_wait_query(n int) string {
	return "update queue set next_retry=" + queue_until + " where id in (" + queue_marks(n) + ") and +status='pending' and " + queue_earlier
}

// queue_marks is n query parameters, for an id list.
func queue_marks(n int) string {
	return strings.TrimSuffix(strings.Repeat("?,", n), ",")
}

// queue_position is what of a row its stream's next row is found by.
type queue_position struct {
	From     string `db:"from_entity"`
	To       string `db:"to_entity"`
	Service  string `db:"service"`
	Priority int    `db:"priority"`
	Target   string `db:"target"`
	Sequence int64  `db:"sequence"`
}

// queue_positions reads the positions of the direct rows among ids, for
// queue_advance once they are settled.
func queue_positions(db *DB, ids []any) []queue_position {
	if db == nil || len(ids) == 0 {
		return nil
	}
	var positions []queue_position
	if err := db.scans(&positions, queue_positions_query(len(ids)), ids...); err != nil {
		info("Queue unable to read the streams of %d settled rows: %v", len(ids), err)
		return nil
	}
	return positions
}

// queue_positions_query reads the positions of n rows by id.
func queue_positions_query(n int) string {
	return "select from_entity, to_entity, service, priority, target, sequence from queue where type='direct' and target!='' and id in (" + queue_marks(n) + ")"
}

// queue_advance lets go the row behind each position whose row holds its stream
// no longer there - settled, dropped, moved to another target, parked, aged out,
// or failed queue_order_attempts times - and wakes the Sender or self-loop drain
// that takes it. That row is the next holder of the stream on the position's
// target, let go only if nothing else holds it: a row that holds nothing has
// given up its place and is held by nothing either, so it is not waiting on the
// position. Without it the next row of a stream would wait for its hold to run
// out after every row ahead of it. A row with no target held its stream on
// every peer, so behind it the next holder on each is let go. A row that has
// failed is not let go (queue_released).
//
// Of a stream's positions on one target only the earliest is advanced: the
// rows at the others ended with it and hold nothing, so the next holder after
// the earliest is the one row any of them could let go - a later holder is
// held by it - and an aged backlog of thousands costs one statement a stream,
// not one a row.
func queue_advance(db *DB, positions []queue_position) {
	if db == nil || len(positions) == 0 {
		return
	}
	earliest := map[queue_position]int64{}
	streams := []queue_position{}
	for _, p := range positions {
		stream := p
		stream.Sequence = 0
		if sequence, found := earliest[stream]; !found {
			streams = append(streams, stream)
			earliest[stream] = p.Sequence
		} else if p.Sequence < sequence {
			earliest[stream] = p.Sequence
		}
	}
	woken := map[string]bool{}
	unrouted := false
	for _, p := range streams {
		p.Sequence = earliest[p]
		if p.Target == "" {
			db.exec_bg("queue advance unrouted", queue_advance_unrouted_query, p.From, p.To, p.Service, p.Priority, p.Sequence)
			unrouted = true
			continue
		}
		db.exec_bg("queue advance", queue_advance_query, p.From, p.To, p.Service, p.Priority, p.Target, p.Sequence)
		if !woken[p.Target] {
			woken[p.Target] = true
			queue_wake_target(p.Target)
		}
	}
	if unrouted {
		queue_wake()
	}
}

// queue_released is the condition on a row an advance or a release lets go:
// pending, put off, held by nothing, and never failed. A row that has failed
// waits out the backoff of its failure (queue_fail) whatever was ahead of it,
// and its next_retry cannot tell that backoff from a wait behind its stream, so
// it is left to it; brought forward, it would spend its attempts towards the
// cut faster than retry_delays means to. A failed row that a holder was then
// moved or copied ahead of is the one left waiting longer than it must: its
// hold runs out, at most queue_wait_interval, rather than ending with the
// holder.
var queue_released = `+status='pending' and next_retry>unixepoch() and attempts=0 and not ` + queue_earlier

// queue_advance_query lets go the next holder of a stream on a target after a
// place (queue_released). Parameters: the stream's sender, recipient, service
// and priority, the target, and the place.
var queue_advance_query = `update queue set next_retry=unixepoch() where rowid=(
		select earlier.rowid from queue earlier where earlier.from_entity=? and earlier.to_entity=? and earlier.service=? and earlier.priority=? and earlier.target=? and earlier.sequence>? and ` + queue_holds + `
		order by earlier.sequence limit 1)
	and ` + queue_released

// queue_advance_unrouted_query is queue_advance_query for a row with no target:
// every holder after the place, on any target (queue_released).
var queue_advance_unrouted_query = `update queue set next_retry=unixepoch() where rowid in (
		select earlier.rowid from queue earlier where earlier.from_entity=? and earlier.to_entity=? and earlier.service=? and earlier.priority=? and earlier.sequence>? and ` + queue_holds + `)
	and ` + queue_released

// queue_advance_rows is queue_advance for the direct rows among entries, by
// what was read of them before they were deleted or moved.
func queue_advance_rows(db *DB, entries ...*QueueEntry) {
	positions := []queue_position{}
	for _, q := range entries {
		if q.Type == "direct" {
			positions = append(positions, queue_position_of(q))
		}
	}
	queue_advance(db, positions)
}

// queue_release_stream lets go every row of a stream to target, in any lane,
// that is put off and held by nothing (queue_released): rows the self-loop
// drain put off while a message of the stream was with its worker outside the
// queue.
func queue_release_stream(from, to, service, target string) {
	db := db_open("db/queue.db")
	if db == nil {
		return
	}
	db.exec_bg("queue release stream", queue_release_query, from, to, service, target)
	queue_wake_target(target)
}

// queue_release_query is queue_release_stream's statement. Parameters: the
// stream's sender, recipient and service, and the target.
var queue_release_query = `update queue set next_retry=unixepoch() where rowid in (
		select earlier.rowid from queue earlier where earlier.from_entity=? and earlier.to_entity=? and earlier.service=? and earlier.target=? and ` + queue_holds + `)
	and ` + queue_released

// queue_wake_target nudges whatever drains a target's rows: the self-loop drain
// for this server, else the target's Sender, if one is open.
func queue_wake_target(target string) {
	if target == net_id {
		select {
		case self_loop_wake_ch <- struct{}{}:
		default:
		}
		return
	}
	senders_lock.Lock()
	s := senders[target]
	senders_lock.Unlock()
	if s == nil {
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// queue_age_maximum is the retention floor for every queued message.
const queue_age_maximum = 7 * 86400 // 7 days

// queue_wake_ch nudges the queue manager to process immediately rather than
// wait for the next tick. Buffer of 1, so wakes between ticks coalesce into one
// pass.
var queue_wake_ch = make(chan struct{}, 1)

// self_loop_wake_ch nudges the self_loop_drain goroutine to claim
// pending self-loop rows immediately. Same buffer-1 coalescing as
// queue_wake_ch and Sender.wake — multiple wakes between drains
// collapse into a single pass.
var self_loop_wake_ch = make(chan struct{}, 1)

// queue_wake nudges the queue manager, the self_loop drain, AND every
// open /mochi/2/messages Sender. Non-blocking on all three —
// already-pending wakes are dropped. Each consumer drains the slice of
// queue.db it owns:
//
//   - Senders' pull_loop: direct rows with target == <its peer>
//   - self_loop_drain: direct rows with target == net_id
//   - queue_process: everything else (broadcasts, offline-peer
//     fast-fails, empty-target rows)
func queue_wake() {
	select {
	case queue_wake_ch <- struct{}{}:
	default:
	}
	select {
	case self_loop_wake_ch <- struct{}{}:
	default:
	}
	senders_wake_all()
}

// senders_wake_all signals every open Sender's pull loop. Non-blocking
// per Sender — already-pending wakes are dropped. Cheap enough to call
// from the queue-add hot path because each Sender has a buffer-1
// wake channel.
func senders_wake_all() {
	senders_lock.Lock()
	defer senders_lock.Unlock()
	for _, s := range senders {
		select {
		case s.wake <- struct{}{}:
		default:
		}
	}
}

// queue_claim_for_peer claims up to `limit` rows targeting `peer`, marking them
// 'sending' so queue_process will not double-pick them, and holds them
// (queue_hold). A row held behind an earlier row of its stream (queue_earlier)
// is not handed out: the claim reads up to queue_claim_reach due rows past its
// limit, takes the free ones among them and puts off (queue_wait) every held
// one, so rows whose put-off ran out together cannot crowd out the row let go
// behind them or another stream's past the next claim, and no claim reads more
// than its window however many are held. The window is read lane by lane, most
// urgent first, each a seek on its due rows alone: one read across the lanes
// could not bound itself by next_retry, and walked every put-off row of the
// target to find the few due. At most one row of a stream is claimed. A row
// past its expiry is not handed out: nothing on the wire carries the expiry
// for its receiver to check. File pushes are excluded: they ride
// /mochi/2/stream, not the Sender's persistent stream.
func queue_claim_for_peer(peer string, limit int) []QueueEntry {
	if peer == "" || limit <= 0 {
		return nil
	}
	db := db_open("db/queue.db")
	moment := now()
	free := []any{}
	held := []any{}
	read := 0
	lane := int64(math.MaxInt64)
	for read < limit+queue_claim_reach {
		level, err := db.row(queue_claim_lane_query, peer, lane)
		if err != nil {
			info("queue_claim_for_peer error peer=%q: %v", peer, err)
			return nil
		}
		if level == nil || level["priority"] == nil {
			break
		}
		lane, _ = level["priority"].(int64)
		var due []struct {
			ID      string `db:"id"`
			Waiting bool   `db:"waiting"`
		}
		if err := db.scans(&due, queue_claim_due_query, peer, lane, moment, moment, limit+queue_claim_reach-read); err != nil {
			info("queue_claim_for_peer error peer=%q: %v", peer, err)
			return nil
		}
		read += len(due)
		for _, d := range due {
			if d.Waiting {
				held = append(held, d.ID)
			} else if len(free) < limit {
				free = append(free, d.ID)
			}
		}
	}
	queue_wait(db, held)
	if len(free) == 0 {
		return nil
	}
	var rows []QueueEntry
	err := db.scans(&rows, queue_claim_query(len(free)), append([]any{moment}, free...)...)
	if err != nil {
		info("queue_claim_for_peer error peer=%q: %v", peer, err)
		return nil
	}
	for i := range rows {
		queue_hold(rows[i].ID)
	}
	queue_claim_order(rows)
	return rows
}

// queue_claim_lane_query answers the most urgent lane below a priority that
// holds pending rows of a target. Parameters: the target, the priority.
const queue_claim_lane_query = "select max(priority) as priority from queue where status='pending' and target=? and priority<?"

// queue_claim_due_query reads the due rows of one lane of a target, longest
// due first, each with whether an earlier row of its stream holds it.
// Parameters: the target, the priority, the time now twice, how many rows to
// read.
var queue_claim_due_query = `select id, ` + queue_earlier + ` as waiting from queue
	where status='pending' and target=? and priority=? and next_retry<=?
		and (expires=0 or expires>?)
		and type='direct'
	order by next_retry asc
	limit ?`

// queue_claim_query claims n rows by id, again only while each is pending and at
// the head of its stream: another path may have taken a row, or put an earlier
// one ahead of it, since it was read. "+status" keeps it on the primary key
// (see queue_wait). Parameters: the time now, then the ids.
func queue_claim_query(n int) string {
	return `update queue set status='sending', claimed=?
		where id in (` + queue_marks(n) + `) and +status='pending' and not ` + queue_earlier + `
		returning id, type, target, from_entity, to_entity, service, event,
			from_app, from_services, content, data, file, expires, status,
			attempts, next_retry, created, priority, sequence`
}

// queue_claim_reach is how many due rows past its limit a claim reads, for the
// free rows behind held ones and the held rows to put off.
const queue_claim_reach = 4096

// queue_any is ids as query arguments.
func queue_any(ids []string) []any {
	values := make([]any, len(ids))
	for i, id := range ids {
		values[i] = id
	}
	return values
}

// queue_claim_order sorts claimed rows into the order the claim asked for. An
// UPDATE's RETURNING comes back in no promised order (in practice the table's),
// so a replay row claimed with live ones would not go first. Stable, so rows
// due together keep the order they were queued in. A claim holds at most one
// row of a stream, so no stream's rows are reordered by it.
func queue_claim_order(rows []QueueEntry) {
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Priority != rows[j].Priority {
			return rows[i].Priority > rows[j].Priority
		}
		return rows[i].NextRetry < rows[j].NextRetry
	})
}

// queue_claim_for_self is queue_claim_for_peer for target == net_id, claimed by
// self_loop_drain. A var so a test can act between a pass's claim and its
// hand-over.
var queue_claim_for_self = func(limit int) []QueueEntry {
	return queue_claim_for_peer(net_id, limit)
}

// queue_holding is every row this process has marked 'sending' and not yet
// resolved: claimed by a Sender's pull_loop or self_loop_drain, or marked by an
// inline send (queue_sending), and held from then until it is acknowledged,
// failed, dropped or handed back. A row in it has a live holder, however long
// that holder takes - a handler may run for minutes - so the stuck-sending
// sweep (queue_check_ack_timeout) leaves it alone and takes back only rows
// whose holder is gone.
var (
	queue_holding      = map[string]bool{}
	queue_holding_lock sync.Mutex
)

// queue_hold records a row as held by a live holder in this process.
func queue_hold(id string) {
	queue_holding_lock.Lock()
	queue_holding[id] = true
	queue_holding_lock.Unlock()
}

// queue_release records that a row's holder is done with it, however it ended.
func queue_release(ids ...string) {
	queue_holding_lock.Lock()
	for _, id := range ids {
		delete(queue_holding, id)
	}
	queue_holding_lock.Unlock()
}

// queue_held reports whether a live holder in this process holds the row.
func queue_held(id string) bool {
	queue_holding_lock.Lock()
	defer queue_holding_lock.Unlock()
	return queue_holding[id]
}

// Retry delays: 1m, 2m, 4m, 8m, 15m, 30m, 1h
var retry_delays = []int64{60, 120, 240, 480, 900, 1800, 3600}

// Calculate next retry time with exponential backoff and jitter
func queue_next_retry(attempts int) int64 {
	idx := attempts
	if idx >= len(retry_delays) {
		idx = len(retry_delays) - 1
	}
	delay := retry_delays[idx]
	jitter := rand.Int63n(delay / 4)
	return now() + delay + jitter
}

// Per-(target, service) backlog thresholds queue_watchdog warns past: a local
// wedge, whatever the destination's state. Age is deliberately not per-bucket -
// see queue_warn_stale_targets. var (not const) so tests can lower them.
var queue_warn_rows int64 = 10000
var queue_warn_age int64 = 2 * 86400
var queue_warn_attempts int64 = 100

// queue_warn_stale_targets is how many distinct destinations must hold a stale
// unclassified row before the age signal warns. One unreachable peer cannot be
// told from a local fault; several going stale together can.
var queue_warn_stale_targets int64 = 5

// queue_warn_silence is how long with no successful delivery to ANY
// destination, while stale rows are pending, before the age signal warns
// regardless of breadth: nothing delivering anywhere reads as this server being
// off the network.
var queue_warn_silence int64 = 6 * 3600

// queue_delivered is the unix time of the last successful delivery to any
// destination, stamped by both ack paths. Zero means nothing since start, which
// the silence check treats as no evidence rather than as silence.
var queue_delivered atomic.Int64

var queue_stale_warned int64 // last age-breadth warn unix

// queue_warn_repeat is the re-warn cadence: a bucket warns on the tick
// it first trips a threshold, then once per repeat window while the
// condition persists, instead of every tick.
var queue_warn_repeat int64 = 86400

var queue_warned sync.Map // target+"|"+service -> last warn unix

// queue_park_attempts is the retry budget before queue_fail parks a row
// (status='parked', outside every claim path). At an hourly backoff cap, 50
// attempts is about two days. var (not const) so tests can lower it.
var queue_park_attempts = 50

// queue_warn_suspended is how many recipients suspended WITHIN THE PAST DAY
// make queue_watchdog warn. The burst is the signal; older suspensions are
// excluded because handled residue accumulates forever on a long-lived server.
var queue_warn_suspended int64 = 10

// queue_suspended_warned is the last unix time the breadth warn fired.
// Only queue_watchdog's manager goroutine touches it.
var queue_suspended_warned int64

// Per-recipient delivery health: an exhausted retry budget with no
// contradicting success suspends a recipient, cutting broadcast fan-out (only)
// to a periodic probe and eventually evicting the subscriber. var, so tests can
// lower them.
var queue_denial_limit int64 = 3
var queue_probe_interval int64 = 3 * 86400
var queue_evict_age int64 = 30 * 86400

// health_success records evidence the recipient is alive — a delivered
// row, a broadcast ack, or inbound verified contact — clearing any
// failure streak and suspension. A bare update: healthy recipients
// carry no health row at all.
func health_success(recipient string) {
	if recipient == "" {
		return
	}
	// Any delivery anywhere is the evidence the watchdog's silence check
	// wants; stamped before the health-row test so the healthy common
	// case, which returns early, still counts.
	queue_delivered.Store(now())
	db := db_open("db/queue.db")
	// Point read first: the healthy common case has no health row, and this runs
	// on delivery hot paths where an unconditional write transaction per message
	// would cost. The read-to-write race is harmless; the next ack clears it.
	if ok, _ := db.exists("select 1 from health where recipient=?", recipient); !ok {
		return
	}
	db.exec_bg("health success", "update health set failures=0, denials=0, success=?, suspended=0 where recipient=?", now(), recipient)
}

// health_failure records a parked row - a whole retry budget burned - against
// the recipient. Suspends only when nothing from them landed since `created`: a
// success mid-window is a per-message problem, not a dead recipient.
func health_failure(recipient string, created int64) {
	if recipient == "" {
		return
	}
	db := db_open("db/queue.db")
	moment := now()
	db.exec_bg("health failure", "insert into health (recipient, failures, since) values (?, 1, ?) on conflict(recipient) do update set failures = health.failures + 1, since = case when health.failures = 0 then excluded.since else health.since end", recipient, moment)
	db.exec_bg("health suspend", "update health set suspended=? where recipient=? and suspended=0 and success < ?", moment, recipient, created)
}

// health_denial records an authoritative unknown_user answer: the
// recipient's host responded and stated the recipient does not exist
// there. Stronger than silence — queue_denial_limit consecutive denials
// suspend immediately.
func health_denial(recipient string) {
	if recipient == "" {
		return
	}
	db := db_open("db/queue.db")
	moment := now()
	db.exec_bg("health denial", "insert into health (recipient, denials, since) values (?, 1, ?) on conflict(recipient) do update set denials = health.denials + 1, since = case when health.denials = 0 and health.failures = 0 then excluded.since else health.since end", recipient, moment)
	db.exec_bg("health suspend on denial", "update health set suspended=? where recipient=? and suspended=0 and denials >= ?", moment, recipient, queue_denial_limit)
}

// health_suspended reports whether the recipient is suspended as unreachable.
func health_suspended(recipient string) bool {
	db := db_open("db/queue.db")
	suspended, _ := db.exists("select 1 from health where recipient=? and suspended!=0", recipient)
	return suspended
}

// health_gate is consulted by broadcast fan-out per subscriber. Suspended
// recipients are skipped except one probe per queue_probe_interval, which goes
// as a normal send: its ack unsuspends, its park re-confirms.
func health_gate(recipient string) (skip bool, evict bool) {
	db := db_open("db/queue.db")
	var h struct {
		Suspended int64 `db:"suspended"`
		Probed    int64 `db:"probed"`
	}
	if !db.scan(&h, "select suspended, probed from health where recipient=?", recipient) {
		return false, false
	}
	if h.Suspended == 0 {
		return false, false
	}
	moment := now()
	if moment-h.Suspended > queue_evict_age {
		return true, true
	}
	if moment-h.Probed > queue_probe_interval {
		db.exec_bg("health probe", "update health set probed=? where recipient=?", moment, recipient)
		return false, false
	}
	return true, false
}

// health_evict_record throttles the eviction dispatch to once per day per (app,
// recipient). In-memory, so a restart costs one extra dispatch. The overdue
// clock lives in health.evicted instead: restarts outpace health_evict_overdue.
type health_evict_record struct {
	last   int64
	warned bool
}

var health_evict_state sync.Map // app.id+"|"+recipient -> health_evict_record

// health_evict_overdue is how long an (app, recipient) pair may keep receiving
// daily eviction dispatches before the operator is warned. A handling app drops
// the subscriber on the first one, so still being here means it has no handler.
var health_evict_overdue int64 = 7 * 86400

// health_evict_dispatch tells the owning app - once per day per (app,
// recipient) - that a subscriber has been unreachable past queue_evict_age.
// Fired from the fan-out gate, where the cost recurs and app context exists; no
// handler, no-op.
func health_evict_dispatch(user *User, app *App, service, recipient string) {
	key := app.id + "|" + recipient
	moment := now()
	record := health_evict_record{}
	if v, ok := health_evict_state.Load(key); ok {
		record = v.(health_evict_record)
	}
	if record.last != 0 && moment-record.last < 86400 {
		return
	}
	record.last = moment
	db := db_open("db/queue.db")
	var h struct {
		Since     int64 `db:"since"`
		Suspended int64 `db:"suspended"`
		Evicted   int64 `db:"evicted"`
	}
	_ = db.scan(&h, "select since, suspended, evicted from health where recipient=?", recipient)
	// Stamp the first dispatch: this is what lets queue_cleanup delete the row. An
	// unstamped row keeps gating, because forgetting it would let the subscriber
	// recycle a fresh retry ladder with its subscriber row in place.
	if h.Evicted == 0 {
		h.Evicted = moment
		// A stamp queue.db refuses is logged, and the dispatch still goes: the
		// next one stamps it. A panic would end the caller's loop over its
		// evictions, skipping every one after it.
		if err := db.exec_e("update health set evicted=? where recipient=? and evicted=0", moment, recipient); err != nil {
			info("Queue unable to stamp the eviction of %q: %v", recipient, err)
		}
	}
	if !record.warned && moment-h.Evicted >= health_evict_overdue {
		record.warned = true
		warn("App %q has been dispatched %s for subscriber %q daily for %d days and has not dropped it; the app is probably missing a handler for that event.", app.id, error_code_subscriber_unreachable, recipient, (moment-h.Evicted)/86400)
	}
	health_evict_state.Store(key, record)
	target := recipient
	subscriber_dispatch(user, app, error_code_subscriber_unreachable, "unreachable", service, target, nil, func() map[string]any {
		return map[string]any{"subscriber": target, "since": h.Since, "suspended": h.Suspended}
	})
}

// subscriber_dispatch is error_dispatch behind a var so tests can
// capture eviction dispatches without standing up an app registry.
var subscriber_dispatch = error_dispatch

// queue_watchdog runs every db_manager tick and warns when a (target, service)
// bucket is not draining. Only rows health has not classified count. Rows and
// attempts warn per bucket; age warns only across buckets (breadth or silence).
func queue_watchdog() {
	db := db_open("db/queue.db")
	if db == nil {
		return
	}
	var buckets []struct {
		Target   string `db:"target"`
		Service  string `db:"service"`
		Total    int64  `db:"total"`
		Oldest   int64  `db:"oldest"`
		Attempts int64  `db:"attempts"`
	}
	err := db.scans(&buckets, "select target, service, count(*) as total, min(created) as oldest, max(attempts) as attempts from queue where status = 'pending' and to_entity not in (select recipient from health where suspended != 0) group by target, service")
	if err != nil {
		return
	}
	now := now()
	unhealthy := map[string]bool{}
	stale := map[string]bool{} // distinct targets holding a row past queue_warn_age
	var oldest int64
	for _, bucket := range buckets {
		key := bucket.Target + "|" + bucket.Service
		age := now - bucket.Oldest
		if age >= queue_warn_age {
			stale[bucket.Target] = true
			if oldest == 0 || bucket.Oldest < oldest {
				oldest = bucket.Oldest
			}
		}
		if bucket.Total < queue_warn_rows && bucket.Attempts < queue_warn_attempts {
			queue_warned.Delete(key)
			continue
		}
		unhealthy[key] = true
		if v, ok := queue_warned.Load(key); ok && now-v.(int64) < queue_warn_repeat {
			continue
		}
		queue_warned.Store(key, now)
		warn("Queue backlog: %d pending rows for (target=%q, service=%q), oldest %.1f days old, attempts up to %d; deliveries to this destination are not draining.", bucket.Total, bucket.Target, bucket.Service, float64(age)/86400, bucket.Attempts)
	}
	// Buckets that drained entirely no longer appear in the query; drop
	// their re-warn tracking so a future recurrence warns fresh.
	queue_warned.Range(func(key, _ any) bool {
		if !unhealthy[key.(string)] {
			queue_warned.Delete(key)
		}
		return true
	})

	// Age, across buckets: enough stale destinations to implicate this side, or
	// nothing delivered anywhere for queue_warn_silence. A zero delivery stamp is
	// no evidence, and silence only counts while something is stale.
	delivered := queue_delivered.Load()
	silent := len(stale) > 0 && delivered != 0 && now-delivered >= queue_warn_silence
	if int64(len(stale)) < queue_warn_stale_targets && !silent {
		queue_stale_warned = 0
	} else if queue_stale_warned == 0 || now-queue_stale_warned >= queue_warn_repeat {
		queue_stale_warned = now
		if silent {
			warn("Queue health: %d destination(s) have held undelivered rows for over %.1f days and nothing has been delivered to any destination for %.1f hours; this server may be unable to resolve or reach peers.", len(stale), float64(now-oldest)/86400, float64(now-delivered)/3600)
		} else {
			warn("Queue health: %d distinct destinations have held undelivered rows for over %.1f days (threshold %d). One or two is a departed peer; this many together suggests directory resolution or connectivity is broken here.", len(stale), float64(now-oldest)/86400, queue_warn_stale_targets)
		}
	}

	// Breadth: each suspension is routine on its own, so crossing the
	// threshold is the first moment anything emails about them at all.
	// Only the past day's suspensions count — see queue_warn_suspended.
	suspended := int64(db.integer("select count(*) from health where suspended >= ?", now-86400))
	if suspended < queue_warn_suspended {
		queue_suspended_warned = 0
		return
	}
	if queue_suspended_warned != 0 && now-queue_suspended_warned < queue_warn_repeat {
		return
	}
	queue_suspended_warned = now
	warn("Queue health: %d recipients were suspended as unreachable within the past day (threshold %d). A few is the normal residue of departed peers; this many at once suggests directory resolution or connectivity is broken for recipients that may be fine.", suspended, queue_warn_suspended)
}

// Add a direct message to the queue. Caller can override the default
// (service+event)-derived priority by calling queue_add_direct_priority
// instead — used by broadcast_resync to ship replies in the priority_replay
// lane so they overtake the live-broadcast backlog.
func queue_add_direct(id, target, from_entity, to_entity, service, event, from_app string, services []string, content, data []byte, file string, expires int64) error {
	return queue_add_direct_priority(id, target, from_entity, to_entity, service, event, from_app, services, content, data, file, expires, queue_priority(service, event))
}

// queue_add_direct_priority is queue_add_direct with an explicit priority
// override. Callers that know the message deserves a different tier
// (currently only broadcast_resync, which marks replies priority_replay)
// pass it directly; the (service, event) default is bypassed.
//
// The queue_add functions answer the database's error rather than panicking,
// and give up after queue_add_timeout: a queue.db write normally takes
// milliseconds, so one that waits longer meets a held lock or a full pool,
// and the caller is better told at once than after the driver's 60 s busy
// timeout. Most callers run on goroutines no recover covers.
func queue_add_direct_priority(id, target, from_entity, to_entity, service, event, from_app string, services []string, content, data []byte, file string, expires int64, priority int) error {
	return queue_insert("replace", id, "direct", target, from_entity, to_entity, service, event, from_app, strings.Join(services, ","), content, data, file, expires, priority, queue_fresh)
}

// queue_add_ahead queues for this server a message its worker had outside the
// queue and failed, in the lane it was sent in, ahead of the rows of its
// stream queued while the worker had it: one place before the earliest of them
// that holds the stream, or a place of its own when there are none. None was
// queued before it was handed over (message_self_loop_dispatch), so it goes
// back to where it was sent.
func queue_add_ahead(id, from_entity, to_entity, service, event, from_app string, services []string, content, data []byte, expires int64, priority int) error {
	db := db_open("db/queue.db")
	if db == nil {
		return error_queue_unavailable
	}
	ctx, cancel := context.WithTimeout(context.Background(), queue_add_timeout)
	defer cancel()
	return db.exec_context(ctx, `insert or replace into queue
		(id, type, target, from_entity, to_entity, service, event, from_app, from_services, content, data, file, expires, status, attempts, next_retry, created, priority, sequence)
		values (?, 'direct', ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, 'pending', 0, ?, ?, ?,
			coalesce((select min(earlier.sequence) - 1 from queue earlier where earlier.from_entity=? and earlier.to_entity=? and earlier.service=? and earlier.priority=? and earlier.target in (?, '') and `+queue_holds+`), `+queue_place+`))`,
		id, net_id, from_entity, to_entity, service, event, from_app, strings.Join(services, ","), content, data, expires, now(), now(), priority,
		from_entity, to_entity, service, priority, net_id)
}

// queue_add_timeout bounds one queue_add, the wait for a pooled connection
// included. A var so tests can shorten it.
var queue_add_timeout = 5 * time.Second

// error_queue_unavailable is a queue_add on a queue.db that would not open.
var error_queue_unavailable = errors.New("queue database unavailable")

// queue_add_transient reports whether a queue_add failure may succeed if tried
// again: the write lock or a pooled connection did not come within
// queue_add_timeout, or the storage was briefly unwritable.
func queue_add_transient(err error) bool {
	return db_error_is_transient(err) || errors.Is(err, context.DeadlineExceeded) || strings.Contains(err.Error(), "interrupted")
}

// queue_fresh, as a row's sequence, gives it a place of its own after every
// row queued so far (queue_place).
const queue_fresh int64 = -1

// queue_place is a fresh row's sequence: the rowid it is written at, one past
// the highest, a row it replaces under its id included. No row's sequence
// exceeds its own rowid - a fresh row's is its rowid, and a copy is written
// after the row it copies - so the place is after every row's.
const queue_place = "(select coalesce((select max(rowid) from queue), 0) + 1)"

// queue_insert writes one pending row. conflict is "replace" or "ignore", what
// becomes of a row already queued under the id; sequence is the place in its
// stream of the message it is a row of, or queue_fresh for a new message.
func queue_insert(conflict, id, kind, target, from_entity, to_entity, service, event, from_app, from_services string, content, data []byte, file string, expires int64, priority int, sequence int64) error {
	db := db_open("db/queue.db")
	if db == nil {
		return error_queue_unavailable
	}
	ctx, cancel := context.WithTimeout(context.Background(), queue_add_timeout)
	defer cancel()
	place := "?"
	args := []any{id, kind, target, from_entity, to_entity, service, event, from_app, from_services, content, data, file, expires, now(), now(), priority}
	if sequence == queue_fresh {
		place = queue_place
	} else {
		args = append(args, sequence)
	}
	return db.exec_context(ctx, `insert or `+conflict+` into queue
		(id, type, target, from_entity, to_entity, service, event, from_app, from_services, content, data, file, expires, status, attempts, next_retry, created, priority, sequence)
		values (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, `+place+`)`, args...)
}

// queue_route is one row of a message to queue: its id and the peer it is for.
type queue_route struct {
	id     string
	target string
}

// queue_add_routes queues m's rows in one transaction, within timeout, so that
// either every row lands or none does. They are rows of one message, and take
// one place in their streams, the first row's.
func queue_add_routes(timeout time.Duration, m *Message, content []byte, routes []queue_route) error {
	db := db_open("db/queue.db")
	if db == nil {
		return error_queue_unavailable
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	// A deadline that passes mid-transaction rolls it back under the
	// statement, which then fails as "already rolled back"; it is the
	// deadline that failed it, and what queue_add_transient tries again.
	expired := func(err error) error {
		if err != nil && ctx.Err() != nil {
			return fmt.Errorf("%w: %v", ctx.Err(), err)
		}
		return err
	}
	tx, err := db.internal.BeginTx(ctx, nil)
	if err != nil {
		return expired(err)
	}
	services := strings.Join(m.Services, ",")
	priority := queue_priority(m.Service, m.Event)
	// A message the same as the last one still waiting in its stream is merged
	// into it rather than queued again: an app answering each of a sender's
	// events alike (a stale subscriber's unsubscribe) owes a recipient that
	// has gone away one row, not one for every event. Only the stream's newest
	// row takes a merge, so no message is moved ahead of one sent between the
	// two (a like, an unlike and a like again stay three); only a message
	// carrying no file or data merges, only into a row not yet being sent, and
	// the row keeps the later expiry of the two.
	if len(routes) > 0 && m.file == "" && len(m.data) == 0 {
		var held string
		err := tx.QueryRowContext(ctx, "select id from queue where id=(select id from queue where from_entity=? and to_entity=? and service=? and priority=? and target=? order by sequence desc, rowid desc limit 1) and type='direct' and status='pending' and event=? and from_app=? and file='' and coalesce(length(data), 0)=0 and content=?", m.From, m.To, m.Service, priority, routes[0].target, m.Event, m.FromApp, content).Scan(&held)
		if err == nil {
			if _, err := tx.ExecContext(ctx, "update queue set expires=case when expires=0 or ?=0 then 0 else max(expires, ?) end where id=?", m.expires, m.expires, held); err != nil {
				tx.Rollback()
				return expired(err)
			}
			return expired(tx.Commit())
		}
		if !errors.Is(err, sql.ErrNoRows) {
			tx.Rollback()
			return expired(err)
		}
	}
	for i, route := range routes {
		place := queue_place
		args := []any{route.id, route.target, m.From, m.To, m.Service, m.Event, m.FromApp, services, content, m.data, m.file, m.expires, now(), now(), priority}
		if i > 0 {
			place = "(select sequence from queue where id=?)"
			args = append(args, routes[0].id)
		}
		if _, err := tx.ExecContext(ctx, `insert or replace into queue
			(id, type, target, from_entity, to_entity, service, event, from_app, from_services, content, data, file, expires, status, attempts, next_retry, created, priority, sequence)
			values (?, 'direct', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, `+place+`)`, args...); err != nil {
			tx.Rollback()
			return expired(err)
		}
	}
	return expired(tx.Commit())
}

// Add a broadcast message to the queue
func queue_add_broadcast(id, from_entity, to_entity, service, event, from_app string, services []string, content, data []byte, expires int64) error {
	return queue_insert("replace", id, "broadcast", "pubsub", from_entity, to_entity, service, event, from_app, strings.Join(services, ","), content, data, "", expires, queue_priority(service, event), queue_fresh)
}

// queue_stem is what names a message's copies: a copy's id is its message's
// stem, a hyphen and 16 hex digits (queue_sibling). The stem of a row that is
// no copy is its own id, digested when longer than a uid so that its copies
// stay inside id_length_maximum; such a row's stem differs from its id, so a
// copy is told by its form (queue_copy), never by its stem.
func queue_stem(id string) string {
	if queue_copy(id) {
		return id[:len(id)-17]
	}
	if len(id) > queue_stem_length {
		sum := sha256.Sum256([]byte(id))
		return hex.EncodeToString(sum[:queue_stem_length/2])
	}
	return id
}

// queue_stem_length is a uid's length, the longest stem kept as it is.
const queue_stem_length = 32

// queue_copy reports whether id has a copy's form: a stem, a hyphen and 16
// hex digits.
func queue_copy(id string) bool {
	n := len(id) - 17
	return n > 0 && id[n] == '-' && queue_hex(id[n+1:])
}

func queue_hex(text string) bool {
	for _, c := range text {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

// queue_sibling is the id of a message's copy for a peer, the same whichever of
// the message's rows it is derived from.
func queue_sibling(id, peer string) string {
	stem := queue_stem(id)
	sum := sha256.Sum256([]byte(stem + "/" + peer))
	return stem + "-" + hex.EncodeToString(sum[:8])
}

// queue_add_sibling queues q's copy for peer, leaving one already queued as it
// is: expanding or retargeting the same row again adds nothing twice. The copy
// is q's message, in q's lane and at q's place in its stream, so it goes to
// peer ahead of the messages queued there after it.
func queue_add_sibling(q *QueueEntry, peer string) error {
	return queue_insert("ignore", queue_sibling(q.ID, peer), "direct", peer, q.FromEntity, q.ToEntity, q.Service, q.Event, q.FromApp, q.FromServices, q.Content, q.Data, q.File, q.Expires, q.Priority, q.Sequence)
}

// Mark a message as acknowledged (remove from queue). A successful delivery
// also confirms the target peer in the learned directory; the batch ack-flush
// path skips that, and partial coverage is fine since learned rows never age
// out.
func queue_ack(id string) {
	queue_release(id)
	queue_answered(id)
	db := db_open("db/queue.db")
	var q QueueEntry
	if db.scan(&q, "select from_entity, to_entity, target from queue where id = ?", id) {
		health_success(q.ToEntity)
		if q.Target != "" {
			if user := user_owning_entity(q.FromEntity); user != nil {
				directory_user_confirm(user, q.ToEntity, q.Target)
			}
		}
	}
	queue_settle(db, []string{id})
	//debug("Queue ACK received for %q", id)
}

// queue_ack_ch buffers IDs from the worker pool and Sender read loops;
// queue_ack_batcher collapses them into one DELETE per batch. Capacity is
// generous so an ack burst does not fall through to the synchronous fallback.
var queue_ack_ch = make(chan string, 4096)

// queue_ack_batch caps a single DELETE's IN-list size; SQLite's default
// is 999 host parameters. Stay well under that to leave room for any
// driver-side prepared-statement overhead.
const queue_ack_batch = 256

// queue_ack_interval is the maximum time a worker's ack can sit in the
// buffer before being flushed even if the batch isn't full. Short
// enough that low-traffic acks aren't visibly delayed; long enough to
// amortise tx overhead under load.
const queue_ack_interval = 20 * time.Millisecond

// queue_ack_async pushes id onto queue_ack_ch for batched deletion.
// Non-blocking: a full channel falls back to synchronous queue_ack so progress
// is never lost.
func queue_ack_async(id string) {
	if id == "" {
		return
	}
	select {
	case queue_ack_ch <- id:
	default:
		queue_ack(id)
	}
}

// queue_ack_batcher drains queue_ack_ch into one DELETE per flush, saving a
// SQLite transaction per ack. An ID buffered when the process dies is sent
// again after restart (queue_restore), and a receiver that still holds the
// message's dedup record acknowledges it as a copy.
func queue_ack_batcher() {
	batch := make([]string, 0, queue_ack_batch)
	timer := time.NewTimer(queue_ack_interval)
	defer timer.Stop()
	flush := func() {
		if len(batch) == 0 {
			return
		}
		queue_ack_flush(batch)
		batch = batch[:0]
	}
	for {
		select {
		case id := <-queue_ack_ch:
			batch = append(batch, id)
			if len(batch) >= queue_ack_batch {
				flush()
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(queue_ack_interval)
			}
		case <-timer.C:
			flush()
			timer.Reset(queue_ack_interval)
		}
	}
}

// queue_ack_flush issues one DELETE for the given IDs. Caller must
// hold no locks; this opens db/queue.db via the cached handle.
func queue_ack_flush(ids []string) {
	if len(ids) == 0 {
		return
	}
	queue_release(ids...)
	queue_answered(ids...)
	db := db_open("db/queue.db")
	placeholders := make([]byte, 0, len(ids)*2)
	args := make([]any, len(ids))
	for i, id := range ids {
		if i > 0 {
			placeholders = append(placeholders, ',')
		}
		placeholders = append(placeholders, '?')
		args[i] = id
	}
	// Delivery success clears any failure streak for these recipients
	// before the rows disappear — one set-based update; a no-op for
	// recipients with no health row (the healthy common case).
	queue_delivered.Store(now())
	db.exec_bg("health success flush", "update health set failures=0, denials=0, success=?, suspended=0 where recipient in (select to_entity from queue where id in ("+string(placeholders)+"))", append([]any{now()}, args...)...)
	queue_settle(db, ids)
}

// queue_settle deletes acknowledged rows, and in the same transaction records
// the peers that acknowledged rows of spread messages reached
// (delivered_pairs), so no delivery is forgotten with its row: when the record
// cannot be written the rows stay, to be sent and acknowledged again as
// duplicates their receivers recognise by id.
func queue_settle(db *DB, ids []string) {
	if db == nil || len(ids) == 0 || db_quarantined(db.path) {
		return
	}
	// A corrupt queue.db is quarantined and alerted once, as exec_bg does,
	// rather than warned about on every flush.
	failed := func(message string, err error) {
		if db_error_is_corruption(err) {
			db_quarantine(db.path, "queue settle", err)
			return
		}
		warn(message, len(ids), err)
	}
	pairs, err := delivered_pairs(db, ids)
	if err != nil {
		failed("Queue unable to read %d acknowledged rows to record their deliveries; they stay queued: %v", err)
		return
	}
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	positions := queue_positions(db, args)
	tx, err := db.internal.Begin()
	if err != nil {
		failed("Queue unable to settle %d acknowledged rows: %v", err)
		return
	}
	if len(pairs) > 0 {
		values := strings.TrimSuffix(strings.Repeat("(?, ?, ?),", len(pairs)), ",")
		record := make([]any, 0, 3*len(pairs))
		moment := now()
		for _, pair := range pairs {
			record = append(record, pair[0], pair[1], moment)
		}
		if _, err := tx.Exec("insert or replace into delivered (stem, peer, created) values "+values, record...); err != nil {
			tx.Rollback()
			failed("Queue unable to record the deliveries of %d acknowledged rows; they stay queued: %v", err)
			return
		}
	}
	if _, err := tx.Exec("delete from queue where id in ("+placeholders+")", args...); err != nil {
		tx.Rollback()
		failed("Queue unable to delete %d acknowledged rows: %v", err)
		return
	}
	if err := tx.Commit(); err != nil {
		failed("Queue unable to settle %d acknowledged rows: %v", err)
		return
	}
	queue_advance(db, positions)
}

// delivered_pairs answers the (stem, peer) deliveries to record for
// acknowledged rows: those of spread messages, a copy or a row whose message
// has copies still queued. The record outlives the row, so a later spread does
// not queue the message for that peer again (queue_spread), and a row of it
// that reaches the peer under another id is dropped instead of sent
// (delivered_drop); the receiver deduplicates by id only. A message that was
// never spread leaves no record.
func delivered_pairs(db *DB, ids []string) ([][2]string, error) {
	placeholders := strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	// Whether an original has copies queued comes with the row: its copies' ids
	// are its own id, a hyphen and a suffix. Only an id longer than a uid has a
	// digested stem, which SQL cannot form, and is probed on its own.
	rows, err := db.rows("select id, target, exists (select 1 from queue copy where copy.id > queue.id || '-' and copy.id < queue.id || '.') as copies from queue where type = 'direct' and target != '' and id in ("+placeholders+")", args...)
	if err != nil {
		return nil, err
	}
	var pairs [][2]string
	for _, row := range rows {
		id := row_string(row, "id")
		stem := queue_stem(id)
		if !queue_copy(id) {
			copies := row_int(row, "copies") > 0
			if stem != id {
				copies, err = db.exists("select 1 from queue where id > ? and id < ?", stem+"-", stem+".")
				if err != nil {
					return nil, err
				}
			}
			if !copies {
				continue
			}
		}
		pairs = append(pairs, [2]string{stem, row_string(row, "target")})
	}
	return pairs, nil
}

// delivered_peers answers the peers a message is recorded as delivered to, by
// its stem. A record that cannot be read is logged and taken as none, which
// may queue a peer a copy it has.
func delivered_peers(db *DB, stem string) map[string]bool {
	peers := map[string]bool{}
	rows, err := db.rows("select peer from delivered where stem = ?", stem)
	if err != nil {
		info("Queue unable to read the deliveries of %q: %v", stem, err)
		return peers
	}
	for _, row := range rows {
		peers[row_string(row, "peer")] = true
	}
	return peers
}

// delivered_drop drops a row aimed at a peer its message is recorded as
// delivered to, answering whether it did: the peer has the message under
// another id, which its deduplication would not match. A record that cannot be
// read is logged, and the row sent.
func delivered_drop(q *QueueEntry) bool {
	if q.Target == "" {
		return false
	}
	db := db_open("db/queue.db")
	if db == nil {
		return false
	}
	found, err := db.exists("select 1 from delivered where stem = ? and peer = ?", queue_stem(q.ID), q.Target)
	if err != nil {
		info("Queue unable to read whether %q was delivered to %q: %v", q.ID, q.Target, err)
		return false
	}
	if !found {
		return false
	}
	queue_release(q.ID)
	db.exec_bg("queue delivered drop", "delete from queue where id = ?", q.ID)
	info("Queue dropping %q for peer %q: its message was delivered there already", q.ID, q.Target)
	queue_advance(db, []queue_position{queue_position_of(q)})
	return true
}

// queue_position_of is q's position in its stream.
func queue_position_of(q *QueueEntry) queue_position {
	return queue_position{From: q.FromEntity, To: q.ToEntity, Service: q.Service, Priority: q.Priority, Target: q.Target, Sequence: q.Sequence}
}

// queue_drain_entity waits up to `wait` for every queued message from `entity`
// to leave the queue. Teardown deletes the signing key, after which unsent rows
// can never be claimed; on timeout the farewell is lost and receivers
// self-heal. A read that fails says nothing about the rows, so it is waited
// out like rows still queued, never taken as drained. The queue is looked at
// once however little of the wait is left, so an entity with nothing queued is
// never reported as timed out.
func queue_drain_entity(entity string, wait time.Duration) {
	if entity == "" {
		return
	}
	db := db_open("db/queue.db")
	deadline := time.Now().Add(wait)
	for {
		exists, err := db.exists("select 1 from queue where from_entity=? limit 1", entity)
		if err == nil && !exists {
			return
		}
		if !time.Now().Before(deadline) {
			break
		}
		queue_wake()
		time.Sleep(50 * time.Millisecond)
	}
	info("Queue drain timeout: farewell messages from entity %q still queued at teardown", entity)
}

// queue_drain_entities is queue_drain_entity for each of several entities,
// within one wait for them all.
func queue_drain_entities(entities []string, wait time.Duration) {
	deadline := time.Now().Add(wait)
	for _, entity := range entities {
		queue_drain_entity(entity, time.Until(deadline))
	}
}

// queue_entry reads one row: nil with no error when there is no such row, and
// an error when queue.db would not answer, which is not the same thing.
func queue_entry(db *DB, id string) (*QueueEntry, error) {
	if db == nil {
		return nil, error_queue_unavailable
	}
	var found []QueueEntry
	if err := db.scans(&found, "select * from queue where id=?", id); err != nil {
		return nil, err
	}
	if len(found) == 0 {
		return nil, nil
	}
	return &found[0], nil
}

// queue_drop removes a queue row without scheduling a retry. Use when the
// receiver's NACK reason says another attempt would fail identically (e.g.
// "broadcast-gap", already being caught up by resync). queue_fail is the
// default. Its report to the sending app runs off the caller (queue_errors).
// A row queue.db will not read is left as it is: deleted unread, its sending
// app would never hear of the drop. Unheld, the stuck-sending sweep hands it
// back to be sent again, and its receiver answers it again.
func queue_drop(id, reason string) {
	queue_release(id)
	queue_answered(id)
	db := db_open("db/queue.db")
	q, err := queue_entry(db, id)
	if err != nil {
		info("Queue unable to read %q to drop it on NACK reason %q; it stays for a later pass: %v", id, reason, err)
		return
	}
	if q == nil {
		return
	}
	db.exec_bg("queue drop on nack", "delete from queue where id = ?", id)
	debug("Queue dropping message %q on NACK reason %q (no retry)", id, reason)
	if q.Type == "direct" && q.Target != "" {
		queue_advance(db, []queue_position{queue_position_of(q)})
	}
	// Surface a terminal NACK to the sending app — after the delete, so the
	// handler never runs while the row is being removed.
	if reason == fail_unknown_user {
		// The recipient's host answered and said they don't exist
		// there — authoritative evidence for the health record, and the
		// end of the learned route to it there.
		health_denial(q.ToEntity)
		if q.Target != "" {
			if user := user_owning_entity(q.FromEntity); user != nil {
				directory_user_forget(user, q.ToEntity, q.Target)
			}
		}
	}
	code, error_reason, ok := error_code_for_nack(reason)
	if !ok {
		return
	}
	queue_error_report(q, code, error_reason)
}

// queue_errors_concurrency is how many app error handlers run at once for
// queue failures. The callers are transport goroutines - a Sender's read loop,
// the sweeper, a Sender shutting down - and a handler may run for the Starlark
// timeout, so none of them may wait on one; a burst of drops queues behind
// these few rather than starting a goroutine apiece.
const queue_errors_concurrency = 4

// queue_error_job is a report waiting for an error handler: what of the row it
// needs, without the message's content and data.
type queue_error_job struct {
	entry  QueueEntry
	code   string
	reason string
}

var (
	queue_errors_lock    sync.Mutex
	queue_errors_waiting []queue_error_job
	queue_errors_running int
)

// queue_error_report surfaces a terminal send failure as a core error event to
// the app that queued the row: handed to the queue_errors pool, which runs
// queue_error_dispatch, and returned from at once. Call AFTER the row is
// removed from queue.db.
func queue_error_report(q *QueueEntry, code, reason string) {
	job := queue_error_job{entry: *q, code: code, reason: reason}
	job.entry.Content = nil
	job.entry.Data = nil
	queue_errors_lock.Lock()
	queue_errors_waiting = append(queue_errors_waiting, job)
	start := queue_errors_running < queue_errors_concurrency
	if start {
		queue_errors_running++
	}
	queue_errors_lock.Unlock()
	if start {
		go queue_errors_run()
	}
}

// queue_errors_run delivers waiting reports until there are none, then ends.
func queue_errors_run() {
	for {
		queue_errors_lock.Lock()
		if len(queue_errors_waiting) == 0 {
			queue_errors_running--
			queue_errors_waiting = nil
			queue_errors_lock.Unlock()
			return
		}
		job := queue_errors_waiting[0]
		queue_errors_waiting = queue_errors_waiting[1:]
		queue_errors_lock.Unlock()
		guard("queue error dispatch", nil, func() { queue_error_dispatch(&job.entry, job.code, job.reason) })
	}
}

// queue_error_dispatch runs the app's handler for one report, on a
// queue_errors goroutine. Indirected through a var so tests can capture the
// call sites (reason->code mapping, dedup) without standing up an app/user.
var queue_error_dispatch = queue_error_dispatch_real

// queue_error_dispatch_real resolves the row's owning user and app, then
// dispatches; cheap when that app declares no handler (the entity_peers
// lookup for detail.locations runs only when a handler exists, via
// error_dispatch's thunk).
func queue_error_dispatch_real(q *QueueEntry, code, reason string) {
	if q.FromApp == "" || q.FromEntity == "" {
		return
	}
	user := user_owning_entity(q.FromEntity)
	if user == nil {
		return
	}
	app := app_by_id(q.FromApp)
	if app == nil {
		return
	}
	original := map[string]any{
		"service": q.Service,
		"event":   q.Event,
		"message": q.ID,
	}
	var detail func() map[string]any
	if code == error_code_message_unknown || code == error_code_message_timeout {
		to, from := q.ToEntity, q.FromEntity
		detail = func() map[string]any {
			return map[string]any{"locations": queue_locations(from, to)}
		}
	}
	error_dispatch(user, app, code, reason, q.Service, q.ToEntity, original, detail)
}

// queue_locations is how many hosts are known for to, for a message from
// sent: the detail apps read on a timeout, where 0 tells them the entity has
// no host left (feeds deletes the subscriber on it, chat the member). Counted
// on the routes delivery itself uses - the public directory and the sender's
// learned rows, which alone place a private entity - so 0 means no host known
// by any means: on the public directory alone a private member read as gone
// after a week offline. An ownership check that failed answers 1, since
// "unknown" must not read as "gone".
func queue_locations(from, to string) int64 {
	if _, ok := entity_local(to); !ok {
		return 1
	}
	return int64(len(entity_peers_for(from, to)))
}

// queue_sending claims a pending row for a send about to be made, marking it
// 'sending' and holding it (queue_hold), and reports whether it did. A row
// another path has claimed already - a Sender's pull_loop takes a new
// message's row as readily as the inline send does - or that has gone is not
// claimed, and the caller does not send it: two sends of one row share one
// in-flight entry and write the frame twice. Nor is a row held behind an
// earlier row of its stream (queue_earlier), which is put off (queue_wait)
// for the claim that takes it once the earlier one is settled.
func queue_sending(id string) bool {
	db := db_open("db/queue.db")
	if db == nil {
		return false
	}
	result, err := db.internal.Exec(queue_sending_query, now(), id)
	if err != nil {
		info("Queue unable to claim %q for sending: %v", id, err)
		return false
	}
	if changed, _ := result.RowsAffected(); changed == 0 {
		queue_sending_refused(db, id)
		return false
	}
	queue_hold(id)
	return true
}

// queue_sending_refused puts off a row queue_sending did not claim: behind the
// row ahead that held it (queue_wait), or, still due because that row ended in
// between, a moment, for the next claim to take it, so queue_process does not
// count a failure against a send never made. A row claimed elsewhere or gone
// is left as it is.
func queue_sending_refused(db *DB, id string) {
	queue_wait(db, []any{id})
	db.exec_bg("queue sending put off", "update queue set next_retry=? where id=? and status='pending' and next_retry<=?", now()+1, id, now())
}

// queue_sending_query claims one row by id while it is at the head of its
// stream. Parameters: the time now, the id.
var queue_sending_query = "update queue set status='sending', claimed=? where id=? and status='pending' and not " + queue_earlier

// queue_unsending hands back a row its holder will not send after all - a
// Sender that could not take it, or that closed before writing it - to
// 'pending', due as it was, with no attempt counted: nothing of it reached the
// peer.
func queue_unsending(id string) {
	queue_release(id)
	db := db_open("db/queue.db")
	db.exec_bg("queue unsending rollback", "update queue set status='pending' where id=? and status='sending'", id)
}

// queue_return hands back a row whose send ended with no answer - its Sender's
// stream closed, or the answer did not come in time. The first time since its
// receiver last answered it, it goes back 'pending' and due at once, with no
// attempt counted and no backoff: the receiver neither applied nor refused it
// as far as this side knows, so the failure may be the transport's, and the
// next Sender sends it again. Handed back again with no answer between, the
// row is the likelier cause - a receiver that resets its stream on the frame,
// or dies on it - and fails as a refused send does (queue_fail): an attempt
// counted and a backoff, so it reaches queue_order_attempts and stops holding
// its stream rather than holding it, and being sent, for ever. A copy the
// receiver did apply is answered from its dedup record, so the row is still
// delivered at least once and acknowledged once.
func queue_return(id string) {
	queue_returned_lock.Lock()
	again := queue_returned[id]
	if !again {
		if len(queue_returned) >= queue_returned_maximum {
			clear(queue_returned)
		}
		queue_returned[id] = true
	}
	queue_returned_lock.Unlock()
	if again {
		queue_fail(id, "returned unanswered")
		return
	}
	queue_release(id)
	db := db_open("db/queue.db")
	db.exec_bg("queue return", "update queue set status='pending', next_retry=? where id=? and status='sending'", now(), id)
}

// queue_returned holds the rows handed back unanswered (queue_return) since
// their receiver last answered them, which queue_answered forgets.
var (
	queue_returned      = map[string]bool{}
	queue_returned_lock sync.Mutex
)

// queue_returned_maximum bounds queue_returned, whose rows may also leave the
// queue unanswered - expired, aged out, moved - and are never forgotten one by
// one: past it the record starts again empty, which gives each row one more
// return free.
const queue_returned_maximum = 65536

// queue_answered forgets the returns of rows their receiver answered: an
// acknowledgement or a refusal shows it took the frame.
func queue_answered(ids ...string) {
	queue_returned_lock.Lock()
	for _, id := range ids {
		delete(queue_returned, id)
	}
	queue_returned_lock.Unlock()
}

// queue_untouched reports whether a send left the row as it found it: still
// pending and due. queue_process fails only such a row; one the send claimed,
// deferred, dropped or acknowledged is its own path's to resolve.
func queue_untouched(id string) bool {
	db := db_open("db/queue.db")
	found, err := db.exists("select 1 from queue where id=? and status='pending' and next_retry<=?", id, now())
	return err == nil && found
}

// queue_defer hands a row back to 'pending' due after delay, without counting
// an attempt: a row deliberately put off is not failing, so the backoff must
// not escalate.
func queue_defer(id string, delay int64) {
	queue_release(id)
	db := db_open("db/queue.db")
	db.exec_bg("queue defer", "update queue set status='pending', next_retry=? where id=?", now()+delay, id)
}

// queue_batch is how many rows one statement of a target's deferral or
// resurrection changes. Each statement takes queue.db's write lock, so a target
// holding a large backlog lets other writers in between batches rather than
// holding them all off while every one of its rows is walked and rewritten. A
// variable so tests can lower it.
var queue_batch int64 = 1000

// queue_batch_exec runs one batch's statement, failing as exec_bg does, and
// answers how many rows it changed: none after a failure, which ends the
// caller's batches.
func queue_batch_exec(db *DB, context, query string, values ...any) int64 {
	if db == nil || db.absent || db_quarantined(db.path) {
		return 0
	}
	result, err := db.internal.Exec(query, values...)
	if err != nil {
		if db_error_is_corruption(err) {
			db_quarantine(db.path, context, err)
		} else {
			warn("Background DB write failed (%s) on %q: %v", context, db.path, err)
		}
		return 0
	}
	changed, _ := result.RowsAffected()
	return changed
}

// queue_lanes answers the lanes a target's pending rows are in, highest first,
// stepped as the claim steps them (queue_claim_lane_query), so each lane's rows
// can be sought by their retry time.
func queue_lanes(db *DB, target string) []int64 {
	var lanes []int64
	lane := int64(math.MaxInt64)
	for {
		level, err := db.row(queue_claim_lane_query, target, lane)
		if err != nil || level == nil || level["priority"] == nil {
			return lanes
		}
		lane, _ = level["priority"].(int64)
		lanes = append(lanes, lane)
	}
}

// queue_defer_query puts off a batch of one lane of a target's pending rows due
// before a time. Parameters: the time, the target, the priority, the time
// again, the batch. A row it changes leaves the range it seeks.
const queue_defer_query = "update queue set next_retry=? where rowid in (select rowid from queue where status='pending' and target=? and priority=? and next_retry<? limit ?)"

// queue_defer_target pushes every pending row for a target forward, so
// queue_select stops re-scanning a silent peer's backlog. Row-by-row deferral
// walks the whole backlog once per tick. Idempotent; only rows due before
// `until`. Lane by lane, in batches (queue_batch).
func queue_defer_target(target string, until int64) {
	if target == "" {
		return
	}
	db := db_open("db/queue.db")
	for _, lane := range queue_lanes(db, target) {
		for queue_batch_exec(db, "queue defer target", queue_defer_query, until, target, lane, until, queue_batch) == queue_batch {
		}
	}
}

// queue_resurrect_peer brings every deferred row for a peer back into the ready
// set, but the rows held behind earlier ones of their streams, called from
// peer_connect so a reviving peer's backlog drains at once instead of waiting
// out the deferred next_retry, and once a stalled peer acks again
// (peer_resurrect). A peer that is stalled stops it before its next write: a
// stall puts the peer's backlog off to the end of its window (queue_screen),
// and a resurrection going on would walk onto those rows and make them due
// again. Each write checks for a stall under queue_resurrecting, which putting
// a stalled peer's backlog off holds too, so a stall that opens while a batch
// is read either is found by the batch's write, which then makes nothing due,
// or puts the backlog off after it, the rows the write made due among it. A
// reconnect leaves a stall standing, so a stalled peer reconnecting has none
// of its rows brought back; the ack that clears the stall brings them.
func queue_resurrect_peer(target string) {
	if target == "" {
		return
	}
	db := db_open("db/queue.db")
	t := now()
	// Parked rows (retry budget spent while the peer was away) revive on
	// reconnect: the peer coming back is exactly the condition parking
	// waited for. Attempts stay — if the peer is back but deliveries
	// still fail, the first failure re-parks instead of re-grinding. Revived
	// first, so the rows behind them stay held.
	for queue_resurrect_write(db, target, "queue resurrect parked", queue_revive_query, t, target, queue_batch) == queue_batch {
	}
	// A row held behind an earlier row of its stream stays held: the earlier
	// one lets it go when it is settled (queue_advance). A held row stays in
	// the range a batch reads, so each lane is read on from where the last
	// batch ended, not from its start again.
	for _, lane := range queue_lanes(db, target) {
		retry, row := t, int64(math.MaxInt64)
		for !peer_is_stalled(target) {
			var batch []struct {
				ID    string `db:"id"`
				Row   int64  `db:"row"`
				Retry int64  `db:"retry"`
			}
			if err := db.scans(&batch, queue_resurrect_batch_query, target, lane, retry, row, queue_batch); err != nil {
				warn("Queue unable to read %q's put-off rows: %v", target, err)
				break
			}
			if len(batch) == 0 {
				break
			}
			values := []any{t}
			for _, b := range batch {
				values = append(values, b.ID)
			}
			if queue_resurrect_write(db, target, "queue resurrect peer", queue_resurrect_query(len(batch)), append(values, t)...) < 0 {
				break
			}
			if int64(len(batch)) < queue_batch {
				break
			}
			retry, row = batch[len(batch)-1].Retry, batch[len(batch)-1].Row
		}
	}
	queue_wake()
}

// queue_resurrecting holds a write bringing a batch of a peer's backlog back
// (queue_resurrect_write) and the putting off of a stalled peer's backlog
// (queue_screen) to one at a time.
var queue_resurrecting sync.Mutex

// queue_resurrect_write runs one of queue_resurrect_peer's batch writes on
// target's rows, answering the rows it changed, or -1, changing none, when
// target is stalled: checked under queue_resurrecting, so no stall's putting
// off of the backlog comes between the check and the write.
func queue_resurrect_write(db *DB, target string, context string, query string, values ...any) int64 {
	queue_resurrecting.Lock()
	defer queue_resurrecting.Unlock()
	if peer_is_stalled(target) {
		return -1
	}
	return queue_batch_exec(db, context, query, values...)
}

// queue_revive_query brings a batch of a target's parked rows back to pending.
// Parameters: the time now, the target, the batch. A row it changes leaves the
// range it seeks.
const queue_revive_query = "update queue set status='pending', next_retry=? where rowid in (select rowid from queue where status='parked' and target=? limit ?)"

// queue_resurrect_batch_query reads a batch of one lane of a target's put-off
// rows, in the order of their retry time and then rowid, from a place in that
// order on. Parameters: the target, the priority, the place's retry time and
// rowid, the batch.
const queue_resurrect_batch_query = "select id, rowid as row, next_retry as retry from queue where status='pending' and target=? and priority=? and (next_retry, rowid)>(?, ?) order by next_retry, rowid limit ?"

// queue_resurrect_query brings a batch of n put-off rows forward but those held,
// found by id: a status or retry time the planner could seek instead would read
// every pending row. Parameters: the time now, the ids, the time now.
func queue_resurrect_query(n int) string {
	return "update queue set next_retry=? where id in (" + queue_marks(n) + ") and +status='pending' and +next_retry>? and not " + queue_earlier
}

// queue_stream_waiting reports whether a direct row from `from` to `to` for
// service, aimed at target or not yet routed, is still to be delivered, in any
// lane: a message handed to its recipient outside the queue must not overtake
// one, unless it holds its stream no longer (queue_holds). A queue.db that will
// not answer is taken as holding none, as it was before streams were kept.
func queue_stream_waiting(from, to, service, target string) bool {
	db := db_open("db/queue.db")
	if db == nil {
		return false
	}
	found, err := db.exists(queue_stream_waiting_query, from, to, service, target)
	if err != nil {
		info("Queue unable to read whether %q has rows to %q for %q still queued: %v", from, to, service, err)
		return false
	}
	return found
}

// queue_stream_waiting_query is queue_stream_waiting's read. Parameters: the
// sender, recipient, service and target.
var queue_stream_waiting_query = "select 1 from queue earlier where earlier.from_entity=? and earlier.to_entity=? and earlier.service=? and " + queue_holds + " and earlier.target in (?, '') limit 1"

// Mark a message as failed and schedule retry or drop. The first failure waits
// the first step of retry_delays, each later one the next.
func queue_fail(id string, err string) {
	queue_release(id)
	db := db_open("db/queue.db")

	var q QueueEntry
	if !db.scan(&q, "select * from queue where id = ?", id) {
		return
	}

	attempts := q.Attempts + 1
	age := time.Now().Unix() - q.Created

	if age > queue_age_maximum {
		//warn("Queue dropping message after %d attempts: id=%q type=%q from=%q to=%q service=%q event=%q error=%q", attempts, q.ID, q.Type, q.FromEntity, q.ToEntity, q.Service, q.Event, err)
		db.exec_bg("queue fail drop aged", "delete from queue where id = ?", id)
		// The retry budget is exhausted: the learned route (if any) is
		// proven dead, not merely old — evict it so future sends surface
		// undeliverable immediately instead of burning another budget.
		if q.Target != "" {
			if user := user_owning_entity(q.FromEntity); user != nil {
				directory_user_forget(user, q.ToEntity, q.Target)
			}
		}
		queue_advance_rows(db, &q)
		queue_error_report(&q, error_code_message_timeout, "timeout")
	} else if queue_retarget(db, &q) {
		// The failure was our routing, not the peer: the row is now aimed at a
		// live route with a fresh budget. Checked before parking, so a row does
		// not spend the rest of its age waiting on a peer that has moved.
	} else if attempts >= queue_park_attempts {
		// Retry budget spent while still inside the age budget: park rather than
		// grind hourly retries for the remaining days. Parked rows keep their data,
		// revive on queue_resurrect_peer, and age out through the status-blind sweep.
		db.exec_bg("queue fail park", "update queue set status = 'parked', attempts = ?, last_error = ? where id = ?", attempts, err, id)
		// A parked row is a full retry budget burned against this recipient, so feed
		// the health record. The park is the machinery working: log for forensics, no
		// admin email.
		health_failure(q.ToEntity, q.Created)
		if q.Target == "" {
			// No peer to reconnect: the recipient entity never resolved
			// to any host, so these rows only age out.
			info("Queue parked a delivery for (service=%q) with no resolvable recipient after %d failed attempts (latest: %s); rows keep their data and are reaped after %d days.", q.Service, attempts, err, queue_age_maximum/86400)
		} else {
			info("Queue parked a delivery for (target=%q, service=%q) after %d failed attempts (latest: %s); rows keep their data, revive if the peer reconnects, and are reaped after %d days.", q.Target, q.Service, attempts, err, queue_age_maximum/86400)
		}
		// A parked row holds its stream no longer: the rows behind it go now,
		// not when their holds run out.
		queue_advance_rows(db, &q)
	} else {
		// Schedule retry, a step up the ladder for each attempt already made.
		next := queue_next_retry(q.Attempts)
		db.exec_bg("queue fail retry reschedule", "update queue set status = 'pending', attempts = ?, next_retry = ?, last_error = ? where id = ?", attempts, next, err, id)
		//debug("Queue message %q scheduled for retry %d at %d: %s", id, attempts, next, err)
		// The failure that brings a row to queue_order_attempts ends its hold on
		// its stream, so the rows behind it go now, as its acknowledgement would
		// have let them.
		if q.Attempts < queue_order_attempts && attempts >= queue_order_attempts {
			queue_advance_rows(db, &q)
		}
	}
}

// queue_expand_empty_target is the retry-time fan-out: a row with an empty
// target is spread over the peers entity_peers now finds, one copy each
// (queue_spread), and then dropped, since the copies carry its message. A
// spread cut short by queue.db leaves the row for its next turn, which queues
// only the copies still missing. With no peer found it asks the network where
// the recipient is (entity_locate_queue), at most once a minute an entity and
// within the sender's share of the queue's budget and the server's, rather
// than wait for its host's next announcement or the five-minute directory
// sync.
func queue_expand_empty_target(q *QueueEntry) {
	peers := entity_peers_for(q.FromEntity, q.ToEntity)
	if len(peers) == 0 {
		if q.ToEntity != "" {
			entity_locate_queue(q.ToEntity, entity_caller(q.FromEntity))
		}
		return
	}
	db := db_open("db/queue.db")
	if db == nil {
		return
	}
	if _, err := queue_spread(db, q, peers, false); err != nil {
		info("Queue unable to expand %q for %q: %v", q.ID, q.ToEntity, err)
		return
	}
	db.exec_bg("queue expand spread", "delete from queue where id = ?", q.ID)
	// The copies hold the stream on the peers they went to; on any other the
	// rows behind the message go.
	queue_advance_rows(db, q)
	queue_wake()
}

// queue_spread gives q's message a row on each of peers. With move set, q's
// own row is for the first peer, as long as it is the only row of its message
// queued; otherwise every peer holding no row of the message gets a copy
// (queue_add_sibling), and the caller drops q. A message's copy for a peer has
// the one id whichever row it is spread from, so spreading again - after a
// partial failure, with the peers in another order, or from another of the
// message's rows - queues no peer a second row, and a copy queued again after
// its delivery reaches the receiver as a duplicate it acks. A row is moved to a
// peer only while it is the message's only row, so no peer holds the message
// under two ids, and no row, copy or moved, goes to a peer recorded as already
// delivered the message (delivered_pairs). Answers the peer q's own row
// is for ("" when q is to be dropped) and the first queue_add error, after
// which nothing more is queued.
func queue_spread(db *DB, q *QueueEntry, peers []string, move bool) (string, error) {
	stem := queue_stem(q.ID)
	message := "id != ? and (id = ? or (id > ? and id < ?))"
	rows := []any{q.ID, stem, stem + "-", stem + "."}
	delivered := delivered_peers(db, stem)
	own := ""
	if move && !queue_copy(q.ID) {
		if others, err := db.exists("select 1 from queue where "+message, rows...); err == nil && !others {
			for _, peer := range peers {
				if !delivered[peer] {
					own = peer
					break
				}
			}
		}
	}
	for _, peer := range peers {
		if peer == own || delivered[peer] {
			continue
		}
		if held, _ := db.exists("select 1 from queue where target = ? and "+message, append([]any{peer}, rows...)...); held {
			continue
		}
		if err := queue_add_sibling(q, peer); err != nil {
			return "", err
		}
	}
	return own, nil
}

// queue_retarget re-resolves a row whose pinned peer is no longer among the
// routes entity_peers_for returns, and reports whether it did. Narrow on
// purpose - "this address is gone", not "not answering", which is
// queue_resurrect_peer's job. Attempts reset because the budget was spent on a
// different destination.
func queue_retarget(db *DB, q *QueueEntry) bool {
	if q.Type != "direct" || q.Target == "" {
		return false
	}
	peers := entity_peers_for(q.FromEntity, q.ToEntity)
	if len(peers) == 0 {
		return false
	}
	if slices.Contains(peers, q.Target) {
		return false
	}
	own, err := queue_spread(db, q, peers, true)
	if err != nil {
		// Left aimed where it was: the row takes the ordinary failure path and
		// is retargeted on a later one, which queues only the copies missing.
		info("Queue unable to retarget %q for %q: %v", q.ID, q.ToEntity, err)
		return false
	}
	// Either way the row leaves its old target, where the rows behind it go.
	if own == "" {
		db.exec_bg("queue retarget spread", "delete from queue where id = ?", q.ID)
		info("Queue retargeting %q for %q: peer %q is no longer a route, and each of the %d that are holds or was delivered its message", q.ID, q.ToEntity, q.Target, len(peers))
		queue_advance_rows(db, q)
		return true
	}
	db.exec_bg("queue retarget", "update queue set target = ?, status = 'pending', attempts = 0, next_retry = ? where id = ?",
		own, now(), q.ID)
	info("Queue retargeting %q for %q: peer %q is no longer a route, %q is", q.ID, q.ToEntity, q.Target, own)
	queue_advance_rows(db, q)
	return true
}

// queue_retarget_parked re-resolves parked rows, which never reach queue_fail
// and so are never retargeted by it. Grouped per destination, not per row: this
// queue has held rows by the million and must not be loaded wholesale to decide
// nothing.
func queue_retarget_parked() {
	db := db_open("db/queue.db")
	destinations, err := db.rows("select distinct from_entity, to_entity, target from queue where status = 'parked' and type = 'direct' and target != ''")
	if err != nil {
		warn("Database error loading parked queue destinations: %v", err)
		return
	}
	moved := 0
	for _, d := range destinations {
		from, _ := d["from_entity"].(string)
		to, _ := d["to_entity"].(string)
		target, _ := d["target"].(string)
		peers := entity_peers_for(from, to)
		if len(peers) == 0 || slices.Contains(peers, target) {
			continue
		}
		moved++
		// Each row is read and passed through queue_retarget - the same path
		// queue_fail uses - even when one route is left: a row of a message
		// that already has a copy for that peer must give way to the copy, not
		// be moved onto the peer beside it under another id the receiver
		// cannot tell from a new message. The rows come a page at a time, by
		// rowid along the target's index so a page reads only its own rows, and
		// each row's content only as it is retargeted: a destination can hold
		// days of parked fan-out.
		after := int64(0)
		for {
			page, err := db.rows("select rowid, id from queue where target = ? and status = 'parked' and type = 'direct' and from_entity = ? and to_entity = ? and rowid > ? order by rowid limit ?", target, from, to, after, queue_parked_page)
			if err != nil {
				warn("Database error loading parked queue entries for %q: %v", to, err)
				break
			}
			for _, row := range page {
				var q QueueEntry
				if db.scan(&q, "select * from queue where id = ? and status = 'parked'", row_string(row, "id")) {
					queue_retarget(db, &q)
				}
			}
			if len(page) < queue_parked_page {
				break
			}
			after = row_int(page[len(page)-1], "rowid")
		}
	}
	if moved > 0 {
		queue_wake()
	}
}

// queue_parked_page is how many parked rows queue_retarget_parked reads at a
// time. A var so tests can shorten it.
var queue_parked_page = 500

// queue_direct is how queue_process sends a direct row: queue_send_direct, a
// var so tests can stand in for it.
var queue_direct = queue_send_direct

// Send a queued direct message by its peer's Sender, which claims the sending
// entity, frames it and resolves the row on the peer's answer. A row with an
// empty target is not sent itself: it is spread into a copy per live peer of
// its recipient, which later passes send.
func queue_send_direct(q *QueueEntry) bool {
	peer := q.Target
	if peer == "" {
		queue_expand_empty_target(q)
		return false
	}
	if delivered_drop(q) {
		return true
	}

	// Self-loop fast path: the wire envelope is wasted when the receiver is this
	// process. Every queue_add_* call site validates from_entity against the
	// writing user, so the row itself is the proof. A row another path claimed
	// first is left to it.
	if peer == net_id {
		if queue_sending(q.ID) {
			queue_send_self_loop_fast(q)
		}
		return false
	}

	// /mochi/2/messages path: the Sender owns claim, framing, ack matching and
	// resolving the row. Return false either way - on success the async resolver
	// owns it; on a stream-open failure it rolls back to pending for a later tick.
	f, err := frame_for_queue(q)
	if err != nil {
		frame_drop(q.ID, peer, err)
		return false
	}
	// Claimed BEFORE handing off, so queue_process's post-call check sees the
	// row taken and does not queue_fail it; a row a Sender's pull_loop claimed
	// in the meantime is its to send.
	if !queue_sending(q.ID) {
		return false
	}
	if senders_has(peer) {
		if send_error := peer_send(peer, q.ID, f); send_error != nil {
			// peer_send failed before queueing. Roll back 'sending' so
			// queue_process re-pends the row for a later retry.
			queue_handback(q.ID, send_error)
		}
		return false
	}
	// No Sender yet: opening one waits on the peer - a connect, the stream's
	// negotiation, its hello - for up to tens of seconds, and queue_process
	// waits for every send of its pass, so done here one slow or withholding
	// peer would hold every other target's sends behind it. The open runs on
	// its own; the row stays 'sending' and is resolved by it, and
	// queue_select leaves the target to the opening Sender meanwhile.
	go guard("queue sender open", func() { queue_unsending(q.ID) }, func() {
		send_error := peer_send(peer, q.ID, f)
		switch {
		case send_error == nil:
		case sender_refused(send_error):
			// Draining for shutdown, or closed under the open: nothing was
			// attempted.
			queue_handback(q.ID, send_error)
		default:
			queue_fail(q.ID, "send failed")
		}
	})
	return false
}

// queue_handback returns a row a Sender would not take (sender_refused): as it
// was, unless the Sender's far side closed it before answering anything
// (error_sender_unanswered), when it goes back as sent unanswered
// (queue_return), so a peer that resets every stream it takes backs the row off
// rather than having it open one a second.
func queue_handback(id string, err error) {
	if errors.Is(err, error_sender_unanswered) {
		queue_return(id)
		return
	}
	queue_unsending(id)
}

// queue_busy_defer is how long a self-loop row whose worker's inbox is full is
// put off, with no attempt counted, and the rest of its recipient's rows for
// the service with it: long enough for a slow handler to make room, short
// enough that a row does not wait much past it.
const queue_busy_defer = 2

// queue_send_self_loop_fast bypasses the wire envelope when delivering to
// ourselves, via the per-(user, app) worker pool so self-loop frames serialise
// with remote ones. The row is claimed and held; the worker's reply
// (queue_reply) resolves it, and a row that cannot be delivered is resolved
// here. Busy is true when the worker's inbox was full, and the row has been put
// off (queue_defer) rather than waiting for room: one slow handler would hold
// every other local delivery behind it.
func queue_send_self_loop_fast(q *QueueEntry) (busy bool) {
	defer func() {
		if r := recover(); r != nil {
			// A fault of this server's, not the message's for certain: an
			// attempt is counted, so a row that faults every time parks.
			warn("Queue self-loop fast path: dispatch panic for %q: %v\n%s",
				q.ID, r, rd.Stack())
			queue_fail(q.ID, fmt.Sprintf("self-loop dispatch panic: %v", r))
			busy = false
		}
	}()

	var content map[string]any
	if len(q.Content) > 0 {
		if err := cbor.Unmarshal(q.Content, &content); err != nil {
			// What frame_drop does for a remote row whose content will not
			// decode: no retry decodes it, and the sending app hears why.
			info("Queue self-loop fast path: content decode failed for %q: %v", q.ID, err)
			queue_drop(q.ID, fail_unsupported)
			return false
		}
	} else {
		content = map[string]any{}
	}

	var services []string
	if q.FromServices != "" {
		services = strings.Split(q.FromServices, ",")
	}

	// Resolve the recipient and the app the frame runs in, which keys its worker
	// as it keys a remote frame's, so the two serialise. One that will not be
	// delivered is dropped as the receiver of a remote one would answer it, and
	// the sending app told.
	to, user, reason := target_resolve(q.ToEntity)
	var a *App
	if reason == "" {
		a, reason = event_admit(user, to, q.Service, q.Event, q.FromEntity)
	}
	reply := queue_reply{id: q.ID}
	if reason != "" {
		reply.fail(reason)
		return false
	}
	key := ""
	if user != nil {
		key = user.UID
	}

	wf := &worker_frame{
		frame: &Frame{
			Type:     frame_type_message,
			ID:       q.ID,
			From:     q.FromEntity,
			To:       to,
			Service:  q.Service,
			Event:    q.Event,
			FromApp:  q.FromApp,
			Services: services,
			Content:  content,
			Data:     q.Data,
		},
		peer:  net_id, // self-loop: originating peer is us
		user:  user,
		reply: reply,
	}

	// A message from a sender takes the dedup record a remote one does, so a
	// row sent a second time - its acknowledgement lost to queue.db and the row
	// handed back - is answered from the record rather than run again.
	if q.FromEntity != "" {
		state, refusal := message_begin(q.ID, net_id, q.FromEntity, reply)
		switch state {
		case message_running:
			if refusal != "" {
				reply.fail(refusal)
			}
			return false
		case message_applied:
			reply.ack()
			return false
		case message_refused:
			reply.fail(refusal)
			return false
		}
		wf.marked = true
	}

	if !worker_inbox_offer(key, a.id, wf) {
		if wf.marked {
			// Not run: the record goes back to due, and any copy that waited
			// on it is told to come again.
			for _, waiting := range message_end(q.ID, fail_buffer_full) {
				waiting.fail(fail_buffer_full)
			}
		}
		queue_defer(q.ID, queue_busy_defer)
		return true
	}
	return false
}

// Send a queued broadcast message, flooded over pubsub under the entity's
// signature. False leaves the row for a retry: no mesh to flood to, or the
// publish failed. True has the row deleted, and answers for a directory row's
// announcement whose entity is no longer public too: its withdrawal takes the
// queued announcement with it (directory_unqueue), and one it could not remove,
// or one queued as the withdrawal was made (directory_publish), ends here
// unsent. That is judged, and the announcement sent, under directory_listing,
// so before the withdrawal or not at all. The lock is not waited for: a holder
// may wait on directory.db, and queue_process's pass waits for every row it
// sends, so one finding it held is put off a moment, its attempts uncounted.
func queue_send_broadcast(q *QueueEntry) bool {
	if q.Service == "directory" && q.Event == "publish" {
		if !directory_listing.TryLock() {
			if err := db_open("db/queue.db").exec_e("update queue set next_retry=? where id=? and status='pending'", now()+queue_busy_defer, q.ID); err != nil {
				info("Queue unable to put off the directory announcement %q: %v", q.ID, err)
			}
			return false
		}
		defer directory_listing.Unlock()
		public, err := db_open("db/users.db").exists("select 1 from entities where id=? and privacy='public'", q.FromEntity)
		if err != nil {
			info("Queue unable to check that %q is still public; leaving its announcement: %v", q.FromEntity, err)
			return false
		}
		if !public {
			info("Queue dropping the directory announcement %q of %q, no longer public", q.ID, q.FromEntity)
			return true
		}
	}
	if !peers_sufficient() {
		return false
	}

	_, err := pubsub_publish(q.FromEntity, q.Service, q.Event, q.ID, q.Content)
	return err == nil
}

// queue_select pulls the next batch of due rows: one row per distinct target
// peer (queue_pick_direct_limit), plus broadcasts and empty-target rows by
// priority (queue_pick_other_limit). Pick-by-peer stops one peer's backlog
// filling the budget and starving every other peer.
//
// It also returns the head of each target that a Sender's pull_loop or
// self_loop_drain takes, read for queue_process's checks and never sent from
// there.
const (
	queue_pick_direct_limit = 50
	queue_pick_other_limit  = 20
)

// queue_heads_query answers the earliest due row at each priority of each
// target that no earlier row of its stream holds (queue_earlier). The targets
// holding pending rows, and the priorities each holds, are stepped through with
// one seek apiece on queue_status_target_priority_retry, and each (target,
// priority) finds its row with a range seek on next_retry, so no target's
// deferred, sending or parked rows are read. Ranking every due row with one
// window read the whole backlog, content included, on every tick. One
// parameter, the time now.
var queue_heads_query = `with recursive
	targets(target) as (
		select min(target) from queue where status='pending' and target > ''
		union all
		select (select min(target) from queue where status='pending' and target > targets.target) from targets where targets.target is not null
	),
	levels(target, priority) as (
		select target, (select max(priority) from queue where status='pending' and target=targets.target) from targets where target is not null and target != 'pubsub'
		union all
		select target, (select max(priority) from queue where status='pending' and target=levels.target and priority < levels.priority) from levels where priority is not null
	)
	select q.id, q.type, q.target, q.from_entity, q.to_entity, q.service, q.event, q.expires, q.priority, q.next_retry, q.sequence
	from levels l join queue q on q.id = (
		select id from queue where status='pending' and target=l.target and priority=l.priority and type='direct' and next_retry<=?
			and not ` + queue_earlier + `
		order by next_retry asc limit 1)
	where l.priority is not null`

// queue_heads_due_limit is how many due rows queue_heads reads one by one
// before it looks target by target instead.
var queue_heads_due_limit = 10000

// queue_heads answers due direct rows that no earlier row of their stream holds,
// the earliest at each priority of each target among them, at the cost of the
// smaller of two things: the due rows, or the targets holding pending rows.
func queue_heads(db *DB, ts int64) []QueueEntry {
	if heads, ok := queue_heads_due(db, ts); ok {
		return heads
	}
	var found []QueueEntry
	if err := db.scans(&found, queue_heads_query, ts); err != nil {
		info("Queue select (direct heads) error: %v", err)
	}
	return found
}

// queue_due_query reads the due rows at a priority, earliest first, each with
// whether an earlier row of its stream holds it. Parameters: the priority, the
// time now, the limit.
var queue_due_query = `select id, type, target, from_entity, to_entity, service, event, expires, priority, next_retry, sequence,
		type='direct' and target!='' and target!='pubsub' and ` + queue_earlier + ` as waiting
	from queue
	where status='pending' and priority=? and next_retry<=?
	order by next_retry asc limit ?`

// queue_due_count counts the due rows at a priority, up to a limit, from
// queue_status_priority_retry alone. Parameters: the priority, the time now,
// the limit.
const queue_due_count = "select count(*) from (select 1 from queue where status='pending' and priority=? and next_retry<=? limit ?)"

// queue_due_held reads the held rows among the earliest due rows at a
// priority. Parameters: the priority, the time now, how many due rows to look
// at.
var queue_due_held = `select id from (select id, type='direct' and target!='' and target!='pubsub' and ` + queue_earlier + ` as waiting
		from queue where status='pending' and priority=? and next_retry<=?
		order by next_retry asc limit ?)
	where waiting`

// queue_heads_hold is how many of the earliest due rows a pass looks through
// for held rows to put off when there are too many due to read
// (queue_heads_due).
const queue_heads_hold = 2048

// queue_heads_due reads every due row, priority by priority through
// queue_status_priority_retry, earliest first, when there are no more than
// queue_heads_due_limit of them: that costs the due rows alone, however many
// targets wait deferred. A direct row an earlier row of its stream holds is no
// head, and is put off (queue_wait), so held rows do not fill the due set pass
// after pass. It reports false when there are more, which it counts from the
// index without reading them, and puts off the held rows among the earliest
// queue_heads_hold of them, for queue_heads_query to step past fewer.
func queue_heads_due(db *DB, ts int64) ([]QueueEntry, bool) {
	type candidate struct {
		QueueEntry
		Waiting bool `db:"waiting"`
	}
	levels := []int64{}
	total := 0
	level, err := db.row("select max(priority) as priority from queue where status='pending'")
	for err == nil && level != nil && level["priority"] != nil && total <= queue_heads_due_limit {
		priority, _ := level["priority"].(int64)
		levels = append(levels, priority)
		total += db.integer(queue_due_count, priority, ts, queue_heads_due_limit+1-total)
		level, err = db.row("select max(priority) as priority from queue where status='pending' and priority < ?", priority)
	}
	if err != nil {
		info("Queue select (due rows) error: %v", err)
		return nil, false
	}
	if total > queue_heads_due_limit {
		look := queue_heads_hold
		for _, priority := range levels {
			if look <= 0 {
				break
			}
			count := db.integer(queue_due_count, priority, ts, look)
			var held []string
			if err := db.scans(&held, queue_due_held, priority, ts, look); err != nil {
				info("Queue select (held rows) error: %v", err)
				break
			}
			queue_wait(db, queue_any(held))
			look -= count
		}
		return nil, false
	}
	due := []candidate{}
	waiting := []any{}
	for _, priority := range levels {
		var found []candidate
		if err := db.scans(&found, queue_due_query, priority, ts, queue_heads_due_limit+1-len(due)); err != nil {
			info("Queue select (due rows) error: %v", err)
			return nil, false
		}
		for _, c := range found {
			if c.Waiting {
				waiting = append(waiting, c.ID)
			}
		}
		due = append(due, found...)
	}
	queue_wait(db, waiting)
	if len(due) > queue_heads_due_limit {
		return nil, false
	}
	heads := []QueueEntry{}
	for _, c := range due {
		if c.Type == "direct" && c.Target != "" && c.Target != "pubsub" && !c.Waiting {
			heads = append(heads, c.QueueEntry)
		}
	}
	return heads, true
}

func queue_select(db *DB) ([]QueueEntry, []QueueEntry) {
	ts := now()

	best := map[string]QueueEntry{}
	for _, q := range queue_heads(db, ts) {
		if b, ok := best[q.Target]; !ok || q.Priority > b.Priority {
			best[q.Target] = q
		}
	}
	picks := []QueueEntry{}
	heads := []QueueEntry{}
	for _, q := range best {
		// A target whose Sender is open, or opening, is drained by that Sender's
		// pull_loop, and the self-loop by self_loop_drain. A send to a Sender
		// still opening would wait out the open and hold up the whole tick.
		if q.Target == net_id || senders_has(q.Target) || senders_opening_has(q.Target) {
			heads = append(heads, q)
			continue
		}
		picks = append(picks, q)
	}
	queue_order(picks)
	if len(picks) > queue_pick_direct_limit {
		picks = picks[:queue_pick_direct_limit]
	}
	ids := make([]any, len(picks))
	for i, p := range picks {
		ids[i] = p.ID
	}
	direct := queue_rows(db, ids)

	// Broadcasts (target 'pubsub') and empty-target rows, priority by priority
	// for the same reason: a filter on type walked every pending row to find
	// them, and one ordered read walks a target's deferred rows.
	other := []QueueEntry{}
	for _, target := range []string{"pubsub", ""} {
		taken := 0
		priority, err := db.row("select max(priority) as priority from queue where status='pending' and target=?", target)
		for err == nil && priority != nil && priority["priority"] != nil && taken < queue_pick_other_limit {
			level, _ := priority["priority"].(int64)
			var found []QueueEntry
			if err := db.scans(&found, `select id, type, target, from_entity, to_entity, service, event,
					from_app, from_services, content, data, file, expires,
					status, attempts, next_retry, last_error, created, priority, sequence
				from queue
				where status='pending' and target=? and priority=? and next_retry<=?
				order by next_retry asc
				limit ?`, target, level, ts, queue_pick_other_limit-taken); err != nil {
				info("Queue select (broadcast/empty-target) error: %v", err)
			}
			other = append(other, found...)
			taken += len(found)
			priority, err = db.row("select max(priority) as priority from queue where status='pending' and target=? and priority < ?", target, level)
		}
		if err != nil {
			info("Queue select (broadcast/empty-target priorities) error: %v", err)
		}
	}
	queue_order(other)
	if len(other) > queue_pick_other_limit {
		other = other[:queue_pick_other_limit]
	}

	return append(direct, other...), heads
}

// queue_order sorts rows most urgent first: priority, then the longest due, then
// by target so ties come out the same way every tick.
func queue_order(rows []QueueEntry) {
	sort.SliceStable(rows, func(i, j int) bool {
		if rows[i].Priority != rows[j].Priority {
			return rows[i].Priority > rows[j].Priority
		}
		if rows[i].NextRetry != rows[j].NextRetry {
			return rows[i].NextRetry < rows[j].NextRetry
		}
		return rows[i].Target < rows[j].Target
	})
}

// queue_rows reads whole rows by id, in the order of ids.
func queue_rows(db *DB, ids []any) []QueueEntry {
	if len(ids) == 0 {
		return nil
	}
	var rows []QueueEntry
	if err := db.scans(&rows, `select id, type, target, from_entity, to_entity, service, event,
			from_app, from_services, content, data, file, expires,
			status, attempts, next_retry, last_error, created, priority, sequence
		from queue where id in (`+strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+`)`, ids...); err != nil {
		info("Queue select (rows by id) error: %v", err)
		return nil
	}
	position := map[string]int{}
	for i, id := range ids {
		position[id.(string)] = i
	}
	sort.SliceStable(rows, func(i, j int) bool { return position[rows[i].ID] < position[rows[j].ID] })
	return rows
}

// queue_screen reports whether q was dealt with before any send: deleted as
// expired or as from a deleted entity, or its target's backlog deferred because
// the peer is silent or stalled. A sending entity users.db will not confirm or
// deny is not taken for deleted: the row stays for a later pass.
func queue_screen(db *DB, udb *DB, q *QueueEntry) bool {
	if q.Expires > 0 && q.Expires < now() {
		debug("Queue message %q expired", q.ID)
		db.exec_bg("queue gc expired delete", "delete from queue where id = ?", q.ID)
		queue_advance_rows(db, q)
		return true
	}
	if q.FromEntity != "" {
		exists, err := udb.exists("select 1 from entities where id=?", q.FromEntity)
		if err != nil {
			info("Queue unable to check the sender of %q, %q, is still here; leaving it: %v", q.ID, q.FromEntity, err)
			return false
		}
		if !exists {
			info("Queue dropping message %q from deleted entity %q", q.ID, q.FromEntity)
			db.exec_bg("queue gc deleted-entity delete", "delete from queue where id = ?", q.ID)
			queue_advance_rows(db, q)
			return true
		}
	}
	// Silent-peer pre-filter: defer rows for a peer known unreachable so they do
	// not waste bucket slots; peer_connect resurrects them eagerly. Broadcasts
	// have no specific target, so this applies to direct rows only.
	if q.Type != "broadcast" && q.Target != "" && peer_is_silent(q.Target) {
		queue_defer_target(q.Target, now()+queue_silent_defer)
		return true
	}
	// Stalled-peer pre-filter: the target opens a stream but never acks
	// (peer_progress.go). Park its whole backlog until the trial window reopens,
	// so the manager and its Sender stop working an undeliverable pile.
	if q.Type != "broadcast" && q.Target != "" && peer_is_stalled(q.Target) {
		until := peer_stall_until(q.Target)
		if until <= now() {
			until = now() + peer_stall_window
		}
		// Not beside a resurrection's write, which would make due again
		// what this puts off (queue_resurrect_write).
		func() {
			queue_resurrecting.Lock()
			defer queue_resurrecting.Unlock()
			queue_defer_target(q.Target, until)
		}()
		return true
	}
	return false
}

// Process pending queue entries. Returns the count of rows acted on
// (dispatched, silent-deferred, or pre-filtered to deletion) so the
// caller's drain loop can decide whether to immediately re-enter or
// sleep on the heartbeat tick.
func queue_process() int {
	db := db_open("db/queue.db")

	entries, heads := queue_select(db)

	udb := db_open("db/users.db")
	processed := 0

	// The head of each target a Sender or the self-loop drains passes the same
	// checks, so its expired rows and rows from deleted entities are cleared and
	// a silent or stalled peer's backlog deferred as for any other target.
	for i := range heads {
		if queue_screen(db, udb, &heads[i]) {
			processed++
		}
	}

	// Pre-filter: queue_screen's checks, serially. Cheap, no network. The
	// remaining `valid` slice goes through the parallel send path below.
	valid := entries[:0]
	for _, q := range entries {
		if queue_screen(db, udb, &q) {
			processed++
			continue
		}
		// Sender pre-filter: pull_loop owns direct rows for a peer with an active
		// Sender. Competing for the same outbox blocks peer_send for
		// sender_send_timeout and drags out the tick.
		if q.Type == "direct" && q.Target != "" && senders_has(q.Target) {
			// Don't increment processed — the row isn't drained or
			// deferred, just routed to a different mechanism.
			continue
		}
		// Self-loop pre-filter: self_loop_drain owns rows targeting net_id.
		if q.Type == "direct" && q.Target != "" && q.Target == net_id {
			continue
		}
		valid = append(valid, q)
	}

	if len(valid) == 0 {
		return processed
	}

	// Per-peer semaphore: at most N in-flight sends per target peer, allocated
	// lazily and GC'd when this function returns. Broadcasts share one bucket.
	semaphores := map[string]chan struct{}{}
	var semaphore_lock sync.Mutex
	get_semaphore := func(peer string, cap int) chan struct{} {
		semaphore_lock.Lock()
		defer semaphore_lock.Unlock()
		s, ok := semaphores[peer]
		if !ok {
			s = make(chan struct{}, cap)
			semaphores[peer] = s
		}
		return s
	}

	var wg sync.WaitGroup
	for _, q := range valid {
		wg.Add(1)
		// Bucketing key + concurrency cap per send type.
		var bucket string
		cap := queue_per_peer_concurrency
		switch {
		case q.Type == "broadcast":
			bucket = "\x00broadcast\x00"
		default:
			// Serialise per (target peer, from-entity) so one user's ops apply in order
			// on the receiver: otherwise a child row can land before its parent and fail
			// the foreign key. Different users on the same peer still parallelise.
			bucket = "\x00direct\x00" + q.Target + "\x00" + q.FromEntity
			cap = 1
		}
		semaphore := get_semaphore(bucket, cap)
		semaphore <- struct{}{}
		go func(q QueueEntry, semaphore chan struct{}) {
			defer wg.Done()
			defer func() { <-semaphore }()

			// Guarded per row, like the pass that spawned it: a fault sending
			// one row costs that row's attempt, and an unguarded panic on this
			// goroutine ends the process. A row it had claimed is released, so
			// the stuck-sending sweep hands it back.
			guard("queue send", func() { queue_release(q.ID) }, func() {
				var ok bool
				switch {
				case q.Type == "broadcast":
					ok = queue_send_broadcast(&q)
				default:
					ok = queue_direct(&q)
				}

				if ok {
					db.exec_bg("queue process sent delete", "delete from queue where id = ?", q.ID)
				} else if queue_untouched(q.ID) {
					// /mochi/2 paths claim the row and return false; the
					// async resolver (the Sender's read_loop / queue_reply) will
					// queue_ack / queue_fail when the receiver replies, and
					// a row put off or dropped is settled. Only a row the
					// send left as it was failed.
					queue_fail(q.ID, "send failed")
				}
			})
		}(q, semaphore)
	}
	wg.Wait()
	return processed + len(valid)
}

// queue_check_ack_timeout hands back rows left 'sending' with no holder: a
// holder that ended without resolving its row, or a resolution queue.db did not
// take. A row a live holder in this process holds (queue_holding) is left to
// it however long it takes: a worker's handler may run for minutes, and taken
// from it the row is sent a second time. Rows claimed less than 60 seconds ago
// are not looked at. Keyed on `claimed`, not `created` - created is the
// enqueue time and is never rewritten, so any retried row would be swept the
// instant its sender claimed it.
func queue_check_ack_timeout() {
	db := db_open("db/queue.db")
	stuck := now() - queue_claim_timeout
	var ids []string
	if err := db.scans(&ids, "select id from queue where status = 'sending' and claimed < ?", stuck); err != nil {
		info("Queue unable to read rows left sending: %v", err)
		return
	}
	for _, id := range ids {
		if queue_held(id) {
			continue
		}
		db.exec_bg("queue stuck-sending requeue", "update queue set status = 'pending', next_retry = ? where id = ? and status = 'sending' and claimed < ?",
			queue_next_retry(0), id, stuck)
	}
}

// queue_restore hands back to 'pending' every row a previous run left
// 'sending': this process holds none of them yet. Called once at startup,
// before anything claims a row, so they go again at once rather than after the
// stuck-sending sweep's minute.
func queue_restore() {
	db := db_open("db/queue.db")
	if db == nil {
		return
	}
	db.exec_bg("queue restore", "update queue set status='pending' where status='sending'")
}

// queue_unrouted_waiting is the condition of a row with no target that waits:
// out its backoff, or parked after a retry budget with no host found. Its one
// parameter is the time now.
const queue_unrouted_waiting = "target='' and (status='parked' or (status='pending' and next_retry>?))"

// queue_check_entity is called when the directory learns where entities are.
// Their rows with no target that wait (queue_unrouted_waiting) are made due at
// once, so the next pass spreads them over the hosts now known. Each entity is
// looked up along queue_unrouted, which covers the lookup, and only one with
// such rows is written: most have none, and take no write lock. A lookup per
// entity rather than one over them all, which the planner takes along
// queue_target, the walk of every row with no target this replaces. Nothing
// reads a row's content.
func queue_check_entity(entities ...string) {
	db := db_open("db/queue.db")
	moment := now()
	woken := false
	for _, entity := range entities {
		if entity == "" {
			continue
		}
		waiting, err := db.exists("select 1 from queue where "+queue_unrouted_waiting+" and to_entity=? limit 1", moment, entity)
		if err != nil {
			info("Queue unable to read the rows waiting for %q: %v", entity, err)
			continue
		}
		if !waiting {
			continue
		}
		db.exec_bg("queue check entity", "update queue set status='pending', next_retry=? where "+queue_unrouted_waiting+" and to_entity=?", moment, moment, entity)
		woken = true
	}
	if woken {
		queue_wake()
	}
}

// queue_check_unrouted makes every waiting row with no target due, a
// queue_batch at a time: queue_checks' answer to more located entities than it
// holds, so none of their rows is left waiting.
func queue_check_unrouted() {
	db := db_open("db/queue.db")
	moment := now()
	for {
		changed := queue_batch_exec(db, "queue check unrouted", "update queue set status='pending', next_retry=? where rowid in (select rowid from queue where "+queue_unrouted_waiting+" limit ?)", moment, moment, queue_batch)
		if changed < queue_batch {
			break
		}
	}
	queue_wake()
}

// queue_check_peer is called when a peer is discovered. Same design
// as queue_check_entity — nudge the queue manager, don't fan out.
func queue_check_peer(peer string) {
	queue_wake()
}

// queue_cleanup_page is how many aged rows queue_cleanup reads and deletes at a
// time. A var so tests can shorten it.
var queue_cleanup_page = 1000

// queue_cleanup_query reads a page of aged rows, oldest first, along the
// queue_created index.
const queue_cleanup_query = "select id, type, target, from_entity, from_app, to_entity, service, event, created, priority, sequence from queue where created<? order by created limit ?"

// queue_aged is what queue_cleanup reads of an aged row: what its timeout
// report, the health record and the rows behind it in its stream need, without
// the message's content and data.
type queue_aged struct {
	ID         string `db:"id"`
	Type       string `db:"type"`
	Target     string `db:"target"`
	FromEntity string `db:"from_entity"`
	FromApp    string `db:"from_app"`
	ToEntity   string `db:"to_entity"`
	Service    string `db:"service"`
	Event      string `db:"event"`
	Created    int64  `db:"created"`
	Priority   int    `db:"priority"`
	Sequence   int64  `db:"sequence"`
}

// Clean up old entries. Aged rows are read a page at a time along the created
// index, oldest first, each page deleted before its rows are reported and the
// next read: the queue has held rows by the million, and after downtime or a
// large fan-out a week's worth age out together.
func queue_cleanup() {
	db := db_open("db/queue.db")
	cutoff := now() - queue_age_maximum

	// Surface each aged-out send as message/timeout to its sending app,
	// deduped per sweep by (from_entity, from_app, to_entity): fan-out makes
	// one row per (recipient, host), so a gone recipient yields many rows.
	// A row that burned its whole retention undelivered is the ONLY failure
	// signal for recipients whose attempts never climb (a ghost peer with no
	// addresses short-circuits before queue_fail), so feed health here too.
	seen := map[string]bool{}
	reaped := map[string]int64{}
	for {
		var page []queue_aged
		if err := db.scans(&page, queue_cleanup_query, cutoff, queue_cleanup_page); err != nil {
			warn("Database error loading expired queue entries: %v", err)
			break
		}
		if len(page) == 0 {
			break
		}
		ids := make([]any, len(page))
		for i := range page {
			ids[i] = page[i].ID
		}
		if err := db.exec_e("delete from queue where id in ("+strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")+")", ids...); err != nil {
			warn("Database error deleting expired queue entries: %v", err)
			break
		}
		// The rows behind an aged one in its stream are younger, and go now.
		positions := []queue_position{}
		for i := range page {
			if a := &page[i]; a.Type == "direct" {
				positions = append(positions, queue_position{From: a.FromEntity, To: a.ToEntity, Service: a.Service, Priority: a.Priority, Target: a.Target, Sequence: a.Sequence})
			}
		}
		queue_advance(db, positions)
		for i := range page {
			a := &page[i]
			if a.Created > reaped[a.ToEntity] {
				reaped[a.ToEntity] = a.Created
			}
			key := a.FromEntity + "|" + a.FromApp + "|" + a.ToEntity
			if seen[key] {
				continue
			}
			seen[key] = true
			queue_error_report(&QueueEntry{ID: a.ID, FromEntity: a.FromEntity, FromApp: a.FromApp, ToEntity: a.ToEntity, Service: a.Service, Event: a.Event, Created: a.Created}, error_code_message_timeout, "timeout")
		}
		if len(page) < queue_cleanup_page {
			break
		}
	}
	for recipient, created := range reaped {
		health_failure(recipient, created)
	}

	// Rows past their own expiry: never handed out (queue_claim_for_peer,
	// queue_screen), and gone here rather than when they reach a target's head.
	// They held nothing from their expiry, past which no hold runs
	// (queue_until), so the rows behind them have been looked at again since.
	db.exec_bg("queue expired cleanup", "delete from queue where expires>0 and expires<? and status!='sending'", now())
	// A delivery record goes once it is past the age and no row of its message
	// is left to guard: a spread can queue a copy days after the message, and
	// the copy outlives the age counted from its message.
	db.exec_bg("queue delivered cleanup", "delete from delivered where created < ? and not exists (select 1 from queue where queue.id = delivered.stem or (queue.id > delivered.stem || '-' and queue.id < delivered.stem || '.'))", cutoff)

	// Health residue: delete a suspended row only once its app has been told to
	// drop the subscriber. On age alone the row reads healthy again while the
	// subscriber row is still in place, and the next post burns a fresh retry
	// ladder.
	db.exec_bg("health cleanup", "delete from health where suspended != 0 and suspended < ? and evicted != 0", now()-2*queue_evict_age)
}

// queue_drain waits, up to timeout, for the rows actually in flight - status
// 'sending'. Not 'pending': on a busy server new rows arrive continuously, so
// waiting for an empty pending set would always burn the whole timeout.
func queue_drain(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	db := db_open("db/queue.db")

	for time.Now().Before(deadline) {
		count := db.integer("select count(*) from queue where status = 'sending'")
		if count == 0 {
			info("Queue drained")
			return
		}
		info("Waiting for %d message(s) still sending...", count)
		time.Sleep(time.Second)
	}

	// The in-flight count, not every queued row: a queue holding a week of
	// undeliverable rows would otherwise report thousands and make a clean
	// shutdown read as a failed drain.
	remaining := db.integer("select count(*) from queue where status = 'sending'")
	if remaining > 0 {
		info("Queue drain timeout, %d message(s) still sending", remaining)
	}
}

// self_loop_drain owns queue.db's self-loop slice (direct rows targeting
// net_id), symmetric with Sender.pull_loop. Dedicated goroutine because
// queue_process waits for its whole batch at end of tick and one offline-peer
// dial would stall it. Batch mirrors queue_select's 50, so worker back-pressure
// shows next iteration.
const self_loop_batch = 50

func self_loop_drain() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for {
		if self_loop_pass() >= self_loop_batch {
			// Saturated batch — likely more rows are due. Don't sleep,
			// loop immediately (matches queue_manager's drain shape).
			continue
		}
		select {
		case <-tick.C:
		case <-self_loop_wake_ch:
		}
	}
}

// self_loop_pass claims a batch of the rows for this server and hands each to
// its worker, dropping one whose message was delivered there already. Answers
// how many it claimed. A row whose worker's inbox is full is put off rather
// than waited on, and the rest of its recipient's rows for that service with
// it, in the batch and in queue.db: one slow handler holds back only its own.
// A row put off behind a message of its stream with its worker is let go here,
// by the pass after the message's answer (local_end), not by the worker. The
// streams whose message failed and was queued again before this pass are
// forgotten before its claim, which sees the message's row and holds the
// stream's rows behind it (local_hold).
func self_loop_pass() int {
	local_forget()
	for _, stream := range local_released() {
		queue_release_stream(stream.from, stream.to, stream.service, net_id)
	}
	rows := queue_claim_for_self(self_loop_batch)
	busy := map[string]bool{}
	for i := range rows {
		q := &rows[i]
		key := q.ToEntity + "\x00" + q.Service
		if busy[key] {
			queue_defer(q.ID, queue_busy_defer)
			continue
		}
		// A message of the row's stream is with its worker outside the queue
		// (message_self_loop_dispatch): the row waits for its answer, which has
		// the next pass let it go, after this put-off however soon it comes, so
		// that one failing is queued again ahead of it. One that failed and was
		// queued again since the pass began holds it too (local_requeued).
		if local_hold(q.FromEntity, q.ToEntity, q.Service) {
			queue_defer(q.ID, queue_busy_defer)
			continue
		}
		if delivered_drop(q) {
			continue
		}
		if queue_send_self_loop_fast(q) {
			busy[key] = true
			queue_defer_backlog(q.ToEntity, q.Service, now()+queue_busy_defer)
		}
	}
	return len(rows)
}

// queue_defer_backlog puts off every due self-loop row for a recipient and
// service until `until`, without counting an attempt: their worker's inbox is
// full, and claimed meanwhile they would fill each batch only to be put off.
func queue_defer_backlog(to, service string, until int64) {
	if net_id == "" {
		return
	}
	db := db_open("db/queue.db")
	db.exec_bg("queue defer backlog", "update queue set next_retry=? where target=? and to_entity=? and service=? and status='pending' and next_retry<?", until, net_id, to, service, until)
}

// Queue manager goroutine. One processing loop owns every outbound send, so
// fan-out to a peer is serialised. While queue_process keeps finding rows the
// loop re-enters with no wait; the tick is only a heartbeat for the idle case.
func queue_manager() {
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	go func() {
		for {
			// Guarded per pass, so a fault in one pass costs that pass and the
			// loop carries on: an unguarded panic here ends the process.
			n := 0
			guard("queue process", nil, func() {
				n = queue_process()
				queue_check_ack_timeout()
			})
			if n > 0 {
				// Acted on at least one row. Loop straight back in
				// to pick up the next batch — no tick-interval cap.
				continue
			}
			// Nothing ready right now. Wait for the tick (heartbeat)
			// or a wake event (new enqueue / peer reconnect / etc.).
			select {
			case <-tick.C:
			case <-queue_wake_ch:
			}
		}
	}()

	// Cleanup runs less frequently
	for range time.Tick(time.Hour) {
		guard("queue cleanup", nil, func() {
			queue_cleanup()
			queue_retarget_parked()
			message_seen_cleanup()
		})
	}
}
