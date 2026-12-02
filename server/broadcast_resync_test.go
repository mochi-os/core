// Mochi server: the origin's answer to broadcast/resync, the log append behind
// it, and the pending GC's place on the (user, app) worker.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	cbor "github.com/fxamacker/cbor/v2"
	sl "go.starlark.net/starlark"
)

// resync_origin gives a stream's origin: its user and app, and the system
// database holding the stream's log.
func resync_origin(t *testing.T, uid string) (*User, *App, *DB) {
	t.Helper()
	setup_replication_test(t)
	user := &User{UID: uid}
	a := &App{id: "resyncapp"}
	db := db_app_system(user, a)
	if db == nil {
		t.Fatal("no system database")
	}
	t.Cleanup(func() { db.close() })
	return user, a, db
}

// resync_request has the origin answer a broadcast/resync of key from
// subscriber, after after.
func resync_request(t *testing.T, db *DB, user *User, a *App, subscriber, key string, after int64) {
	t.Helper()
	e := &Event{db: db, user: user, to: "origin", from: subscriber, peer: "peer-remote", service: "feeds", event: "broadcast/resync",
		content: map[string]any{"key": key, "peer": net_id, "after": after}}
	if err := e.broadcast_resync(a, nil); err != nil {
		t.Fatalf("broadcast_resync: %v", err)
	}
	t.Cleanup(func() {
		rate_limit_broadcast_resync.reset(broadcast_stream_tag(user.UID, a.id, subscriber, "origin", key))
	})
}

// resync_queued reads back what the origin queued to subscriber: the sequences
// replayed, and each floor's content.
func resync_queued(t *testing.T, subscriber string) ([]int64, []map[string]any) {
	t.Helper()
	rows, err := db_open("db/queue.db").rows("select event, content from queue where to_entity=? order by rowid", subscriber)
	if err != nil {
		t.Fatalf("reading the queue: %v", err)
	}
	var replays []int64
	var floors []map[string]any
	for _, row := range rows {
		var content map[string]any
		raw, _ := row["content"].([]byte)
		if text, ok := row["content"].(string); ok {
			raw = []byte(text)
		}
		if err := cbor.Unmarshal(raw, &content); err != nil {
			t.Fatalf("decoding a queued row: %v", err)
		}
		if row_string(row, "event") == "broadcast/floor" {
			floors = append(floors, content)
			continue
		}
		replays = append(replays, row_int(content, broadcast_content_sequence))
	}
	slices.Sort(replays)
	return replays, floors
}

// resync_log appends count events to the origin's stream under key.
func resync_log(t *testing.T, db *DB, key string, count int) {
	t.Helper()
	for range count {
		broadcast_append(t, db, key, net_id, "post/create", []byte(`{"body":"x"}`))
	}
}

// TestResyncReplaysToSubscribersOnly drives the handler: a subscriber is
// replayed the log, and a stranger who knows the key - a former member, anyone
// with a share link - is sent nothing.
func TestResyncReplaysToSubscribersOnly(t *testing.T) {
	user, a, db := resync_origin(t, "u-resync-gate")
	resync_log(t, db, "k1", 3)
	broadcast_subscribed_record(db, "k1", net_id, []string{"member1"}, 1)

	resync_request(t, db, user, a, "stranger", "k1", 0)
	if replays, floors := resync_queued(t, "stranger"); len(replays) != 0 || len(floors) != 0 {
		t.Errorf("THE POINT: a stranger was replayed %v and sent %d floor(s)", replays, len(floors))
	}
	resync_request(t, db, user, a, "member1", "k1", 0)
	if replays, _ := resync_queued(t, "member1"); !slices.Equal(replays, []int64{1, 2, 3}) {
		t.Errorf("the subscriber was replayed %v, want [1 2 3]", replays)
	}
}

// TestResyncRepeatedQueuesNothingMore: a request repeated, by a subscriber
// whose own throttle is no bound when it is hostile, replaces what the first
// queued rather than adding to it, and past a few a minute is not answered.
func TestResyncRepeatedQueuesNothingMore(t *testing.T) {
	user, a, db := resync_origin(t, "u-resync-repeat")
	resync_log(t, db, "k1", 3)
	broadcast_subscribed_record(db, "k1", net_id, []string{"member1"}, 1)

	for range 3 {
		resync_request(t, db, user, a, "member1", "k1", 0)
	}
	if n := db_open("db/queue.db").integer("select count(*) from queue where to_entity='member1'"); n != 3 {
		t.Errorf("THE POINT: three requests for three events queued %d rows, want 3", n)
	}

	for range rate_limit_broadcast_resync.limit - 3 {
		resync_request(t, db, user, a, "member1", "k1", 0)
	}
	resync_log(t, db, "k1", 1)
	resync_request(t, db, user, a, "member1", "k1", 0)
	if replays, _ := resync_queued(t, "member1"); slices.Contains(replays, 4) {
		t.Errorf("THE POINT: a request past the origin's limit was answered: %v", replays)
	}
}

// TestResyncStartsWhereTheSubscriberJoined: what a stream sent before a
// subscriber joined is not its to replay, however far back it asks. The origin
// answers below the start with a floor carrying it, so the subscriber moves
// there without asking again or telling its app anything was lost.
func TestResyncStartsWhereTheSubscriberJoined(t *testing.T) {
	user, a, db := resync_origin(t, "u-resync-start")
	resync_log(t, db, "chat", 5)
	broadcast_subscribed_record(db, "chat", net_id, []string{"existing"}, 1)
	broadcast_subscribed_add(db, "chat", net_id, "joiner")
	resync_log(t, db, "chat", 2)

	resync_request(t, db, user, a, "joiner", "chat", 0)
	replays, floors := resync_queued(t, "joiner")
	if !slices.Equal(replays, []int64{6, 7}) {
		t.Errorf("THE POINT: the joiner was replayed %v, want only what was sent after it joined: [6 7]", replays)
	}
	if len(floors) != 1 || row_int(floors[0], "floor") != 6 || row_int(floors[0], "start") != 5 {
		t.Errorf("the joiner's floor: %v, want floor 6 start 5", floors)
	}

	// A subscriber recorded by the send that reached it first starts there.
	resync_log(t, db, "chat", 1)
	broadcast_subscribed_record(db, "chat", net_id, []string{"existing", "late"}, 8)
	resync_request(t, db, user, a, "late", "chat", 0)
	if replays, _ := resync_queued(t, "late"); !slices.Equal(replays, []int64{8}) {
		t.Errorf("a subscriber first sent sequence 8 was replayed %v, want [8]", replays)
	}
}

// TestResyncFloorsAHoleInTheLog: the floor answers the request, not the table.
// A sequence missing from the middle of the log is reported, so the requester
// moves past it; reported only when the request reached below the whole log,
// it waited out the GC's two days and drew the same hundred events each time.
func TestResyncFloorsAHoleInTheLog(t *testing.T) {
	user, a, db := resync_origin(t, "u-resync-hole")
	resync_log(t, db, "k1", 6)
	db.exec("delete from log where key='k1' and sequence=4")
	broadcast_subscribed_record(db, "k1", net_id, []string{"member1"}, 1)

	resync_request(t, db, user, a, "member1", "k1", 3)
	replays, floors := resync_queued(t, "member1")
	if len(floors) != 1 || row_int(floors[0], "floor") != 5 {
		t.Errorf("THE POINT: a hole in the log was not floored: %v", floors)
	} else if _, start := floors[0]["start"]; start {
		t.Errorf("a floor for a hole carried a start: %v", floors[0])
	}
	if !slices.Equal(replays, []int64{5, 6}) {
		t.Errorf("replayed %v, want [5 6]", replays)
	}
}

// TestBroadcastLogAppendIsOneTransaction: a log row that cannot be written
// leaves no sequence allocated, and the send that asked is refused before
// anything is fanned out. A sequence allocated and never logged is a hole no
// replay fills.
func TestBroadcastLogAppendIsOneTransaction(t *testing.T) {
	setup_replication_test(t)
	thread, feed, app := broadcast_limit_setup(t)
	user, _ := thread.Local("user").(*User)
	db := db_app_system(user, app)
	defer db.close()
	// A row already at the next sequence: the counter and the log disagree.
	db.exec("insert into log (key, peer, sequence, event, data, created) values (?, ?, 1, 'old', '{}', ?)", feed, net_id, now())

	if _, err := broadcast_log_append(db, feed, net_id, "post/create", []byte(`{}`)); err == nil {
		t.Error("THE POINT: an append whose log row could not be written succeeded")
	}
	if head := broadcast_head(db, feed, net_id); head != 0 {
		t.Errorf("THE POINT: a sequence was allocated without its log row: head %d", head)
	}

	recipient := withdraw_test_entity(t)
	if err := broadcast_limit_send(thread, feed, []sl.Value{sl.String(recipient)}); err == nil {
		t.Error("a broadcast the log refused was sent")
	}
	time.Sleep(100 * time.Millisecond)
	if n := db_open("db/queue.db").integer("select count(*) from queue where to_entity=?", recipient); n != 0 {
		t.Errorf("a broadcast the log refused was fanned out: %d row(s)", n)
	}
}

// --- the pending GC on the (user, app) worker --------------------------------

// gc_worker_setup registers an app and an account the GC resolves, with a
// stream of theirs stalled for longer than the GC waits.
func gc_worker_setup(t *testing.T, uid, app string, keys ...string) {
	t.Helper()
	setup_replication_test(t)
	setup_users_test_schema()
	test_account(uid)
	// user_by_uid resolves only accounts with a person identity.
	identity := withdraw_test_entity(t)
	db_open("db/users.db").exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, ?, 'person', 'Owner')", identity, fingerprint(identity), uid)
	if user_by_uid(uid) == nil {
		t.Fatal("CONTROL: the account does not resolve")
	}
	test_service(t, app, "message", func(e *Event) {})
	t.Cleanup(broadcast_acknowledge_reset_for_test)
	for _, key := range keys {
		stage_stalled_stream(t, uid, app, "peer1", key, 5, 10, 3, now()-10*86400)
	}
}

// TestBroadcastPendingGCRunsOnTheWorker: the GC's skip drains buffered events
// through the app's handlers, which never run beside another handler of the
// same user and app. On the manager goroutine it raced a live event of the
// same stream to the same buffered row.
func TestBroadcastPendingGCRunsOnTheWorker(t *testing.T) {
	gc_worker_setup(t, "u-gc-worker", "gcworkerapp", "key1")
	original := broadcast_pending_dispatch
	defer func() { broadcast_pending_dispatch = original }()
	var on_worker []bool
	broadcast_pending_dispatch = func(row *broadcast_pending_row, _ *DB) bool {
		w := worker_find(user_app_key{user: "u-gc-worker", app: "gcworkerapp"})
		on_worker = append(on_worker, w != nil && w.in_flight.Load() == 1)
		return true
	}

	if skipped := broadcast_pending_gc(false); skipped != 1 {
		t.Errorf("skipped %d gap(s), want 1", skipped)
	}
	if len(on_worker) != 3 || slices.Contains(on_worker, false) {
		t.Errorf("THE POINT: the GC's drain ran off the stream's worker: %v", on_worker)
	}
}

// TestBroadcastPendingGCSurvivesAFailingStream: the skip writes with the exec
// that panics on a database error. One user's app.db that cannot be written
// costs that stream's pass, not the server, and the GC goes on to the rest.
func TestBroadcastPendingGCSurvivesAFailingStream(t *testing.T) {
	gc_worker_setup(t, "u-gc-panic", "gcpanicapp", "broken", "healthy")
	original := broadcast_pending_dispatch
	defer func() { broadcast_pending_dispatch = original }()
	broadcast_pending_dispatch = func(row *broadcast_pending_row, _ *DB) bool {
		if row.Key == "broken" {
			panic("database disk image is malformed")
		}
		return true
	}
	defer func() {
		if failure := recover(); failure != nil {
			t.Fatalf("THE POINT: one stream's failure ended the GC: %v", failure)
		}
	}()

	if skipped := broadcast_pending_gc(false); skipped != 1 {
		t.Errorf("skipped %d gap(s), want the healthy stream's 1", skipped)
	}
	db := db_open(filepath.Join("users", "u-gc-panic", "gcpanicapp", "app.db"))
	if last := broadcast_received_get(db, "peer1", "healthy", "healthy"); last != 12 {
		t.Errorf("the healthy stream is at %d, want 12", last)
	}
}

// TestBroadcastPendingStalledReleasesItsHandles: the hourly walk opens every
// app.db of every user, and a handle it left open stayed open, pinned, for the
// life of the process.
func TestBroadcastPendingStalledReleasesItsHandles(t *testing.T) {
	setup_broadcast_pending_gc_test(t)
	rel := stage_stalled_stream(t, "u-gc-release", "appA", "peer1", "key1", 5, 10, 1, now())
	db_discard(db_open(rel), false)
	if db_cached(filepath.Join(data_dir, rel)) {
		t.Fatal("precondition: the staged file is still open")
	}
	if got := broadcast_pending_stalled_db("u-gc-release", "appA", rel); len(got) != 1 {
		t.Fatalf("classified %d stalled stream(s), want 1", len(got))
	}
	if db_cached(filepath.Join(data_dir, rel)) {
		t.Error("THE POINT: the walk left the file it opened open")
	}

	// One something else holds stays open for it.
	held := db_open(rel)
	broadcast_pending_stalled_db("u-gc-release", "appA", rel)
	if !db_cached(filepath.Join(data_dir, rel)) {
		t.Error("the walk closed a handle another caller held")
	}
	held.close()
}

// TestWorkerTaskRunsInOrderAndRecovers: a task waits behind what the worker
// already has, a task that panics costs itself only, and one not finished by
// the deadline is reported so and still runs.
func TestWorkerTaskRunsInOrderAndRecovers(t *testing.T) {
	setup_replication_test(t)
	release := make(chan struct{})
	order := make(chan string, 4)
	if !worker_dispatch("u-task", "taskapp", &worker_frame{task: func() { <-release; order <- "first" }}) {
		t.Fatal("dispatch")
	}
	if worker_task("u-task", "taskapp", 50*time.Millisecond, func() { order <- "second" }) {
		t.Error("a task behind a running one reported finished at its deadline")
	}
	close(release)
	if !worker_task("u-task", "taskapp", 5*time.Second, func() { panic("broken") }) {
		t.Error("a task that panicked was not reported finished")
	}
	if !worker_task("u-task", "taskapp", 5*time.Second, func() { order <- "after" }) {
		t.Error("the worker did not run a task after one panicked")
	}
	close(order)
	var got []string
	for step := range order {
		got = append(got, step)
	}
	if strings.Join(got, " ") != "first second after" {
		t.Errorf("tasks ran as %v, want in the order given", got)
	}
}
