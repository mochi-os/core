// Mochi server: peer send-progress (stall) cache + whole-target defer tests.
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// peer_progress_age backdates a peer's no-progress evidence by `age` seconds,
// as if it had begun that long ago.
func peer_progress_age(id string, age int64) {
	peer_progress_lock.Lock()
	p := peer_progress[id]
	p.Since = now() - age
	peer_progress[id] = p
	peer_progress_lock.Unlock()
}

// peer_stall_test stalls a peer the way time does: no-progress evidence that
// has run for peer_stall_after with no ack.
func peer_stall_test(id string) {
	peer_mark_no_progress(id)
	peer_progress_age(id, peer_stall_after())
	peer_mark_no_progress(id)
}

// peer_resurrect_wait_test waits for every resurrect peer_resurrect started to
// end, so none outlives the test that started it.
func peer_resurrect_wait_test(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		peer_resurrections_lock.Lock()
		running := len(peer_resurrections)
		peer_resurrections_lock.Unlock()
		if running == 0 {
			return
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("%d resurrects still running", running)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestPeerProgressResurrectsInTheBackground: a stalled peer's first ack brought
// its deferred backlog back on the Sender's read loop, batch by batch, and the
// acks that came meanwhile went unread until it ended, so the inflight sweeper
// timed their frames out and stalled the peer again. The resurrect runs on its
// own, one at a time a peer; a recovery while one runs has it run once more.
func TestPeerProgressResurrectsInTheBackground(t *testing.T) {
	setup_replication_test(t)
	peer := "peer-resurrect-test"
	proceed := make(chan struct{})
	var once sync.Once
	finish := func() { once.Do(func() { close(proceed) }) }
	var lock sync.Mutex
	runs, running := 0, 0
	saved := peer_resurrect_backlog
	peer_resurrect_backlog = func(id string) {
		if id != peer {
			return
		}
		lock.Lock()
		runs++
		running++
		lock.Unlock()
		<-proceed
		lock.Lock()
		running--
		lock.Unlock()
	}
	// counts answers, once any resurrect started has had time to reach the
	// queue, how many have run and how many are running.
	counts := func() (int, int) {
		time.Sleep(100 * time.Millisecond)
		lock.Lock()
		defer lock.Unlock()
		return runs, running
	}
	t.Cleanup(func() {
		finish()
		peer_resurrect_wait_test(t)
		peer_resurrect_backlog = saved
		peer_progress_lock.Lock()
		delete(peer_progress, peer)
		peer_progress_lock.Unlock()
	})

	peer_stall_test(peer)
	returned := make(chan struct{})
	go func() {
		peer_mark_progress(peer)
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("THE POINT: the ack waited for the stalled peer's backlog to be brought back")
	}

	// Stalled and recovered twice more while the first runs.
	for range 2 {
		peer_stall_test(peer)
		peer_mark_progress(peer)
	}
	if _, active := counts(); active != 1 {
		t.Errorf("THE POINT: %d resurrects of the peer ran at once, want 1", active)
	}
	select {
	case proceed <- struct{}{}:
	case <-time.After(2 * time.Second):
		t.Fatal("CONTROL: no resurrect was running")
	}
	if total, active := counts(); total != 2 || active != 1 {
		t.Errorf("THE POINT: once the first ended %d resurrects had run and %d were running; want it run once more, alone", total, active)
	}
	finish()
	peer_resurrect_wait_test(t)
	if total, _ := counts(); total != 2 {
		t.Errorf("THE POINT: %d resurrects ran for three recoveries, two while the first ran; want 2", total)
	}
}

// TestResurrectStopsOnceThePeerStallsAgain: a peer's backlog brought back
// batch by batch went on when the peer stalled again meanwhile, walking onto
// the rows the new stall had put off to the end of its window and making them
// due again, for the queue to put off once more. It stops before its next
// write: the stall was checked only between batches, so one that opened while
// a batch was read had that batch, up to a thousand rows, made due again,
// for the Sender to claim and time out. A stalled peer reconnecting has none
// of its rows brought back, parked or put off, until the ack that clears the
// stall.
func TestResurrectStopsOnceThePeerStallsAgain(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	stream_test_progress(t)
	saved := queue_batch
	queue_batch = 2
	t.Cleanup(func() { queue_batch = saved })
	ids := []string{"a", "b", "c", "d", "e", "f"}
	for _, id := range ids {
		stream_test_add_to(t, id, stream_test_peer, id, "games", priority_interactive)
	}
	due := func() int {
		return db.integer("select count(*) from queue where target=? and status='pending' and next_retry<=?", stream_test_peer, now())
	}
	until := now() + peer_stall_window
	queue_defer_target(stream_test_peer, until)

	// The peer stalls again as the resurrection reads its first batch.
	var once sync.Once
	stream_test_watch(t, db, queue_resurrect_batch_query, func() {
		once.Do(func() { peer_stall_test(stream_test_peer) })
	})
	queue_resurrect_peer(stream_test_peer)
	if count := due(); count != 0 {
		t.Errorf("THE POINT: a resurrection the peer stalled during made %d of its %d rows due; want none, the batch it was reading among them", count, len(ids))
	}

	// Stalled, the peer reconnects: nothing comes back.
	queue_defer_target(stream_test_peer, until)
	db.exec("update queue set status='parked' where id='f'")
	peer_recovered(stream_test_peer)
	if count := due(); count != 0 {
		t.Errorf("THE POINT: a stalled peer's reconnect made %d of its put-off rows due", count)
	}
	if row := stream_test_row(t, db, "f"); row.Status != "parked" {
		t.Errorf("THE POINT: a stalled peer's reconnect revived its parked row: %s", row.Status)
	}

	// The ack that clears the stall brings the whole backlog back.
	peer_mark_progress(stream_test_peer)
	peer_resurrect_wait_test(t)
	if count := due(); count != len(ids) {
		t.Errorf("CONTROL: once the peer acked, %d of its %d rows were due", count, len(ids))
	}
}

// TestStalledBacklogWaitsForAResurrectWrite: a stalled peer's backlog is put
// off whenever the queue next screens its rows (queue_screen), which could
// fall between a resurrection's check for a stall and its write, the write
// then making due again what had just been put off. Putting the backlog off
// waits for a write under way, which holds queue_resurrecting, and the write
// checks for the stall under it.
func TestStalledBacklogWaitsForAResurrectWrite(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()
	setup_users_test_schema()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('sender', 'sender@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', '', 'sender', 'person', 'Sender')", stream_test_sender)
	stream_test_progress(t)
	stream_test_add_to(t, "a", stream_test_peer, "a", "games", priority_interactive)
	due := func() int {
		return db.integer("select count(*) from queue where target=? and status='pending' and next_retry<=?", stream_test_peer, now())
	}
	peer_stall_test(stream_test_peer)
	head := stream_test_row(t, db, "a")

	// A resurrection's write is under way.
	queue_resurrecting.Lock()
	screened := make(chan struct{})
	go func() {
		defer close(screened)
		queue_screen(db, users, &head)
	}()
	select {
	case <-screened:
		t.Error("THE POINT: the stalled peer's backlog was put off beside a resurrection's write")
	case <-time.After(500 * time.Millisecond):
	}
	if count := due(); count != 1 {
		t.Errorf("THE POINT: %d of the stalled peer's rows were due during a resurrection's write, want 1, the write's to decide", count)
	}
	queue_resurrecting.Unlock()
	select {
	case <-screened:
	case <-time.After(30 * time.Second):
		t.Fatal("CONTROL: the screen did not finish once the write had")
	}
	if count := due(); count != 0 {
		t.Errorf("CONTROL: once the write was done %d of the stalled peer's rows were due, want none", count)
	}
}

// TestPeerStallThresholdAndWindow: the progress-stall cache trips once
// no-progress evidence has run for peer_stall_after with no ack, an ack clears
// it, and once the trial window passes peer_is_stalled reopens so a parked
// backlog gets a trial send - which, failing, re-stalls at once.
func TestPeerStallThresholdAndWindow(t *testing.T) {
	setup_replication_test(t)
	peer_progress = map[string]PeerProgress{}

	peer := "peer-stall-test"
	if peer_is_stalled(peer) {
		t.Fatal("a fresh peer must not be stalled")
	}
	peer_mark_no_progress(peer)
	peer_progress_age(peer, peer_stall_after()-1)
	peer_mark_no_progress(peer)
	if peer_is_stalled(peer) {
		t.Fatal("stalled before the evidence had run for peer_stall_after")
	}
	peer_progress_age(peer, peer_stall_after())
	peer_mark_no_progress(peer)
	if !peer_is_stalled(peer) {
		t.Fatal("not stalled once the evidence had run for peer_stall_after")
	}

	// An ack clears the stall.
	peer_mark_progress(peer)
	peer_resurrect_wait_test(t)
	if peer_is_stalled(peer) {
		t.Fatal("an ack must clear the stall")
	}

	// Re-stall, then expire the trial window: peer_is_stalled reopens so
	// the deferred backlog gets its trial.
	peer_stall_test(peer)
	if !peer_is_stalled(peer) {
		t.Fatal("must re-stall")
	}
	peer_progress_lock.Lock()
	e := peer_progress[peer]
	e.StalledUntil = now() - 1
	peer_progress[peer] = e
	peer_progress_lock.Unlock()
	if peer_is_stalled(peer) {
		t.Fatal("past the trial window, peer_is_stalled must reopen for a trial")
	}
	// The trial times out too, with no ack since: stalled again at once.
	peer_mark_no_progress(peer)
	if !peer_is_stalled(peer) {
		t.Error("a failed trial did not re-stall the peer")
	}
}

// TestPeerStallIgnoresABurstOfTimeouts is #158: messages written in successive
// seconds that wait behind one slow handler on the far side time out in
// successive sweeps. Counted by sweep, three of them stalled a working peer for
// an hour; the late acks that followed did not clear it, as only an ack for a
// message still in flight counted.
func TestPeerStallIgnoresABurstOfTimeouts(t *testing.T) {
	setup_replication_test(t)
	peer_progress = map[string]PeerProgress{}

	peer := "peer-burst-test"
	for i := 0; i < 10; i++ {
		peer_mark_no_progress(peer)
	}
	if peer_is_stalled(peer) {
		t.Error("ten timeouts in the same moment stalled the peer: one slow handler on the far side defers its backlog for an hour")
	}

	// A late ack, for a message the sweeper had already timed out, clears the
	// evidence, so later timeouts start afresh.
	s := &Sender{peer: peer, inflight: map[string]*pending{}}
	s.handle_inbound(&Frame{Type: frame_type_ack, Replies: []string{"timed-out-already"}})
	peer_progress_lock.Lock()
	_, kept := peer_progress[peer]
	peer_progress_lock.Unlock()
	if kept {
		t.Error("an ack for a message already timed out left the evidence standing")
	}
}

// TestPeerStallNeedsContinuousEvidence is a Low finding against 41d8818d: the
// first evidence of no progress was kept until an ack, so one inflight timeout,
// and another hours later with nothing sent between, stalled a working peer
// for an hour; a peer answering every frame with a refusal never cleared it;
// and a stall left no ack behind it, so evidence days later re-stalled at once.
// Evidence must run unbroken for peer_stall_after, any answer clears it, and a
// stall is forgotten once its trial has passed with nothing since.
func TestPeerStallNeedsContinuousEvidence(t *testing.T) {
	setup_replication_test(t)
	peer_progress = map[string]PeerProgress{}
	backdate := func(id string, age int64) {
		peer_progress_lock.Lock()
		p := peer_progress[id]
		p.Since -= age
		p.Last -= age
		peer_progress[id] = p
		peer_progress_lock.Unlock()
	}
	evidence := func(id string) bool {
		peer_progress_lock.Lock()
		defer peer_progress_lock.Unlock()
		_, held := peer_progress[id]
		return held
	}

	apart := "peer-apart"
	peer_mark_no_progress(apart)
	backdate(apart, 2*3600)
	peer_mark_no_progress(apart)
	if peer_is_stalled(apart) {
		t.Error("THE POINT: two timeouts two hours apart stalled the peer")
	}
	peer_mark_no_progress(apart)
	backdate(apart, peer_stall_after()/2)
	peer_mark_no_progress(apart)
	backdate(apart, peer_stall_after()/2)
	peer_mark_no_progress(apart)
	if !peer_is_stalled(apart) {
		t.Error("control: evidence unbroken for peer_stall_after did not stall the peer")
	}

	for _, reason := range []string{fail_transient, fail_buffer_full} {
		refusing := "peer-refusing-" + reason
		peer_mark_no_progress(refusing)
		s := &Sender{peer: refusing, inflight: map[string]*pending{"refused": {sent: now()}}}
		s.handle_inbound(&Frame{Type: frame_type_fail, Replies: []string{"refused"}, Reason: reason})
		if evidence(refusing) {
			t.Errorf("THE POINT: a peer answering with %s kept its evidence of no progress", reason)
		}
	}

	forgotten := "peer-forgotten"
	peer_mark_no_progress(forgotten)
	peer_progress_lock.Lock()
	p := peer_progress[forgotten]
	p.StalledUntil = now() - peer_stall_window - 1
	peer_progress[forgotten] = p
	peer_progress_lock.Unlock()
	peer_mark_no_progress(forgotten)
	if peer_is_stalled(forgotten) {
		t.Error("THE POINT: one timeout re-stalled a peer whose stall ended over a window ago")
	}
}

func TestQueueDeferTargetParksWholeBacklog(t *testing.T) {
	setup_replication_test(t)
	db := queue_test_table()

	for i := 0; i < 8; i++ {
		queue_test_insert_target(db, fmt.Sprintf("stuck-%d", i), "peer-stuck", priority_interactive)
	}
	queue_test_insert_target(db, "live-1", "peer-live", priority_interactive)

	// Both peers due -> one row per peer.
	if got := len(queue_test_select(db)); got != 2 {
		t.Fatalf("before defer: queue_select returned %d, want 2 (one per peer)", got)
	}

	// Park the stuck peer's whole backlog in one UPDATE.
	queue_defer_target("peer-stuck", now()+1000)

	// Only the live peer remains; the stuck peer is out of the scan
	// entirely (no per-tick re-scan of its pile).
	entries := queue_test_select(db)
	if len(entries) != 1 {
		t.Fatalf("after defer: queue_select returned %d, want 1 (stuck peer parked)", len(entries))
	}
	if entries[0].Target != "peer-live" {
		t.Errorf("remaining entry target = %q, want peer-live", entries[0].Target)
	}

	// Recovery brings the parked backlog back due.
	queue_resurrect_peer("peer-stuck")
	if got := len(queue_test_select(db)); got != 2 {
		t.Fatalf("after resurrect: queue_select returned %d, want 2", got)
	}
}
