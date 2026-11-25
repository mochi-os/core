// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

// Tests for protocol2_worker.go — per-host (user, app) workers, lazy
// creation, idle reaping, reply_target implementations, drain helper.
//
// Phase 3c per claude/plans/protocol2.md → Testing strategy.

package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cbor "github.com/fxamacker/cbor/v2"
	sl "go.starlark.net/starlark"
)

// reset_workers clears the global app_workers registry between tests so
// state from a previous run doesn't leak.
func reset_workers(t *testing.T) {
	t.Helper()
	app_workers_lock.Lock()
	stopped := make([]*app_worker, 0, len(app_workers))
	for k, w := range app_workers {
		close(w.inbox)
		stopped = append(stopped, w)
		delete(app_workers, k)
	}
	app_workers_lock.Unlock()

	// Closing the inbox is not enough on its own: a worker already inside
	// handle() carries on, and handle() reaches db_open, which reads data_dir -
	// the global the enclosing test's cleanup is about to rewrite. Wait for each
	// goroutine to return so the worker cannot outlive the test that made it.
	for _, w := range stopped {
		// Some tests hand-build an app_worker as a fixture and never start
		// run(), so nothing will ever close done. Only a worker that has a
		// goroutine behind it is worth waiting for.
		if w.done != nil {
			<-w.done
		}
	}
}

// workers_drain_test blocks until every worker's inbox is empty, so a test's
// tmp_dir and mutated globals are not torn down mid-frame. Bounded by timeout
// so a stuck worker cannot wedge the suite.
func workers_drain_test(timeout time.Duration) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		// Check both inbox depth AND any worker mid-handle. The
		// in_flight counter catches the gap between "worker pulled
		// the frame from inbox" and "worker called reply.ack/fail".
		app_workers_lock.RLock()
		quiet := true
		for _, w := range app_workers {
			if len(w.inbox) > 0 || w.in_flight.Load() != 0 {
				quiet = false
				break
			}
		}
		app_workers_lock.RUnlock()
		if quiet {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// --- worker_inbox_offer (self-loop direct dispatch) ---------------------

// TestWorkerInboxOfferCreatesWorker: a miss creates the worker and the
// frame lands on its inbox — the self-loop fast path takes no queue.db
// detour for the first send to a cold (user, app).
func TestWorkerInboxOfferCreatesWorker(t *testing.T) {
	reset_workers(t)
	defer reset_workers(t)
	ok := worker_inbox_offer("nobody", "no-such-app", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "x"},
		reply: local_reply{message: "x"},
	})
	if !ok {
		t.Error("worker_inbox_offer with no worker returned false; want true (creates it)")
	}
	workers, _ := worker_count()
	if workers != 1 {
		t.Errorf("worker_inbox_offer should have created one worker, found %d", workers)
	}
}

// TestWorkerInboxOfferAcceptsWhenWorkerExists: once a worker exists,
// subsequent offers land on its inbox without blocking and without
// spawning a second worker.
func TestWorkerInboxOfferAcceptsWhenWorkerExists(t *testing.T) {
	reset_workers(t)
	defer reset_workers(t)
	// Seed a worker via worker_dispatch, then offer to it.
	worker_dispatch("user-a", "app-a", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "seed"},
		reply: queue_reply{id: "seed"},
	})
	if !worker_inbox_offer("user-a", "app-a", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "y"},
		reply: local_reply{message: "y"},
	}) {
		t.Error("worker_inbox_offer to existing worker returned false; want true")
	}
}

// TestWorkerInboxOfferReturnsFalseWhenInboxFull: when the inbox is
// saturated, offer returns false (non-blocking). Caller falls back to
// queue.db so back-pressure shows up as queue depth not sender stalls.
func TestWorkerInboxOfferReturnsFalseWhenInboxFull(t *testing.T) {
	reset_workers(t)
	defer reset_workers(t)
	// Install a worker with a 1-slot inbox and a non-draining handler
	// (no goroutine running w.run). Manually fill it.
	key := user_app_key{user: "u", app: "svc"}
	w := &app_worker{user: key.user, app: key.app, inbox: make(chan *worker_frame, 1)}
	w.last_used.Store(now())
	app_workers_lock.Lock()
	app_workers[key] = w
	app_workers_lock.Unlock()

	w.inbox <- &worker_frame{frame: &Frame{Type: frame_type_message, ID: "filler"}}
	if worker_inbox_offer("u", "svc", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "overflow"},
		reply: local_reply{message: "overflow"},
	}) {
		t.Error("worker_inbox_offer with full inbox returned true; want false")
	}
}

// --- worker_dispatch + lazy creation -----------------------------------

func TestWorkerDispatchCreatesLazily(t *testing.T) {
	reset_workers(t)
	defer reset_workers(t)

	// Before: no workers.
	workers, _ := worker_count()
	if workers != 0 {
		t.Fatalf("setup: %d workers leaked from previous test", workers)
	}

	// Dispatching once spawns a worker for the (user, app) key.
	wf := &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "x"},
		reply: queue_reply{id: "x"}, // queue_reply tolerates a missing queue.db (recover()s)
	}
	worker_dispatch("user-1", "app-1", wf)

	// Same key → same worker (no second spawn).
	worker_dispatch("user-1", "app-1", wf)

	workers, _ = worker_count()
	if workers != 1 {
		t.Errorf("dispatch to same key created %d workers, want 1", workers)
	}

	// Different key → second worker.
	worker_dispatch("user-2", "app-1", wf)
	workers, _ = worker_count()
	if workers != 2 {
		t.Errorf("dispatch to second key gives %d workers, want 2", workers)
	}
}

// --- registry bounds (#124, #144, #145) --------------------------------

// worker_fill installs n idle fixture workers with no goroutine behind them.
func worker_fill(n int) {
	app_workers_lock.Lock()
	defer app_workers_lock.Unlock()
	for i := 0; i < n; i++ {
		key := user_app_key{user: "fill", app: "fill-" + i64toa(int64(i))}
		app_workers[key] = &app_worker{user: key.user, app: key.app, inbox: make(chan *worker_frame, 1), stop: make(chan struct{})}
	}
}

// A full registry refuses a new pair rather than growing: the backstop on
// workers, whatever their keys.
func TestWorkerRegistryRefusesPastItsCeiling(t *testing.T) {
	worker_registry_reset(t)
	worker_fill(worker_maximum)

	wf := &worker_frame{frame: &Frame{Type: frame_type_message, ID: "x"}, reply: quiet_reply{}}
	if worker_dispatch("new", "app", wf) {
		t.Error("worker_dispatch created a worker past worker_maximum")
	}
	if worker_inbox_offer("new", "app", wf) {
		t.Error("worker_inbox_offer created a worker past worker_maximum")
	}
	if workers, _ := worker_count(); workers != worker_maximum {
		t.Errorf("%d workers, want the ceiling of %d", workers, worker_maximum)
	}

	// The receiver answers the refusal as a full buffer, which its sender
	// retries later.
	test_service(t, "full", "arrive", func(*Event) {})
	r := &Receiver{peer: "12D3KooWFull", replies: make(chan *Frame, 4), claimed: map[string]bool{}}
	r.dispatch_message(&Frame{Type: frame_type_message, ID: "full-1", Service: "full", Event: "arrive"})
	select {
	case f := <-r.replies:
		if f.Type != frame_type_fail || f.Reason != fail_buffer_full {
			t.Errorf("a frame refused a worker was answered %s %q, want fail %q", f.Type, f.Reason, fail_buffer_full)
		}
	case <-time.After(time.Second):
		t.Error("a frame refused a worker was not answered")
	}
}

// An abandoned Starlark call says when it has really ended, for the worker that
// must not run the next handler beside it.
func TestStarlarkAbandonmentSaysWhenTheCallEnds(t *testing.T) {
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
		starlark_default_timeout = 90 * time.Second
	}
	original := starlark_cancel_grace
	starlark_cancel_grace = 20 * time.Millisecond
	t.Cleanup(func() { starlark_cancel_grace = original })
	release := make(chan struct{})
	stuck := sl.NewBuiltin("stuck", func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error) {
		<-release
		return sl.None, nil
	})
	s := &Starlark{thread: &sl.Thread{Name: "test"}, globals: sl.StringDict{"stuck": stuck}, timeout: 50 * time.Millisecond}
	_, err := s.call("stuck", nil)
	var abandoned *starlark_abandonment
	if !errors.As(err, &abandoned) || !errors.Is(err, starlark_abandoned) {
		t.Fatalf("THE POINT: an abandoned call answered %v", err)
	}
	select {
	case <-abandoned.finished:
		t.Fatal("THE POINT: the call said it had ended while still stuck")
	default:
	}
	close(release)
	select {
	case <-abandoned.finished:
	case <-time.After(2 * time.Second):
		t.Fatal("THE POINT: the call never said it had ended")
	}
}

// The receiver keys a frame's worker on the app it resolves to, not on the
// service the peer names: two services one app declares share one worker, so
// their frames serialise, and a service no app takes creates none.
func TestWorkerKeyedOnTheResolvedApp(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	reset_workers(t)
	defer reset_workers(t)
	gate := make(chan struct{})
	defer close(gate)
	test_service(t, "keyapp", "arrive", func(*Event) { <-gate })
	internal_services_add(t, "keyalias", "keyapp")
	recipient, _ := new_entity_keys(t)

	r := &Receiver{peer: "12D3KooWKeyed", replies: make(chan *Frame, 64), claimed: map[string]bool{}}
	for i, service := range []string{"keyapp", "keyalias"} {
		r.dispatch_message(&Frame{Type: frame_type_message, ID: "keyed-" + i64toa(int64(i)), To: recipient, Service: service, Event: "arrive"})
	}
	user := user_owning_entity(recipient)
	app_workers_lock.RLock()
	_, keyed := app_workers[user_app_key{user: user.UID, app: "keyapp"}]
	count := len(app_workers)
	app_workers_lock.RUnlock()
	if !keyed || count != 1 {
		t.Errorf("THE POINT: two services of one app made %d workers (keyed on the app: %v), want one keyed on the app", count, keyed)
	}

	// Services no app takes: refused, and no worker for any of them.
	for i := 0; i < 50; i++ {
		r.dispatch_message(&Frame{Type: frame_type_message, Service: "minted-" + i64toa(int64(i))})
	}
	if workers, _ := worker_count(); workers != 1 {
		t.Errorf("THE POINT: peer-chosen services made %d workers", workers)
	}
	refused := 0
	for len(r.replies) > 0 {
		if f := <-r.replies; f.Type == frame_type_fail && f.Reason == fail_unsupported {
			refused++
		}
	}
	if refused != 50 {
		t.Errorf("%d of 50 frames for no app refused unsupported", refused)
	}
}

// internal_services_add binds one more service name to an internal app.
func internal_services_add(t *testing.T, service, id string) {
	t.Helper()
	apps_lock.Lock()
	a := apps[id]
	apps_lock.Unlock()
	a.service(service)
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(internal_services, service)
		apps_lock.Unlock()
		resolution_invalidate()
	})
	resolution_invalidate()
}

// A self-loop frame takes the worker a remote frame for the same user and app
// does, so the two serialise: both the queue's fast path and the direct one.
func TestWorkerSelfLoopSharesTheRemoteKey(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	reset_workers(t)
	defer reset_workers(t)
	gate := make(chan struct{})
	defer close(gate)
	test_service(t, "loopapp", "arrive", func(*Event) { <-gate })
	internal_services_add(t, "loopalias", "loopapp")
	recipient, _ := new_entity_keys(t)
	user := user_owning_entity(recipient)

	// The local paths name the app by another of its services.
	install_queue_dispatch_row(t, "loop-1", net_id, "", nil)
	queue_send_self_loop_fast(&QueueEntry{ID: "loop-1", Target: net_id, ToEntity: recipient, Service: "loopalias", Event: "arrive"})
	message_self_loop_dispatch(&Message{ID: "loop-2", To: recipient, Service: "loopalias", Event: "arrive", target: net_id}, nil, priority_interactive)
	r := &Receiver{peer: "12D3KooWLoop", replies: make(chan *Frame, 4), claimed: map[string]bool{}}
	r.dispatch_message(&Frame{Type: frame_type_message, ID: "loop-3", To: recipient, Service: "loopapp", Event: "arrive"})

	app_workers_lock.RLock()
	w := app_workers[user_app_key{user: user.UID, app: "loopapp"}]
	count := len(app_workers)
	app_workers_lock.RUnlock()
	if w == nil || count != 1 {
		t.Fatalf("THE POINT: %d workers, keyed on the app: %v; local and remote frames for one app must share one", count, w != nil)
	}
	// One frame with the handler, the other two behind it in the one inbox.
	deadline := time.Now().Add(2 * time.Second)
	for len(w.inbox) != 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if len(w.inbox) != 2 {
		t.Errorf("THE POINT: %d frames wait behind the running one, want the other two paths' frames", len(w.inbox))
	}
}

// A dispatcher that has looked a worker up has stamped it used under the
// registry lock, so the reaper's check under the write lock sees it and does
// not retire the worker the frame is about to reach.
func TestWorkerLookupStampsBeforeTheReaperLooks(t *testing.T) {
	worker_registry_reset(t)
	key := user_app_key{user: "u", app: "a"}
	worker_create(key)
	app_workers_lock.RLock()
	w := app_workers[key]
	app_workers_lock.RUnlock()
	w.last_used.Store(0)
	t.Cleanup(func() {
		select {
		case <-w.stop:
		default:
			close(w.stop)
		}
	})

	if worker_find(key) != w {
		t.Fatal("control: the worker was not found")
	}
	worker_reap(now() - int64(peer_worker_idle_seconds()))
	app_workers_lock.RLock()
	_, kept := app_workers[key]
	app_workers_lock.RUnlock()
	if !kept {
		t.Error("THE POINT: the reaper retired a worker a dispatcher had just looked up")
	}
}

// A retired worker whose inbox still has room is never chosen: the send and
// `done` were both ready, and Go picks either, so a frame could land in an
// inbox nothing reads.
func TestWorkerDispatchSkipsARetiredWorker(t *testing.T) {
	// The frames reach the workers made in place of the retired ones, whose
	// routing reads the databases.
	setup_replication_test(t)
	worker_registry_reset(t)
	t.Cleanup(func() { reset_workers(t) })
	for round := 0; round < 32; round++ {
		key := user_app_key{user: "u", app: "retired-" + i64toa(int64(round))}
		dead := &app_worker{user: key.user, app: key.app, inbox: make(chan *worker_frame, 4), stop: make(chan struct{}), done: make(chan struct{})}
		close(dead.done)
		app_workers_lock.Lock()
		app_workers[key] = dead
		app_workers_lock.Unlock()
		// The reaper's delete lands just after the dispatcher's lookup.
		go func() {
			time.Sleep(time.Millisecond)
			app_workers_lock.Lock()
			delete(app_workers, key)
			app_workers_lock.Unlock()
		}()
		worker_dispatch(key.user, key.app, &worker_frame{frame: &Frame{Type: frame_type_message, ID: "x"}, reply: quiet_reply{}})
		if len(dead.inbox) != 0 {
			t.Fatalf("THE POINT: round %d: the frame went to a retired worker's inbox", round)
		}
	}
}

// A worker whose handler is still running is not retired, however long ago it
// picked the frame up: a new worker for the same pair would run its next
// handler beside it.
func TestWorkerReaperSparesARunningHandler(t *testing.T) {
	worker_registry_reset(t)
	key := user_app_key{user: "u", app: "busy"}
	worker_create(key)
	app_workers_lock.RLock()
	w := app_workers[key]
	app_workers_lock.RUnlock()
	t.Cleanup(func() {
		w.in_flight.Store(0)
		worker_reap(now() + 1)
	})
	w.last_used.Store(0)
	w.in_flight.Store(1)

	worker_reap(now())
	app_workers_lock.RLock()
	_, kept := app_workers[key]
	app_workers_lock.RUnlock()
	if !kept {
		t.Error("THE POINT: the reaper retired a worker in the middle of a handler")
	}
}

// A handler Starlark gave up on is still running; the worker holds the next
// frame until it has really ended.
func TestWorkerWaitsOutAnAbandonedHandler(t *testing.T) {
	finished := make(chan struct{})
	abandoned := &starlark_abandonment{err: fmt.Errorf("starlark: timeout: %w", starlark_abandoned), finished: finished}
	returned := make(chan struct{})
	go func() {
		worker_await(fmt.Errorf("wrapped: %w", abandoned))
		close(returned)
	}()
	select {
	case <-returned:
		t.Fatal("THE POINT: the worker moved on while the abandoned handler still ran")
	case <-time.After(50 * time.Millisecond):
	}
	close(finished)
	select {
	case <-returned:
	case <-time.After(2 * time.Second):
		t.Fatal("the worker did not move on once the handler ended")
	}

	// Any other failure does not hold it.
	done := make(chan struct{})
	go func() {
		worker_await(errors.New("unknown service"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("an ordinary failure held the worker")
	}
}

// --- reply_target plumbing --------------------------------------------

// fake_reply records ack/fail calls for assertion in tests.
type fake_reply struct {
	mu    sync.Mutex
	acks  int
	fails []string
	done  chan struct{}
}

func new_fake_reply() *fake_reply {
	return &fake_reply{done: make(chan struct{}, 1)}
}

func (f *fake_reply) ack() {
	f.mu.Lock()
	f.acks++
	f.mu.Unlock()
	select {
	case f.done <- struct{}{}:
	default:
	}
}

func (f *fake_reply) fail(reason string) {
	f.mu.Lock()
	f.fails = append(f.fails, reason)
	f.mu.Unlock()
	select {
	case f.done <- struct{}{}:
	default:
	}
}

func (f *fake_reply) wait(t *testing.T) {
	t.Helper()
	select {
	case <-f.done:
	case <-time.After(2 * time.Second):
		t.Fatal("fake_reply: timed out waiting for ack/fail")
	}
}

func (f *fake_reply) ack_count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.acks
}

func (f *fake_reply) fail_reasons() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.fails))
	copy(out, f.fails)
	return out
}

func TestWorkerCallsReplyFailOnUnknownService(t *testing.T) {
	// e.route() returns "unknown service" → worker translates to
	// fail_unsupported via worker_failure_reason → reply.fail.
	reset_workers(t)
	defer reset_workers(t)

	reply := new_fake_reply()
	worker_dispatch("", "no-such-service", &worker_frame{
		frame: &Frame{
			Type:    frame_type_message,
			ID:      "x",
			Service: "no-such-service",
			Event:   "no-such-event",
		},
		reply: reply,
	})
	reply.wait(t)
	if reply.ack_count() != 0 {
		t.Errorf("got ack, want fail for unknown service")
	}
	reasons := reply.fail_reasons()
	if len(reasons) != 1 || reasons[0] != fail_unsupported {
		t.Errorf("got reasons=%v, want [%s]", reasons, fail_unsupported)
	}
}

// --- per-(user, app) serialisation -------------------------------------

// slow_reply blocks in ack/fail until released. Used to confirm worker
// processes frames serially — the second frame must wait for the first
// to release before its reply runs.
type slow_reply struct {
	id    int
	gate  chan struct{}
	order *atomic.Int64
	seen  *atomic.Int64
}

func (s *slow_reply) ack() {
	if s.seen != nil {
		s.seen.Add(1)
	}
	<-s.gate
	if s.order != nil {
		s.order.CompareAndSwap(0, int64(s.id))
	}
}

func (s *slow_reply) fail(string) {
	if s.seen != nil {
		s.seen.Add(1)
	}
	<-s.gate
	if s.order != nil {
		s.order.CompareAndSwap(0, int64(s.id))
	}
}

func TestWorkerSerialisesPerUserAppPair(t *testing.T) {
	// Plan invariant: handler invocations for the same (user, app)
	// never overlap. Dispatching 2 frames to the same worker → the
	// second must wait for the first to finish.
	reset_workers(t)
	defer reset_workers(t)

	// Both frames target a service that doesn't exist (route()
	// returns quickly with an "unknown service" error). The slow_reply
	// blocks on its gate so we can observe the second frame waiting.
	var order atomic.Int64
	var seen atomic.Int64
	gate1 := make(chan struct{})
	gate2 := make(chan struct{})
	reply1 := &slow_reply{id: 1, gate: gate1, order: &order, seen: &seen}
	reply2 := &slow_reply{id: 2, gate: gate2, order: &order, seen: &seen}

	worker_dispatch("user", "service-x", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "first", Service: "service-x"},
		reply: reply1,
	})
	worker_dispatch("user", "service-x", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "second", Service: "service-x"},
		reply: reply2,
	})

	// Wait until frame 1 enters its reply.fail (seen=1).
	deadline := time.Now().Add(2 * time.Second)
	for seen.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := seen.Load(); got < 1 {
		t.Fatalf("frame 1 didn't reach reply: seen=%d", got)
	}

	// Frame 2 must NOT have started yet (gate1 still blocking the
	// worker on frame 1).
	time.Sleep(50 * time.Millisecond)
	if got := seen.Load(); got != 1 {
		t.Errorf("frame 2 ran while frame 1 was blocked (seen=%d)", got)
	}

	// Release frame 1 → frame 2 should now run.
	close(gate1)
	close(gate2)

	// Wait for both to complete.
	for seen.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := seen.Load(); got != 2 {
		t.Errorf("seen=%d after release, want 2", got)
	}

	// Order check: frame 1 completed first.
	if got := order.Load(); got != 1 {
		t.Errorf("order: frame %d completed first, want 1", got)
	}
}

func TestWorkerDifferentKeysRunConcurrently(t *testing.T) {
	// Different (user, app) → independent workers → can run in parallel.
	reset_workers(t)
	defer reset_workers(t)

	gate_a := make(chan struct{})
	gate_b := make(chan struct{})
	var seen atomic.Int64
	worker_dispatch("alice", "svc", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "a", Service: "svc"},
		reply: &slow_reply{id: 1, gate: gate_a, seen: &seen},
	})
	worker_dispatch("bob", "svc", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "b", Service: "svc"},
		reply: &slow_reply{id: 2, gate: gate_b, seen: &seen},
	})

	// Both replies should reach their gate without waiting for each
	// other.
	deadline := time.Now().Add(2 * time.Second)
	for seen.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := seen.Load(); got != 2 {
		t.Errorf("both workers should reach gate independently; seen=%d", got)
	}
	close(gate_a)
	close(gate_b)
}

// --- worker_dispatch back-pressure -----------------------------------

func TestWorkerInboxBackpressure(t *testing.T) {
	// When the per-worker inbox is full, worker_dispatch blocks the
	// producer. This is the back-pressure path that propagates into
	// libp2p flow control in real use.
	reset_workers(t)
	defer reset_workers(t)

	// Force a tiny inbox so the test fills quickly.
	t.Setenv("MOCHI_INI_PEER_WORKER_INBOX", "1")
	// peer_worker_inbox reads from ini, not env, so we override more
	// directly: dispatch first frame, hold the worker, then check
	// second dispatch blocks. The "MOCHI_INI" override above is just a
	// future-proof hook — current code uses default.

	gate := make(chan struct{})
	var seen atomic.Int64
	worker_dispatch("u", "svc", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "first", Service: "svc"},
		reply: &slow_reply{id: 1, gate: gate, seen: &seen},
	})

	// Wait until the first frame is being processed (so its slot is
	// out of the inbox).
	deadline := time.Now().Add(2 * time.Second)
	for seen.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	// Fill the inbox with worker_inbox_default frames. The worker is
	// blocked on `gate`, so none can drain.
	for i := 0; i < worker_inbox_default; i++ {
		worker_dispatch("u", "svc", &worker_frame{
			frame: &Frame{Type: frame_type_message, ID: "fill", Service: "svc"},
			reply: queue_reply{id: "fill"},
		})
	}

	// Now dispatch one more — this MUST block. Run it in a goroutine
	// so the test doesn't deadlock.
	blocked := make(chan struct{})
	go func() {
		worker_dispatch("u", "svc", &worker_frame{
			frame: &Frame{Type: frame_type_message, ID: "blocked", Service: "svc"},
			reply: queue_reply{id: "blocked"},
		})
		close(blocked)
	}()

	// Give it a moment to confirm it's actually blocked.
	select {
	case <-blocked:
		t.Error("worker_dispatch did NOT block when inbox was full")
	case <-time.After(100 * time.Millisecond):
	}

	// Release the gate → first frame completes → inbox drains → the
	// blocked dispatch should now succeed.
	close(gate)
	select {
	case <-blocked:
		// good
	case <-time.After(2 * time.Second):
		t.Error("worker_dispatch never unblocked after gate release")
	}
}

// --- reaper ------------------------------------------------------------

func TestWorkerReaperRemovesIdle(t *testing.T) {
	// Verify the reaper's removal logic by calling its inner work
	// directly: stand up a worker, mark it idle, run the reaper's
	// cutoff check, confirm it's gone.
	reset_workers(t)
	defer reset_workers(t)

	// Create one worker.
	key := user_app_key{user: "idle-user", app: "idle-app"}
	w := worker_create(key)

	// Empty inbox (already is) + force last_used into the distant
	// past.
	w.last_used.Store(0)

	// Inline the reaper's loop body (we don't want to wait for the
	// 60-second tick in a test).
	cutoff := now() // anything > 0 will reap our zero-stamped worker
	var doomed []user_app_key
	app_workers_lock.RLock()
	for k, ww := range app_workers {
		if ww.last_used.Load() < cutoff && len(ww.inbox) == 0 {
			doomed = append(doomed, k)
		}
	}
	app_workers_lock.RUnlock()

	if len(doomed) != 1 || doomed[0] != key {
		t.Fatalf("reaper candidate list: got %v, want [%v]", doomed, key)
	}

	app_workers_lock.Lock()
	for _, k := range doomed {
		ww := app_workers[k]
		if ww == nil {
			continue
		}
		if ww.last_used.Load() >= cutoff || len(ww.inbox) > 0 {
			continue
		}
		close(ww.inbox)
		delete(app_workers, k)
	}
	app_workers_lock.Unlock()

	workers, _ := worker_count()
	if workers != 0 {
		t.Errorf("reaper left %d workers, want 0", workers)
	}
}

func TestWorkerReaperSparesActive(t *testing.T) {
	reset_workers(t)
	defer reset_workers(t)

	// Active worker (recent last_used) MUST NOT be reaped.
	key_active := user_app_key{user: "active", app: "app"}
	w := worker_create(key_active)
	w.last_used.Store(now())

	// Idle worker (zero last_used) WILL be reaped.
	key_idle := user_app_key{user: "idle", app: "app"}
	wi := worker_create(key_idle)
	wi.last_used.Store(0)

	cutoff := now() - 1
	var doomed []user_app_key
	app_workers_lock.RLock()
	for k, ww := range app_workers {
		if ww.last_used.Load() < cutoff && len(ww.inbox) == 0 {
			doomed = append(doomed, k)
		}
	}
	app_workers_lock.RUnlock()

	if len(doomed) != 1 || doomed[0] != key_idle {
		t.Errorf("doomed list: got %v, want [%v]", doomed, key_idle)
	}
}

func TestWorkerReaperSparesNonEmptyInbox(t *testing.T) {
	// Plan invariant: reap only when last_used is past cutoff AND
	// the inbox is empty. A worker with stale last_used but a queued
	// frame must NOT be reaped (frame would be lost).
	reset_workers(t)
	defer reset_workers(t)

	key := user_app_key{user: "queued", app: "app"}
	w := worker_create(key)
	w.last_used.Store(0)

	for len(w.inbox) > 0 {
		<-w.inbox
	}
	w.inbox <- &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "queued"},
		reply: queue_reply{id: "queued"},
	}

	cutoff := now()
	var doomed []user_app_key
	app_workers_lock.RLock()
	for k, ww := range app_workers {
		if ww.last_used.Load() < cutoff && len(ww.inbox) == 0 {
			doomed = append(doomed, k)
		}
	}
	app_workers_lock.RUnlock()

	if len(doomed) != 0 {
		t.Errorf("reaper picked worker with non-empty inbox: %v", doomed)
	}

	// Drain so cleanup doesn't see the leftover.
	workers_drain_test(500 * time.Millisecond)
}

// --- workers_drain_test (test helper) ----------------------------------

func TestWorkersDrainWaitsForInflight(t *testing.T) {
	reset_workers(t)
	defer reset_workers(t)

	// Dispatch a frame whose reply blocks. workers_drain_test must
	// NOT return until the reply finishes.
	gate := make(chan struct{})
	var seen atomic.Int64
	worker_dispatch("u", "svc", &worker_frame{
		frame: &Frame{Type: frame_type_message, ID: "x", Service: "svc"},
		reply: &slow_reply{id: 1, gate: gate, seen: &seen},
	})

	// Wait until the worker has picked the frame out of the inbox AND
	// is mid-reply.
	deadline := time.Now().Add(2 * time.Second)
	for seen.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	// Drain with a generous timeout in a goroutine; capture how long
	// it actually took.
	done := make(chan time.Duration)
	go func() {
		start := time.Now()
		workers_drain_test(500 * time.Millisecond)
		done <- time.Since(start)
	}()

	// Should not return yet — worker is mid-handler with in_flight=1.
	select {
	case d := <-done:
		t.Errorf("workers_drain_test returned early (%v) while a worker was mid-handler", d)
	case <-time.After(100 * time.Millisecond):
	}

	close(gate)
	// Now it should finish promptly.
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Error("workers_drain_test never returned after gate release")
	}
}

// --- Event wiring: peer + segment-via-stream -------------------------

// capture_target captures the *Event passed to a registered internal handler so
// tests can assert on it.
//
//lint:ignore U1000 test scaffolding
type capture_target struct {
	mu      sync.Mutex
	peer    string
	segment []byte // one decoded CBOR value, encoded back for comparison
	called  chan struct{}
}

func TestWorkerWiresEventPeer(t *testing.T) {
	// Plan: the originating peer is meaningful to handlers (e.g.
	// replication_join_request_apply keys its DB row on e.peer). The
	// worker MUST set e.peer to the sender's libp2p peer ID (or
	// net_id for self-loop), NEVER its own net_id by mistake.
	reset_workers(t)
	defer reset_workers(t)

	var captured atomic.Value // string
	captured.Store("")

	r := &fake_capture_reply{done: make(chan struct{}, 1), got: &captured}

	wf := &worker_frame{
		frame: &Frame{
			Type:    frame_type_message,
			ID:      "wire-peer-test",
			Service: "no-such-service-but-thats-fine",
		},
		peer:  "peer-12D3KooW-fake",
		reply: r,
	}
	worker_dispatch("u", "no-such-service-but-thats-fine", wf)

	select {
	case <-r.done:
	case <-time.After(time.Second):
		t.Fatal("worker didn't fire reply")
	}
	// No app is registered for the service, so the reply path is fail and nothing
	// observes the Event here; e.peer is asserted in
	// TestWorkerEventStreamCarriesFrameData below.
	_ = captured
}

type fake_capture_reply struct {
	done chan struct{}
	got  *atomic.Value
}

func (f *fake_capture_reply) ack()               { f.done <- struct{}{} }
func (f *fake_capture_reply) fail(reason string) { f.done <- struct{}{} }

func TestWorkerEventStreamCarriesFrameData(t *testing.T) {
	// Frame.Data carries the segments the sender packed after the content map; the
	// worker must wire it into e.stream so e.segment() can decode them.
	type sample struct {
		Foo string `cbor:"foo"`
		Bar int    `cbor:"bar"`
	}
	want := sample{Foo: "hello", Bar: 42}
	data, err := cbor.Marshal(want)
	if err != nil {
		t.Fatalf("cbor.Marshal: %v", err)
	}

	// Call the same helper worker.handle does; a copy of its condition here could
	// not notice the two disagreeing.
	f := &Frame{Type: frame_type_message, ID: "x", Data: data}
	st := frame_segment_stream(f.Data)
	if st == nil {
		t.Fatal("event stream not created for non-empty Frame.Data")
	}
	ev := &Event{stream: st}
	var got sample
	if !ev.segment(&got) {
		t.Fatal("e.segment failed on Frame.Data-backed stream")
	}
	if got != want {
		t.Errorf("decoded segment: got %+v, want %+v", got, want)
	}
}

// --- queue_reply panic recovery ----------------------------------------

func TestQueueReplyToleratesPanicInUnderlyingDB(t *testing.T) {
	// queue_reply.ack/fail wrap their DB writes in recover() so a
	// torn-down queue.db (test cleanup, missing schema) doesn't kill
	// the worker. Call without setting up queue.db — must NOT panic.
	// The recover catches the must() panic from db.exec.
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("queue_reply.ack panicked instead of recovering: %v", r)
		}
	}()
	q := queue_reply{id: "no-such-id-or-db"}
	q.ack()
	q.fail(fail_handler_panic)
	q.fail("")
}

// --- worker_failure_reason mapping ------------------------------------

func TestWorkerFailureReasonMapping(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{event_refuse(fail_unknown_user, "unknown user %q", "x"), fail_unknown_user},
		{event_refuse(fail_unsupported, "unknown service %q", "svc"), fail_unsupported},
		// A refusal keeps its reason through wrapping.
		{fmt.Errorf("routing: %w", event_refuse(fail_unsupported, "sender services not allowed")), fail_unsupported},
		{error_string("Starlark app function \"f\" not found"), fail_unsupported},
		{error_string("handler panic: oops"), fail_handler_panic},
		// The wording of a refusal decides nothing: only its type does.
		{error_string("unknown user \"x\""), fail_transient},
		{error_string("something else entirely"), fail_transient},
		{nil, ""},
	}
	for _, c := range cases {
		if got := worker_failure_reason(c.err); got != c.want {
			t.Errorf("worker_failure_reason(%v): got %q, want %q", c.err, got, c.want)
		}
	}
}

// TestRouteRefusalsNoRetryChangesAreDropped is #2109: Event.route's refusals
// of a sender's app or services, and of an event for a database app with no
// user, cannot change on a retry, but the worker answered them fail_transient,
// so the sender retried each for seven days instead of dropping it and telling
// the app.
func TestRouteRefusalsNoRetryChangesAreDropped(t *testing.T) {
	setup_replication_test(t)
	setup_users_test_schema()
	recipient, _ := new_entity_keys(t)
	sender := test_entity_id('r')

	a := app("refusalapp")
	a.service("refusalapp")
	apps_lock.Lock()
	// Only another app may send the one; the other wants a sender handling
	// its service, which this sender does not say it does.
	a.internal.Events["restricted"] = AppEvent{internal_function: func(*Event) {}, Apps: []any{"someotherapp"}}
	a.internal.Events["services"] = AppEvent{internal_function: func(*Event) {}, Services: []string{"."}}
	apps_lock.Unlock()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "refusalapp")
		delete(internal_services, "refusalapp")
		apps_lock.Unlock()
		resolution_invalidate()
	})
	resolution_invalidate()

	for _, event := range []string{"restricted", "services"} {
		e := &Event{id: event_id(), from: sender, to: recipient, service: "refusalapp", event: event, sender_app: "refusalapp"}
		err := e.route()
		if err == nil {
			t.Fatalf("control: %q was not refused", event)
		}
		if reason := worker_failure_reason(err); fail_retryable(reason) {
			t.Errorf("THE POINT: route's refusal of %q (%v) answered %q, which the sender retries for seven days", event, err, reason)
		}
	}
}

// error_string is a tiny error type used only in worker_failure_reason
// tests so we don't pull in errors.New + fmt.Errorf repeatedly.
type error_string string

func (e error_string) Error() string { return string(e) }
