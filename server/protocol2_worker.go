// Mochi server: Protocol 2 — per-host (user, app) worker pool.
//
// Every inbound /mochi/2/messages frame ends up on the inbox of the
// worker for its `(user, app)` pair. The worker runs handlers serially
// — the receiver's "handler invocations for the same (user, app) never
// overlap" guarantee.
//
// Workers are per-host (not per-stream): multiple streams from
// different senders for the same (user, app) all dispatch into the
// same worker. The self-loop fast path (#102) also routes through the
// same worker via queue_reply, so local writes and remote writes
// serialise against each other for the same handler.
//
// Idle workers reap after worker_idle_default (five minutes) of no activity.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	rd "runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	cbor "github.com/fxamacker/cbor/v2"
)

const (
	// worker_inbox_default — per-(user, app) channel depth. Smaller
	// values propagate back-pressure into libp2p faster; larger values
	// give more head-of-line tolerance.
	worker_inbox_default = 32

	// worker_idle_default — worker goroutine reaped after this many
	// seconds of no frames picked up (AND empty inbox).
	worker_idle_default = 300

	// worker_reaper_tick — how often the reaper checks for idle workers.
	worker_reaper_tick = 60 * time.Second

	// worker_maximum — the most (user, app) workers alive at once. Workers are
	// keyed on an app the frame resolved to, so the real population is the
	// pairs active in the idle window; this is the backstop past which a
	// dispatch is refused with fail_buffer_full and retried.
	worker_maximum = 10000
)

// reply_target abstracts where a worker's handler-result reply goes:
// stream_reply routes back to the source Receiver's batched acks; queue_reply
// and local_reply answer self-loop frames.
type reply_target interface {
	// ack signals the handler succeeded.
	ack()
	// fail signals the handler returned an error; reason is one of
	// the failure-reasons vocabulary.
	fail(reason string)
}

// worker_frame pairs a Frame with its reply target and the originating peer.
// `peer` travels explicitly because the worker registry is per-host, so origin
// cannot be inferred from the worker; self-loop frames pass net_id. `user` is
// the owner of the frame's target as the dispatcher resolved it (target_resolve,
// with the frame's To set to the entity id), nil for no target, so Event.route
// does not look it up again. `marked` says the frame holds a dedup record
// (message_begin) that its outcome settles. A frame with a `task` carries no
// message: the worker runs the task in its place (worker_task).
type worker_frame struct {
	frame  *Frame
	peer   string
	user   *User
	reply  reply_target
	marked bool
	task   func()
	// The address classes of the connection the frame arrived on
	// (event_network), "" for a self-loop.
	network string
	site    string
	relayed bool
}

// worker_task runs task on the (user, app) worker, after the frames already in
// its inbox, so it never runs beside a handler of the same user and app, and
// under the worker's recovery, so a panic in it costs the task and not the
// process. It waits for the task for up to timeout, the hand-over to a full
// inbox included, and reports whether it finished, a panic included: false
// when no worker could take it in time, in which case it never runs, or it was
// still waiting or running at the timeout, in which case it runs when reached.
func worker_task(user, app string, timeout time.Duration, task func()) bool {
	done := make(chan struct{})
	wf := &worker_frame{task: func() {
		defer close(done)
		task()
	}}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	if !worker_enqueue(user, app, wf, timer.C) {
		return false
	}
	select {
	case <-done:
		return true
	case <-timer.C:
		return false
	}
}

// user_app_key keys the per-host worker registry: the user's UID and the id of
// the app the frame resolved to (event_admit), never the service a peer names,
// so the keys are bounded by local users and installed apps.
type user_app_key struct {
	user string
	app  string
}

// app_worker owns one goroutine that serialises handler invocations
// for the (user, app) pair. Lazy-created on first dispatch from any
// source (remote stream or self-loop), reaped after worker_idle of
// no activity.
type app_worker struct {
	user      string
	app       string
	inbox     chan *worker_frame
	stop      chan struct{} // closed by the reaper to retire the worker
	done      chan struct{} // closed when run() returns, so a caller can wait it out
	last_used atomic.Int64
	in_flight atomic.Int32 // 1 while a handler is running, which the reaper does not retire; 0 otherwise
}

var (
	app_workers_lock sync.RWMutex
	app_workers      = map[user_app_key]*app_worker{}
)

// worker_find looks up the worker for key, stamping it used while the read lock
// is held: the reaper re-checks last_used under the write lock, so a worker a
// dispatcher has found is never retired before the frame reaches it.
func worker_find(key user_app_key) *app_worker {
	app_workers_lock.RLock()
	defer app_workers_lock.RUnlock()
	w := app_workers[key]
	if w != nil {
		w.last_used.Store(now())
	}
	return w
}

// worker_retired reports whether w's goroutine has gone, checked before a send
// so a retired worker's buffered inbox is never chosen over looking up again.
func worker_retired(w *app_worker) bool {
	select {
	case <-w.done:
		return true
	default:
		return false
	}
}

// worker_dispatch finds-or-creates the worker for (user, app) and pushes wf
// onto its inbox. Blocks when the inbox is full: that is what propagates
// back-pressure into libp2p flow control and serialises self-loop writes
// against remote frames. False when the registry is at worker_maximum and no
// worker exists for the pair: nothing was queued.
func worker_dispatch(user, app string, wf *worker_frame) bool {
	return worker_enqueue(user, app, wf, nil)
}

// worker_enqueue is worker_dispatch giving up, false with nothing queued, when
// expired fires before the inbox has room; nil waits as long as it takes.
func worker_enqueue(user, app string, wf *worker_frame, expired <-chan time.Time) bool {
	key := user_app_key{user: user, app: app}

	for {
		w := worker_find(key)
		if w == nil {
			if worker_create(key) == nil {
				return false
			}
			continue
		}
		if worker_retired(w) {
			continue
		}
		// The send is deliberately OUTSIDE the registry lock. Holding the read
		// lock across a blocking send wedged the whole host: Go's RWMutex
		// blocks new readers as soon as a writer waits, so one full inbox plus
		// one worker_create parked every dispatcher for every user and app.
		// The reaper closes `stop`, never the inbox, so a send here cannot hit
		// a closed channel; a worker retired in the gap closes `done` and this
		// loop looks up again.
		select {
		case w.inbox <- wf:
			return true
		case <-w.done:
		case <-expired:
			return false
		}
	}
}

// worker_inbox_offer is a try-once non-blocking enqueue into the (user, app)
// worker's inbox, creating the worker if absent; false means full, or the
// registry at worker_maximum. Non-blocking by design: the caller is in a send
// path, and spilling to queue.db keeps the backlog visible as queue depth.
func worker_inbox_offer(user, app string, wf *worker_frame) bool {
	key := user_app_key{user: user, app: app}
	for {
		w := worker_find(key)
		if w == nil {
			if worker_create(key) == nil {
				return false
			}
			continue
		}
		if worker_retired(w) {
			continue
		}
		// Offered outside the registry lock, same reason as
		// worker_dispatch: any wait on this lock blocks every other
		// dispatcher once a writer is queued behind it.
		select {
		case w.inbox <- wf:
			return true
		case <-w.done:
			// Retired in the gap; look up again.
			continue
		default:
			return false
		}
	}
}

// worker_create installs a new app_worker into the registry under
// app_workers_lock, returning the existing one if another goroutine won the
// race, and nil when the registry is at worker_maximum. Callers look up again
// (worker_find) rather than sending on what this returns, so a worker is only
// ever sent to once its last_used has been stamped under the lock.
func worker_create(key user_app_key) *app_worker {
	app_workers_lock.Lock()
	defer app_workers_lock.Unlock()

	if w, ok := app_workers[key]; ok {
		// Lost the race; another goroutine created it.
		return w
	}
	if len(app_workers) >= worker_maximum {
		debug("Worker registry full at %d; refusing (%s,%s)", worker_maximum, key.user, key.app)
		return nil
	}
	w := &app_worker{
		user:  key.user,
		app:   key.app,
		inbox: make(chan *worker_frame, peer_worker_inbox()),
		stop:  make(chan struct{}),
		done:  make(chan struct{}),
	}
	w.last_used.Store(now())
	app_workers[key] = w
	go w.run()
	return w
}

// run is the worker goroutine. Tight loop: pick frame → decompress →
// run handler → ack or fail. Exits when the reaper closes `stop` and the
// inbox has drained. Handler panics are recovered so one buggy app can't take
// down the whole worker.
func (w *app_worker) run() {
	// Closing the inbox ends the loop below, but a frame already being handled
	// runs on past it. Anyone tearing a worker down needs to know when the
	// goroutine has actually gone, not merely when it was told to stop.
	defer close(w.done)
	for {
		select {
		case wf, open := <-w.inbox:
			// A closed inbox is the older teardown signal; the reaper now uses
			// `stop`, but tests and any future caller may still close it, and a
			// closed channel yields a nil frame forever.
			if !open {
				return
			}
			w.last_used.Store(now())
			w.in_flight.Store(1)
			w.handle(wf)
			w.in_flight.Store(0)
		case <-w.stop:
			// Retired by the reaper. Drain anything a dispatcher landed
			// before it observed `done`, then exit. The reaper only retires
			// a worker whose inbox it saw empty under the write lock, so this
			// is near-always a no-op.
			for {
				select {
				case wf, open := <-w.inbox:
					if !open {
						return
					}
					w.in_flight.Store(1)
					w.handle(wf)
					w.in_flight.Store(0)
				default:
					return
				}
			}
		}
	}
}

// frame_segment_stream wraps the CBOR segments a sender packed into Frame.Data
// so the handler's e.read() can take them one at a time. Keyed on length, not nil: Data is
// `omitempty`, so a sender's empty slice arrives back as nil.
func frame_segment_stream(data []byte) *Stream {
	if len(data) == 0 {
		return nil
	}
	return stream_rw(io.NopCloser(bytes.NewReader(data)), nil)
}

// handle runs a single frame end-to-end: builds the Event from the frame's
// fields, routes it via e.route(), and signals completion via wf.reply. The
// receiver has already decompressed a remote frame's data (dispatch_message).
func (w *app_worker) handle(wf *worker_frame) {
	if wf.task != nil {
		guard(fmt.Sprintf("worker (%s,%s) task", w.user, w.app), nil, wf.task)
		return
	}
	defer func() {
		if r := recover(); r != nil {
			warn("Worker (%s,%s): handler panic for %q: %v\n%s",
				w.user, w.app, wf.frame.ID, r, rd.Stack())
			worker_fail(wf, fail_handler_panic)
		}
	}()

	f := wf.frame
	content := f.Content
	if content == nil {
		content = map[string]any{}
	}

	e := &Event{
		id:              event_id(),
		message:         f.ID,
		from:            f.From,
		to:              f.To,
		service:         f.Service,
		event:           f.Event,
		sender_app:      f.FromApp,
		sender_services: f.Services,
		peer:            wf.peer, // originating peer, NOT net_id
		content:         content,
		stream:          frame_segment_stream(f.Data),
		user:            wf.user,
		network:         wf.network,
		site:            wf.site,
		relayed:         wf.relayed,
	}

	if err := e.route(); err != nil {
		worker_fail(wf, worker_failure_reason(err))
		worker_await(err)
		return
	}
	worker_ack(wf)
}

// worker_await holds the worker while a handler Starlark gave up on is still
// running, as for any handler, so the next frame for this (user, app) never
// overlaps it; in_flight stays set meanwhile, so the reaper leaves the worker.
func worker_await(err error) {
	var abandoned *starlark_abandonment
	if errors.As(err, &abandoned) {
		<-abandoned.finished
	}
}

// worker_ack answers a frame whose handler succeeded, and every copy of it that
// waited on its dedup record.
func worker_ack(wf *worker_frame) {
	if wf.marked {
		for _, waiting := range message_end(wf.frame.ID, "") {
			waiting.ack()
		}
	}
	wf.reply.ack()
}

// worker_fail answers a frame with a failure reason, and every copy of it that
// waited on its dedup record. message_end leaves the record due a retry when
// the reason is one the sender retries, so the retry runs rather than being
// coalesced away and the message lost.
func worker_fail(wf *worker_frame, reason string) {
	if reason == "" {
		reason = fail_transient
	}
	if wf.marked {
		for _, waiting := range message_end(wf.frame.ID, reason) {
			waiting.fail(reason)
		}
	}
	wf.reply.fail(reason)
}

// worker_failure_reason maps an Event.route() error to a wire failure reason:
// a refusal no retry changes (event_refusal) carries its own, everything else
// is transient but for the cases below.
func worker_failure_reason(err error) string {
	if err == nil {
		return ""
	}
	var refusal *event_refusal
	if errors.As(err, &refusal) {
		return refusal.reason
	}
	// Before the prefix matching: this one is asserted by the receiver, not
	// guessed from wording, and dropping it loses a broadcast event.
	if errors.Is(err, ErrBroadcastPendingFull) {
		return fail_transient
	}
	// Also before the prefix matching, and for the same reason. This message
	// starts with "Starlark app function", which the switch below drops as
	// unsupported - correct when the app never declared the handler, wrong when a
	// file in its execute list failed to load. That case is transient: a restart
	// or a corrected file fixes it, and dropping the event loses it for good.
	if errors.Is(err, ErrStarlarkLoad) {
		return fail_transient
	}
	message := err.Error()
	switch {
	// The app declares a handler name its Starlark globals do not define
	// (starlark.go). Fixed until the app is changed, so retrying is 50
	// deliveries of the same failure.
	case strings.HasPrefix(message, "Starlark app function"):
		return fail_unsupported
	case strings.HasPrefix(message, "handler panic"),
		// Starlark.call's own recover, for a panic raised inside a Go
		// builtin rather than in the interpreter.
		strings.HasPrefix(message, "Starlark call "):
		return fail_handler_panic
	}
	return fail_transient
}

// worker_reaper runs once per worker_reaper_tick and retires idle workers
// (worker_reap).
func worker_reaper() {
	for range time.Tick(worker_reaper_tick) {
		worker_reap(now() - int64(peer_worker_idle_seconds()))
	}
}

// worker_idle reports whether w may be retired: unused since cutoff, its inbox
// empty, and no handler running. last_used is stamped when a frame is picked
// up, not while its handler runs, which may be far longer than the idle window;
// retiring such a worker let the next frame's new worker run beside it.
func worker_idle(w *app_worker, cutoff int64) bool {
	return w.last_used.Load() < cutoff && len(w.inbox) == 0 && w.in_flight.Load() == 0
}

// worker_reap removes every worker idle since cutoff. The closed stop channel
// signals the worker goroutine to exit.
func worker_reap(cutoff int64) {
	var doomed []user_app_key

	app_workers_lock.RLock()
	for key, w := range app_workers {
		if worker_idle(w, cutoff) {
			doomed = append(doomed, key)
		}
	}
	app_workers_lock.RUnlock()

	if len(doomed) == 0 {
		return
	}

	app_workers_lock.Lock()
	defer app_workers_lock.Unlock()
	for _, key := range doomed {
		w := app_workers[key]
		// Re-verify under the write lock; another goroutine may have
		// dispatched into this worker in the gap, and worker_find stamps
		// last_used under the read lock, so that dispatch is seen here.
		if w == nil || !worker_idle(w, cutoff) {
			continue
		}
		// `stop`, not the inbox: dispatchers send outside this lock, and
		// a send on a closed channel panics.
		close(w.stop)
		delete(app_workers, key)
	}
}

// worker_count returns the current number of pending frames
// across all workers, for observability. O(n) over the worker map; fine
// for the ~50–200 typical worker population.
func worker_count() (workers, pending int) {
	app_workers_lock.RLock()
	defer app_workers_lock.RUnlock()
	for _, w := range app_workers {
		workers++
		pending += len(w.inbox)
	}
	return workers, pending
}

// stream_reply implements reply_target for frames received over a
// /mochi/2/messages stream. The worker posts to the Receiver's
// replies channel, where write_replies batches acks into one frame
// per drain. Each one is answered once, and counted off the Receiver's
// outstanding replies (Receiver.awaiting) whether or not the stream is still
// there to carry it.
type stream_reply struct {
	receiver *Receiver
	message  string // the message id being replied to
}

func (s stream_reply) ack() {
	s.answer(&Frame{Type: frame_type_ack, Replies: []string{s.message}})
}

func (s stream_reply) fail(reason string) {
	if reason == "" {
		reason = fail_transient
	}
	s.answer(&Frame{Type: frame_type_fail, Replies: []string{s.message}, Reason: reason})
}

func (s stream_reply) answer(f *Frame) {
	if s.receiver == nil {
		return
	}
	defer s.receiver.outstanding.Add(-1)
	if s.receiver.closed.Load() {
		// Stream gone; the sender's sweeper times the inflight out and
		// retries, and the message's dedup record answers the retry.
		return
	}
	select {
	case s.receiver.replies <- f:
	default:
		// replies channel full — write_replies hasn't drained yet. Dropped;
		// same recovery path as a dropped stream.
		debug("Worker: dropping %s for %q (replies channel full)", f.Type, s.message)
	}
}

// queue_reply implements reply_target for self-loop frames: ack and fail map
// straight to queue_ack / queue_fail / queue_drop. Both recover() because they
// run on the worker goroutine, where a torn-down queue.db would panic it.
type queue_reply struct {
	id string
}

func (q queue_reply) ack() {
	defer func() {
		if r := recover(); r != nil {
			debug("queue_reply: ack panic for %q: %v", q.id, r)
		}
	}()
	queue_ack_async(q.id)
}

func (q queue_reply) fail(reason string) {
	defer func() {
		if r := recover(); r != nil {
			debug("queue_reply: fail panic for %q: %v", q.id, r)
		}
	}()
	if reason == "" {
		reason = fail_transient
	}
	if !fail_retryable(reason) {
		queue_drop(q.id, reason)
		return
	}
	queue_fail(q.id, fmt.Sprintf("self-loop fast path: %s", reason))
}

// local_reply implements reply_target for self-loop frames that never passed
// through queue.db: no row to ack, so ack() is a no-op and fail() only logs. A
// self-loop failure is usually a code error, so most reasons only log. A
// transient one is not: it is exactly what a remote sender would retry, so
// fail() re-enqueues those through queue.db instead of losing them, ahead of
// the rows of its stream queued while it was with the worker. The message
// fields below are what queue_add_ahead needs to do that; recipient is the
// recipient as the message named it, which its stream's rows carry, and
// priority the lane it was sent in, which it goes back to.
type local_reply struct {
	message   string
	service   string
	event     string
	to        string
	recipient string
	from      string
	app       string
	services  []string
	content   []byte
	data      []byte
	expires   int64
	priority  int
}

// ack has no queue row to delete, but an in-process delivery is still a
// delivery success: clear any health streak for the recipient (a
// suspended recipient whose account moved onto this host must not stay
// gated). health_success is a no-op point read for healthy recipients.
func (l local_reply) ack() {
	health_success(l.to)
	local_end(l)
}

func (l local_reply) fail(reason string) {
	defer local_end(l)
	if reason == "" {
		reason = fail_transient
	}
	// `to` and `service` are what queue_add_ahead routes on; a reply built
	// without them (a bare probe) has nothing to re-enqueue.
	if fail_retryable(reason) && l.to != "" && l.service != "" {
		// Transient to a LOCAL recipient must not be dropped where the same
		// reason to a remote one is retried. queue.db is the same fallback a
		// full inbox already takes. Queued before the stream's next message is
		// let go (local_end), so that one does not run first.
		recipient := l.recipient
		if recipient == "" {
			recipient = l.to
		}
		if err := queue_add_ahead(l.message, l.from, recipient, l.service, l.event,
			l.app, l.services, l.content, l.data, l.expires, l.priority); err != nil {
			warn("Self-loop direct dispatch: %s/%s id=%q failed: %s - unable to requeue: %v",
				l.service, l.event, l.message, reason, err)
			return
		}
		local_requeue(l.from, recipient, l.service)
		queue_wake()
		info("Self-loop direct dispatch: %s/%s id=%q failed: %s - requeued",
			l.service, l.event, l.message, reason)
		return
	}
	info("Self-loop direct dispatch: %s/%s id=%q failed: %s",
		l.service, l.event, l.message, reason)
}

// local_dispatched counts, per stream (one sender to one recipient for one
// service), the messages handed straight to a worker here and not yet
// answered. While one is, the stream's next message goes by queue.db and waits
// there (self_loop_pass): handed to the worker behind the first, it would run
// first if the first then failed and were queued again.
var (
	local_dispatched      = map[string]*local_dispatch{}
	local_dispatched_lock sync.Mutex
)

// local_dispatch is a stream's unanswered messages, when the last was handed
// over, and whether the self-loop drain put a row of the stream off for their
// answers (local_hold), which the drain lets go once the last is answered.
type local_dispatch struct {
	count int
	last  int64
	held  bool
}

// local_dispatch_timeout is how long after the last of a stream's messages was
// handed to a worker its answers are waited for. A worker answers every frame
// it is given, however long the handler runs; this keeps a stream moving if an
// answer were ever lost, at the cost of its order should the message then fail.
const local_dispatch_timeout = 3600

func local_stream(from, to, service string) string {
	return from + "\x00" + to + "\x00" + service
}

// local_outstanding reports whether a message of the stream is with a worker
// here, unanswered.
func local_outstanding(from, to, service string) bool {
	local_dispatched_lock.Lock()
	defer local_dispatched_lock.Unlock()
	return local_unanswered(from, to, service) != nil
}

// local_hold is local_outstanding for the self-loop drain about to put a row of
// the stream off for the answer, which it records: the answer then has the
// drain let the row go (local_end), and an answer nothing was put off for
// writes nothing. It also holds a row of a stream whose message failed and was
// queued again since the drain's pass began (local_requeued): claimed before
// that message's row was written, the row is behind it, and the claim of a
// later pass, which sees that row, lets it go once the message is delivered.
func local_hold(from, to, service string) bool {
	local_dispatched_lock.Lock()
	defer local_dispatched_lock.Unlock()
	d := local_unanswered(from, to, service)
	if d == nil {
		return local_requeued[local_stream(from, to, service)]
	}
	d.held = true
	return true
}

// local_requeued holds the streams whose message, failed with its worker, was
// queued again ahead of their rows (local_reply.fail) since the self-loop
// drain's pass began. A row the pass claimed before that message's row was
// written is put off (local_hold) rather than run first, with the stream's
// record already let go (local_end). The pass forgets them before its claim
// (local_forget), which sees the message's row. Under local_dispatched_lock.
var local_requeued = map[string]bool{}

// local_requeue records a stream whose message was queued again, once its row
// is written.
func local_requeue(from, to, service string) {
	local_dispatched_lock.Lock()
	local_requeued[local_stream(from, to, service)] = true
	local_dispatched_lock.Unlock()
}

// local_forget forgets the streams queued again, for the self-loop drain's pass
// about to claim.
func local_forget() {
	local_dispatched_lock.Lock()
	clear(local_requeued)
	local_dispatched_lock.Unlock()
}

// local_unanswered is the stream's record while a message of it is with a
// worker here, unanswered, and nil otherwise. Called with local_dispatched_lock
// held.
func local_unanswered(from, to, service string) *local_dispatch {
	key := local_stream(from, to, service)
	d := local_dispatched[key]
	if d == nil {
		return nil
	}
	if now()-d.last > local_dispatch_timeout {
		delete(local_dispatched, key)
		return nil
	}
	if d.count <= 0 {
		return nil
	}
	return d
}

// local_begin records a message of the stream handed to its worker.
func local_begin(from, to, service string) {
	local_dispatched_lock.Lock()
	defer local_dispatched_lock.Unlock()
	key := local_stream(from, to, service)
	d := local_dispatched[key]
	if d == nil {
		d = &local_dispatch{}
		local_dispatched[key] = d
	}
	d.count++
	d.last = now()
}

// local_end records a message answered, and once none of its stream is with
// the worker has the self-loop drain let go the rows of the stream it put off
// for it, if it put any off (local_released). The release is a queue.db write,
// which the worker, running every handler of its user and app, does not wait
// on; queued again ahead of those rows already, a message that failed still
// goes first.
func local_end(l local_reply) {
	if l.service == "" {
		return
	}
	recipient := l.recipient
	if recipient == "" {
		recipient = l.to
	}
	key := local_stream(l.from, recipient, l.service)
	local_dispatched_lock.Lock()
	d := local_dispatched[key]
	release := false
	if d != nil {
		d.count--
		if d.count <= 0 {
			delete(local_dispatched, key)
			if d.held {
				local_releases[local_release{from: l.from, to: recipient, service: l.service}] = true
				release = true
			}
		}
	}
	local_dispatched_lock.Unlock()
	if release {
		select {
		case self_loop_wake_ch <- struct{}{}:
		default:
		}
	}
}

// local_release is a stream whose rows the self-loop drain put off for a
// message with its worker, answered since.
type local_release struct {
	from    string
	to      string
	service string
}

// local_releases holds the streams answered with rows put off, for the
// self-loop drain to let go before its next claim (local_released). Under
// local_dispatched_lock.
var local_releases = map[local_release]bool{}

// local_released takes the streams answered with rows put off.
func local_released() []local_release {
	local_dispatched_lock.Lock()
	defer local_dispatched_lock.Unlock()
	streams := make([]local_release, 0, len(local_releases))
	for stream := range local_releases {
		streams = append(streams, stream)
	}
	clear(local_releases)
	return streams
}

// message_self_loop_dispatch enqueues m onto the local (user, app) worker
// inbox, bypassing queue.db. Returns false - caller uses the normal queue path
// - when m.target is not net_id, m has a file payload, the recipient is not
// local, the inbox is full, a row of its stream is still queued for this
// server (queue_stream_waiting) - it would overtake that row, which a worker
// with no room for it or a transient failure left there - or an earlier
// message of its stream is with the worker unanswered (local_outstanding).
// `content` is the caller's already-CBOR-encoded body, and priority the lane m
// is sent in, which a transient failure queues it again in (local_reply).
func message_self_loop_dispatch(m *Message, content []byte, priority int) bool {
	if m.target != net_id || net_id == "" {
		return false
	}
	if m.file != "" {
		return false
	}
	if local_outstanding(m.From, m.To, m.Service) || queue_stream_waiting(m.From, m.To, m.Service, net_id) {
		return false
	}

	var body map[string]any
	if len(content) > 0 {
		if err := cbor.Unmarshal(content, &body); err != nil {
			debug("Self-loop direct dispatch: %s/%s id=%q content decode failed: %v",
				m.Service, m.Event, m.ID, err)
			return false
		}
	} else {
		body = map[string]any{}
	}

	to, user, _ := target_resolve(m.To)
	if user == nil {
		// Recipient did not resolve to a local user. queue.db owns
		// resolution and failure handling for that case; creating a
		// worker keyed on an empty user would strand the frame here.
		return false
	}
	// Keyed on the app the frame runs in, as remote frames are. One that will not
	// be delivered goes by queue.db too, which drops it and tells the sending app.
	a, reason := event_admit(user, to, m.Service, m.Event, m.From)
	if reason != "" {
		return false
	}

	wf := &worker_frame{
		frame: &Frame{
			Type:     frame_type_message,
			ID:       m.ID,
			From:     m.From,
			To:       to,
			Service:  m.Service,
			Event:    m.Event,
			FromApp:  m.FromApp,
			Services: m.Services,
			Content:  body,
			Data:     m.data,
		},
		peer: net_id,
		user: user,
		reply: local_reply{
			message: m.ID, service: m.Service, event: m.Event, to: to,
			recipient: m.To, from: m.From, app: m.FromApp, services: m.Services,
			content: content, data: m.data, expires: m.expires, priority: priority,
		},
	}

	// Non-blocking, creating the worker on first use. A full inbox falls back to
	// queue.db, where the back-pressure shows up as queue depth. Counted first,
	// so the answer can never come before it.
	local_begin(m.From, m.To, m.Service)
	if !worker_inbox_offer(user.UID, a.id, wf) {
		local_end(wf.reply.(local_reply))
		return false
	}
	return true
}
