// Mochi server: Pipes with timeouts
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"io"
	"os"
	"sync"
	"time"
)

type pipe_reader struct {
	*io.PipeReader
	mu       sync.Mutex
	deadline time.Time
	// The self-loop this pipe is one direction of (pipe_loop), or nil.
	loop      *pipe_loop
	direction int
	// A read with a deadline runs in a goroutine of its own, into a buffer of
	// its own. One that outlives its deadline stays outstanding here, and the
	// next Read waits on it before reading again; what it took that the
	// caller's buffer could not hold waits in held. A goroutine reading into
	// the caller's buffer took the next segment into a buffer the caller had
	// moved on from, losing it and the framing with it.
	outstanding chan pipe_result
	held        []byte
}

// pipe_result is what one read of the underlying pipe took.
type pipe_result struct {
	data []byte
	err  error
}

type pipe_writer struct {
	*io.PipeWriter
	mu        sync.Mutex
	deadline  time.Time
	loop      *pipe_loop
	direction int
}

// The two directions of a self-loop: the request, near end to far, and the
// answer, far end to near.
const (
	pipe_request = 0
	pipe_answer  = 1
)

// pipe_window is how much of its answer a self-loop's handler may write that
// the requester has not read, as a peer's stream window holds it: room for any
// answer a handler gives before it reads a request's body, a refusal or a
// go-ahead.
const pipe_window = 256 << 10

// pipe_loop is what the two pipes of a self-loop know of each other. A pipe
// holds nothing, so a handler writing to a requester still writing a body to
// it would wait for the requester to read, and the requester for the handler,
// until a write deadline. Over a peer's stream the answer waits in the
// stream's window and the handler goes on: to read the body after a go-ahead,
// or to return after a refusal, which closes the stream under the requester,
// whose write fails and who reads the answer. The answer direction here has a
// window too (pipe_window): the handler's writes go into it at once, and a
// pump passes them to the pipe as the requester reads. A requester sending a
// body reads its answer as it arrives (stream_answer), and one that is doing
// so (attend) empties the window while it writes. Only an answer that fills the
// window while the requester is writing and not reading leaves each end waiting
// on the other, and then the far end gives way: refuse closes its read side,
// the requester's write fails at once, and the answer goes through.
type pipe_loop struct {
	lock sync.Mutex
	// The bytes each direction's writer has offered that its reader has not
	// taken: for the answer, what is in the window or the pipe.
	held     [2]int64
	attended bool // the requester reads its answer as it arrives
	refuse   func()
	refused  bool
	// The window: what the pump has still to pass on, whether a write waits
	// for room, and how it ended - closed by the handler, passed on before
	// the pipe closes, or failed, by a reset or a requester that stopped
	// reading. order keeps the handler's writes whole and in turn.
	queue   [][]byte
	waiting bool
	closed  bool
	failed  error
	pumping bool
	wake    chan struct{}
	room    chan struct{}
	order   sync.Mutex
}

// pipe_signal wakes whoever waits on c, without waiting itself.
func pipe_signal(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
}

// prepare makes the window's signals, which a loop made as a literal lacks.
// Called with the lock held.
func (l *pipe_loop) prepare() {
	if l.wake == nil {
		l.wake = make(chan struct{}, 1)
		l.room = make(chan struct{}, 1)
	}
}

// offer records a request write of n bytes starting, giving way when the
// handler's answer waits for room in the window.
func (l *pipe_loop) offer(direction int, n int64) {
	if l == nil {
		return
	}
	l.lock.Lock()
	l.held[direction] += n
	stuck := l.stuck()
	l.lock.Unlock()
	if stuck && l.refuse != nil {
		l.refuse()
	}
}

// attend records whether the requester is reading its answer as it arrives,
// giving way when it no longer is, with each end waiting on the other.
func (l *pipe_loop) attend(reading bool) {
	if l == nil {
		return
	}
	l.lock.Lock()
	l.attended = reading
	stuck := l.stuck()
	l.lock.Unlock()
	if stuck && l.refuse != nil {
		l.refuse()
	}
}

// stuck reports whether each end waits on the other - the handler for room in
// the window, which the requester is not reading, and the requester for the
// handler to read its write - recording that the far end gives way. Called with
// the lock held.
func (l *pipe_loop) stuck() bool {
	if l.refused || l.attended || !l.waiting || l.held[pipe_request] <= 0 || l.held[pipe_answer] < pipe_window {
		return false
	}
	l.refused = true
	return true
}

// take records n bytes of direction that a read took, or that a write gave up
// on; for the answer, room in the window.
func (l *pipe_loop) take(direction int, n int64) {
	if l == nil || n <= 0 {
		return
	}
	l.lock.Lock()
	l.held[direction] -= n
	l.prepare()
	room := l.room
	l.lock.Unlock()
	if direction == pipe_answer {
		pipe_signal(room)
	}
}

// send puts the handler's write into the window for the pump to pass on,
// waiting while the window is full, as long as the write's deadline allows.
func (l *pipe_loop) send(w *pipe_writer, p []byte) (int, error) {
	l.order.Lock()
	defer l.order.Unlock()
	w.mu.Lock()
	deadline := w.deadline
	w.mu.Unlock()

	written := 0
	for {
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return written, os.ErrDeadlineExceeded
		}
		l.lock.Lock()
		l.prepare()
		if l.failed != nil || l.closed {
			failed := l.failed
			l.lock.Unlock()
			if failed == nil {
				failed = io.ErrClosedPipe
			}
			return written, failed
		}
		if written == len(p) {
			l.lock.Unlock()
			return written, nil
		}
		if room := pipe_window - l.held[pipe_answer]; room > 0 {
			n := int(min(room, int64(len(p)-written)))
			l.queue = append(l.queue, append([]byte(nil), p[written:written+n]...))
			l.held[pipe_answer] += int64(n)
			written += n
			if !l.pumping {
				l.pumping = true
				go l.pump(w.PipeWriter)
			}
			wake := l.wake
			l.lock.Unlock()
			pipe_signal(wake)
			continue
		}

		// Full: a requester that is writing, and not reading as it writes,
		// never will.
		l.waiting = true
		stuck := l.stuck()
		room := l.room
		l.lock.Unlock()
		if stuck && l.refuse != nil {
			l.refuse()
		}
		var timer *time.Timer
		var expiry <-chan time.Time
		if !deadline.IsZero() {
			timer = time.NewTimer(time.Until(deadline))
			expiry = timer.C
		}
		select {
		case <-room:
		case <-expiry:
		}
		if timer != nil {
			timer.Stop()
		}
		l.lock.Lock()
		l.waiting = false
		l.lock.Unlock()
	}
}

// pump passes the window to the pipe as the requester reads it, and closes the
// pipe once the handler has closed its side and everything has gone.
func (l *pipe_loop) pump(writer *io.PipeWriter) {
	for {
		l.lock.Lock()
		for len(l.queue) == 0 && !l.closed && l.failed == nil {
			wake := l.wake
			l.lock.Unlock()
			<-wake
			l.lock.Lock()
		}
		if l.failed != nil || len(l.queue) == 0 {
			drained := l.failed == nil
			l.pumping = false
			l.lock.Unlock()
			if drained {
				writer.Close()
			}
			return
		}
		chunk := l.queue[0]
		l.queue[0] = nil
		l.queue = l.queue[1:]
		l.lock.Unlock()

		if _, err := writer.Write(chunk); err != nil {
			l.lock.Lock()
			if l.failed == nil {
				l.failed = err
			}
			l.queue = nil
			l.pumping = false
			room := l.room
			l.lock.Unlock()
			pipe_signal(room)
			return
		}
	}
}

// end closes the handler's side of the window: cleanly once the pump has passed
// on what it holds, as a peer's stream delivers what was sent before its end;
// with failure, a reset, at once, discarding it.
func (l *pipe_loop) end(writer *io.PipeWriter, failure error) error {
	l.lock.Lock()
	l.prepare()
	l.closed = true
	if failure != nil {
		if l.failed == nil {
			l.failed = io.ErrClosedPipe
		}
		l.queue = nil
	}
	pumping := l.pumping
	wake, room := l.wake, l.room
	l.lock.Unlock()
	pipe_signal(wake)
	pipe_signal(room)
	if failure != nil {
		return writer.CloseWithError(failure)
	}
	if !pumping {
		return writer.Close()
	}
	return nil
}

// attend tells the loop whether a requester's answer, read here, is read as it
// arrives (pipe_loop).
func (r *pipe_reader) attend(reading bool) {
	if r.direction == pipe_answer {
		r.loop.attend(reading)
	}
}

func (r *pipe_reader) SetReadDeadline(t time.Time) error {
	r.mu.Lock()
	r.deadline = t
	r.mu.Unlock()
	return nil
}

func (w *pipe_writer) SetWriteDeadline(t time.Time) error {
	w.mu.Lock()
	w.deadline = t
	w.mu.Unlock()
	return nil
}

// Read reads as a net.Conn does under a deadline: a read that times out takes
// nothing, and the bytes it was waiting for go to the next Read. A pipe has no
// deadline of its own, so a read with one waits in a goroutine (outstanding),
// which a timed-out Read leaves for the next to collect. One reader at a time,
// as for any stream.
func (r *pipe_reader) Read(p []byte) (int, error) {
	r.mu.Lock()
	d := r.deadline
	r.mu.Unlock()

	if len(r.held) > 0 {
		return r.deliver(p, nil), nil
	}

	if r.outstanding == nil {
		if d.IsZero() {
			n, err := r.PipeReader.Read(p)
			r.loop.take(r.direction, int64(n))
			return n, err
		}
		if !time.Now().Before(d) {
			return 0, os.ErrDeadlineExceeded
		}
		outstanding := make(chan pipe_result, 1)
		buffer := make([]byte, len(p))
		go func() {
			n, err := r.PipeReader.Read(buffer)
			outstanding <- pipe_result{buffer[:n], err}
		}()
		r.outstanding = outstanding
	}

	var result pipe_result
	select {
	case result = <-r.outstanding:
	default:
		var expiry <-chan time.Time
		if !d.IsZero() {
			timer := time.NewTimer(time.Until(d))
			defer timer.Stop()
			expiry = timer.C
		}
		select {
		case result = <-r.outstanding:
		case <-expiry:
			return 0, os.ErrDeadlineExceeded
		}
	}
	r.outstanding = nil
	if len(result.data) == 0 {
		return 0, result.err
	}
	// The pipe answers its error again on the next read, so data that came
	// with one is delivered alone.
	return r.deliver(p, result.data), nil
}

// deliver copies what a read took into p, after anything held from before,
// keeping the rest for the next Read, and tells the loop what the caller took.
func (r *pipe_reader) deliver(p []byte, data []byte) int {
	r.held = append(r.held, data...)
	n := copy(p, r.held)
	r.held = r.held[n:]
	if len(r.held) == 0 {
		r.held = nil
	}
	r.loop.take(r.direction, int64(n))
	return n
}

// window reports whether w writes a self-loop's answer, which goes through the
// loop's window (pipe_window).
func (w *pipe_writer) window() bool {
	return w.loop != nil && w.direction == pipe_answer
}

// Close ends the write side; an answer's once what its window holds has gone.
func (w *pipe_writer) Close() error {
	if w.window() {
		return w.loop.end(w.PipeWriter, nil)
	}
	return w.PipeWriter.Close()
}

// CloseWithError ends the write side so the reader reads err, as a reset does,
// discarding what an answer's window holds.
func (w *pipe_writer) CloseWithError(err error) error {
	if w.window() {
		return w.loop.end(w.PipeWriter, err)
	}
	return w.PipeWriter.CloseWithError(err)
}

func (w *pipe_writer) Write(p []byte) (int, error) {
	if w.window() {
		return w.loop.send(w, p)
	}

	w.mu.Lock()
	d := w.deadline
	w.mu.Unlock()

	if d.IsZero() {
		w.loop.offer(w.direction, int64(len(p)))
		n, err := w.PipeWriter.Write(p)
		w.loop.take(w.direction, int64(len(p)-n))
		return n, err
	}

	timeout := time.Until(d)
	if timeout <= 0 {
		return 0, os.ErrDeadlineExceeded
	}

	done := make(chan struct {
		n   int
		err error
	}, 1)

	// The write may outlive this call, so it writes a copy: p belongs to the
	// caller once this returns, and a segment's encoder hands its buffer back
	// to a pool, where the next encoding would overwrite bytes still on their
	// way to the reader.
	data := append([]byte(nil), p...)
	w.loop.offer(w.direction, int64(len(data)))
	go func() {
		n, err := w.PipeWriter.Write(data)
		w.loop.take(w.direction, int64(len(data)-n))
		done <- struct {
			n   int
			err error
		}{n, err}
	}()

	select {
	case r := <-done:
		return r.n, r.err

	case <-time.After(timeout):
		return 0, os.ErrDeadlineExceeded
	}
}
