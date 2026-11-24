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

// pipe_loop is what the two pipes of a self-loop know of each other: the bytes
// each direction's writer has offered that its reader has not taken. A pipe
// holds nothing, so a write waits until its reader takes every byte, and two
// ends each writing to the other wait on each other until a write deadline: a
// handler answering a request whose body is still being sent to it, as an
// upload's receiver answers a refusal before reading the upload. Over a peer's
// stream the answer waits in the stream's window and the handler's return
// closes the stream under the sender. Here, once both directions hold bytes
// the far end gives way: refuse closes its read side, the near end's write
// fails at once, and the answer goes through. Each end runs one script or
// handler, which either reads or writes, so two writes outstanding at once can
// only be that wait.
type pipe_loop struct {
	lock    sync.Mutex
	held    [2]int64
	refuse  func()
	refused bool
}

// offer records a write of n bytes starting in direction, giving way when the
// other direction already holds bytes.
func (l *pipe_loop) offer(direction int, n int64) {
	if l == nil {
		return
	}
	l.lock.Lock()
	l.held[direction] += n
	stuck := !l.refused && l.held[pipe_request] > 0 && l.held[pipe_answer] > 0
	if stuck {
		l.refused = true
	}
	l.lock.Unlock()
	if stuck && l.refuse != nil {
		l.refuse()
	}
}

// take records n bytes of direction that a read took, or that a write gave up
// on.
func (l *pipe_loop) take(direction int, n int64) {
	if l == nil || n <= 0 {
		return
	}
	l.lock.Lock()
	l.held[direction] -= n
	l.lock.Unlock()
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

func (r *pipe_reader) Read(p []byte) (int, error) {
	r.mu.Lock()
	d := r.deadline
	r.mu.Unlock()

	if d.IsZero() {
		n, err := r.PipeReader.Read(p)
		r.loop.take(r.direction, int64(n))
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

	go func() {
		n, err := r.PipeReader.Read(p)
		r.loop.take(r.direction, int64(n))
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

func (w *pipe_writer) Write(p []byte) (int, error) {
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
