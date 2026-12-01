// Mochi server: a refused upload over a peer's yamux stream answers at once
// (#128).
//
// Over yamux - TCP, the 443 WebSocket fallback, relays - a far end that refuses
// an upload before reading it, and closes, sends nothing the writer sees: data
// for the closed stream is dropped without credit, so an upload larger than the
// receive window waited out the 30 s write timeout, which was then taken for
// the refusal and reset, discarding the answer. The writer now watches its read
// side while it sends, and the end of the far end's answer stops the write.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// yamux_upload opens a requester's stream over yamux to the uploads service,
// which the far end serves as receive_stream does once the handshake is over:
// the request's content read, the handler run, the stream closed. The request
// is sent as mochi.remote.stream sends it, with a write timeout short enough
// that waiting it out shows.
func yamux_upload(t *testing.T, entity string) *Stream {
	t.Helper()
	opened, answering := yamux_pair(t)
	to, user, reason := target_resolve(entity)
	if reason != "" {
		t.Fatalf("CONTROL: entity %q does not resolve", entity)
	}
	open := &Frame{Type: frame_type_open, ID: uid(), To: entity, Service: "uploadtest", Event: "upload", FromApp: "market"}
	go stream_dispatch(stream_rw(answering, answering), open, user, to, "yamux")

	s := stream_rw(opened, opened)
	s.requester = true
	s.meter("market")
	t.Cleanup(s.close)
	s.timeout.write = 3
	if err := s.write(map[string]any{"listing": "1"}); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	return s
}

// yamux_writers are the builtins a requester sends a body with, each sending
// size bytes of the test pattern (upload_byte), on a thread whose call ends
// after limit.
func yamux_writers(t *testing.T, size int, limit time.Duration) map[string]func(*Stream) (sl.Value, error) {
	t.Helper()
	user := &User{UID: "u-uploads", Role: "administrator"}
	app := &App{id: "market"}
	body := make([]byte, size)
	for i := range body {
		body[i] = upload_byte(i)
	}
	base := api_file_base(user, app)
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "asset.bin"), body, 0o600); err != nil {
		t.Fatal(err)
	}
	action := upload_action(t, "file", size)
	thread := func() *sl.Thread {
		thread := upload_thread(user, app, action)
		ctx, cancel := context.WithTimeout(context.Background(), limit)
		t.Cleanup(cancel)
		thread.SetLocal("context", ctx)
		return thread
	}
	return map[string]func(*Stream) (sl.Value, error){
		"write.raw": func(s *Stream) (sl.Value, error) {
			value, err := s.sl_write_raw(thread(), sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes(body)}, nil)
			s.close_write()
			return value, err
		},
		"write.file": func(s *Stream) (sl.Value, error) {
			return s.sl_write_file(thread(), sl.NewBuiltin("write.file", nil), sl.Tuple{sl.String("asset.bin")}, nil)
		},
		"write.upload": func(s *Stream) (sl.Value, error) {
			return s.sl_write_upload(thread(), sl.NewBuiltin("write.upload", nil), sl.Tuple{sl.String("file")}, nil)
		},
	}
}

// TestYamuxRefusedUploadAnswersAtOnce: a far end that answers 403 without
// reading an upload far larger than yamux's 256 KB receive window, before the
// upload began or while it was going, makes each writer answer False at once,
// with the refusal there to read.
func TestYamuxRefusedUploadAnswersAtOnce(t *testing.T) {
	entity := upload_entity(t)
	const size = 4 << 20
	orders := map[string]struct{ answer, write time.Duration }{
		"answered before the upload began":   {0, 200 * time.Millisecond},
		"answered while the upload was sent": {200 * time.Millisecond, 0},
	}
	for writer, write := range yamux_writers(t, size, 3*time.Second) {
		for order, delay := range orders {
			t.Run(writer+"/"+order, func(t *testing.T) {
				upload_refuser(t, delay.answer)
				s := yamux_upload(t, entity)
				time.Sleep(delay.write)

				started := time.Now()
				value, err := write(s)
				waited := time.Since(started)
				if err != nil {
					t.Fatalf("THE POINT: %s raised %v after %v; a refused upload must answer False so the caller reads why", writer, err, waited)
				}
				if value != sl.False {
					t.Errorf("THE POINT: %s answered %v to an upload the far end refused, want False", writer, value)
				}
				if waited > time.Second {
					t.Errorf("THE POINT: %s waited %v for a far end that had answered without reading", writer, waited)
				}
				if answer := upload_answer(t, s, time.Second); answer["status"] != "403" {
					t.Errorf("THE POINT: the far end's answer read %v, want its 403", answer)
				}
			})
		}
	}
}

// TestYamuxAnswerPastTheWindowAnswersAtOnce: a far end that answers more than
// the window without reading the upload, then ends, must stop each writer at
// once, as a short refusal does, the whole answer there to read: the requester
// reads far enough ahead while it sends that the end is seen.
func TestYamuxAnswerPastTheWindowAnswersAtOnce(t *testing.T) {
	entity := upload_entity(t)
	const size = 4 << 20
	for _, pad := range []int{stream_window + 64<<10, stream_ahead / 2} {
		for writer, write := range yamux_writers(t, size, 4*time.Second) {
			t.Run(writer+"/"+strconv.Itoa(pad>>10)+" KB", func(t *testing.T) {
				test_service(t, "uploadtest", "upload", func(e *Event) {
					e.stream.write(map[string]any{"status": "403", "pad": strings.Repeat("p", pad)})
				})
				s := yamux_upload(t, entity)
				time.Sleep(300 * time.Millisecond)

				started := time.Now()
				value, err := write(s)
				waited := time.Since(started)
				if err != nil {
					t.Fatalf("THE POINT: %s raised %v after %v; an answer past the window must halt the write, which answers False", writer, err, waited)
				}
				if value != sl.False {
					t.Errorf("THE POINT: %s answered %v, want False", writer, value)
				}
				if waited > time.Second {
					t.Errorf("THE POINT: %s waited %v behind an answer past the window", writer, waited)
				}
				answer := upload_answer(t, s, 2*time.Second)
				if answer["status"] != "403" || len(row_string(answer, "pad")) != pad {
					t.Errorf("THE POINT: the answer read status %v and %d bytes, want its 403 and all %d", answer["status"], len(row_string(answer, "pad")), pad)
				}
			})
		}
	}
}

// TestYamuxAnswerPastTheReadAheadIsARefusal: an answer longer than is held
// while a body goes, from a far end that reads none of it, has its end queued
// behind what there is no room for. The write waits out its deadline, and
// answers False rather than raising: the far end answered, and took nothing.
func TestYamuxAnswerPastTheReadAheadIsARefusal(t *testing.T) {
	entity := upload_entity(t)
	const size = 4 << 20
	test_service(t, "uploadtest", "upload", func(e *Event) {
		e.stream.write(map[string]any{"status": "403"})
		e.stream.write_raw(make([]byte, 2*stream_ahead))
	})
	s := yamux_upload(t, entity)
	s.timeout.write = 1
	started := time.Now()
	value, err := yamux_writers(t, size, 10*time.Second)["write.raw"](s)
	waited := time.Since(started)
	if err != nil || value != sl.False {
		t.Fatalf("THE POINT: write.raw behind an answer past the read-ahead answered %v, %v after %v; want False", value, err, waited)
	}
	if waited > 5*time.Second {
		t.Errorf("THE POINT: write.raw waited %v; its own deadline is 1 s a piece", waited)
	}
	if answer := upload_answer(t, s, time.Second); answer["status"] != "403" {
		t.Errorf("the far end's answer read %v, want its 403", answer)
	}
}

// TestYamuxGoAheadPastTheWindowThenRead is the control the halt must leave
// alone: a far end that gives a go-ahead larger than the window and then reads
// the whole upload is taking the body, so the write goes on and every byte
// arrives, however long it pauses first and however slowly it reads: only the
// answer's end halts a write, not time.
func TestYamuxGoAheadPastTheWindowThenRead(t *testing.T) {
	entity := upload_entity(t)
	const size = 2 << 20
	const pause = 2500 * time.Millisecond
	for name, pad := range map[string]int{"under the window": stream_window - 56<<10, "past the window": stream_window + 44<<10} {
		for writer, write := range yamux_writers(t, size, 20*time.Second) {
			t.Run(name+"/"+writer, func(t *testing.T) {
				received := make(chan string, 1)
				test_service(t, "uploadtest", "upload", func(e *Event) {
					e.stream.write(map[string]any{"status": "100", "pad": strings.Repeat("p", pad)})
					// A pause, then pieces with pauses between them.
					time.Sleep(pause)
					digest := sha256.New()
					reader := e.stream.raw_reader()
					buffer := make([]byte, 32<<10)
					for {
						n, err := reader.Read(buffer)
						digest.Write(buffer[:n])
						if errors.Is(err, io.EOF) {
							break
						}
						if err != nil {
							received <- "error: " + err.Error()
							return
						}
						time.Sleep(20 * time.Millisecond)
					}
					received <- hex.EncodeToString(digest.Sum(nil))
					e.stream.write(map[string]any{"status": "200"})
				})
				s := yamux_upload(t, entity)
				s.timeout.write = 10
				started := time.Now()
				value, err := write(s)
				var got string
				select {
				case got = <-received:
				case <-time.After(10 * time.Second):
					got = "nothing within 10 s"
				}
				if time.Since(started) < pause {
					t.Errorf("CONTROL: the upload was over in %v, before the far end began to read", time.Since(started))
				}
				if err != nil || value == sl.False {
					t.Errorf("THE POINT: %s with a %d KB go-ahead, then a full read, answered %v, %v; the far end was taking the body", writer, pad>>10, value, err)
				}
				if got != upload_digest(size) {
					t.Errorf("THE POINT: the far end read %s, not the whole body", got)
				}
			})
		}
	}
}

// TestYamuxUploadReadThenAnswered is the control: a far end that reads the
// whole upload before it answers, and one that gives a go-ahead while the
// upload is going and reads it after - the go-ahead is no end of the answer -
// each get every byte, and the writer answers success.
func TestYamuxUploadReadThenAnswered(t *testing.T) {
	entity := upload_entity(t)
	const size = 1 << 20
	receive := func(e *Event) string {
		digest := sha256.New()
		if _, err := io.Copy(digest, e.stream.raw_reader()); err != nil {
			return err.Error()
		}
		return hex.EncodeToString(digest.Sum(nil))
	}
	handlers := map[string]func(*Event){
		"read, then answered": func(e *Event) {
			e.stream.write(map[string]any{"status": "200", "digest": receive(e)})
		},
		"go-ahead, then read": func(e *Event) {
			e.stream.write(map[string]any{"status": "100"})
			e.stream.write(map[string]any{"status": "200", "digest": receive(e)})
		},
	}
	for writer, write := range yamux_writers(t, size, 10*time.Second) {
		for name, handler := range handlers {
			t.Run(writer+"/"+name, func(t *testing.T) {
				test_service(t, "uploadtest", "upload", handler)
				s := yamux_upload(t, entity)
				value, err := write(s)
				if err != nil || value == sl.False {
					t.Fatalf("CONTROL: %s to a far end reading every byte answered %v, %v", writer, value, err)
				}
				if written, ok := value.(sl.Int); ok && written.String() != strconv.Itoa(size) {
					t.Errorf("CONTROL: %s answered %v, want the %d bytes written", writer, value, size)
				}
				if name == "go-ahead, then read" {
					if answer := upload_answer(t, s, time.Second); answer["status"] != "100" {
						t.Fatalf("CONTROL: the go-ahead read %v", answer)
					}
				}
				if answer := upload_answer(t, s, 5*time.Second); answer["digest"] != upload_digest(size) {
					t.Errorf("CONTROL: the far end received %v, want the whole upload", answer)
				}
			})
		}
	}
}

// TestHaltStopsTheTransferAtOnce: once the far end's answer has ended (halt) no
// piece goes, whether or not pieces wait under deadlines of their own - one set
// after the halt's would put back the wait it cut short - and a halt that comes
// once the transfer is over (settle) leaves no deadline behind to cut the
// stream's next write.
func TestHaltStopsTheTransferAtOnce(t *testing.T) {
	for name, idle := range map[string]time.Duration{"pieces under deadlines": time.Second, "no deadline": 0} {
		t.Run(name, func(t *testing.T) {
			near, far := net.Pipe()
			t.Cleanup(func() { near.Close(); far.Close() })
			d := &stream_destination{writer: near, idle: idle}
			d.halt()
			started := time.Now()
			n, err := d.Write(make([]byte, 3*stream_piece))
			if waited := time.Since(started); n != 0 || !errors.Is(err, error_stream_answered) || waited > 100*time.Millisecond {
				t.Errorf("THE POINT: a halted transfer wrote %d bytes and answered %v after %v; want nothing sent and the halt at once", n, err, waited)
			}
		})
	}

	near, far := net.Pipe()
	t.Cleanup(func() { near.Close(); far.Close() })
	go far.Read(make([]byte, 16))
	d := &stream_destination{writer: near}
	if d.settle() {
		t.Fatal("CONTROL: a transfer nothing halted settled as halted")
	}
	d.halt()
	if _, err := near.Write([]byte("next")); err != nil {
		t.Errorf("THE POINT: the stream's next write failed with %v after a halt that came once the transfer was over", err)
	}
}

// TestYamuxFailedUploadIsNoRefusal: a write that waits out its timeout on a far
// end that stopped reading without answering, and one this side resets at the
// call's limit, are failures, not the far end's refusal: False would send the
// caller to read an answer that is not coming, so each raises.
func TestYamuxFailedUploadIsNoRefusal(t *testing.T) {
	entity := upload_entity(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	test_service(t, "uploadtest", "upload", func(e *Event) { <-release })
	const size = 4 << 20

	for name, c := range map[string]struct {
		writer string
		limit  time.Duration
	}{
		"timed out":                 {"write.raw", 10 * time.Second},
		"reset at the call's limit": {"write.file", 500 * time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			s := yamux_upload(t, entity)
			s.timeout.write = 1
			write := yamux_writers(t, size, c.limit)[c.writer]
			result := make(chan struct {
				value sl.Value
				err   error
			}, 1)
			go func() {
				value, err := write(s)
				result <- struct {
					value sl.Value
					err   error
				}{value, err}
			}()
			select {
			case r := <-result:
				if r.err == nil {
					t.Errorf("THE POINT: %s answered %v; a transfer that failed on this side must raise, not send the caller to read an answer", c.writer, r.value)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("CONTROL: %s is still blocked 5s on", c.writer)
			}
		})
	}
}

// TestHaltedWriteResetsAFarEndStillReading (#174): the end of an answer says
// the far end has finished writing, not that it has stopped reading. A far end
// that ends its answer - its write side closed - and then reads the body,
// before the body starts or part way through it, must never read a part of
// it, cleanly ended, as the whole: the write the halt stopped resets the
// stream, so its read fails.
func TestHaltedWriteResetsAFarEndStillReading(t *testing.T) {
	entity := upload_entity(t)
	const size = 4 << 20
	type outcome struct {
		n   int64
		err error
	}
	for name, delay := range map[string]struct{ answer, write time.Duration }{
		"answer ended before the body": {0, 200 * time.Millisecond},
		"answer ended during the body": {300 * time.Millisecond, 0},
	} {
		t.Run(name, func(t *testing.T) {
			received := make(chan outcome, 1)
			test_service(t, "uploadtest", "upload", func(e *Event) {
				time.Sleep(delay.answer)
				e.stream.write(map[string]any{"status": "100"})
				e.stream.close_write()
				n, err := io.Copy(io.Discard, e.stream.raw_reader())
				received <- outcome{n, err}
			})
			s := yamux_upload(t, entity)
			time.Sleep(delay.write)
			_, _ = yamux_writers(t, size, 10*time.Second)["write.file"](s)
			select {
			case r := <-received:
				if r.err == nil && r.n < size {
					t.Errorf("THE POINT: the far end read %d of %d bytes, cleanly ended, as the whole body", r.n, size)
				}
			case <-time.After(15 * time.Second):
				t.Fatal("CONTROL: the far end never finished reading")
			}
		})
	}
}
