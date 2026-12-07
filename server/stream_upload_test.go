// Mochi server: an upload's receiver may answer before it reads the upload -
// the Comptroller refuses a seller, a listing or a size first - and the sender
// reads that answer rather than failing its write. s.write.upload sends a file
// uploaded to the action as a stream's body without reading it into Starlark.
//
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the Mochi
// Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"mime/multipart"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	cbor "github.com/fxamacker/cbor/v2"
	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// upload_entity hosts one entity for a self-loop's far end to resolve, in a
// fresh data directory.
func upload_entity(t *testing.T) string {
	t.Helper()
	setup_replication_test(t)
	setup_users_test_schema()
	users := db_open("db/users.db")
	users.exec("insert into users (uid, username) values ('u-uploads', 'uploads@x')")
	entity := test_entity_id('u')
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values (?, '', ?, 'u-uploads', 'person', 'U')", entity, fingerprint(entity))
	return entity
}

// upload_refuser answers every upload 403 without reading it, as the
// Comptroller's upload events answer each refusal, once delay has passed.
func upload_refuser(t *testing.T, delay time.Duration) {
	test_service(t, "uploadtest", "upload", func(e *Event) {
		time.Sleep(delay)
		e.stream.write(map[string]any{"status": "403", "error": "errors.access_denied"})
	})
}

// upload_open opens a metered self-loop to the uploads service and sends its
// content, as mochi.remote.stream does, with a write timeout long enough that
// waiting it out shows.
func upload_open(t *testing.T, entity string) *Stream {
	t.Helper()
	s := stream_self_loop("", entity, "uploadtest", "upload", "market", nil, nil)
	s.meter("market")
	t.Cleanup(s.close)
	s.timeout.write = 5
	if err := s.write(map[string]any{"listing": "1"}); err != nil {
		t.Fatalf("writing the request: %v", err)
	}
	return s
}

// upload_byte is the byte at offset of every test upload.
func upload_byte(offset int) byte {
	return byte(offset % 251)
}

// upload_digest is the digest of a test upload of size bytes.
func upload_digest(size int) string {
	digest := sha256.New()
	chunk := make([]byte, 64<<10)
	for written := 0; written < size; {
		n := min(len(chunk), size-written)
		for i := range chunk[:n] {
			chunk[i] = upload_byte(written + i)
		}
		digest.Write(chunk[:n])
		written += n
	}
	return hex.EncodeToString(digest.Sum(nil))
}

// upload_action is an action whose request carries one file of size bytes in
// field, parsed as web_action parses it before the action runs: anything past
// web_multipart_memory spooled to disk. The body is written as it is read, so
// a large one is never held whole.
func upload_action(t *testing.T, field string, size int) *Action {
	t.Helper()
	body, writer := io.Pipe()
	form := multipart.NewWriter(writer)
	go func() {
		part, err := form.CreateFormFile(field, "album.zip")
		if err != nil {
			writer.CloseWithError(err)
			return
		}
		chunk := make([]byte, 64<<10)
		for written := 0; written < size; {
			n := min(len(chunk), size-written)
			for i := range chunk[:n] {
				chunk[i] = upload_byte(written + i)
			}
			if _, err := part.Write(chunk[:n]); err != nil {
				writer.CloseWithError(err)
				return
			}
			written += n
		}
		writer.CloseWithError(form.Close())
	}()

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/market/-/assets/upload", body)
	c.Request.Header.Set("Content-Type", form.FormDataContentType())
	if err := c.Request.ParseMultipartForm(web_multipart_memory); err != nil {
		t.Fatalf("parsing the upload: %v", err)
	}
	t.Cleanup(func() { c.Request.MultipartForm.RemoveAll() })
	return &Action{web: c}
}

// upload_thread is the action's thread, as web_action sets it.
func upload_thread(user *User, app *App, action *Action) *sl.Thread {
	thread := &sl.Thread{Name: "test"}
	if user != nil {
		thread.SetLocal("user", user)
	}
	thread.SetLocal("app", app)
	if action != nil {
		thread.SetLocal("action", action)
	}
	return thread
}

// upload_answer reads the far end's answer, which must come at once.
func upload_answer(t *testing.T, s *Stream, wait time.Duration) map[string]any {
	t.Helper()
	var answer map[string]any
	if err := s.read_within(&answer, wait); err != nil {
		t.Fatalf("THE POINT: the far end's answer could not be read: %v", err)
	}
	return answer
}

// TestSelfLoopRefusedUploadAnswersAtOnce is #118: a handler that answers an
// upload before reading it waited on the pipe to its sender, who was still
// writing the upload and reading nothing, until the write timed out, and the
// seller got a 500 instead of the refusal. The far end now gives way whichever
// of the two began writing first, and each writer answers False rather than
// raising, so the sender goes on to read the refusal.
func TestSelfLoopRefusedUploadAnswersAtOnce(t *testing.T) {
	entity := upload_entity(t)
	const size = 4 << 20
	user := &User{UID: "u-uploads", Role: "administrator"}
	app := &App{id: "market"}
	base := api_file_base(user, app)
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "asset.bin"), make([]byte, size), 0o600); err != nil {
		t.Fatal(err)
	}
	action := upload_action(t, "file", size)

	writers := map[string]func(*sl.Thread, *Stream) (sl.Value, error){
		"write.raw": func(thread *sl.Thread, s *Stream) (sl.Value, error) {
			return s.sl_write_raw(thread, sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes(make([]byte, size))}, nil)
		},
		"write.file": func(thread *sl.Thread, s *Stream) (sl.Value, error) {
			return s.sl_write_file(thread, sl.NewBuiltin("write.file", nil), sl.Tuple{sl.String("asset.bin")}, nil)
		},
		"write.upload": func(thread *sl.Thread, s *Stream) (sl.Value, error) {
			return s.sl_write_upload(thread, sl.NewBuiltin("write.upload", nil), sl.Tuple{sl.String("file")}, nil)
		},
	}
	orders := map[string]struct{ answer, write time.Duration }{
		"answered before the upload began":   {0, 200 * time.Millisecond},
		"answered while the upload was sent": {200 * time.Millisecond, 0},
	}
	for writer, write := range writers {
		for order, delay := range orders {
			t.Run(writer+"/"+order, func(t *testing.T) {
				upload_refuser(t, delay.answer)
				s := upload_open(t, entity)
				time.Sleep(delay.write)

				started := time.Now()
				value, err := write(upload_thread(user, app, action), s)
				waited := time.Since(started)
				if err != nil {
					t.Fatalf("THE POINT: %s raised %v; a refused upload must answer False so the caller reads why", writer, err)
				}
				if value != sl.False {
					t.Errorf("THE POINT: %s answered %v to an upload the far end refused, want False", writer, value)
				}
				if waited > time.Second {
					t.Errorf("THE POINT: %s waited %v for a far end that had answered without reading", writer, waited)
				}
				s.close_write()
				if answer := upload_answer(t, s, time.Second); answer["status"] != "403" {
					t.Errorf("the far end's answer read %v, want its 403", answer)
				}
			})
		}
	}
}

// TestSelfLoopUploadReadThenAnswered keeps the far end from giving way when
// nothing waits: a handler that reads the whole upload before it answers, and
// one that answers first and reads after - the go-ahead the attachments push
// sends before any byte moves - each get every byte.
func TestSelfLoopUploadReadThenAnswered(t *testing.T) {
	entity := upload_entity(t)
	const size = 1 << 20
	receive := func(e *Event) string {
		digest := sha256.New()
		if _, err := io.Copy(digest, e.stream.raw_reader()); err != nil {
			return err.Error()
		}
		return hex.EncodeToString(digest.Sum(nil))
	}
	for name, handler := range map[string]func(*Event){
		"read, then answered": func(e *Event) {
			e.stream.write(map[string]any{"status": "200", "digest": receive(e)})
		},
		"answered, then read": func(e *Event) {
			e.stream.write(map[string]any{"status": "100"})
			e.stream.write(map[string]any{"status": "200", "digest": receive(e)})
		},
	} {
		t.Run(name, func(t *testing.T) {
			test_service(t, "uploadtest", "upload", handler)
			s := upload_open(t, entity)
			if name == "answered, then read" {
				if answer := upload_answer(t, s, time.Second); answer["status"] != "100" {
					t.Fatalf("the go-ahead read %v", answer)
				}
			}
			body := make([]byte, size)
			for i := range body {
				body[i] = upload_byte(i)
			}
			value, err := s.sl_write_raw(&sl.Thread{Name: "test"}, sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes(body)}, nil)
			if err != nil || value != sl.True {
				t.Fatalf("THE POINT: write.raw to a far end reading every byte answered %v, %v; want True", value, err)
			}
			s.close_write()
			if answer := upload_answer(t, s, 5*time.Second); answer["digest"] != upload_digest(size) {
				t.Errorf("THE POINT: the far end received %v, want the whole upload", answer)
			}
		})
	}
}

// TestSelfLoopGoAheadBeforeTheBody is #152: a handler that sends a go-ahead and
// then reads the body works over a peer's stream, whose window holds the
// go-ahead while the requester, not waiting for it, writes the body. On the
// loopback the two writes waited on each other, the far end gave way by
// closing its read side, the handler's read of the body failed, and the
// requester read the go-ahead as the answer.
func TestSelfLoopGoAheadBeforeTheBody(t *testing.T) {
	entity := upload_entity(t)
	const size = 1 << 20
	orders := map[string]struct{ answer, write time.Duration }{
		"go-ahead before the body began":   {0, 200 * time.Millisecond},
		"go-ahead while the body was sent": {200 * time.Millisecond, 0},
	}
	for order, delay := range orders {
		t.Run(order, func(t *testing.T) {
			test_service(t, "uploadtest", "upload", func(e *Event) {
				time.Sleep(delay.answer)
				e.stream.write(map[string]any{"status": "100"})
				digest := sha256.New()
				if _, err := io.Copy(digest, e.stream.raw_reader()); err != nil {
					e.stream.write(map[string]any{"status": "500", "error": err.Error()})
					return
				}
				e.stream.write(map[string]any{"status": "200", "digest": hex.EncodeToString(digest.Sum(nil))})
			})
			s := upload_open(t, entity)
			time.Sleep(delay.write)
			body := make([]byte, size)
			for i := range body {
				body[i] = upload_byte(i)
			}
			value, err := s.sl_write_raw(&sl.Thread{Name: "test"}, sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes(body)}, nil)
			if err != nil || value != sl.True {
				t.Fatalf("THE POINT: write.raw of a body the far end reads after its go-ahead answered %v, %v; want True", value, err)
			}
			s.close_write()
			if answer := upload_answer(t, s, time.Second); answer["status"] != "100" {
				t.Fatalf("the go-ahead read %v", answer)
			}
			if answer := upload_answer(t, s, 5*time.Second); answer["digest"] != upload_digest(size) {
				t.Errorf("THE POINT: the far end received %v, want the whole body", answer)
			}
		})
	}
}

// TestSelfLoopGoAheadPastTheWindow: a go-ahead larger than the loopback's
// window, from a handler that then reads the body, goes through as it does over
// a peer's stream, whenever the body begins: the requester reads its answer as
// it sends, so neither end waits on the other for good.
func TestSelfLoopGoAheadPastTheWindow(t *testing.T) {
	entity := upload_entity(t)
	const size = 1 << 20
	body := make([]byte, size)
	for i := range body {
		body[i] = upload_byte(i)
	}
	for _, pad := range []int{pipe_window - 56<<10, pipe_window + 44<<10, 4 * pipe_window} {
		for _, delay := range []time.Duration{0, 200 * time.Millisecond} {
			for round := 0; round < 3; round++ {
				t.Run(strconv.Itoa(pad>>10)+" KB after "+delay.String()+" "+strconv.Itoa(round), func(t *testing.T) {
					test_service(t, "uploadtest", "upload", func(e *Event) {
						e.stream.write(map[string]any{"status": "100", "pad": strings.Repeat("p", pad)})
						digest := sha256.New()
						if _, err := io.Copy(digest, e.stream.raw_reader()); err != nil {
							e.stream.write(map[string]any{"status": "500", "error": err.Error()})
							return
						}
						e.stream.write(map[string]any{"status": "200", "digest": hex.EncodeToString(digest.Sum(nil))})
					})
					s := upload_open(t, entity)
					time.Sleep(delay)
					value, err := s.sl_write_raw(&sl.Thread{Name: "test"}, sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes(body)}, nil)
					if err != nil || value != sl.True {
						t.Fatalf("THE POINT: write.raw of a body the far end reads after a %d KB go-ahead answered %v, %v; want True", pad>>10, value, err)
					}
					s.close_write()
					if answer := upload_answer(t, s, time.Second); answer["status"] != "100" || len(row_string(answer, "pad")) != pad {
						t.Fatalf("the go-ahead read status %v and %d bytes, want 100 and %d", answer["status"], len(row_string(answer, "pad")), pad)
					}
					if answer := upload_answer(t, s, 5*time.Second); answer["digest"] != upload_digest(size) {
						t.Errorf("THE POINT: the far end received %v, want the whole body", answer)
					}
				})
			}
		}
	}
}

// TestSelfLoopLargeAnswerStillGivesWay: an answer larger than the loopback's
// window, from a handler that never reads the body the requester is still
// sending, still gives way - as the handler returns, or, past what the
// requester reads ahead, when each end waits on the other - so the requester's
// write answers False at once and it reads the whole answer.
func TestSelfLoopLargeAnswerStillGivesWay(t *testing.T) {
	entity := upload_entity(t)
	for _, size := range []int{4 * pipe_window, stream_ahead + 4*pipe_window} {
		t.Run(strconv.Itoa(size>>20)+" MB", func(t *testing.T) {
			rest := make([]byte, size)
			for i := range rest {
				rest[i] = upload_byte(i)
			}
			test_service(t, "uploadtest", "upload", func(e *Event) {
				e.stream.write(map[string]any{"status": "403"})
				e.stream.write_raw(rest)
			})
			s := upload_open(t, entity)

			started := time.Now()
			value, err := s.sl_write_raw(&sl.Thread{Name: "test"}, sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes(make([]byte, 4<<20))}, nil)
			if err != nil || value != sl.False {
				t.Fatalf("THE POINT: write.raw to a far end answering without reading answered %v, %v; want False", value, err)
			}
			if waited := time.Since(started); waited > time.Second {
				t.Errorf("THE POINT: write.raw waited %v for a far end that was answering", waited)
			}
			s.close_write()
			if answer := upload_answer(t, s, time.Second); answer["status"] != "403" {
				t.Fatalf("the answer read %v, want its 403", answer)
			}
			got, err := io.ReadAll(s.raw_reader())
			if err != nil || !bytes.Equal(got, rest) {
				t.Errorf("THE POINT: read %d bytes of the answer's %d (%v)", len(got), len(rest), err)
			}
		})
	}
}

// TestPipeLoopGivesWayOnlyAtAStandstill: the far end gives way when the handler
// waits for room in a full window, the requester waits for its write to be
// read, and the requester is not reading its answer - whichever of the three
// comes last, the requester's reading stopping among them - and not while any
// of them is wanting.
func TestPipeLoopGivesWayOnlyAtAStandstill(t *testing.T) {
	loop := func() (*pipe_loop, *int) {
		given := 0
		l := &pipe_loop{refuse: func() { given++ }}
		l.waiting, l.attended = true, true
		l.held[pipe_request], l.held[pipe_answer] = stream_piece, pipe_window
		return l, &given
	}

	l, given := loop()
	l.offer(pipe_request, 1)
	l.attend(true)
	if *given != 0 {
		t.Fatal("CONTROL: the far end gave way to a requester that is reading its answer")
	}
	l.attend(false)
	if *given != 1 {
		t.Error("THE POINT: the requester's reading stopped with each end waiting on the other, and the far end did not give way")
	}
	l.attend(true)
	l.attend(false)
	if *given != 1 {
		t.Errorf("the far end gave way %d times", *given)
	}

	l, given = loop()
	l.held[pipe_request] = 0
	l.attend(false)
	if *given != 0 {
		t.Error("CONTROL: the far end gave way to a requester writing nothing")
	}
	l.offer(pipe_request, stream_piece)
	if *given != 1 {
		t.Error("THE POINT: the requester began to write at a standstill, and the far end did not give way")
	}

	l, given = loop()
	l.held[pipe_answer]--
	l.attend(false)
	l.offer(pipe_request, 1)
	if *given != 0 {
		t.Error("THE POINT: the far end gave way with room in the window, which the handler had yet to take")
	}
}

// TestPipeReadAfterATimeoutLosesNothing: a read with a deadline waited in a
// goroutine reading into the caller's buffer, and one that timed out left that
// goroutine to take the next write into a buffer the caller had moved on from.
// On a self-loop a polling s.read(timeout=...) then lost the next segment.
func TestPipeReadAfterATimeoutLosesNothing(t *testing.T) {
	r, w := io.Pipe()
	defer w.Close()
	reader := &pipe_reader{PipeReader: r}

	buffer := make([]byte, 64)
	reader.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	if n, err := reader.Read(buffer); !errors.Is(err, os.ErrDeadlineExceeded) || n != 0 {
		t.Fatalf("CONTROL: a read with nothing written answered %d, %v; want the deadline", n, err)
	}

	go w.Write([]byte("segment one"))
	reader.SetReadDeadline(time.Now().Add(2 * time.Second))
	n, err := reader.Read(buffer)
	if err != nil || string(buffer[:n]) != "segment one" {
		t.Fatalf("THE POINT: the read after a timeout answered %q, %v; the timed-out read took the segment", buffer[:n], err)
	}

	// A segment longer than the buffer of the read that took it is kept for
	// the next read, whatever its deadline.
	reader.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
	small := make([]byte, 4)
	if _, err := reader.Read(small); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("CONTROL: a read with nothing written answered %v", err)
	}
	go w.Write([]byte("abcdefgh"))
	reader.SetReadDeadline(time.Time{})
	var got []byte
	for len(got) < 8 {
		n, err := reader.Read(small)
		if err != nil {
			t.Fatalf("reading the long segment: %v after %q", err, got)
		}
		got = append(got, small[:n]...)
	}
	if string(got) != "abcdefgh" {
		t.Errorf("read %q, want the whole segment in order", got)
	}

	w.Close()
	if _, err := reader.Read(buffer); err != io.EOF {
		t.Errorf("a read after the writer closed answered %v, want EOF", err)
	}
}

// TestWriteUploadStreamsTheWholePart is #62: market read an upload through
// a.file, which answers None above file_inline_maximum, so a digital good over
// 32 MB could not be sold though the Comptroller takes 100 MB. write.upload
// sends the part from the request's spool, charged to the outbound budget
// every stream write is.
func TestWriteUploadStreamsTheWholePart(t *testing.T) {
	entity := upload_entity(t)
	size := file_inline_maximum + 1<<20
	action := upload_action(t, "file", size)
	test_service(t, "uploadtest", "upload", func(e *Event) {
		digest := sha256.New()
		n, err := io.Copy(digest, e.stream.raw_reader())
		if err != nil {
			e.stream.write(map[string]any{"status": "500", "error": err.Error()})
			return
		}
		e.stream.write(map[string]any{"status": "200", "size": strconv.FormatInt(n, 10), "digest": hex.EncodeToString(digest.Sum(nil))})
	})
	rate_limit_stream_outbound.reset("market")
	t.Cleanup(func() { rate_limit_stream_outbound.reset("market") })

	s := upload_open(t, entity)
	value, err := s.sl_write_upload(upload_thread(nil, &App{id: "market"}, action), sl.NewBuiltin("write.upload", nil), sl.Tuple{sl.String("file")}, nil)
	if err != nil {
		t.Fatalf("THE POINT: write.upload of a %d-byte part failed: %v", size, err)
	}
	if written, ok := value.(sl.Int); !ok || written.String() != strconv.Itoa(size) {
		t.Errorf("THE POINT: write.upload answered %v, want the %d bytes written", value, size)
	}
	answer := upload_answer(t, s, 10*time.Second)
	if answer["size"] != strconv.Itoa(size) || answer["digest"] != upload_digest(size) {
		t.Errorf("THE POINT: the far end received %v bytes with digest %v, want the whole %d-byte part", answer["size"], answer["digest"], size)
	}

	rate_limit_stream_outbound.lock.Lock()
	charged := 0
	if entry := rate_limit_stream_outbound.entries["market"]; entry != nil {
		charged = entry.count
	}
	rate_limit_stream_outbound.lock.Unlock()
	if charged < size/1024 {
		t.Errorf("THE POINT: the upload charged %d KB to the app's outbound budget, want at least %d", charged, size/1024)
	}
}

// TestWriteUploadNeedsAnActionAndItsFile: outside an action there is no upload
// to send, and a field with no such file is the caller's mistake; each raises,
// and nothing goes to the far end for it to take as a file.
func TestWriteUploadNeedsAnActionAndItsFile(t *testing.T) {
	action := upload_action(t, "file", 1024)
	for name, c := range map[string]struct {
		action *Action
		args   sl.Tuple
		kwargs []sl.Tuple
	}{
		"outside an action":     {nil, sl.Tuple{sl.String("file")}, nil},
		"a field with no file":  {action, sl.Tuple{sl.String("photo")}, nil},
		"an index past the end": {action, sl.Tuple{sl.String("file")}, []sl.Tuple{{sl.String("index"), sl.MakeInt(1)}}},
		"an invalid field":      {action, sl.Tuple{sl.String("../file")}, nil},
	} {
		t.Run(name, func(t *testing.T) {
			destination := &live_writer{}
			s := &Stream{writer: destination, requester: true}
			if _, err := s.sl_write_upload(upload_thread(nil, &App{id: "market"}, c.action), sl.NewBuiltin("write.upload", nil), c.args, c.kwargs); err == nil {
				t.Error("write.upload answered without raising")
			}
			if destination.Len() != 0 {
				t.Errorf("%d bytes went to the far end", destination.Len())
			}
		})
	}
	// The control: the same call with the file there sends it.
	destination := &live_writer{}
	s := &Stream{writer: destination, requester: true}
	value, err := s.sl_write_upload(upload_thread(nil, &App{id: "market"}, action), sl.NewBuiltin("write.upload", nil), sl.Tuple{sl.String("file")}, nil)
	if err != nil || value.String() != "1024" || destination.Len() != 1024 {
		t.Errorf("CONTROL: write.upload of the file answered %v, %v and sent %d bytes", value, err, destination.Len())
	}
}

// refusing_stream is a peer's stream whose far end has answered and stopped
// taking the stream: each write fails with failure, and a read gives the
// answer until Reset, which as libp2p's does discards what is held unread.
type refusing_stream struct {
	answer  io.Reader
	failure error
	reset   atomic.Bool
}

func (w *refusing_stream) Read(p []byte) (int, error) {
	if w.reset.Load() {
		return 0, errors.New("stream reset")
	}
	return w.answer.Read(p)
}
func (w *refusing_stream) Write(p []byte) (int, error) { return 0, w.failure }
func (w *refusing_stream) Close() error                { return nil }
func (w *refusing_stream) Reset() error {
	w.reset.Store(true)
	return nil
}

// TestRefusedWriteKeepsTheAnswer: over QUIC a far end that closes its read
// side tells the sender, whose write then fails, and a reset of the sender's
// stream would discard the answer it already holds - the refusal it should
// read. A requester whose far end closed keeps its stream; one that timed out
// on a far end that gave no answer raises and is reset, since a far end that
// is only slow would take a cleanly ended body for the whole of it, and there
// is no answer to read (#128); and this side's own refusal to send is no
// refusal by the far end.
func TestRefusedWriteKeepsTheAnswer(t *testing.T) {
	answer, err := cbor.Marshal(map[string]any{"status": "403"})
	if err != nil {
		t.Fatal(err)
	}
	closed := errors.New("stream reset (remote): code: 0x0")
	for _, c := range []struct {
		name      string
		failure   error
		requester bool
		silent    bool // the far end has given no answer
		refused   bool // write.raw answers False rather than raising
		reset     bool
	}{
		{"closed under a requester", closed, true, false, true, false},
		{"timed out under a requester", os.ErrDeadlineExceeded, true, true, false, true},
		{"over the outbound budget", &RateLimitError{detail: "kilobytes written per minute"}, true, true, false, true},
		{"closed under a responder", closed, false, false, false, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var given io.Reader = bytes.NewReader(answer)
			if c.silent {
				quiet, waiting := io.Pipe()
				t.Cleanup(func() { waiting.Close() })
				given = quiet
			}
			peer := &refusing_stream{answer: given, failure: c.failure}
			s := &Stream{reader: peer, writer: peer, requester: c.requester}
			value, err := s.sl_write_raw(&sl.Thread{Name: "test"}, sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes("an upload")}, nil)
			if refused := err == nil && value == sl.False; refused != c.refused {
				t.Errorf("THE POINT: write.raw answered %v, %v; want False: %v", value, err, c.refused)
			}
			if peer.reset.Load() != c.reset {
				t.Errorf("THE POINT: the stream was reset: %v, want %v", peer.reset.Load(), c.reset)
			}
			if c.refused && !c.reset {
				var got map[string]any
				if err := s.read(&got); err != nil || got["status"] != "403" {
					t.Errorf("THE POINT: the answer read %v (%v), want the far end's 403", got, err)
				}
			}
		})
	}

	// The control: a write the far end takes answers True.
	s := &Stream{writer: &live_writer{}, requester: true}
	if value, err := s.sl_write_raw(&sl.Thread{Name: "test"}, sl.NewBuiltin("write.raw", nil), sl.Tuple{sl.Bytes("an upload")}, nil); err != nil || value != sl.True {
		t.Errorf("CONTROL: a write the far end took answered %v, %v; want True", value, err)
	}
}

// ending_writer is a peer's stream that records how its write side was ended:
// "closed", which the far end reads as the end of the body, or "reset", which
// it reads as an error.
type ending_writer struct {
	bytes.Buffer
	ended string
}

func (w *ending_writer) CloseWrite() error {
	w.ended = "closed"
	return nil
}
func (w *ending_writer) Close() error {
	if w.ended == "" {
		w.ended = "closed"
	}
	return nil
}
func (w *ending_writer) Reset() error {
	w.ended = "reset"
	return nil
}

// TestWriteFailingBeforeSendingResets is #151: each stream file writer closed
// its write side whenever it returned, so one that raised before sending a
// byte - a bad argument, a missing file or upload - ended the body cleanly,
// the far end took it as a whole empty file, and the Comptroller recorded a
// 0-byte asset and answered 200. Each now resets the stream instead.
func TestWriteFailingBeforeSendingResets(t *testing.T) {
	thread, _ := read_file_thread(t)
	user := principal_caller(thread)
	app := principal_app(thread)
	base := api_file_base(user, app)
	if err := os.MkdirAll(base, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "photo.bin"), []byte("photo"), 0o600); err != nil {
		t.Fatal(err)
	}
	action := upload_action(t, "file", 1024)
	uploading := upload_thread(user, app, action)

	type call func(*Stream) (sl.Value, error)
	file := func(args sl.Tuple, kwargs []sl.Tuple) call {
		return func(s *Stream) (sl.Value, error) {
			return s.sl_write_file(thread, sl.NewBuiltin("write.file", nil), args, kwargs)
		}
	}
	upload := func(th *sl.Thread, args sl.Tuple, kwargs []sl.Tuple) call {
		return func(s *Stream) (sl.Value, error) {
			return s.sl_write_upload(th, sl.NewBuiltin("write.upload", nil), args, kwargs)
		}
	}
	for name, c := range map[string]call{
		"write.file of an invalid name":         file(sl.Tuple{sl.String("../photo.bin")}, nil),
		"write.file of a missing file":          file(sl.Tuple{sl.String("absent.bin")}, nil),
		"write.file from a negative offset":     file(sl.Tuple{sl.String("photo.bin")}, []sl.Tuple{{sl.String("offset"), sl.MakeInt(-1)}}),
		"write.file from past the end":          file(sl.Tuple{sl.String("photo.bin")}, []sl.Tuple{{sl.String("offset"), sl.MakeInt(6)}}),
		"write.upload outside an action":        upload(upload_thread(user, app, nil), sl.Tuple{sl.String("file")}, nil),
		"write.upload of a field with no file":  upload(uploading, sl.Tuple{sl.String("photo")}, nil),
		"write.upload of an index past the end": upload(uploading, sl.Tuple{sl.String("file")}, []sl.Tuple{{sl.String("index"), sl.MakeInt(1)}}),
		"write.asset of a missing asset": func(s *Stream) (sl.Value, error) {
			return s.sl_write_asset(thread, sl.NewBuiltin("write.asset", nil), sl.Tuple{sl.String("absent.png")}, nil)
		},
		"write.cache of a missing entry": func(s *Stream) (sl.Value, error) {
			return s.sl_write_cache(thread, sl.NewBuiltin("write.cache", nil), sl.Tuple{sl.String("absent")}, nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			destination := &ending_writer{}
			s := &Stream{writer: destination, requester: true}
			value, err := c(s)
			if err == nil && value != sl.None {
				t.Fatalf("CONTROL: the call answered %v without failing", value)
			}
			if destination.Len() != 0 {
				t.Errorf("CONTROL: %d bytes went to the far end", destination.Len())
			}
			if destination.ended != "reset" {
				t.Errorf("THE POINT: the stream was %q after the call sent nothing, so the far end reads an empty body; want reset", destination.ended)
			}
		})
	}

	// The control: a write that sends its body ends it cleanly, empty or not.
	for name, c := range map[string]call{
		"write.file":   file(sl.Tuple{sl.String("photo.bin")}, nil),
		"write.upload": upload(uploading, sl.Tuple{sl.String("file")}, nil),
	} {
		destination := &ending_writer{}
		s := &Stream{writer: destination, requester: true}
		if value, err := c(s); err != nil || destination.Len() == 0 || destination.ended != "closed" {
			t.Errorf("CONTROL: %s answered %v, %v, sent %d bytes and left the stream %q; want it closed", name, value, err, destination.Len(), destination.ended)
		}
	}
}

// TestSelfLoopFailedUploadLeavesNoFile is #151 end to end: market's upload of
// a field with no file reached the Comptroller as a clean end of an empty
// body, and its read.file stored an empty file. The far end now reads an error,
// and read.file keeps nothing of a transfer that broke.
func TestSelfLoopFailedUploadLeavesNoFile(t *testing.T) {
	entity := upload_entity(t)
	receiver := &User{UID: "u-uploads", Role: "administrator"}
	stored := make(chan error, 1)
	test_service(t, "uploadtest", "upload", func(e *Event) {
		thread := upload_thread(receiver, &App{id: "uploadtest"}, nil)
		_, err := e.stream.sl_read_file(thread, sl.NewBuiltin("read.file", nil), sl.Tuple{sl.String("asset.bin")}, nil)
		stored <- err
	})

	s := upload_open(t, entity)
	action := upload_action(t, "file", 1024)
	if _, err := s.sl_write_upload(upload_thread(nil, &App{id: "market"}, action), sl.NewBuiltin("write.upload", nil), sl.Tuple{sl.String("photo")}, nil); err == nil {
		t.Fatal("CONTROL: write.upload of a field with no file did not raise")
	}
	select {
	case err := <-stored:
		if err == nil {
			t.Error("THE POINT: the far end's read.file took a body the sender never sent as a whole empty file")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the far end's read.file is still waiting 5s after the sender gave up")
	}
	if _, err := os.Stat(filepath.Join(api_file_base(receiver, &App{id: "uploadtest"}), "asset.bin")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("THE POINT: the far end kept a file for a transfer that broke (%v)", err)
	}
}
