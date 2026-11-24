// Mochi server: what one address may hold open - requests in flight, bodies
// that trickle, and multipart parts in memory
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
)

// flight_request runs one request from an address through the in-flight
// middleware, and reports its status and the address's count while the
// handler ran.
func flight_request(t *testing.T, address string, upgrade bool) (int, int) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	during := -1
	engine := gin.New()
	engine.Use(rate_limit_flight_middleware)
	engine.GET("/", func(c *gin.Context) {
		rate_limit_flight.lock.Lock()
		during = rate_limit_flight.count[address]
		rate_limit_flight.lock.Unlock()
		c.Status(http.StatusOK)
	})
	request := httptest.NewRequest("GET", "/", nil)
	request.RemoteAddr = address + ":4000"
	if upgrade {
		request.Header.Set("Upgrade", "websocket")
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder.Code, during
}

// An address with its maximum in flight is refused another request, counted
// nothing for it; one finishing gives its place back, and each counts only
// while its handler runs.
func TestFlightBoundsRequestsInFlight(t *testing.T) {
	load_core_labels()
	const address = "192.0.2.7"
	t.Cleanup(func() {
		rate_limit_flight.lock.Lock()
		delete(rate_limit_flight.count, address)
		rate_limit_flight.lock.Unlock()
	})
	for i := 0; i < rate_limit_flight_maximum; i++ {
		if !rate_limit_flight_take(address, rate_limit_flight_maximum) {
			t.Fatalf("request %d of %d refused below the maximum", i+1, rate_limit_flight_maximum)
		}
	}
	if code, _ := flight_request(t, address, false); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a request from an address with %d in flight got %d, want 429", rate_limit_flight_maximum, code)
	}
	// A websocket is held for its connection's life by design, and is bounded
	// per user, so it is not refused or counted.
	if code, during := flight_request(t, address, true); code != http.StatusOK || during != rate_limit_flight_maximum {
		t.Errorf("an upgrade at the maximum got %d, counted %d in flight; want it through, uncounted", code, during)
	}

	rate_limit_flight_release(address)
	code, during := flight_request(t, address, false)
	if code != http.StatusOK || during != rate_limit_flight_maximum {
		t.Errorf("with a place free a request got %d and counted %d during its handler, want 200 and %d", code, during, rate_limit_flight_maximum)
	}
	rate_limit_flight.lock.Lock()
	after := rate_limit_flight.count[address]
	rate_limit_flight.lock.Unlock()
	if after != rate_limit_flight_maximum-1 {
		t.Errorf("THE POINT: after the request returned the address holds %d in flight, want %d: a finished request was not released", after, rate_limit_flight_maximum-1)
	}

	// Another address is not affected.
	if code, _ := flight_request(t, "192.0.2.8", false); code != http.StatusOK {
		t.Errorf("another address got %d, want 200", code)
	}
}

// deadline_send opens a connection, sends the head of a POST of length bytes
// of that content type, and then a byte every interval until the body is sent.
func deadline_send(t *testing.T, address string, path string, content string, length int, interval time.Duration) {
	t.Helper()
	connection, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { connection.Close() })
	fmt.Fprintf(connection, "POST %s HTTP/1.1\r\nHost: test\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n", path, content, length)
	go func() {
		for i := 0; i < length; i++ {
			if _, err := connection.Write([]byte("a")); err != nil {
				return
			}
			time.Sleep(interval)
		}
	}()
}

// A body read whole into memory has a deadline for the whole of it: one that
// keeps arriving a byte at a time, within the idle bound at every byte, is
// still cut once the deadline passes, whatever it says it is. A route that
// takes uploads keeps the idle bound alone.
func TestRequestBodyDeadline(t *testing.T) {
	idle, deadline := web_body_idle, web_body_deadline
	web_body_idle, web_body_deadline = 5*time.Second, 600*time.Millisecond
	t.Cleanup(func() { web_body_idle, web_body_deadline = idle, deadline })

	address, ended := body_idle_server(t)
	for _, content := range []string{"application/json", "multipart/form-data; boundary=x"} {
		deadline_send(t, address, "/", content, 30, 50*time.Millisecond)
		select {
		case err := <-ended:
			if err == nil {
				t.Errorf("THE POINT: a %s body that took 1.5 s against a 600 ms deadline was read whole", content)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("THE POINT: a trickling %s body was still being read after 5 s, with a 600 ms deadline", content)
		}
	}

	deadline_send(t, address, "/upload", "multipart/form-data; boundary=x", 30, 50*time.Millisecond)
	select {
	case err := <-ended:
		if err != nil {
			t.Errorf("an upload that kept arriving, 1.5 s in all, was cut: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the upload was never read to its end")
	}
}

// request_starlark makes ready what starlark_configure sets at startup, for a
// test whose action runs: the concurrency semaphore, which blocks every call
// while nil, and the compute timeout, which cancels every call while zero.
func request_starlark() {
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	if starlark_default_timeout == 0 {
		starlark_default_timeout = 90 * time.Second
	}
}

// request_app builds a public app whose actions run the Starlark source given,
// as read_app does.
func request_app(t *testing.T, source string, actions map[string]AppAction) *App {
	t.Helper()
	create_web_test_env(t)
	request_starlark()
	base := t.TempDir()
	star := filepath.Join(base, "request.star")
	if err := os.WriteFile(star, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	version := &AppVersion{base: base, Execute: []string{star}, Actions: actions}
	version.Architecture.Engine = "starlark"
	app := &App{id: "requesttest", internal: version}
	version.app = app
	return app
}

// A body that could not be read whole is refused, never run as though it had
// been sent empty: one past its ceiling is too large.
func TestActionRefusesABodyItCouldNotRead(t *testing.T) {
	load_core_labels()
	app := request_app(t, "def action_write(a):\n    return {\"ran\": True}\n", map[string]AppAction{
		"-/write": {Function: "action_write", Public: true},
	})
	gin.SetMode(gin.TestMode)

	run := func(body string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/requesttest/-/write", strings.NewReader(body))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Request.Header.Set("Accept", "application/json")
		web_body_limit(c)
		web_action(c, app, "-/write", nil, routing_class)
		return w
	}

	w := run(`{"x":"` + strings.Repeat("a", web_body_maximum) + `"}`)
	if w.Code != http.StatusRequestEntityTooLarge || strings.Contains(w.Body.String(), "ran") {
		t.Errorf("THE POINT: a JSON body past the ceiling got %d %.80s, want 413 with the action not run", w.Code, w.Body.String())
	}
	// Control: a body within it runs.
	if w := run(`{"x":"a"}`); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "ran") {
		t.Errorf("a JSON body within the ceiling got %d %s, want the action run", w.Code, w.Body.String())
	}
}

// spool_probe is a request body that, on each read once more than
// web_multipart_memory of it has been read, counts the temporary files a
// multipart parse has made in a directory, keeping the most it saw.
type spool_probe struct {
	reader  io.Reader
	dir     string
	read    int
	spooled int
}

func (p *spool_probe) Read(b []byte) (int, error) {
	n, err := p.reader.Read(b)
	p.read += n
	if p.read > web_multipart_memory {
		files, _ := filepath.Glob(filepath.Join(p.dir, "multipart-*"))
		p.spooled = max(p.spooled, len(files))
	}
	return n, err
}

// A multipart part of more than a megabyte is written to a temporary file as
// it is parsed, rather than held in memory while the request waits, and a.file
// reads it back whole from there.
func TestMultipartPartsSpoolToDisk(t *testing.T) {
	app := request_app(t, "def action_upload(a):\n    f = a.file(\"upload\")\n    return {\"size\": f[\"size\"], \"read\": len(f[\"data\"])}\n", map[string]AppAction{
		"-/upload": {Function: "action_upload", Public: true},
	})
	spool := t.TempDir()
	t.Setenv("TMPDIR", spool)

	// Over web_multipart_memory, within what an anonymous caller may send.
	content := bytes.Repeat([]byte("x"), web_multipart_memory+48<<10)
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	part, err := form.CreateFormFile("upload", "upload.bin")
	if err != nil {
		t.Fatal(err)
	}
	part.Write(content)
	form.Close()
	length := int64(body.Len())

	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	probe := &spool_probe{reader: &body, dir: spool}
	c.Request = httptest.NewRequest("POST", "/requesttest/-/upload", probe)
	c.Request.ContentLength = length
	c.Request.Header.Set("Content-Type", form.FormDataContentType())
	c.Request.Header.Set("Accept", "application/json")
	web_action(c, app, "-/upload", nil, routing_class)

	var answer struct {
		Size int `json:"size"`
		Read int `json:"read"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil || answer.Read != len(content) || answer.Size != len(content) {
		t.Fatalf("a.file read %d of %d bytes (size %d): %d %.200s", answer.Read, len(content), answer.Size, w.Code, w.Body.String())
	}
	if probe.spooled == 0 {
		t.Errorf("THE POINT: a %d-byte part was held in memory through the parse; want it written to a temporary file", len(content))
	}
}
