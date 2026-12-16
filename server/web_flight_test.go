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
// handler ran. upgrade sends an Upgrade header; accepted has the handler take
// the connection over as a websocket handler does (rate_limit_flight_leave,
// twice, as a handler and its deferred path might), before the count is read.
func flight_request(t *testing.T, address string, upgrade, accepted bool) (int, int) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	during := -1
	engine := gin.New()
	engine.Use(rate_limit_flight_middleware)
	engine.GET("/", func(c *gin.Context) {
		if accepted {
			rate_limit_flight_leave(c)
			rate_limit_flight_leave(c)
		}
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

// flight_held is the count of requests in flight from address.
func flight_held(address string) int {
	rate_limit_flight.lock.Lock()
	defer rate_limit_flight.lock.Unlock()
	return rate_limit_flight.count[address]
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
	if code, _ := flight_request(t, address, false, false); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a request from an address with %d in flight got %d, want 429", rate_limit_flight_maximum, code)
	}
	// An Upgrade header exempts nothing by itself: any request may carry one,
	// and nothing upgrades a POST with a trickling body.
	if code, _ := flight_request(t, address, true, false); code != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a request with an Upgrade header from an address with %d in flight got %d, want 429", rate_limit_flight_maximum, code)
	}

	rate_limit_flight_release(address)
	code, during := flight_request(t, address, false, false)
	if code != http.StatusOK || during != rate_limit_flight_maximum {
		t.Errorf("with a place free a request got %d and counted %d during its handler, want 200 and %d", code, during, rate_limit_flight_maximum)
	}
	if after := flight_held(address); after != rate_limit_flight_maximum-1 {
		t.Errorf("THE POINT: after the request returned the address holds %d in flight, want %d: a finished request was not released", after, rate_limit_flight_maximum-1)
	}
	// An upgrade not taken over is counted to its end like any other.
	if code, during := flight_request(t, address, true, false); code != http.StatusOK || during != rate_limit_flight_maximum || flight_held(address) != rate_limit_flight_maximum-1 {
		t.Errorf("an upgrade nothing took over got %d and counted %d during its handler, %d after; want 200, %d and %d", code, during, flight_held(address), rate_limit_flight_maximum, rate_limit_flight_maximum-1)
	}
	// A websocket is held for its connection's life by design, and is bounded
	// per user: once accepted it gives its place back, once only.
	if code, during := flight_request(t, address, true, true); code != http.StatusOK || during != rate_limit_flight_maximum-1 || flight_held(address) != rate_limit_flight_maximum-1 {
		t.Errorf("an accepted websocket got %d and counted %d once accepted, %d after; want 200, %d and %d", code, during, flight_held(address), rate_limit_flight_maximum-1, rate_limit_flight_maximum-1)
	}

	// Another address is not affected.
	if code, _ := flight_request(t, "192.0.2.8", false, false); code != http.StatusOK {
		t.Errorf("another address got %d, want 200", code)
	}
}

// Every handler that accepts a websocket on a request the in-flight count
// covers gives its place back once accepted: the connection is held for its
// life by design. The 443 bridge (fallback_middleware) runs ahead of the
// count, so it holds none.
func TestFlightWebsocketsLeaveOnceAccepted(t *testing.T) {
	for _, site := range []struct{ file, function, accept string }{
		{"websockets.go", "func websocket_connection(", "ws, err := websocket.Accept(c.Writer, c.Request, accept)\n\tif err != nil {\n\t\treturn\n\t}\n\trate_limit_flight_leave(c)"},
		{"mastodon_streaming.go", "func mastodon_streaming(", "ws, err := websocket.Accept(c.Writer, c.Request, accept)\n\t\tif err != nil {\n\t\t\treturn\n\t\t}\n\t\trate_limit_flight_leave(c)"},
		{"atproto.go", "func atproto_subscribe(", "ws, err := websocket.Accept(c.Writer, c.Request, &websocket.AcceptOptions{InsecureSkipVerify: true})\n\tif err != nil {\n\t\treturn\n\t}\n\trate_limit_flight_leave(c)"},
		{"transports.go", "func xmpp_websocket_serve(", "conn, err := websocket.Accept(c.Writer, c.Request, &websocket.AcceptOptions{Subprotocols: []string{\"xmpp\"}, InsecureSkipVerify: true})\n\tif err != nil {\n\t\treturn\n\t}\n\trate_limit_flight_leave(c)"},
	} {
		source, err := os.ReadFile(site.file)
		if err != nil {
			t.Fatal(err)
		}
		if body := static_function_source(t, string(source), site.function); !strings.Contains(body, site.accept) {
			t.Errorf("THE POINT: %s in %s does not give its in-flight place back once the websocket is accepted", site.function, site.file)
		}
	}
	source, err := os.ReadFile("web.go")
	if err != nil {
		t.Fatal(err)
	}
	setup := string(source)
	if bridge, flight := strings.Index(setup, "r.Use(fallback_middleware)"), strings.Index(setup, "r.Use(rate_limit_flight_middleware)"); bridge < 0 || flight < bridge {
		t.Errorf("the 443 bridge does not run ahead of the in-flight count: bridge@%d flight@%d", bridge, flight)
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

// A multipart body an anonymous caller sends to a public action is held to
// the general ceiling, and so to its deadline: one that keeps arriving a byte
// at a time is refused once the deadline passes, the action not run, where it
// was left the idle bound alone. And the body is read before the app's
// databases are opened, so a body still arriving holds no handle.
func TestActionMultipartKeepsTheDeadline(t *testing.T) {
	load_core_labels()
	idle, deadline := web_body_idle, web_body_deadline
	web_body_idle, web_body_deadline = 5*time.Second, 600*time.Millisecond
	t.Cleanup(func() { web_body_idle, web_body_deadline = idle, deadline })
	app := request_app(t, "def action_write(a):\n    return {\"ran\": True}\n", map[string]AppAction{
		"-/write": {Function: "action_write", Public: true},
	})
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.Use(web_body_limit)
	engine.POST("/requesttest/-/write", func(c *gin.Context) {
		web_action(c, app, "-/write", nil, routing_class)
	})
	server := httptest.NewServer(engine)
	t.Cleanup(server.Close)

	connection, err := net.Dial("tcp", strings.TrimPrefix(server.URL, "http://"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { connection.Close() })
	const length = 60
	fmt.Fprintf(connection, "POST /requesttest/-/write HTTP/1.1\r\nHost: test\r\nAccept: application/json\r\nContent-Type: multipart/form-data; boundary=x\r\nContent-Length: %d\r\n\r\n", length)
	go func() {
		for i := 0; i < length; i++ {
			if _, err := connection.Write([]byte("a")); err != nil {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	connection.SetReadDeadline(time.Now().Add(2500 * time.Millisecond))
	answer, _ := io.ReadAll(io.LimitReader(connection, 4096))
	if !strings.HasPrefix(string(answer), "HTTP/1.1 400") || strings.Contains(string(answer), "ran") {
		t.Errorf("THE POINT: an anonymous multipart body that took 3 s against a 600 ms deadline was answered %.120q within 2.5 s, want 400 with the action not run", answer)
	}

	source, err := os.ReadFile("web.go")
	if err != nil {
		t.Fatal(err)
	}
	body := static_function_source(t, string(source), "func web_action(")
	parsed := strings.Index(body, "c.Request.ParseMultipartForm(web_multipart_memory)")
	opened := strings.Index(body, "user.db = db_app(user, a)")
	if parsed < 0 || opened < parsed {
		t.Errorf("THE POINT: web_action opens the app's databases before the multipart body has arrived: parsed@%d opened@%d", parsed, opened)
	}
	if !strings.Contains(body, "body := web_body_uncapped(c)\n\t\tif maximum > web_body_maximum+web_multipart_framing {\n\t\t\tbody = web_body_original(c)\n\t\t}") {
		t.Error("web_action does not lift the deadline only for a body its quota gives more room")
	}
}

// A file the shell saves for a page is fetched by a link marked _download=1,
// and that request is refused a redirect its action answers, which the top
// window would follow with the user's cookie; the marker is taken out of the
// query the action reads. Without the marker the redirect stands, and a
// marked request the action answers with the file is served.
func TestActionShellDownloadIsRefusedARedirect(t *testing.T) {
	load_core_labels()
	app := request_app(t, "def action_save(a):\n    if a.input(\"to\"):\n        a.redirect(\"/other/-/read?x=1\")\n        return\n    return {\"marker\": a.input(\"_download\")}\n", map[string]AppAction{
		"-/save": {Function: "action_save", Public: true, Read: true},
	})
	gin.SetMode(gin.TestMode)
	get := func(query string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("GET", "/requesttest/-/save?"+query, nil)
		web_action(c, app, "-/save", nil, routing_class)
		c.Writer.WriteHeaderNow()
		return w
	}
	if w := get("to=1"); w.Code != http.StatusFound || w.Header().Get("Location") == "" {
		t.Fatalf("CONTROL: an unmarked request was answered %d, Location %q, want the redirect", w.Code, w.Header().Get("Location"))
	}
	for _, query := range []string{"to=1&_download=1", "_download=1&to=1"} {
		w := get(query)
		if w.Code != http.StatusForbidden || w.Header().Get("Location") != "" || strings.Contains(w.Body.String(), "/other/") {
			t.Errorf("THE POINT: a shell download (%s) answered with a redirect was sent %d, Location %q, body %q; want 403 with neither", query, w.Code, w.Header().Get("Location"), w.Body.String())
		}
	}
	if w := get("_download=1"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"marker":`) || strings.Contains(w.Body.String(), `"1"`) {
		t.Errorf("a shell download answered with its file was sent %d %q, want 200 with the marker gone from the query", w.Code, w.Body.String())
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
