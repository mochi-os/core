// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"go.mau.fi/util/dbutil"
	sl "go.starlark.net/starlark"
	"maunium.net/go/mautrix"
)

// create_linked_test_env is create_delivery_test_env with the sessions tables
// a link ceremony needs, a plain scheme to the test servers, and fresh
// session, server and nonce registries. It stops every session it started and
// restores what it changed.
func create_linked_test_env(t *testing.T) *User {
	t.Helper()
	alice := create_delivery_test_env(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table if not exists sessions (user text not null, code text not null primary key, secret text not null, expires integer not null, created integer not null, accessed integer not null, address text not null default '', agent text not null default '', host text not null default '')")
	sessions.exec("create table if not exists ceremonies (id text primary key, type text not null, user text not null default '', challenge blob not null, data text not null default '', expires integer not null)")
	// A Mastodon or Bluesky account the user has signed in with is a way to
	// sign in (linked_signin), kept where every server keeps its sign-ins.
	db_open("db/users.db").exec("create table if not exists oauth (id integer primary key, user text not null, provider text not null, subject text not null, email text not null default '', verified integer not null default 0, name text not null default '', created integer not null, unique(provider, subject))")
	sessions.exec("create table if not exists verifications (oauth integer primary key, user text not null, last integer not null default 0)")
	// A Mastodon or Bluesky account that signs its user in proves a step-up.
	sessions.exec("create table if not exists reauthentication (id text primary key, user text not null, session text not null default '', methods text not null default '', expires integer not null)")

	saved_scheme, saved_sessions, saved_removing, saved_servers, saved_nonces, saved_inbound := network_scheme, linked_sessions, linked_removing, bluesky_servers, bluesky_nonces, linked_inbound
	network_scheme = "http://"
	linked_sessions = map[string]*linked_session{}
	linked_removing = map[string]bool{}
	bluesky_servers = map[string]*bluesky_server{}
	bluesky_nonces = map[string]bluesky_nonce_entry{}
	t.Cleanup(func() {
		// The sessions end before their databases go with the test, and the
		// devices' work, which reads the sessions and hands the apps what it
		// heard, before what they read is put back.
		linked_test_end()
		// A presence telling still going (presence_tell) hands the app what
		// the rooms heard through linked_inbound, which is put back below.
		presence_pending.Wait()
		// A join notice still being sent records its delivery in the user's
		// own databases, which go with the test.
		network_login_notices.Wait()
		encryption_reset()
		linked_lock.Lock()
		linked_sessions, linked_removing = saved_sessions, saved_removing
		linked_lock.Unlock()
		network_scheme, bluesky_servers, bluesky_nonces, linked_inbound = saved_scheme, saved_servers, saved_nonces, saved_inbound
	})
	return alice
}

// TestNetworkLoginNoticeSettles: the email telling an owner that an identity
// joined their account is sent on a goroutine of its own, which is counted
// (network_login_notices), and the linked test environment waits for it
// before the user's databases, where its delivery is recorded, go with the
// test.
func TestNetworkLoginNoticeSettles(t *testing.T) {
	// A mail server that takes the connection and never greets holds the
	// notice in its send until the test lets it go.
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	reached := make(chan struct{}, 1)
	let := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(let) }) }
	go func() {
		connection, err := listener.Accept()
		if err != nil {
			return
		}
		reached <- struct{}{}
		<-let
		connection.Close()
	}()
	host, port, enabled := email_host, email_port, email_tls
	email_host, email_port, email_tls = "127.0.0.1", listener.Addr().(*net.TCPAddr).Port, false
	t.Cleanup(func() {
		release()
		email_host, email_port, email_tls = host, port, enabled
		listener.Close()
	})
	released := make(chan struct{})
	var settled chan struct{}
	passed := t.Run("environment", func(t *testing.T) {
		alice := network_login_env(t)
		// Registered after the environment's, so it runs before the
		// environment waits for the notice: a test that fails lets the held
		// send go, or that wait would never end.
		t.Cleanup(func() {
			if t.Failed() {
				release()
			}
		})
		owner := *alice
		owner.Username = "alice@mochi-notice.net"
		network_login_notice(&owner, &network_login_pending{Kind: "bluesky", Subject: "did:plc:settles", Profile: linked_profile{ID: "did:plc:settles", Address: "settles.example", Name: "Settles"}})
		select {
		case <-reached:
		case <-time.After(10 * time.Second):
			t.Fatal("CONTROL: the notice never reached the mail server")
		}
		settled = make(chan struct{})
		go func() {
			network_login_notices.Wait()
			close(settled)
		}()
		select {
		case <-settled:
			t.Error("THE POINT: the wait for join notices ended while one was still being sent")
		case <-time.After(300 * time.Millisecond):
		}
		// The send is let go only after the test's body has ended, so the
		// environment's cleanup is what waits for it.
		go func() {
			time.Sleep(300 * time.Millisecond)
			close(released)
			release()
		}()
	})
	if passed {
		select {
		case <-released:
		default:
			t.Error("THE POINT: the linked test environment's cleanup ended while a join notice was still being sent")
		}
	}
	// The goroutine waiting on the count ends before the test does, so a
	// later test's notice never meets a wait still returning.
	if settled != nil {
		select {
		case <-settled:
		case <-time.After(30 * time.Second):
			t.Error("the wait for join notices did not end once the notice's send had failed")
		}
	}
}

// linked_test_end ends the linked sessions running and waits for them, so
// nothing they read is put back while they still run.
func linked_test_end() {
	// A replaced credential still being ended reads the user's databases.
	linked_endings.Wait()
	linked_lock.Lock()
	var running []*linked_session
	for _, s := range linked_sessions {
		running = append(running, s)
	}
	linked_sessions = map[string]*linked_session{}
	linked_lock.Unlock()
	linked_end(running, 5*time.Second)
}

// linked_test_set sets *variable to value for the rest of the test, and puts
// it back once the test's linked sessions have ended: a deferred restore runs
// before create_linked_test_env's cleanup ends them, while they still read it.
func linked_test_set[T any](t *testing.T, variable *T, value T) {
	saved := *variable
	*variable = value
	t.Cleanup(func() {
		linked_test_end()
		*variable = saved
	})
}

// linked_halted ends an account's session and waits for it to end, with all
// it started, so nothing it writes is left running as the test's databases
// go: a session stopped is no longer one the test's end waits for.
func linked_halted(t *testing.T, uid string, id string) {
	t.Helper()
	if !linked_halt(uid, id) {
		t.Fatalf("the session of account %s did not end", id)
	}
}

// encryption_reset waits for the devices' work under way and forgets the
// devices held, whose databases go with the test.
func encryption_reset() {
	encryption_settle()
	encryption_lock.Lock()
	for _, d := range encryption_matrices {
		d.end()
	}
	encryption_matrices = map[string]*encryption_matrix{}
	encryption_stores = map[string]*dbutil.Database{}
	encryption_failures = map[string]encryption_failure{}
	encryption_retrying = map[string]bool{}
	encryption_openings = map[string]context.CancelFunc{}
	encryption_forgotten = map[string]bool{}
	encryption_lock.Unlock()
	omemo_lock.Lock()
	omemo_devices = map[string]*omemo_device{}
	omemo_lock.Unlock()
	omemo_occupants_lock.Lock()
	omemo_occupants = map[string]map[string]string{}
	omemo_occupants_lock.Unlock()
}

// encryption_settle waits, for up to five seconds, for the devices' work
// under way.
func encryption_settle() {
	done := make(chan struct{})
	go func() {
		encryption_running.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}

// linked_thread is a thread of an external app granted the account
// permissions, with a request context for a ceremony to begin in.
func linked_thread(alice *User) *sl.Thread {
	return linked_thread_at(alice, "https://example.com/settings/-/networks/link")
}

// linked_thread_plain is linked_thread for a request that came over plain
// HTTP, where a Bluesky account links by app password.
func linked_thread_plain(alice *User) *sl.Thread {
	return linked_thread_at(alice, "http://example.com/settings/-/networks/link")
}

// linked_thread_at is linked_thread for a request to the address given: one
// over HTTPS by a domain the server serves offers Bluesky linking by OAuth.
func linked_thread_at(alice *User, address string) *sl.Thread {
	app := create_external_app("app1")
	for _, permission := range []string{"accounts/read", "accounts/write", "account:*"} {
		permission_grant(alice, app.id, permission)
	}
	thread := create_test_thread(alice, app)
	thread.SetLocal("context", context.Background())
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", address, nil)
	thread.SetLocal("action", &Action{web: c})
	return thread
}

// linked_kwargs builds Starlark keyword arguments from pairs.
func linked_kwargs(pairs ...string) []sl.Tuple {
	var kwargs []sl.Tuple
	for i := 0; i+1 < len(pairs); i += 2 {
		kwargs = append(kwargs, sl.Tuple{sl.String(pairs[i]), sl.String(pairs[i+1])})
	}
	return kwargs
}

// decoded answers a function that decodes a Starlark answer into a map,
// failing the test on an error: decoded(t)(api_account_get(...)).
func decoded(t *testing.T) func(sl.Value, error) map[string]any {
	return func(value sl.Value, err error) map[string]any {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		result, _ := sl_decode(value).(map[string]any)
		if result == nil {
			t.Fatalf("answer %v is not a dict", value)
		}
		return result
	}
}

// An inbound_log records what linked_inbound was handed.
type inbound_log struct {
	lock   sync.Mutex
	events []map[string]any
}

func (log *inbound_log) install(t *testing.T) {
	t.Helper()
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		log.lock.Lock()
		for _, event := range events {
			event["account"] = account
			event["network"] = network
			log.events = append(log.events, event)
		}
		log.lock.Unlock()
		return true
	}
}

// find answers the first event of a kind matching the condition, waiting for
// it.
func (log *inbound_log) find(t *testing.T, kind string, condition func(map[string]any) bool) map[string]any {
	t.Helper()
	var found map[string]any
	wait(t, "a "+kind+" event", func() bool {
		log.lock.Lock()
		defer log.lock.Unlock()
		for _, event := range log.events {
			if event["kind"] == kind && (condition == nil || condition(event)) {
				found = event
				return true
			}
		}
		return false
	})
	return found
}

// wait polls until the condition holds or three seconds pass.
func wait(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("waited in vain for %s", what)
}

// json_body decodes a request body.
func json_body(r *http.Request) map[string]any {
	var body map[string]any
	data, _ := io.ReadAll(r.Body)
	json.Unmarshal(data, &body)
	return body
}

// answer writes a JSON answer.
func answer(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(value)
}

// TestLinkedProviders: the network providers are offered with how an existing
// account is linked; Bluesky links by OAuth asked over HTTPS by a domain the
// server serves, which publishes the client document, and by app password
// otherwise; and a hosted account is listed under the network, a linked one
// under its social or chat capability.
func TestLinkedProviders(t *testing.T) {
	alice := create_linked_test_env(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)

	providers := func() map[string]map[string]any {
		value, err := api_account_providers(thread, fn, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]map[string]any{}
		for _, item := range sl_decode(value).([]any) {
			p := item.(map[string]any)
			out[p["type"].(string)] = p
		}
		return out
	}
	listed := providers()
	mastodon, _ := listed["mastodon"]["link"].(map[string]any)
	if mastodon == nil || mastodon["flow"] != "oauth" || listed["mastodon"]["flow"] != "link" {
		t.Errorf("mastodon = %v", listed["mastodon"])
	}
	lemmy, _ := listed["lemmy"]["link"].(map[string]any)
	if lemmy == nil || lemmy["flow"] != "form" || len(lemmy["fields"].([]any)) != 4 {
		t.Errorf("lemmy = %v", listed["lemmy"])
	}
	if fields := lemmy["fields"].([]any); fields[0].(map[string]any)["name"] != "server" || fields[0].(map[string]any)["label"] == "" {
		t.Errorf("lemmy field = %v", fields[0])
	}
	bluesky, _ := listed["bluesky"]["link"].(map[string]any)
	if bluesky == nil || bluesky["flow"] != "oauth" || listed["bluesky"]["flow"] != "handle" {
		t.Errorf("THE POINT: bluesky asked over HTTPS by a served domain = %v", listed["bluesky"])
	}
	for _, kind := range []string{"matrix", "xmpp"} {
		link, _ := listed[kind]["link"].(map[string]any)
		if link == nil || link["flow"] != "form" {
			t.Errorf("%s = %v", kind, listed[kind])
		}
	}
	if _, listed := listed["fediverse"]["link"]; listed {
		t.Error("a hosted fediverse account offers a link")
	}

	// Asked over plain HTTP, and by a host the server does not serve, there
	// is no client document for the remote server to fetch.
	for _, address := range []string{"http://example.com/settings/-/networks/link", "https://elsewhere.example/settings/-/networks/link"} {
		thread.Local("action").(*Action).web.Request = httptest.NewRequest("POST", address, nil)
		bluesky, _ = providers()["bluesky"]["link"].(map[string]any)
		if bluesky == nil || bluesky["flow"] != "form" || len(bluesky["fields"].([]any)) != 2 {
			t.Errorf("THE POINT: bluesky asked at %s = %v, want the app-password form", address, bluesky)
		}
	}
	thread.Local("action").(*Action).web.Request = httptest.NewRequest("POST", "https://example.com/settings/-/networks/link", nil)

	hosted := map[string]any{"type": "bluesky", "data": `{"hosted":true}`}
	linked := map[string]any{"type": "bluesky", "data": `{"did":"did:plc:x"}`}
	if got := account_capabilities(hosted); len(got) != 1 || got[0] != "network" {
		t.Errorf("hosted capabilities = %v", got)
	}
	if got := account_capabilities(linked); len(got) != 1 || got[0] != "social" {
		t.Errorf("linked capabilities = %v", got)
	}
	if got := account_capabilities(map[string]any{"type": "email"}); len(got) != 1 || got[0] != "notify" {
		t.Errorf("email capabilities = %v", got)
	}
}

// A lemmy_fake is a Lemmy server on its 0.19 interface.
type lemmy_fake struct {
	server  *httptest.Server
	lock    sync.Mutex
	posts   []map[string]any
	revoked bool
	uploads int
	refusal int           // the status the image store answers instead of the file
	stall   time.Duration // how long the image store waits before answering
	outage  int           // the status every route answers with a proxy's error page, as a server behind a down gateway does
	logouts []string      // the token each logout was made with
	hold    chan struct{} // while set, a logout waits for it to close
}

// outage_page is a gateway's own error page, as Bluesky's index answered
// through its proxy on wasabi.
const outage_page = "<!doctype html>\n<html lang=\"en-us\">\n\t<head>\n\t\t<meta charset=\"utf-8\">\n\t\t<title>Service Unavailable | Path</title>\n\t</head>\n\t<body><h1>Service Unavailable</h1></body>\n</html>\n"

// answer_outage answers a set outage with its page, and reports whether it did.
func answer_outage(w http.ResponseWriter, lock *sync.Mutex, outage *int) bool {
	lock.Lock()
	status := *outage
	lock.Unlock()
	if status == 0 {
		return false
	}
	w.Header().Set("Content-Type", "text/html")
	w.WriteHeader(status)
	io.WriteString(w, outage_page)
	return true
}

func create_lemmy_fake(t *testing.T) *lemmy_fake {
	t.Helper()
	f := &lemmy_fake{}
	authorized := func(r *http.Request) bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		return !f.revoked && r.Header.Get("Authorization") == "Bearer tok1"
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /api/v3/user/login", func(w http.ResponseWriter, r *http.Request) {
		body := json_body(r)
		if body["username_or_email"] == "alice" && body["password"] == "secret" && (body["totp_2fa_token"] == nil || body["totp_2fa_token"] == "123456") {
			answer(w, 200, map[string]any{"jwt": "tok1"})
			return
		}
		answer(w, 400, map[string]any{"error": "incorrect_login"})
	})
	// Lemmy 0.19 invalidates the token the logout is made with, from the
	// Authorization header or else the cookie, and answers success.
	mux.HandleFunc("POST /api/v3/user/logout", func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		hold := f.hold
		f.lock.Unlock()
		if hold != nil {
			<-hold
		}
		f.lock.Lock()
		f.logouts = append(f.logouts, strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "))
		f.lock.Unlock()
		answer(w, 200, map[string]any{"success": true})
	})
	mux.HandleFunc("GET /api/v3/site", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			answer(w, 401, map[string]any{"error": "not_logged_in"})
			return
		}
		answer(w, 200, map[string]any{"my_user": map[string]any{"local_user_view": map[string]any{"person": map[string]any{
			"id": 7, "name": "alice", "display_name": "Alice", "actor_id": f.server.URL + "/u/alice", "avatar": f.server.URL + "/a.png",
		}}}})
	})
	mux.HandleFunc("/api/v3/post", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			answer(w, 401, map[string]any{"error": "not_logged_in"})
			return
		}
		body := json_body(r)
		f.lock.Lock()
		defer f.lock.Unlock()
		switch r.Method {
		case "POST":
			f.posts = append(f.posts, body)
			answer(w, 200, map[string]any{"post_view": map[string]any{"post": map[string]any{"id": 42, "name": body["name"], "ap_id": f.server.URL + "/post/42"}}})
		case "PUT":
			answer(w, 200, map[string]any{"post_view": map[string]any{"post": map[string]any{"id": body["post_id"], "name": body["name"], "ap_id": f.server.URL + "/post/42"}}})
		}
	})
	mux.HandleFunc("POST /api/v3/post/delete", func(w http.ResponseWriter, r *http.Request) {
		body := json_body(r)
		if body["deleted"] != true {
			answer(w, 400, map[string]any{"error": "not deleted"})
			return
		}
		answer(w, 200, map[string]any{"post_view": map[string]any{"post": map[string]any{"id": body["post_id"], "deleted": true}}})
	})
	mux.HandleFunc("GET /api/v3/post/list", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(r) {
			answer(w, 401, map[string]any{"error": "not_logged_in"})
			return
		}
		q := r.URL.Query()
		if q.Get("type_") != "Subscribed" || q.Get("limit") != "40" {
			answer(w, 400, map[string]any{"error": "bad query " + r.URL.RawQuery})
			return
		}
		if q.Get("page_cursor") == "" {
			answer(w, 200, map[string]any{"posts": []any{map[string]any{"post": map[string]any{"id": 1}}, map[string]any{"post": map[string]any{"id": 2}}}, "next_page": "P2"})
			return
		}
		answer(w, 200, map[string]any{"posts": []any{}})
	})
	mux.HandleFunc("GET /api/v3/user", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("person_id") != "7" {
			answer(w, 400, map[string]any{"error": "bad person"})
			return
		}
		if r.URL.Query().Get("page") == "1" {
			answer(w, 200, map[string]any{"posts": []any{map[string]any{"post": map[string]any{"id": 42}}}, "comments": []any{map[string]any{"comment": map[string]any{"id": 9}}}})
			return
		}
		answer(w, 200, map[string]any{"posts": []any{}, "comments": []any{}})
	})
	mux.HandleFunc("GET /api/v3/user/replies", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"replies": []any{map[string]any{"comment_reply": map[string]any{"id": 1}}}})
	})
	mux.HandleFunc("GET /api/v3/user/mention", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"mentions": []any{map[string]any{"person_mention": map[string]any{"id": 2}}}})
	})
	mux.HandleFunc("GET /api/v3/community/list", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"communities": []any{map[string]any{"community": map[string]any{"id": 5, "name": r.URL.Query().Get("sort")}}}})
	})
	mux.HandleFunc("POST /pictrs/image", func(w http.ResponseWriter, r *http.Request) {
		cookie, _ := r.Cookie("jwt")
		if cookie == nil || cookie.Value != "tok1" || !strings.HasPrefix(r.Header.Get("Content-Type"), "multipart/form-data") {
			answer(w, 401, map[string]any{"error": "no cookie"})
			return
		}
		f.lock.Lock()
		refusal, stall := f.refusal, f.stall
		f.lock.Unlock()
		time.Sleep(stall)
		if refusal != 0 {
			answer(w, refusal, map[string]any{"error": "too_large"})
			return
		}
		r.ParseMultipartForm(1 << 20)
		file, header, err := r.FormFile("images[]")
		if err != nil {
			answer(w, 400, map[string]any{"error": err.Error()})
			return
		}
		content, _ := io.ReadAll(file)
		if header.Filename != "cat.png" || string(content) != "PNG" {
			answer(w, 400, map[string]any{"error": "bad file"})
			return
		}
		f.lock.Lock()
		f.uploads++
		f.lock.Unlock()
		answer(w, 201, map[string]any{"files": []any{map[string]any{"file": "abc.png", "delete_token": "d"}}})
	})
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !answer_outage(w, &f.lock, &f.outage) {
			mux.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

// fake_host is the host of a test server.
func fake_host(server *httptest.Server) string {
	u, _ := url.Parse(server.URL)
	return u.Host
}

// TestLinkedLemmy: a Lemmy account links by a form, the token is kept and the
// password is not; the account's functions post once per key, edit, delete,
// read the subscribed posts, the account's own, replies and mentions, upload an
// image with the cookie the image store wants, and send the app's own
// requests; a wrong password and a blocked server are refused; the test
// reports a sign-in the server stopped accepting.
// TestLemmyAddress pins where an app's path on a linked Lemmy server goes:
// under the 0.19 interface, or under /api/ for one of Lemmy 1.0's own routes.
func TestLemmyAddress(t *testing.T) {
	l := &linked{kind: "lemmy", data: map[string]any{"server": "lemmy.example"}}
	if got := lemmy_api(l, "user/export_settings", nil); got != "https://lemmy.example/api/v3/user/export_settings" {
		t.Errorf("0.19 path = %s", got)
	}
	if got := lemmy_api(l, "v4/account/settings/export", map[string]string{"page": "1"}); got != "https://lemmy.example/api/v4/account/settings/export?page=1" {
		t.Errorf("1.0 path = %s", got)
	}
}

// TestLinkedMultipartEscapesTheFileName: the part's header was written by
// hand with only double quotes removed from the file name, a name people
// attach and others send, so a line break added header lines or ended the
// headers early and a trailing backslash escaped the closing quote. It is
// written as mime/multipart writes one, reduced to its last element.
func TestLinkedMultipartEscapesTheFileName(t *testing.T) {
	alice := create_linked_test_env(t)
	type received struct{ name, kind, body string }
	var parts []received
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reader, err := r.MultipartReader()
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for {
			part, err := reader.NextPart()
			if err != nil {
				break
			}
			body, _ := io.ReadAll(part)
			parts = append(parts, received{part.FileName(), part.Header.Get("Content-Type"), string(body)})
		}
		w.Write([]byte("{}"))
	}))
	defer server.Close()
	l := &linked{user: alice, id: "l-multipart", kind: "lemmy", data: map[string]any{"server": "lemmy.example"}}
	for _, name := range []string{
		"cat\r\nContent-Type: text/html\r\n\r\nsmuggled.png",
		`cat\`,
		`folder/sub/cat "quoted".png`,
	} {
		parts = nil
		if _, _, err := l.multipart(context.Background(), server.URL+"/pictrs/image", "images[]", name, "image/png", []byte("PNG"), nil, nil); err != nil {
			t.Fatalf("%q: %v", name, err)
		}
		if len(parts) != 1 || parts[0].kind != "image/png" || parts[0].body != "PNG" {
			t.Errorf("THE POINT: the name %q changed the part the server read: %+v", name, parts)
			continue
		}
		if strings.ContainsAny(parts[0].name, "\r\n/\\") {
			t.Errorf("the server read the file name %q from %q", parts[0].name, name)
		}
	}
}

// TestLinkedUploadFailure: an upload through a linked account that fails
// answers why, for the app to tell the user rather than go on without the
// file: the status a server refused it with, or that it did not answer within
// the upload's own deadline, which is longer than an ordinary request's.
func TestLinkedUploadFailure(t *testing.T) {
	load_core_labels()
	alice := create_linked_test_env(t)
	fake := create_lemmy_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret", "code", "123456")))
	id, _ := account["id"].(string)
	upload := func() map[string]any {
		return decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String(id), sl.Bytes("PNG"), sl.String("image/png")}, linked_kwargs("name", "cat.png")))
	}
	failure := func(result map[string]any) map[string]any {
		failed, _ := result["error"].(map[string]any)
		return failed
	}

	fake.lock.Lock()
	fake.refusal = 413
	fake.lock.Unlock()
	if failed := failure(upload()); failed == nil || failed["reason"] != "status" || fmt.Sprint(failed["status"]) != "413" || failed["server"] != host {
		t.Errorf("THE POINT: a refused upload answered %v", failed)
	} else if failed["message"] != host+" answered with error 413." {
		t.Errorf("THE POINT: a refused upload says %q", failed["message"])
	}

	saved := linked_upload_timeout
	t.Cleanup(func() { linked_upload_timeout = saved })
	fake.lock.Lock()
	fake.refusal, fake.stall = 0, 300*time.Millisecond
	fake.lock.Unlock()
	linked_upload_timeout = 50 * time.Millisecond
	if failed := failure(upload()); failed == nil || failed["reason"] != "timeout" || failed["server"] != host {
		t.Errorf("THE POINT: an upload past its deadline answered %v", failed)
	} else if failed["message"] != host+" did not answer in time." {
		t.Errorf("THE POINT: an upload past its deadline says %q", failed["message"])
	}
	// Within the deadline the same slow store takes the file.
	linked_upload_timeout = 5 * time.Second
	if result := upload(); result["id"] != "abc.png" || result["error"] != nil {
		t.Errorf("an upload within its deadline = %v", result)
	}
	if linked_upload_timeout = saved; linked_upload_timeout <= network_timeout {
		t.Errorf("THE POINT: an upload's deadline %v is no longer than an ordinary request's %v", linked_upload_timeout, network_timeout)
	}
}

func TestLinkedLemmy(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_lemmy_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)

	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "wrong")); !refused(err, "errors.link_failed", "did not accept") {
		t.Errorf("wrong password: %v", err)
	}
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice")); err == nil || !strings.Contains(err.Error(), "required") {
		t.Errorf("missing password: %v", err)
	}
	block_add(db_user(alice, "user"), "127.0.0.1")
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret")); !refused(err, "errors.link_failed", "blocked") {
		t.Errorf("blocked server: %v", err)
	}
	block_remove(db_user(alice, "user"), "127.0.0.1")

	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret", "code", "123456")))
	id, _ := account["id"].(string)
	if id == "" || account["type"] != "lemmy" || account["identifier"] != "@alice@"+host || account["label"] != "Alice" || account["hosted"] != false || account["server"] != host || account["url"] != fake.server.URL+"/u/alice" {
		t.Fatalf("linked account = %v", account)
	}
	if granted, _ := account["granted"].([]any); len(granted) != 1 || granted[0] != "social" {
		t.Errorf("granted = %v", account["granted"])
	}
	l := linked_get(alice, id)
	if l == nil || l.get("token") != "tok1" || l.get("password") != "" || l.get("person") != "7" {
		t.Fatalf("stored data = %v", l)
	}
	if listed := decoded(t)(api_account_get(thread, fn, sl.Tuple{sl.String(id)}, nil)); listed["hosted"] != false || listed["token"] != nil {
		t.Errorf("get = %v", listed)
	}

	// Linking again renews the row rather than making a second one.
	again := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret")))
	if again["id"] != id {
		t.Errorf("a second link made %v, want %s", again["id"], id)
	}

	object := object_dict("kind", "post", "name", "Hello")
	created := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object}, linked_kwargs("key", "k1")))
	if created["id"] != "post/42" || created["url"] != fake.server.URL+"/post/42" {
		t.Errorf("create = %v", created)
	}
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object}, linked_kwargs("key", "k1")))
	fake.lock.Lock()
	posts := len(fake.posts)
	fake.lock.Unlock()
	if posts != 1 {
		t.Errorf("%d posts made for one key, want 1", posts)
	}
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object}, linked_kwargs("key", "k2")))
	fake.lock.Lock()
	posts = len(fake.posts)
	fake.lock.Unlock()
	if posts != 2 {
		t.Errorf("%d posts made for two keys, want 2", posts)
	}
	updated := decoded(t)(api_account_object_update(thread, fn, sl.Tuple{sl.String(id), sl.String("post/42"), object_dict("name", "Edited")}, nil))
	if data, _ := updated["data"].(map[string]any); updated["id"] != "post/42" || data["post"].(map[string]any)["name"] != "Edited" {
		t.Errorf("update = %v", updated)
	}
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String(id), sl.String("post/42")}, nil); err != nil {
		t.Errorf("delete: %v", err)
	}
	if value, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String(id), sl.String("nonsense")}, nil); err != nil || value != sl.None {
		t.Errorf("delete of a malformed id succeeded: %v, %v", value, err)
	}

	timeline := decoded(t)(api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if items, _ := timeline["items"].([]any); len(items) != 2 || timeline["cursor"] != "P2" {
		t.Errorf("timeline = %v", timeline)
	}
	more := decoded(t)(api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, linked_kwargs("cursor", "P2")))
	if items, _ := more["items"].([]any); len(items) != 0 || more["cursor"] != "" {
		t.Errorf("timeline end = %v", more)
	}
	own := decoded(t)(api_account_posts(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if items, _ := own["items"].([]any); len(items) != 2 || own["cursor"] != "2" {
		t.Errorf("posts = %v", own)
	}
	notifications := decoded(t)(api_account_notifications(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if items, _ := notifications["items"].([]any); len(items) != 2 || items[0].(map[string]any)["kind"] != "reply" || items[1].(map[string]any)["kind"] != "mention" {
		t.Errorf("notifications = %v", notifications)
	}
	upload := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String(id), sl.Bytes("PNG"), sl.String("image/png")}, linked_kwargs("name", "cat.png")))
	if upload["id"] != "abc.png" || upload["url"] != fake.server.URL+"/pictrs/image/abc.png" {
		t.Errorf("upload = %v", upload)
	}
	query := sl.NewDict(1)
	query.SetKey(sl.String("sort"), sl.String("Hot"))
	requested := decoded(t)(api_account_request(thread, fn, sl.Tuple{sl.String(id), sl.String("get"), sl.String("community/list")}, []sl.Tuple{{sl.String("query"), query}}))
	if data, _ := requested["data"].(map[string]any); requested["status"] != int64(200) && requested["status"] != 200 || data == nil || data["communities"].([]any)[0].(map[string]any)["community"].(map[string]any)["name"] != "Hot" {
		t.Errorf("request = %v", requested)
	}

	tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if tested["success"] != true {
		t.Errorf("test = %v", tested)
	}
	fake.lock.Lock()
	fake.revoked = true
	fake.lock.Unlock()
	tested = decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if message, _ := tested["message"].(string); tested["success"] != false || !strings.Contains(strings.ToLower(message), "authentication") {
		t.Errorf("test after revocation = %v", tested)
	}
	if value, err := api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.None {
		t.Errorf("timeline after revocation = %v, %v; want None", value, err)
	}
}

// TestLemmySignInEnded: a Lemmy account's token was left signed in on its
// server when the account was unlinked or linked again. It is logged out
// there, the one a second link replaces and an unlinked account's alike; a
// link that brings the token the account already has logs out nothing.
func TestLemmySignInEnded(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_lemmy_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	logouts := func() string {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return strings.Join(fake.logouts, ", ")
	}

	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret")))
	id, _ := account["id"].(string)
	l := linked_get(alice, id)
	if l == nil || l.get("token") != "tok1" {
		t.Fatalf("CONTROL: the link stored %+v", l)
	}

	// The server answers a second sign-in with the token it already gave.
	if again := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret"))); again["id"] != id {
		t.Fatalf("CONTROL: linking again made account %v, want %s", again["id"], id)
	}
	linked_endings.Wait()
	if out := logouts(); out != "" {
		t.Errorf("THE POINT (same token): logged out %q, want nothing: the link brought the token the account already had", out)
	}

	// Linked again with another token.
	profile := &linked_profile{ID: l.get("id"), Address: l.identifier, Name: l.label, URL: l.get("url"), Avatar: l.get("avatar"), Server: l.get("server")}
	if row := linked_store(alice, "lemmy", profile, map[string]any{"token": "tok2", "person": "7"}); row_string(row, "id") != id {
		t.Fatalf("CONTROL: the new token was stored in account %q, want %q", row_string(row, "id"), id)
	}
	linked_endings.Wait()
	if out := logouts(); out != "tok1" {
		t.Errorf("THE POINT (replaced): logged out %q, want the replaced token once", out)
	}

	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v, %v", value, err)
	}
	if out := logouts(); out != "tok1, tok2" {
		t.Errorf("THE POINT (unlinked): logged out %q, want the unlinked account's token too", out)
	}
}

// TestLinkedSupersedeWaitsOnNothing: a second link of an account waited up
// to ten seconds on the old credential's server, ending the credential the
// link replaced, before the sign-in went on. The link is stored and answered
// at once, and the old credential is ended meanwhile, the one the account
// held and never the new.
func TestLinkedSupersedeWaitsOnNothing(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_lemmy_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret")))
	id, _ := account["id"].(string)
	l := linked_get(alice, id)
	if l == nil || l.get("token") != "tok1" {
		t.Fatalf("CONTROL: the link stored %+v", l)
	}

	// The old server holds every logout until the test lets it go.
	hold := make(chan struct{})
	var release sync.Once
	let := func() { release.Do(func() { close(hold) }) }
	fake.lock.Lock()
	fake.hold = hold
	fake.lock.Unlock()
	t.Cleanup(let)

	profile := &linked_profile{ID: l.get("id"), Address: l.identifier, Name: l.label, URL: l.get("url"), Avatar: l.get("avatar"), Server: l.get("server")}
	stored := make(chan map[string]any, 1)
	go func() {
		stored <- linked_store(alice, "lemmy", profile, map[string]any{"token": "tok2", "person": "7"})
	}()
	select {
	case row := <-stored:
		if row_string(row, "id") != id || account_data(row)["token"] != "tok2" {
			t.Errorf("CONTROL: the link stored %v", row)
		}
	case <-time.After(3 * time.Second):
		t.Error("THE POINT (waits on nothing): the link waited on the old credential's server")
		let()
		<-stored
	}

	let()
	linked_endings.Wait()
	fake.lock.Lock()
	logouts := strings.Join(fake.logouts, ", ")
	fake.lock.Unlock()
	if logouts != "tok1" {
		t.Errorf("THE POINT (ended): logged out %q, want the replaced token once, and never the new", logouts)
	}
	if held := linked_get(alice, id); held == nil || held.get("token") != "tok2" {
		t.Errorf("CONTROL: the account holds %+v after the ending, want the new token", held)
	}
}

// TestLinkedEndingFailureNoted: a replaced or unlinked credential its server
// would not end was left standing with nothing said. Each failure is noted
// for the operator, naming the network and what went wrong, never the
// credential or the registration's secret.
func TestLinkedEndingFailureNoted(t *testing.T) {
	alice := create_linked_test_env(t)
	log_tables_reset(t)
	// Every server refuses, but for the Bluesky hosting server's naming of
	// its authorization server, itself.
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/.well-known/oauth-protected-resource" {
			answer(w, 200, map[string]any{"resource": server.URL, "authorization_servers": []string{server.URL}})
			return
		}
		answer(w, 400, map[string]any{"error": "refused-by-test"})
	}))
	t.Cleanup(server.Close)
	host := fake_host(server)
	db_open("db/networks.db").exec("insert into clients (host, network, redirect, id, secret, created, used) values (?, 'mastodon', 'http://test.example/_/auth/oauth/mastodon/callback', 'cid-noted', 'sec-noted', ?, ?)", host, now(), now())
	_, private, err := key_generate(key_p256)
	if err != nil {
		t.Fatal(err)
	}
	// The authorization server names a revocation endpoint that refuses.
	bluesky_lock.Lock()
	bluesky_servers[server.URL] = &bluesky_server{Issuer: server.URL, Token: server.URL + "/token", Revoke: server.URL + "/revoke", expires: time.Now().Add(time.Hour)}
	bluesky_lock.Unlock()
	captured := log_captured(t)

	mastodon_revoke(context.Background(), alice, host, "cid-noted", "secret-mastodon-token")
	bluesky_forget(context.Background(), &linked{user: alice, kind: "bluesky", data: map[string]any{"pds": server.URL, "server": host, "refresh": "secret-bluesky-refresh"}})
	bluesky_forget(context.Background(), &linked{user: alice, kind: "bluesky", data: map[string]any{"oauth": true, "pds": server.URL, "server": host, "token": "secret-oauth-access", "refresh": "secret-oauth-refresh", "key": private, "client": "https://example.com/oauth/client-metadata.json", "issuer": server.URL}})
	lemmy_logout(context.Background(), &linked{user: alice, kind: "lemmy", data: map[string]any{"server": host, "token": "secret-lemmy-token"}})

	lines := captured.copied()
	for _, want := range []string{"Mastodon token for user " + alice.UID + " on " + host + " not revoked", "Bluesky session for user " + alice.UID + " on " + server.URL + " not deleted", "Bluesky session for user " + alice.UID + " on " + server.URL + " not revoked", "Lemmy sign-in for user " + alice.UID + " on " + host + " not ended"} {
		found := 0
		for _, line := range lines {
			if strings.Contains(line, want) && strings.Contains(line, "400") {
				found++
			}
		}
		// The OAuth session's refresh token and its access token are each
		// refused, and each noted.
		expected := 1
		if strings.HasSuffix(want, "not revoked") && strings.HasPrefix(want, "Bluesky") {
			expected = 2
		}
		if found != expected {
			t.Errorf("THE POINT (noted): %d lines %q naming the refusal, want %d, in %q", found, want, expected, lines)
		}
	}
	for _, line := range lines {
		for _, secret := range []string{"secret-", "sec-noted"} {
			if strings.Contains(line, secret) {
				t.Errorf("THE POINT (no secret): a line names a credential or the registration's secret: %q", line)
			}
		}
	}
}

// TestLinkedOutage: a linked account's server that answers with a gateway's
// error page gives no timeline, posts or notifications, and each answers None
// rather than ending the caller, so a scheduled poll of many accounts goes on
// past it; once the server is back the pages return. The error names the
// status, not the page's markup.
func TestLinkedOutage(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_lemmy_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret")))
	id, _ := account["id"].(string)
	reads := map[string]func(*sl.Thread, *sl.Builtin, sl.Tuple, []sl.Tuple) (sl.Value, error){
		"timeline":      api_account_timeline,
		"posts":         api_account_posts,
		"notifications": api_account_notifications,
	}

	fake.lock.Lock()
	fake.outage = http.StatusGatewayTimeout
	fake.lock.Unlock()
	for name, read := range reads {
		if value, err := read(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.None {
			t.Errorf("THE POINT: %s during an outage = %v, %v; want None", name, value, err)
		}
	}

	fake.lock.Lock()
	fake.outage = 0
	fake.lock.Unlock()
	for name, read := range reads {
		if page := decoded(t)(read(thread, fn, sl.Tuple{sl.String(id)}, nil)); len(page["items"].([]any)) == 0 {
			t.Errorf("%s after the outage = %v", name, page)
		}
	}
}

// TestLinkedFailureMessage: a refusal names what the server said, from its
// JSON where it gives some, its text where it does not, and the status's name
// in place of a page of markup or of nothing at all.
func TestLinkedFailureMessage(t *testing.T) {
	for _, c := range []struct {
		status int
		body   string
		want   string
	}{
		{504, outage_page, "the server answered 504: Gateway Timeout"},
		{502, "  <html><body>Bad gateway</body></html>", "the server answered 502: Bad Gateway"},
		{404, "\n", "the server answered 404: Not Found"},
		{429, "Too many requests, slow down", "the server answered 429: Too many requests, slow down"},
		{400, `{"error":"incorrect_login"}`, "the server answered 400: incorrect_login"},
		{401, `{"error":"invalid_token","error_description":"The token expired"}`, "the server answered 401: The token expired"},
	} {
		if got := linked_failure(c.status, []byte(c.body)).Error(); got != c.want {
			t.Errorf("THE POINT: %d %q reads %q, want %q", c.status, c.body, got, c.want)
		}
	}
}

// TestLinkedGuards: the linked functions refuse a hosted account, a missing
// permission, a bad method or path, and a chat message with no room; follow
// stays hosted-only.
func TestLinkedGuards(t *testing.T) {
	alice := create_linked_test_env(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m1', 'matrix', 'Alice', '@alice:example.org', '{\"id\":\"@alice:example.org\",\"server\":\"example.org\",\"base\":\"http://example.org\",\"token\":\"x\"}', 1, 1)")

	if _, err := api_account_timeline(thread, fn, sl.Tuple{sl.String("f1")}, nil); err == nil || !strings.Contains(err.Error(), "hosted") {
		t.Errorf("timeline of a hosted account: %v", err)
	}
	if _, err := api_account_request(thread, fn, sl.Tuple{sl.String("m1"), sl.String("TRACE"), sl.String("client/v3/x")}, nil); err == nil || !strings.Contains(err.Error(), "method") {
		t.Errorf("bad method: %v", err)
	}
	if _, err := api_account_request(thread, fn, sl.Tuple{sl.String("m1"), sl.String("GET"), sl.String("../x")}, nil); err == nil || !strings.Contains(err.Error(), "path") {
		t.Errorf("bad path: %v", err)
	}
	if value, err := api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), object_dict("body", "hi")}, nil); err != nil || value != sl.None {
		t.Errorf("a message with no room on a chat account: %v, %v", value, err)
	}
	if _, err := api_account_follow(thread, fn, sl.Tuple{sl.String("m1"), sl.String("@bob:example.org")}, nil); err == nil || !strings.Contains(err.Error(), "request") {
		t.Errorf("follow on a linked account: %v", err)
	}
	other := create_test_thread(alice, create_external_app("app2"))
	other.SetLocal("context", context.Background())
	if _, err := api_account_timeline(other, fn, sl.Tuple{sl.String("m1")}, nil); err == nil || !strings.Contains(err.Error(), "permission") {
		t.Errorf("no permission: %v", err)
	}
	if _, err := api_account_link(other, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", "x", "username", "a", "password", "b")); err == nil || !strings.Contains(err.Error(), "permission") {
		t.Errorf("link without permission: %v", err)
	}
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("email")}, nil); err == nil || !strings.Contains(err.Error(), "unknown provider") {
		t.Errorf("link of a non-network provider: %v", err)
	}
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", "not a host", "username", "a", "password", "b")); !refused(err, "errors.link_failed", "invalid server") {
		t.Errorf("invalid server: %v", err)
	}

}

// TestLinkedRequestLimiter: a linked account's requests are counted against
// their own budget, not the host's, and a refusal reaches the app.
func TestLinkedRequestLimiter(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_lemmy_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("lemmy")}, linked_kwargs("server", host, "username", "alice", "password", "secret")))
	id := account["id"].(string)

	rate_limit_host = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 1, window: 60}
	if _, err := api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil {
		t.Fatalf("first request: %v", err)
	}
	if _, err := api_account_timeline(thread, fn, sl.Tuple{sl.String(id)}, nil); err == nil || !strings.Contains(err.Error(), "rate limit") {
		t.Errorf("second request past the budget: %v", err)
	}
	// The host's own budget is untouched: a plain fetch of the same host passes.
	if err := host_allowed(alice, "", "127.0.0.1"); err != nil || !rate_limit_host.allow("127.0.0.1") {
		t.Error("the host's budget was charged for the account's requests")
	}
}

// A matrix_fake is a Matrix home server for one account.
type matrix_fake struct {
	server   *httptest.Server
	lock     sync.Mutex
	token    string
	syncs    int
	expired  bool
	refreshs int
	logouts  int
	answered string
}

func create_matrix_fake(t *testing.T) *matrix_fake {
	t.Helper()
	f := &matrix_fake{token: "mt1"}
	authorized := func(w http.ResponseWriter, r *http.Request) bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		if f.expired && token == "mt1" {
			answer(w, 401, map[string]any{"errcode": "M_UNKNOWN_TOKEN", "error": "expired", "soft_logout": true})
			return false
		}
		if token != f.token {
			answer(w, 401, map[string]any{"errcode": "M_UNKNOWN_TOKEN", "error": "unknown"})
			return false
		}
		return true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/matrix/client", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"m.homeserver": map[string]any{"base_url": f.server.URL + "/"}})
	})
	mux.HandleFunc("GET /_matrix/client/v3/login", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"flows": []any{map[string]any{"type": "m.login.sso"}, map[string]any{"type": "m.login.password"}}})
	})
	mux.HandleFunc("POST /_matrix/client/v3/login", func(w http.ResponseWriter, r *http.Request) {
		body := json_body(r)
		identifier, _ := body["identifier"].(map[string]any)
		if body["type"] != "m.login.password" || identifier["user"] != "@alice:"+fake_host(f.server) || body["password"] != "secret" || body["refresh_token"] != true || !strings.HasPrefix(body["initial_device_display_name"].(string), "Mochi") {
			answer(w, 403, map[string]any{"errcode": "M_FORBIDDEN", "error": "Invalid password"})
			return
		}
		user := identifier["user"]
		f.lock.Lock()
		if f.answered != "" {
			user = f.answered
		}
		f.lock.Unlock()
		answer(w, 200, map[string]any{"user_id": user, "access_token": "mt1", "device_id": "DEV1", "refresh_token": "mr1", "expires_in_ms": 3600000})
	})
	mux.HandleFunc("GET /_matrix/client/v3/profile/", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"displayname": "Alice", "avatar_url": "mxc://" + fake_host(f.server) + "/abc"})
	})
	mux.HandleFunc("GET /_matrix/client/v3/sync", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		f.lock.Lock()
		f.syncs++
		n := f.syncs
		f.lock.Unlock()
		since := r.URL.Query().Get("since")
		if since == "" {
			answer(w, 200, map[string]any{"next_batch": "s1", "rooms": map[string]any{"join": map[string]any{"!room:" + fake_host(f.server): map[string]any{"timeline": map[string]any{"events": []any{map[string]any{"type": "m.room.message", "event_id": "$e1", "sender": "@bob:" + fake_host(f.server), "origin_server_ts": int64(1700000000000), "content": map[string]any{"msgtype": "m.text", "body": "hi"}}}}}}}})
			return
		}
		// Nothing new: a long poll that ends quickly here.
		time.Sleep(50 * time.Millisecond)
		answer(w, 200, map[string]any{"next_batch": "s" + strings.Repeat("1", n%3+1), "rooms": map[string]any{}})
	})
	mux.HandleFunc("POST /_matrix/client/v3/refresh", func(w http.ResponseWriter, r *http.Request) {
		if json_body(r)["refresh_token"] != "mr1" {
			answer(w, 401, map[string]any{"errcode": "M_UNKNOWN_TOKEN"})
			return
		}
		f.lock.Lock()
		f.refreshs++
		f.token = "mt2"
		f.lock.Unlock()
		answer(w, 200, map[string]any{"access_token": "mt2", "refresh_token": "mr2", "expires_in_ms": 3600000})
	})
	mux.HandleFunc("GET /_matrix/client/v3/account/whoami", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, map[string]any{"user_id": "@alice:" + fake_host(f.server), "device_id": "DEV1"})
	})
	mux.HandleFunc("GET /_matrix/client/v3/joined_rooms", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, map[string]any{"joined_rooms": []any{"!room:" + fake_host(f.server)}})
	})
	mux.HandleFunc("POST /_matrix/client/v3/logout", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		f.lock.Lock()
		f.logouts++
		f.lock.Unlock()
		answer(w, 200, map[string]any{})
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

// TestLinkedMatrixUserDeleted: deleting a user logs a linked Matrix account's
// device out of its server, whether or not they were suspended first.
func TestLinkedMatrixUserDeleted(t *testing.T) {
	for _, suspended := range []bool{false, true} {
		t.Run(fmt.Sprintf("suspended %v", suspended), func(t *testing.T) {
			alice := create_linked_test_env(t)
			fake := create_matrix_fake(t)
			log := &inbound_log{}
			log.install(t)
			linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
			account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "alice", "server", fake_host(fake.server), "password", "secret")))
			id := account["id"].(string)
			wait(t, "the sync loop to connect", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
			if suspended {
				user_suspend(alice.UID)
			}
			// The rest of core's schema, which a purge goes through.
			db_create()
			if _, err := user_delete(alice.UID); err != nil {
				t.Fatal(err)
			}
			fake.lock.Lock()
			logouts := fake.logouts
			fake.lock.Unlock()
			if logouts != 1 {
				t.Errorf("THE POINT: the deleted user's device was logged out %d times", logouts)
			}
		})
	}
}

// TestLinkedMatrix: a Matrix account links by a form through the server's
// well-known document, as a device of its own with a refresh token; the
// manager's sync loop hands what arrives to linked_inbound and keeps its
// position; an expired token is renewed and the loop carries on; the test
// checks the token; and unlinking logs the device out and stops the loop.
func TestLinkedMatrix(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_matrix_fake(t)
	log := &inbound_log{}
	log.install(t)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)

	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "@alice:"+host, "password", "wrong")); !refused(err, "errors.link_failed", "did not accept") {
		t.Errorf("wrong password: %v", err)
	}
	if _, err := api_account_link(thread, fn, sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "alice", "password", "secret")); !refused(err, "errors.link_failed", "server") {
		t.Errorf("bare name without a server: %v", err)
	}
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "alice", "server", host, "password", "secret")))
	id := account["id"].(string)
	if account["identifier"] != "@alice:"+host || account["label"] != "Alice" || account["server"] != host || account["avatar"] != fake.server.URL+"/_matrix/client/v1/media/download/"+host+"/abc" {
		t.Fatalf("linked account = %v", account)
	}
	if granted, _ := account["granted"].([]any); len(granted) != 2 || granted[0] != "chat" || granted[1] != "notify" {
		t.Errorf("granted = %v", account["granted"])
	}
	l := linked_get(alice, id)
	if l.get("token") != "mt1" || l.get("refresh") != "mr1" || l.get("device") != "DEV1" || l.get("base") != fake.server.URL || l.get("password") != "" {
		t.Fatalf("stored data = %v", l.data)
	}

	wait(t, "the sync loop to connect", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	log.find(t, "session", nil)
	event := log.find(t, "message", nil)
	if event["network"] != "matrix" || event["account"] != id || event["conversation"] != "!room:"+host || event["body"] != "hi" || event["from"] != "@bob:"+host || event["id"] != "$e1" || event["created"] != int64(1700000000) {
		t.Errorf("inbound event = %v", event)
	}
	wait(t, "the position to be kept", func() bool { return linked_get(alice, id).get("since") != "" })
	if present := decoded(t)(api_account_get(thread, fn, sl.Tuple{sl.String(id)}, nil)); present["connected"] != true {
		t.Errorf("present = %v", present)
	}

	fake.lock.Lock()
	fake.expired = true
	fake.lock.Unlock()
	wait(t, "the token to be renewed", func() bool { return linked_get(alice, id).get("token") == "mt2" })
	wait(t, "syncing to continue", func() bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return fake.refreshs == 1 && fake.token == "mt2" && fake.syncs > 2
	})
	if connected, reason := linked_connected(alice.UID, id); !connected {
		t.Errorf("not connected after the renewal: %s", reason)
	}
	tested := decoded(t)(api_account_test(thread, fn, sl.Tuple{sl.String(id)}, nil))
	if tested["success"] != true {
		t.Errorf("test = %v", tested)
	}
	requested := decoded(t)(api_account_request(thread, fn, sl.Tuple{sl.String(id), sl.String("GET"), sl.String("client/v3/joined_rooms")}, nil))
	if data, _ := requested["data"].(map[string]any); data == nil || len(data["joined_rooms"].([]any)) != 1 {
		t.Errorf("request = %v", requested)
	}

	if value, err := api_account_remove(thread, fn, sl.Tuple{sl.String(id)}, nil); err != nil || value != sl.True {
		t.Fatalf("remove = %v, %v", value, err)
	}
	fake.lock.Lock()
	logouts := fake.logouts
	fake.lock.Unlock()
	if logouts != 1 {
		t.Errorf("%d logouts, want 1", logouts)
	}
	if _, running := linked_sessions[linked_session_key(alice.UID, id)]; running {
		t.Error("the session survived the unlink")
	}
	if linked_get(alice, id) != nil {
		t.Error("the row survived the unlink")
	}
}

// TestLinkedMatrixAnswered: a Matrix account links only where the server
// signs in the account asked for, by a user id that is one: the address typed,
// case aside, or the user name typed on the server's own name; any other is
// refused, never a panic, and the device it made signed out again.
func TestLinkedMatrixAnswered(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_matrix_fake(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	host := fake_host(fake.server)
	// A server whose client well-known names the fake as its interface: a
	// user name signed in on the fake may answer with an account of it.
	delegating := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/.well-known/matrix/client" {
			answer(w, 200, map[string]any{"m.homeserver": map[string]any{"base_url": fake.server.URL}})
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(delegating.Close)
	delegate := fake_host(delegating)
	for _, c := range []struct {
		username string
		server   string
		answered string
		linked   bool
	}{
		{"@alice:" + host, "", "alice", false},
		{"@alice:" + host, "", ":" + host, false},
		{"@alice:" + host, "", "@mallory:" + host, false},
		{"@alice:" + host, "", "@alice:elsewhere.example", false},
		{"alice", host, "@bob:elsewhere.example", false},
		{"alice", host, "alice", false},
		{"@alice:" + host, "", "@ALICE:" + host, true},
		{"alice", host, "@Alice:" + host, true},
		// THE POINT: a server that answers a user name with another server's
		// account, which does not delegate to it, would have that account's
		// link written over.
		{"alice", host, "@Alice:elsewhere.example", false},
		{"alice", host, "@Alice:" + delegate, true},
	} {
		fake.lock.Lock()
		fake.answered = c.answered
		before := fake.logouts
		fake.lock.Unlock()
		var value sl.Value
		var err error
		func() {
			defer func() {
				if failure := recover(); failure != nil {
					err = fmt.Errorf("panic: %v", failure)
				}
			}()
			fields := []string{"username", c.username, "password", "secret"}
			if c.server != "" {
				fields = append(fields, "server", c.server)
			}
			value, err = api_account_link(thread, fn, sl.Tuple{sl.String("matrix")}, linked_kwargs(fields...))
		}()
		fake.lock.Lock()
		logouts := fake.logouts - before
		fake.lock.Unlock()
		if !c.linked {
			if err == nil || strings.Contains(err.Error(), "panic") || logouts != 1 {
				t.Errorf("THE POINT: %s signed in as %q = %v %v, %d logouts", c.username, c.answered, value, err, logouts)
			}
			continue
		}
		if err != nil {
			t.Errorf("THE POINT: %s signed in as %q was refused: %v", c.username, c.answered, err)
			continue
		}
		account := decoded(t)(value, nil)
		if account["identifier"] != c.answered {
			t.Errorf("the account linked = %v", account)
		}
		api_account_remove(thread, fn, sl.Tuple{sl.String(account["id"].(string))}, nil)
	}
}

// TestContentAddressesChecked: an mxc address names a file by a server name
// and an id of the shapes the specification gives them, each escaped in the
// path built from it, and anything else names none: a member's message
// cannot name another path the account's credential would be sent to.
func TestContentAddressesChecked(t *testing.T) {
	for mxc, want := range map[string]string{
		"mxc://example.org/abc":          "/_matrix/client/v1/media/download/example.org/abc",
		"mxc://example.org:8448/a_b-1":   "/_matrix/client/v1/media/download/example.org:8448/a_b-1",
		"mxc://[::1]:8448/abc":           "/_matrix/client/v1/media/download/%5B::1%5D:8448/abc",
		"mxc://../x":                     "",
		"mxc://./x":                      "",
		"mxc://example.org/..":           "",
		"mxc://example.org/a%2Fb":        "",
		"mxc://example.org/a/b":          "",
		"mxc://example.org/abc?x=1":      "",
		"mxc://example.org/abc#x":        "",
		"mxc://example.org%2F..%2F/abc":  "",
		"mxc://user@example.org/abc":     "",
		"mxc://ex ample.org/abc":         "",
		"mxc:///abc":                     "",
		"mxc://example.org/":             "",
		"https://example.org/abc":        "",
		`mxc://example.org\..\x/abc`:     "",
		"mxc://[::1/abc":                 "",
		"mxc://example.org:8448:1/abcde": "",
	} {
		if got := content_download(mxc); got != want {
			t.Errorf("THE POINT: the path of %q = %q, want %q", mxc, got, want)
		}
		if want == "" && content_address(mxc) != "" {
			t.Errorf("THE POINT: %q is fetched over federation from %q", mxc, content_address(mxc))
		}
	}
	l := &linked{kind: "matrix", data: map[string]any{"base": "https://home.example"}}
	if got := matrix_download(l, "mxc://example.org/abc"); got != "https://home.example/_matrix/client/v1/media/download/example.org/abc" {
		t.Errorf("a file's address = %q", got)
	}
	if got := matrix_download(l, "mxc://../_matrix/client/v3/account/whoami"); got != "" {
		t.Errorf("THE POINT: a member's address names %q", got)
	}
}

// TestLinkedManagerStartsAtBoot: the manager starts a session for every
// enabled linked chat account of every active user, and disabling an account
// stops its session.
func TestLinkedManagerStartsAtBoot(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_matrix_fake(t)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	host := fake_host(fake.server)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": fake.server.URL, "token": "mt1", "refresh": "mr1"}))
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m2', 'matrix', 'Alice', ?, ?, 1, 1, 0)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": fake.server.URL, "token": "mt1"}))
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('h1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:example.com", json_encode(map[string]any{"hosted": true, "handle": "alice", "domain": "example.com"}))

	linked_resume()
	wait(t, "the enabled account's session", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
	if _, running := linked_sessions[linked_session_key(alice.UID, "m2")]; running {
		t.Error("a disabled account got a session")
	}
	if _, running := linked_sessions[linked_session_key(alice.UID, "h1")]; running {
		t.Error("a hosted account got a session")
	}

	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("m1")}, []sl.Tuple{{sl.String("enabled"), sl.False}}); err != nil {
		t.Fatal(err)
	}
	if _, running := linked_sessions[linked_session_key(alice.UID, "m1")]; running {
		t.Error("the session survived disabling the account")
	}
	if _, err := api_account_update(thread, fn, sl.Tuple{sl.String("m1")}, []sl.Tuple{{sl.String("enabled"), sl.True}}); err != nil {
		t.Fatal(err)
	}
	wait(t, "the session to start again", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
}

// TestLinkedStopUserWaits: stopping a user's sessions waits for them to end,
// since what they write goes in the databases a purge then removes.
// TestLinkedSaveRefused: a linked account's data the database refuses to
// keep is answered, not raised, since a session saves on its own goroutine,
// and the keys stay changed for the next save to write.
func TestLinkedSaveRefused(t *testing.T) {
	alice := create_linked_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'lemmy', 'Alice', 'alice@lemmy.example', '{}', 1, 1, 1)")
	row, _ := db.row("select id, type, label, identifier, data, created, verified, enabled from accounts where id='l1'")
	l := linked_from(alice, row)
	if l == nil {
		t.Fatal("CONTROL: the account is linked")
	}
	allow := encryption_refusing(t, db, "accounts")
	unpanicked(t, "saving a linked account's data", func() {
		if err := l.store("position", "p1"); err == nil {
			t.Error("THE POINT: a refused save was answered as written")
		}
	})
	allow()
	if err := l.save(); err != nil {
		t.Fatalf("CONTROL: the next save: %v", err)
	}
	saved, _ := db.row("select data from accounts where id='l1'")
	if account_data(saved)["position"] != "p1" {
		t.Errorf("THE POINT: the next save did not write the key the refused one held: %v", saved["data"])
	}
}

// TestLinkedForgetWaits: forgetting a linked account ends its session and
// waits for it to end, so nothing the session was still writing lands after
// the account's rows are removed.
func TestLinkedForgetWaits(t *testing.T) {
	alice := create_linked_test_env(t)
	ended := make(chan struct{})
	s := &linked_session{ended: ended, cancel: func() {
		go func() {
			time.Sleep(200 * time.Millisecond)
			close(ended)
		}()
	}}
	linked_lock.Lock()
	linked_sessions[linked_session_key(alice.UID, "l1")] = s
	linked_lock.Unlock()
	linked_forget(context.Background(), &linked{user: alice, id: "l1", kind: "lemmy", data: map[string]any{}})
	select {
	case <-ended:
	default:
		t.Error("THE POINT: forgetting the account returned before its session ended")
	}
}

func TestLinkedStopUserWaits(t *testing.T) {
	create_linked_test_env(t)
	ended := make(chan struct{})
	s := &linked_session{ended: ended, cancel: func() {
		go func() {
			time.Sleep(200 * time.Millisecond)
			close(ended)
		}()
	}}
	linked_lock.Lock()
	linked_sessions[linked_session_key("u-gone", "l1")] = s
	linked_lock.Unlock()
	linked_stop_user("u-gone")
	select {
	case <-ended:
	default:
		t.Error("THE POINT: the session ended before its user's stop returned")
	}
}

// TestLinkedRefusal: a link that does not go through is a refusal naming the
// network, with the other server's answer as its reason; a limiter's refusal
// keeps its own answer, a 429 with its wait.
func TestLinkedRefusal(t *testing.T) {
	err := linked_refusal("lemmy", fmt.Errorf("the server answered 401: incorrect_login"))
	var refusal *Refusal
	if !refused(err, "errors.link_failed", "incorrect_login") || !errors.As(err, &refusal) || refusal.Status != http.StatusBadGateway || refusal.Names["network"] != "account.display.lemmy" {
		t.Errorf("THE POINT: a refused link: %#v", err)
	}
	limit := &RateLimitError{Retry: 5}
	var kept *RateLimitError
	if err := linked_refusal("lemmy", fmt.Errorf("wrapped: %w", limit)); !errors.As(err, &kept) || errors.As(err, &refusal) {
		t.Errorf("a limiter's refusal keeps its own answer: %#v", err)
	}
}

// TestLinkedCreateShared: a create asked for again under its key while the
// first still waits on the network waits for that one and takes its answer,
// as a request sent again after its answer was lost arrives while the first
// is still on its way: the server is asked once, and both answers are the one
// post.
func TestLinkedCreateShared(t *testing.T) {
	alice := create_linked_test_env(t)
	release := make(chan struct{})
	free := sync.OnceFunc(func() { close(release) })
	var creates sync.Map
	asked := func() int {
		count := 0
		creates.Range(func(any, any) bool { count++; return true })
		return count
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == "POST" {
			creates.Store(time.Now().UnixNano(), true)
			<-release
		}
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"post_view": map[string]any{"post": map[string]any{"id": 9, "name": "Hello", "ap_id": "https://lemmy.example/post/9"}}})
	}))
	t.Cleanup(server.Close)
	// Before the server closes, which waits for the handler it holds.
	t.Cleanup(free)
	l := &linked{user: alice, id: "l-shared", kind: "lemmy", data: map[string]any{"server": fake_host(server), "token": "tok1"}}
	results := make(chan map[string]any, 2)
	ask := func() {
		result, err := linked_create(t.Context(), l, map[string]any{"kind": "post", "name": "Hello", "community_id": 3}, "resend-1")
		if err != nil {
			t.Errorf("create: %v", err)
		}
		results <- result
	}
	// How many wait on the create under way under the key.
	name := alice.UID + "\x00" + l.id + "\x00" + "resend-1"
	joined := func() int {
		linked_flight.Lock()
		defer linked_flight.Unlock()
		if call := linked_flight.calls[name]; call != nil {
			return call.waiting
		}
		return 0
	}
	go ask()
	deadline := time.Now().Add(5 * time.Second)
	for asked() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	// CONTROL: the first is with the server, which holds it.
	if asked() != 1 {
		t.Fatalf("CONTROL: the server was asked %d times before the resend", asked())
	}
	go ask()
	// The resend either waits on the first or asks the server itself.
	deadline = time.Now().Add(5 * time.Second)
	for joined() < 1 && asked() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	waiting, sent := joined(), asked()
	free()
	first, second := <-results, <-results
	if waiting != 1 || sent != 1 || asked() != 1 {
		t.Errorf("THE POINT: the resend waited on the first (%d waiting), and the server was asked %d times; want once", waiting, asked())
	}
	if fmt.Sprint(first) != fmt.Sprint(second) || first == nil {
		t.Errorf("both answers are the one post: %v and %v", first, second)
	}
}

// === Matrix renewal ===

// A matrix_issuer is a Matrix home server issuing tokens as Synapse does: a
// refresh answers a new access and refresh token, and the refresh token spent
// stays good until the access token it issued is used, after which it is
// forbidden. A refresh can instead be answered by forced, or held until its
// stall closes.
type matrix_issuer struct {
	t        *testing.T
	server   *httptest.Server
	lock     sync.Mutex
	accepted map[string]bool   // access tokens a request may go with
	used     map[string]bool   // access tokens a request went with
	refused  []string          // access tokens a request was refused with
	issued   map[string]string // each refresh token held: the access token it issued, if any
	owners   map[string]string // each access token's device
	asked    []string          // the device each sign-in named, "" for none
	ignoring bool              // sign-ins make a new device, whatever they name
	count    int               // refreshes asked for
	syncs    int               // syncs asked for
	logouts  int               // sign-ins ended
	serial   int               // tokens issued
	forced   func(w http.ResponseWriter)
	stall    map[string]chan struct{} // refresh tokens whose refresh waits
	stalled  chan string              // told of each refresh held
}

func create_matrix_issuer(t *testing.T) *matrix_issuer {
	t.Helper()
	f := &matrix_issuer{t: t, accepted: map[string]bool{}, used: map[string]bool{}, issued: map[string]string{}, owners: map[string]string{}, stall: map[string]chan struct{}{}, stalled: make(chan string, 16)}
	authorized := func(w http.ResponseWriter, r *http.Request) bool {
		token, found := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		f.lock.Lock()
		defer f.lock.Unlock()
		if !found {
			answer(w, 401, map[string]any{"errcode": "M_MISSING_TOKEN", "error": "Missing access token"})
			return false
		}
		if !f.accepted[token] {
			f.refused = append(f.refused, token)
			answer(w, 401, map[string]any{"errcode": "M_UNKNOWN_TOKEN", "error": "Access token has expired", "soft_logout": true})
			return false
		}
		f.used[token] = true
		return true
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/matrix/client", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"m.homeserver": map[string]any{"base_url": f.server.URL + "/"}})
	})
	mux.HandleFunc("GET /_matrix/client/v3/login", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"flows": []any{map[string]any{"type": "m.login.password"}}})
	})
	// A sign-in is the device it names, whose earlier tokens it ends, or a
	// new device, with tokens of its own.
	mux.HandleFunc("POST /_matrix/client/v3/login", func(w http.ResponseWriter, r *http.Request) {
		body := json_body(r)
		if body["password"] != "secret" {
			answer(w, 403, map[string]any{"errcode": "M_FORBIDDEN", "error": "Invalid password"})
			return
		}
		named, _ := body["device_id"].(string)
		f.lock.Lock()
		f.asked = append(f.asked, named)
		device := named
		if device == "" || f.ignoring {
			device = "DEV2"
		}
		for token, owner := range f.owners {
			if owner == device {
				delete(f.accepted, token)
			}
		}
		f.accepted["linked"] = true
		f.owners["linked"] = device
		f.issued["relinked"] = ""
		f.lock.Unlock()
		answer(w, 200, map[string]any{"user_id": "@alice:" + fake_host(f.server), "access_token": "linked", "device_id": device, "refresh_token": "relinked", "expires_in_ms": 3600000})
	})
	mux.HandleFunc("GET /_matrix/client/v3/profile/", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"displayname": "Alice"})
	})
	mux.HandleFunc("GET /_matrix/client/v3/sync", func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		f.syncs++
		f.lock.Unlock()
		if !authorized(w, r) {
			return
		}
		if r.URL.Query().Get("since") != "" {
			time.Sleep(100 * time.Millisecond)
		}
		answer(w, 200, map[string]any{"next_batch": "s1", "rooms": map[string]any{}})
	})
	mux.HandleFunc("GET /_matrix/client/v3/account/whoami", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		answer(w, 200, map[string]any{"user_id": "@alice:" + fake_host(f.server)})
	})
	// A logout ends the access token it goes with.
	mux.HandleFunc("POST /_matrix/client/v3/logout", func(w http.ResponseWriter, r *http.Request) {
		if !authorized(w, r) {
			return
		}
		token, _ := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		f.lock.Lock()
		delete(f.accepted, token)
		f.logouts++
		f.lock.Unlock()
		answer(w, 200, map[string]any{})
	})
	mux.HandleFunc("POST /_matrix/client/v3/refresh", func(w http.ResponseWriter, r *http.Request) {
		spent, _ := json_body(r)["refresh_token"].(string)
		f.lock.Lock()
		f.count++
		if r.Header.Get("Authorization") != "" {
			f.t.Errorf("THE POINT: a refresh went with the access token")
		}
		stall := f.stall[spent]
		f.lock.Unlock()
		if stall != nil {
			f.stalled <- spent
			<-stall
		}
		f.lock.Lock()
		defer f.lock.Unlock()
		if f.forced != nil {
			f.forced(w)
			return
		}
		issued, held := f.issued[spent]
		switch {
		case !held:
			answer(w, 401, map[string]any{"errcode": "M_UNKNOWN_TOKEN", "error": "Unknown refresh token"})
		case issued != "" && f.used[issued]:
			answer(w, 403, map[string]any{"errcode": "M_FORBIDDEN", "error": "Refresh token isn't valid anymore"})
		default:
			f.serial++
			token, refresh := fmt.Sprintf("t%d", f.serial), fmt.Sprintf("r%d", f.serial)
			f.issued[spent] = token
			f.issued[refresh] = ""
			f.accepted[token] = true
			answer(w, 200, map[string]any{"access_token": token, "refresh_token": refresh, "expires_in_ms": 3600000})
		}
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	// A refresh still held would keep the server from closing.
	t.Cleanup(func() {
		f.lock.Lock()
		var held []string
		for token := range f.stall {
			held = append(held, token)
		}
		f.lock.Unlock()
		for _, token := range held {
			f.release(token)
		}
	})
	return f
}

// hold makes the refresh of a refresh token wait until it is released.
func (f *matrix_issuer) hold(refresh string) {
	f.lock.Lock()
	f.stall[refresh] = make(chan struct{})
	f.lock.Unlock()
}

// release lets a held refresh go on.
func (f *matrix_issuer) release(refresh string) {
	f.lock.Lock()
	defer f.lock.Unlock()
	if stall := f.stall[refresh]; stall != nil {
		close(stall)
	}
	delete(f.stall, refresh)
}

// held waits for a refresh of the refresh token to be held.
func (f *matrix_issuer) held(t *testing.T, refresh string) {
	t.Helper()
	select {
	case spent := <-f.stalled:
		if spent != refresh {
			t.Fatalf("held the refresh of %s, not %s", spent, refresh)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("waited in vain for the refresh of %s", refresh)
	}
}

// refreshes is how many refreshes the server was asked for.
func (f *matrix_issuer) refreshes() int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.count
}

// synced is how many syncs the server was asked for.
func (f *matrix_issuer) synced() int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.syncs
}

// accept has the server accept an access token.
func (f *matrix_issuer) accept(token string) {
	f.lock.Lock()
	f.accepted[token] = true
	f.lock.Unlock()
}

// refuse has the server no longer accept an access token.
func (f *matrix_issuer) refuse(token string) {
	f.lock.Lock()
	delete(f.accepted, token)
	f.lock.Unlock()
}

// ended is how many sign-ins were ended by a logout.
func (f *matrix_issuer) ended() int {
	f.lock.Lock()
	defer f.lock.Unlock()
	return f.logouts
}

// force answers every refresh with the function given, or as the server
// would where nil.
func (f *matrix_issuer) force(forced func(w http.ResponseWriter)) {
	f.lock.Lock()
	f.forced = forced
	f.lock.Unlock()
}

// matrix_issued adds a linked Matrix account on the issuer to a user, with
// the tokens given: an access token the server no longer accepts, or none,
// and a refresh token it holds, or none. Further data is merged in.
func matrix_issued(t *testing.T, user *User, f *matrix_issuer, id string, token string, refresh string, more map[string]any) {
	t.Helper()
	host := fake_host(f.server)
	data := map[string]any{"id": "@alice:" + host, "server": host, "base": f.server.URL, "device": "DEV1"}
	if token != "" {
		data["token"] = token
	}
	if refresh != "" {
		data["refresh"] = refresh
		f.lock.Lock()
		f.issued[refresh] = ""
		f.lock.Unlock()
	}
	for key, value := range more {
		data[key] = value
	}
	if token != "" {
		f.lock.Lock()
		f.owners[token], _ = data["device"].(string)
		f.lock.Unlock()
	}
	db_user(user, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values (?, 'matrix', 'Alice', ?, ?, 1, 1, 1)", id, "@alice:"+host, json_encode(data))
}

// matrix_ask asks the account's server who the copy signs in as, through
// the copy's own requests and renewals.
func matrix_ask(ctx context.Context, l *linked) (int, error) {
	status, _, err := l.json(ctx, "GET", matrix_api(l, "client/v3/account/whoami", nil), nil, nil)
	return status, err
}

// matrix_account reads a linked account's data as its row holds it.
func matrix_account(t *testing.T, user *User, id string) map[string]any {
	t.Helper()
	l := linked_get(user, id)
	if l == nil {
		t.Fatalf("account %s is gone", id)
	}
	return l.data
}

// matrix_running reports whether an account has a session.
func matrix_running(user *User, id string) bool {
	linked_lock.Lock()
	defer linked_lock.Unlock()
	_, running := linked_sessions[linked_session_key(user.UID, id)]
	return running
}

// TestLinkedMatrixRenewalPasses: a refresh that fails for a reason that may
// pass - the server unavailable, a rate limit, the connection cut, a proxy's
// own page - neither signs the account out nor loses its tokens: the session
// tries again, and renews once the server answers.
func TestLinkedMatrixRenewalPasses(t *testing.T) {
	failures := map[string]func(w http.ResponseWriter){
		"unavailable": func(w http.ResponseWriter) {
			answer(w, 503, map[string]any{"errcode": "M_UNKNOWN", "error": "Try again later"})
		},
		"limited": func(w http.ResponseWriter) {
			answer(w, 429, map[string]any{"errcode": "M_LIMIT_EXCEEDED", "error": "Too many requests", "retry_after_ms": 10})
		},
		"cut": func(w http.ResponseWriter) {
			connection, _, err := http.NewResponseController(w).Hijack()
			if err == nil {
				connection.Close()
			}
		},
		"proxy": func(w http.ResponseWriter) {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(401)
			w.Write([]byte("<html><body>401 Authorization Required</body></html>"))
		},
	}
	for name, failure := range failures {
		t.Run(name, func(t *testing.T) {
			alice := create_linked_test_env(t)
			f := create_matrix_issuer(t)
			linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
			linked_test_set(t, &linked_retry, 50*time.Millisecond)
			matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
			f.force(failure)
			linked_resume()
			// The account's encryption device renews as it opens, so its
			// session's syncs say how often the session ran.
			wait(t, "the session to try again", func() bool { return f.synced() >= 2 })
			data := matrix_account(t, alice, "m1")
			if data["error"] != nil {
				t.Errorf("THE POINT: a failure that may pass signed the account out: %v", data)
			}
			if data["token"] != "t0" || data["refresh"] != "r0" {
				t.Errorf("THE POINT: a failed refresh lost the account's tokens: %v", data)
			}
			if !matrix_running(alice, "m1") {
				t.Error("THE POINT: a failure that may pass ended the session")
			}
			present := decoded(t)(api_account_get(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1")}, nil))
			if failure, _ := present["failure"].(map[string]any); failure == nil || failure["reason"] == "signed_out" {
				t.Errorf("failure = %v, want the outage", present["failure"])
			}

			f.force(nil)
			wait(t, "the session to renew and connect", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
			if data := matrix_account(t, alice, "m1"); data["token"] == "t0" || data["refresh"] == "r0" || data["error"] != nil {
				t.Errorf("after the server answered: %v", data)
			}
		})
	}
}

// TestLinkedMatrixRenewalCleared: an account marked signed out whose sign-in
// still works loses the mark at the first request the server accepts: after a
// restart, by its session renewing the token lost with its refresh token, or
// syncing with the token it kept; and by the account's test, which starts the
// session the mark ended.
func TestLinkedMatrixRenewalCleared(t *testing.T) {
	signed := map[string]any{"error": linked_signed_out.Error()}
	t.Run("token lost", func(t *testing.T) {
		alice := create_linked_test_env(t)
		f := create_matrix_issuer(t)
		linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
		matrix_issued(t, alice, f, "m1", "", "r0", signed)
		linked_resume()
		wait(t, "the session to renew and connect", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
		data := matrix_account(t, alice, "m1")
		if data["token"] != "t1" || data["refresh"] != "r1" {
			t.Errorf("THE POINT: the kept refresh token was not used: %v", data)
		}
		wait(t, "the mark to go", func() bool { return matrix_account(t, alice, "m1")["error"] == nil })
	})
	t.Run("token kept", func(t *testing.T) {
		alice := create_linked_test_env(t)
		f := create_matrix_issuer(t)
		linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
		f.accept("t0")
		matrix_issued(t, alice, f, "m1", "t0", "r0", signed)
		linked_resume()
		wait(t, "the session to connect", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
		wait(t, "THE POINT: the mark to go", func() bool { return matrix_account(t, alice, "m1")["error"] == nil })
		if f.refreshes() != 0 {
			t.Errorf("%d refreshes of a good token", f.refreshes())
		}
	})
	t.Run("tested", func(t *testing.T) {
		alice := create_linked_test_env(t)
		f := create_matrix_issuer(t)
		linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
		f.accept("t0")
		matrix_issued(t, alice, f, "m1", "t0", "r0", signed)
		if matrix_running(alice, "m1") {
			t.Fatal("CONTROL: the account has no session")
		}
		tested := decoded(t)(api_account_test(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1")}, nil))
		if tested["success"] != true {
			t.Fatalf("test = %v", tested)
		}
		if data := matrix_account(t, alice, "m1"); data["error"] != nil {
			t.Errorf("THE POINT: the test left the mark: %v", data)
		}
		wait(t, "the session to start again", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
	})
	// The sign-in's token refused but its refresh token good: the renewal
	// ends the mark, and starts the session too, whichever copy renews.
	t.Run("tested, renewing", func(t *testing.T) {
		alice := create_linked_test_env(t)
		f := create_matrix_issuer(t)
		linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
		matrix_issued(t, alice, f, "m1", "t0", "r0", signed)
		tested := decoded(t)(api_account_test(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1")}, nil))
		if tested["success"] != true {
			t.Fatalf("test = %v", tested)
		}
		if data := matrix_account(t, alice, "m1"); data["error"] != nil || data["token"] != "t1" {
			t.Errorf("the test's renewal left the account %v", data)
		}
		wait(t, "THE POINT: the session the mark ended to start again", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
	})
	t.Run("renewed by a request", func(t *testing.T) {
		alice := create_linked_test_env(t)
		f := create_matrix_issuer(t)
		linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
		matrix_issued(t, alice, f, "m1", "t0", "r0", signed)
		if status, err := matrix_ask(context.Background(), linked_get(alice, "m1")); err != nil || status != 200 {
			t.Fatalf("request = %d, %v", status, err)
		}
		if data := matrix_account(t, alice, "m1"); data["error"] != nil {
			t.Errorf("the request's renewal left the mark: %v", data)
		}
		wait(t, "THE POINT: the session the mark ended to start again", func() bool { connected, _ := linked_connected(alice.UID, "m1"); return connected })
	})
}

// TestLinkedMatrixRefusedNoRefresh: on a server that gives no refresh
// tokens, every sign-in holds the same empty one, so a refusal is kept only
// where the row still holds the refused access token: a copy of the old
// sign-in marks nothing once the account is linked again.
func TestLinkedMatrixRefusedNoRefresh(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	matrix_issued(t, alice, f, "m1", "old", "", nil)
	stale := linked_get(alice, "m1")
	if err := db_user_brief(alice, "user").account_data_set("m1", map[string]any{"token": "new", "device": "DEV2"}); err != nil {
		t.Fatal(err)
	}
	if linked_refused(stale, linked_signed_out) {
		t.Error("THE POINT: the old sign-in's refusal was kept")
	}
	if data := matrix_account(t, alice, "m1"); data["error"] != nil {
		t.Errorf("THE POINT: the account linked again is marked signed out: %v", data)
	}
	if !linked_refused(linked_get(alice, "m1"), linked_signed_out) {
		t.Error("CONTROL: a refusal of the sign-in the row holds is not kept")
	}
	if data := matrix_account(t, alice, "m1"); data["error"] != linked_signed_out.Error() {
		t.Errorf("CONTROL: %v", data)
	}
}

// TestLinkedMatrixRequestRefusedNoRefresh: on a server that issues no
// refresh tokens, a request refused with the access token the row holds
// marks the account signed out, keyed on that token.
func TestLinkedMatrixRequestRefusedNoRefresh(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	matrix_issued(t, alice, f, "m1", "t0", "", nil)
	status, err := matrix_ask(t.Context(), linked_get(alice, "m1"))
	if status != 401 && err == nil {
		t.Fatalf("CONTROL: the request was not refused: %d", status)
	}
	if f.refreshes() != 0 {
		t.Errorf("CONTROL: an account with no refresh token renewed %d times", f.refreshes())
	}
	if data := matrix_account(t, alice, "m1"); data["error"] != linked_signed_out.Error() || data["token"] != "t0" {
		t.Errorf("THE POINT: the refused sign-in was not kept: %v", data)
	}
}

// TestLinkedMatrixRemovalStartsNothing: removing an account marked signed
// out whose refresh token is still good renews its sign-in to end it on the
// server, and starts no session for the account going, which would write
// its encryption device again after its rows go.
func TestLinkedMatrixRemovalStartsNothing(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	linked_test_set(t, &linked_retry, 50*time.Millisecond)
	matrix_issued(t, alice, f, "m1", "t0", "r0", map[string]any{"error": linked_signed_out.Error()})
	if _, err := api_account_remove(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1")}, nil); err != nil {
		t.Fatalf("removing the account: %v", err)
	}
	if f.refreshes() != 1 || f.ended() != 1 {
		t.Fatalf("CONTROL: the removal did not renew the sign-in to end it: %d refreshes, %d logouts", f.refreshes(), f.ended())
	}
	time.Sleep(300 * time.Millisecond)
	if f.synced() != 0 || matrix_running(alice, "m1") {
		t.Errorf("THE POINT: a session ran for the account removed: %d syncs", f.synced())
	}
	linked_lock.Lock()
	held := len(linked_removing)
	linked_lock.Unlock()
	if held != 0 {
		t.Errorf("the removed account is still held from sessions: %d", held)
	}
}

// TestLinkedMatrixRenewalLaterMark: a renewal that read the row unmarked,
// while the session was refused and marked it, ends the mark as it keeps
// the renewed tokens, and starts the session the mark ended.
func TestLinkedMatrixRenewalLaterMark(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
	f.hold("r0")
	done := make(chan struct{})
	go func() {
		defer close(done)
		matrix_ask(context.Background(), linked_get(alice, "m1"))
	}()
	f.held(t, "r0")
	// The session's ending, keyed on the refresh token the row still holds.
	if !linked_refused(linked_get(alice, "m1"), linked_signed_out) {
		t.Fatal("CONTROL: the session's mark was not kept")
	}
	f.release("r0")
	<-done
	if data := matrix_account(t, alice, "m1"); data["error"] != nil || data["refresh"] == "r0" {
		t.Fatalf("CONTROL: the renewal did not keep its tokens: %v", data)
	}
	wait(t, "THE POINT: the session the mark ended to run again", func() bool { return matrix_running(alice, "m1") })
}

// TestLinkedMatrixRenewalOutlivesItsRequest: a refresh ran on its request's
// context, so a request given up while the refresh was under way, by its
// caller or its deadline, cut it short after the server had answered it, and
// the account kept the refresh token it had spent. The refresh runs to its
// end and the account keeps what it brought.
func TestLinkedMatrixRenewalOutlivesItsRequest(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
	f.hold("r0")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		matrix_ask(ctx, linked_get(alice, "m1"))
	}()
	f.held(t, "r0")
	cancel()
	f.release("r0")
	<-done
	if data := matrix_account(t, alice, "m1"); data["refresh"] == "r0" || data["token"] == "t0" || data["error"] != nil {
		t.Errorf("THE POINT: the request given up during its refresh left the account %v, want the refresh's tokens kept", data)
	}
}

// TestLinkedMatrixRefusedThenCleared: a session refused marks the account
// and stops; a test that ended the mark before it stopped found it still
// running and started none, so the session, stopping, reads the row again
// and starts the next itself.
func TestLinkedMatrixRefusedThenCleared(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	linked_test_set(t, &linked_retry, 50*time.Millisecond)
	matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
	linked_resume()
	wait(t, "CONTROL: the session to renew and sync", func() bool { return f.refreshes() == 1 && f.synced() > 1 })
	data := matrix_account(t, alice, "m1")
	token, _ := data["token"].(string)
	// Held, the session stops only once the mark is ended.
	linked_lock.Lock()
	locked := true
	defer func() {
		if locked {
			linked_lock.Unlock()
		}
	}()
	f.force(func(w http.ResponseWriter) {
		answer(w, 401, map[string]any{"errcode": "M_UNKNOWN_TOKEN", "error": "Unknown refresh token"})
	})
	f.refuse(token)
	wait(t, "CONTROL: the session to mark the account", func() bool {
		return matrix_account(t, alice, "m1")["error"] == linked_signed_out.Error()
	})
	// The test: the token is accepted again, and the mark ended.
	f.force(nil)
	f.accept(token)
	if !matrix_accepted(linked_get(alice, "m1")) {
		t.Fatal("CONTROL: the test did not end the mark")
	}
	before := f.synced()
	linked_lock.Unlock()
	locked = false
	wait(t, "THE POINT: a session to run again", func() bool { return matrix_running(alice, "m1") && f.synced() > before })
}

// TestLinkedMatrixRenewalElsewhere: a refusal from a server other than the
// account's own renews nothing. The account's token goes to its own server
// alone, so another's 401, with either code, says nothing of it, and such a
// server cannot have the account spend its refresh token.
func TestLinkedMatrixRenewalElsewhere(t *testing.T) {
	// An account holding an access token, and one holding only its refresh
	// token, whose request carries none and would renew where any refusal
	// were taken for the account's own.
	for _, held := range []string{"t0", ""} {
		for _, code := range []string{"M_UNKNOWN_TOKEN", "M_MISSING_TOKEN"} {
			t.Run(code+"/"+held, func(t *testing.T) {
				alice := create_linked_test_env(t)
				f := create_matrix_issuer(t)
				matrix_issued(t, alice, f, "m1", held, "r0", nil)
				var lock sync.Mutex
				authorized := false
				other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					lock.Lock()
					authorized = authorized || r.Header.Get("Authorization") != ""
					lock.Unlock()
					answer(w, 401, map[string]any{"errcode": code, "error": "Who are you?"})
				}))
				t.Cleanup(other.Close)
				status, _, err := linked_get(alice, "m1").json(context.Background(), "GET", other.URL+"/_matrix/client/v3/account/whoami", nil, nil)
				if err != nil || status != 401 {
					t.Fatalf("CONTROL: the other server was not asked: %d, %v", status, err)
				}
				lock.Lock()
				if authorized {
					t.Error("THE POINT: the account's token went to another server")
				}
				lock.Unlock()
				if f.refreshes() != 0 {
					t.Errorf("THE POINT: another server's refusal renewed the account %d times", f.refreshes())
				}
				data := matrix_account(t, alice, "m1")
				if token, _ := data["token"].(string); token != held || data["refresh"] != "r0" || data["error"] != nil {
					t.Errorf("THE POINT: another server's refusal changed the account: %v", data)
				}
			})
		}
	}
}

// TestLinkedMatrixRenewalRefused: a refresh token the server refuses - by its
// error code, whatever client error it comes with - signs the account out:
// the account is marked for the user to link again, and its session ends.
func TestLinkedMatrixRenewalRefused(t *testing.T) {
	refusals := map[string]struct {
		status int
		code   string
	}{
		"unknown":   {401, "M_UNKNOWN_TOKEN"},
		"forbidden": {403, "M_FORBIDDEN"},
		"invalid":   {400, "M_UNKNOWN_TOKEN"},
	}
	for name, refusal := range refusals {
		t.Run(name, func(t *testing.T) {
			alice := create_linked_test_env(t)
			f := create_matrix_issuer(t)
			linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
			linked_test_set(t, &linked_retry, 50*time.Millisecond)
			matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
			f.force(func(w http.ResponseWriter) {
				answer(w, refusal.status, map[string]any{"errcode": refusal.code, "error": "Invalid refresh token"})
			})
			linked_resume()
			wait(t, "THE POINT: the session to end", func() bool { return f.refreshes() > 0 && !matrix_running(alice, "m1") })
			if data := matrix_account(t, alice, "m1"); data["error"] != linked_signed_out.Error() {
				t.Errorf("THE POINT: the refusal was not kept: %v", data)
			}
			present := decoded(t)(api_account_get(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1")}, nil))
			if failure, _ := present["failure"].(map[string]any); failure["reason"] != "signed_out" {
				t.Errorf("failure = %v", present["failure"])
			}
		})
	}
}

// TestLinkedMatrixRenewalRelinked: an account linked again while a renewal
// for its old sign-in waits on the server keeps the new sign-in, whether the
// old refresh is answered or refused, and the request that renewed goes on
// with the new token.
func TestLinkedMatrixRenewalRelinked(t *testing.T) {
	for _, refused := range []bool{false, true} {
		t.Run(fmt.Sprintf("refused %v", refused), func(t *testing.T) {
			alice := create_linked_test_env(t)
			f := create_matrix_issuer(t)
			linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
			matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
			f.hold("r0")
			type outcome struct {
				status int
				err    error
			}
			done := make(chan outcome, 1)
			old := linked_get(alice, "m1")
			go func() {
				status, err := matrix_ask(context.Background(), old)
				done <- outcome{status, err}
			}()
			f.held(t, "r0")
			account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "@alice:"+fake_host(f.server), "password", "secret")))
			if account["id"] != "m1" {
				t.Fatalf("CONTROL: the link made account %v", account["id"])
			}
			if refused {
				f.force(func(w http.ResponseWriter) {
					answer(w, 401, map[string]any{"errcode": "M_UNKNOWN_TOKEN", "error": "Unknown refresh token"})
				})
			}
			f.release("r0")
			result := <-done
			if result.err != nil || result.status != 200 {
				t.Errorf("the request answered %d, %v", result.status, result.err)
			}
			data := matrix_account(t, alice, "m1")
			if data["token"] != "linked" || data["refresh"] != "relinked" || data["device"] != "DEV1" || data["error"] != nil {
				t.Errorf("THE POINT: the renewal overwrote the new sign-in: %v", data)
			}
			if old.get("token") != "linked" {
				t.Errorf("the copy went on with %q", old.get("token"))
			}
		})
	}
}

// TestLinkedMatrixRenewalOnce: copies of an account renewing at once spend
// its refresh token once: the second waits for the first and takes up the
// token it renewed, as a real server forbids the spent one once the token it
// issued is used.
func TestLinkedMatrixRenewalOnce(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
	f.hold("r0")
	statuses := make(chan int, 2)
	for range 2 {
		l := linked_get(alice, "m1")
		go func() {
			status, err := matrix_ask(context.Background(), l)
			if err != nil {
				t.Errorf("a copy's request failed: %v", err)
			}
			statuses <- status
		}()
	}
	f.held(t, "r0")
	wait(t, "the second copy to wait", func() bool {
		linked_renewals.Lock()
		defer linked_renewals.Unlock()
		slot := linked_renewals.slots[alice.UID+"\x00m1"]
		return slot != nil && slot.count == 2
	})
	f.release("r0")
	for range 2 {
		if status := <-statuses; status != 200 {
			t.Errorf("a copy's request answered %d", status)
		}
	}
	if f.refreshes() != 1 {
		t.Errorf("THE POINT: %d refreshes, want 1", f.refreshes())
	}
	if data := matrix_account(t, alice, "m1"); data["token"] != "t1" || data["refresh"] != "r1" || data["error"] != nil {
		t.Errorf("stored = %v", data)
	}
}

// TestLinkedMatrixRenewalApart: a refresh one account's server holds up holds
// up no other account's renewal.
func TestLinkedMatrixRenewalApart(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	matrix_issued(t, alice, f, "m1", "a0", "ra", nil)
	matrix_issued(t, alice, f, "m2", "b0", "rb", nil)
	f.hold("ra")
	done := make(chan struct{})
	go func() {
		defer close(done)
		matrix_ask(context.Background(), linked_get(alice, "m1"))
	}()
	f.held(t, "ra")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if status, err := matrix_ask(ctx, linked_get(alice, "m2")); err != nil || status != 200 {
		t.Errorf("THE POINT: the other account's renewal answered %d, %v", status, err)
	}
	f.release("ra")
	<-done
}

// TestLinkedMatrixRenewalCancelled: a renewal waiting for another of the same
// account ends with its context, and the slot goes once neither holds it.
func TestLinkedMatrixRenewalCancelled(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
	f.hold("r0")
	first := make(chan struct{})
	go func() {
		defer close(first)
		matrix_ask(context.Background(), linked_get(alice, "m1"))
	}()
	f.held(t, "r0")
	ctx, cancel := context.WithCancel(context.Background())
	waited := make(chan error, 1)
	go func() {
		_, err := matrix_ask(ctx, linked_get(alice, "m1"))
		waited <- err
	}()
	wait(t, "the second renewal to wait", func() bool {
		linked_renewals.Lock()
		defer linked_renewals.Unlock()
		slot := linked_renewals.slots[alice.UID+"\x00m1"]
		return slot != nil && slot.count == 2
	})
	cancel()
	select {
	case err := <-waited:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the waiter ended with %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("THE POINT: the waiter outlasted its context")
	}
	f.release("r0")
	<-first
	if f.refreshes() != 1 {
		t.Errorf("%d refreshes, want 1", f.refreshes())
	}
	wait(t, "the slot to go", func() bool {
		linked_renewals.Lock()
		defer linked_renewals.Unlock()
		return len(linked_renewals.slots) == 0
	})
}

// TestLinkedMatrixRenewalUnkept: tokens a refresh answered that could not be
// kept are not used, so the refresh token they replaced stays good and the
// next renewal refreshes with it again.
func TestLinkedMatrixRenewalUnkept(t *testing.T) {
	alice := create_linked_test_env(t)
	f := create_matrix_issuer(t)
	matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
	l := linked_get(alice, "m1")
	allow := encryption_refusing(t, db_user(alice, "user"), "accounts")
	unpanicked(t, "a renewal that could not be kept", func() {
		if _, err := matrix_ask(context.Background(), l); err == nil || errors.Is(err, linked_signed_out) {
			t.Errorf("THE POINT: a renewal that could not be kept answered %v", err)
		}
	})
	if l.get("token") != "t0" || l.get("refresh") != "r0" {
		t.Errorf("THE POINT: the copy took up tokens not kept: %v", l.data)
	}
	allow()
	if status, err := matrix_ask(context.Background(), l); err != nil || status != 200 {
		t.Fatalf("the next renewal answered %d, %v", status, err)
	}
	if data := matrix_account(t, alice, "m1"); data["token"] != "t2" || data["refresh"] != "r2" || data["error"] != nil {
		t.Errorf("stored = %v", data)
	}
}

// === Matrix linked again ===

// matrix_encryption_held puts in the cache an open device of a linked Matrix
// account, acting as the device named with the copy of the account its row
// holds now, and records it as the account's device.
func matrix_encryption_held(t *testing.T, user *User, account string, device string) *encryption_matrix {
	t.Helper()
	d := &encryption_matrix{user: user, account: account, device: device, linked: linked_get(user, account)}
	memory, _ := mautrix.NewMemoryStateStore().(*mautrix.MemoryStateStore)
	d.rooms = &encryption_rooms{MemoryStateStore: memory, d: d}
	d.syncer = mautrix.NewDefaultSyncer()
	if err := encryption_database(user).exec_e("insert or replace into devices (account, device, created) values (?, ?, ?)", account, device, now()); err != nil {
		t.Fatal(err)
	}
	encryption_lock.Lock()
	encryption_matrices[user.UID+"|"+account] = d
	encryption_lock.Unlock()
	return d
}

// matrix_relink links the issuer's account m1 again by its address, waits
// for the ending of what the link replaced, and answers the account's data.
func matrix_relink(t *testing.T, user *User, f *matrix_issuer) map[string]any {
	t.Helper()
	account := decoded(t)(api_account_link(linked_thread(user), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("matrix")}, linked_kwargs("username", "@alice:"+fake_host(f.server), "password", "secret")))
	if account["id"] != "m1" {
		t.Fatalf("CONTROL: the link made account %v", account["id"])
	}
	linked_endings.Wait()
	return matrix_account(t, user, "m1")
}

// TestLinkedMatrixRelinked: a second link of a Matrix account signed in as a
// new device, while the account's encryption went on as the first, so the
// room keys sent to the new device were never read, and the first device's
// tokens stayed good. The link signs in as the device the account's
// encryption acts as, else the one its link made, whose earlier tokens the
// server ends; the account's open encryption device takes up the new token
// at once; and the link continues the account's session, ending nothing. A
// device the link replaced is ended where it is not the one the encryption
// acts as, and never where it is.
func TestLinkedMatrixRelinked(t *testing.T) {
	start := func(t *testing.T) (*User, *matrix_issuer) {
		alice := create_linked_test_env(t)
		(&inbound_log{}).install(t)
		f := create_matrix_issuer(t)
		linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
		return alice, f
	}
	asked := func(f *matrix_issuer) string {
		f.lock.Lock()
		defer f.lock.Unlock()
		return strings.Join(f.asked, ",")
	}
	accepted := func(f *matrix_issuer, token string) bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		return f.accepted[token]
	}
	refused := func(f *matrix_issuer, token string) bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		for _, sent := range f.refused {
			if sent == token {
				return true
			}
		}
		return false
	}

	t.Run("same device", func(t *testing.T) {
		alice, f := start(t)
		matrix_issued(t, alice, f, "m1", "t0", "r0", map[string]any{"generation": "g0"})
		f.accept("t0")
		d := matrix_encryption_held(t, alice, "m1", "DEV1")
		data := matrix_relink(t, alice, f)
		if named := asked(f); named != "DEV1" {
			t.Errorf("THE POINT (asked): the sign-in named %q, want the account's device", named)
		}
		if data["device"] != "DEV1" || data["token"] != "linked" || data["refresh"] != "relinked" {
			t.Errorf("THE POINT (kept): the account holds %v, want its device with the new tokens", data)
		}
		if accepted(f, "t0") {
			t.Error("CONTROL: the server kept the token the device held before")
		}
		if token := d.linked.get("token"); token != "linked" || d.linked.get("refresh") != "relinked" {
			t.Errorf("THE POINT (handed): the encryption device holds %q, want the new sign-in's token", token)
		}
		if status, _, err := d.request(context.Background(), "GET", &url.URL{Path: "/_matrix/client/v3/account/whoami"}, nil); err != nil || status != 200 {
			t.Errorf("the encryption device's request answered %d, %v", status, err)
		}
		if refused(f, "t0") {
			t.Error("THE POINT (handed): a request went with the token the sign-in ended")
		}
		if data["generation"] != "g0" || f.ended() != 0 {
			t.Errorf("THE POINT (continued): the link of the same device made generation %v and ended %d sign-ins", data["generation"], f.ended())
		}
	})

	// Linked again before links signed in as the device the account was: its
	// encryption acts as the first device, its row holds a second. The link
	// signs in as the first, and ends the second.
	t.Run("linked again before", func(t *testing.T) {
		alice, f := start(t)
		matrix_issued(t, alice, f, "m1", "t0", "r0", map[string]any{"device": "DEV2"})
		f.accept("t0")
		d := matrix_encryption_held(t, alice, "m1", "DEV1")
		data := matrix_relink(t, alice, f)
		if named := asked(f); named != "DEV1" {
			t.Errorf("THE POINT (asked): the sign-in named %q, want the device the encryption acts as", named)
		}
		if data["device"] != "DEV1" {
			t.Errorf("THE POINT (kept): the account holds device %v", data["device"])
		}
		if f.ended() != 1 || accepted(f, "t0") {
			t.Errorf("THE POINT (ended): %d sign-ins ended, and the second device's token accepted %v", f.ended(), accepted(f, "t0"))
		}
		if d.linked.get("token") != "linked" {
			t.Errorf("THE POINT (handed): the encryption device holds %q", d.linked.get("token"))
		}
	})

	// A server that makes a new device whatever the sign-in names keeps the
	// device the encryption acts as signed in, and the encryption acting as
	// it with its own token.
	t.Run("new device", func(t *testing.T) {
		alice, f := start(t)
		f.ignoring = true
		matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
		f.accept("t0")
		d := matrix_encryption_held(t, alice, "m1", "DEV1")
		data := matrix_relink(t, alice, f)
		if named := asked(f); named != "DEV1" || data["device"] != "DEV2" {
			t.Fatalf("CONTROL: the sign-in named %q and the server made %v", named, data["device"])
		}
		if f.ended() != 0 || !accepted(f, "t0") {
			t.Errorf("THE POINT (kept): the device the encryption acts as was ended: %d sign-ins ended", f.ended())
		}
		if d.linked.get("token") != "t0" {
			t.Errorf("THE POINT (own): the encryption device acting as DEV1 took up DEV2's token %q", d.linked.get("token"))
		}
		// Its renewal does not take up DEV2's token from the row either.
		if err := matrix_renew(context.Background(), d.linked, "t0"); !errors.Is(err, matrix_elsewhere) || d.linked.get("token") != "t0" {
			t.Errorf("THE POINT (renewal): the encryption device's renewal answered %v and holds %q, want matrix_elsewhere and its own token", err, d.linked.get("token"))
		}
		// The account's page asks for it to be linked again.
		row, _ := db_user(alice, "user").row("select * from accounts where id='m1'")
		failure, _ := account_present(alice, row)["failure"].(map[string]any)
		if failure["reason"] != "encryption" {
			t.Errorf("THE POINT (told): the account's failure is %v, want the encryption reason", failure)
		}
	})
}

// TestLinkedMatrixRelinkHolds: a link of an account linked already holds
// the account's renewal slot from before its sign-in, which ends the
// device's old tokens, until the caller has written the new ones, so a
// renewal waits for them rather than being refused with the old one; a
// first link holds nothing.
func TestLinkedMatrixRelinkHolds(t *testing.T) {
	alice := create_linked_test_env(t)
	(&inbound_log{}).install(t)
	f := create_matrix_issuer(t)
	fields := map[string]string{"username": "@alice:" + fake_host(f.server), "password": "secret"}
	free := func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		release, err := linked_hold(ctx, &linked{user: alice, id: "m1"})
		if err != nil {
			return false
		}
		release()
		return true
	}
	_, _, release, err := matrix_link(context.Background(), alice, fields)
	if err != nil {
		t.Fatalf("CONTROL: a first link failed: %v", err)
	}
	release()
	if !free() {
		t.Fatal("CONTROL: a first link held a slot")
	}
	matrix_issued(t, alice, f, "m1", "t0", "r0", nil)
	_, _, release, err = matrix_link(context.Background(), alice, fields)
	if err != nil {
		t.Fatalf("CONTROL: the link again failed: %v", err)
	}
	if free() {
		t.Error("THE POINT: the link again answered with the account's renewal slot free before its row was written")
	}
	release()
	if !free() {
		t.Error("CONTROL: the slot stayed held after its release")
	}
}

// TestLinkedMatrixRelinkedAccount: the device a sign-in names is that of the
// account asked for on the server the sign-in goes to - the address typed
// whole, case aside, or the user name linked through the same server or
// client base - the device its encryption acts as before the one its link
// made; and none for another account, a hosted one, or where two fit.
func TestLinkedMatrixRelinkedAccount(t *testing.T) {
	alice := create_linked_test_env(t)
	add := func(id string, address string, data map[string]any) {
		data["id"] = address
		db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values (?, 'matrix', 'Account', ?, ?, 1, 1, 1)", id, address, json_encode(data))
	}
	add("a", "@alice:example.org", map[string]any{"server": "example.org", "base": "https://matrix.example.org", "device": "A"})
	add("b", "@bob:example.org", map[string]any{"server": "example.org", "base": "https://matrix.example.org", "device": "B"})
	add("c", "@carol:example.org", map[string]any{"hosted": true, "device": "C"})
	add("e1", "@erin:one.example", map[string]any{"server": "one.example", "base": "https://shared.example", "device": "E1"})
	add("e2", "@erin:two.example", map[string]any{"server": "two.example", "base": "https://shared.example", "device": "E2"})
	if err := encryption_database(alice).exec_e("insert into devices (account, device, created) values ('b', 'BE', 1)"); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		address string
		whole   bool
		server  string
		base    string
		want    string
	}{
		{"@alice:example.org", true, "example.org", "https://matrix.example.org", "A"},
		{"@ALICE:example.org", true, "example.org", "https://matrix.example.org", "A"},
		{"@alice:example.org", false, "example.org", "https://elsewhere.example", "A"},
		{"@alice:matrix.example.org", false, "matrix.example.org", "https://matrix.example.org", "A"},
		{"@alice:other.example", false, "other.example", "https://other.example", ""},
		{"@dave:example.org", true, "example.org", "https://matrix.example.org", ""},
		{"@bob:example.org", true, "example.org", "https://matrix.example.org", "BE"},
		{"@carol:example.org", true, "example.org", "https://matrix.example.org", ""},
		{"@erin:three.example", false, "three.example", "https://shared.example", ""},
		{"@erin:one.example", true, "one.example", "https://shared.example", "E1"},
	} {
		if got := matrix_device(alice, c.address, c.whole, c.server, c.base); got != c.want {
			t.Errorf("THE POINT: %s (whole %v) on %s by %s names device %q, want %q", c.address, c.whole, c.server, c.base, got, c.want)
		}
	}
}

// TestLinkedReplaceCarriesState: linking an account again keeps the state its
// data held beside the credential - the conversations hidden, the XMPP rooms
// and archive position, the Mastodon notifications read - and the Matrix sync
// position only where the same device goes on.
func TestLinkedReplaceCarriesState(t *testing.T) {
	alice := create_linked_test_env(t)
	db := db_user(alice, "user")
	defer db.close()
	held := map[string]any{"base": "https://example.org", "device": "DEV1", "token": "t0", "since": "s42", "hidden": []any{"room1"}, "rooms": []any{"room@muc.example.org"}, "archive": "a7", "position": float64(9)}
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m1', 'matrix', 'Alice', '@alice:example.org', ?, 1, 1)", json_encode(held))
	replace := func(device string, base string) map[string]any {
		t.Helper()
		data := map[string]any{"base": base, "device": device, "token": "t1"}
		if _, err := linked_replace(db, "m1", "matrix", "Alice", "@alice:example.org", data, func(map[string]any) {}); err != nil {
			t.Fatal(err)
		}
		row, _ := db.row("select data from accounts where id='m1'")
		stored := account_data(row)
		db.exec("update accounts set data=? where id='m1'", json_encode(held))
		return stored
	}
	same := replace("DEV1", "https://example.org")
	for _, key := range []string{"hidden", "rooms", "archive", "position"} {
		if same[key] == nil {
			t.Errorf("THE POINT: linking again dropped %s: %v", key, same)
		}
	}
	if same["since"] != "s42" {
		t.Errorf("THE POINT: linking again as the same device dropped the sync position: %v", same)
	}
	if same["token"] != "t1" {
		t.Errorf("CONTROL: the new credential was not stored: %v", same)
	}
	other := replace("DEV2", "https://example.org")
	if other["since"] != nil {
		t.Errorf("THE POINT: another device took the old device's sync position: %v", other)
	}
	if other["hidden"] == nil {
		t.Errorf("THE POINT: linking again as another device dropped the hidden conversations: %v", other)
	}
	moved := replace("DEV1", "https://elsewhere.example.org")
	if moved["since"] != nil {
		t.Errorf("THE POINT: a sign-in at another interface took the device's sync position there: %v", moved)
	}
}

// TestLinkedReplaceUnlinkedMeanwhile: an account unlinked between being found
// and being written is linked afresh under the same id, with nothing replaced.
func TestLinkedReplaceUnlinkedMeanwhile(t *testing.T) {
	alice := create_linked_test_env(t)
	db := db_user(alice, "user")
	defer db.close()
	settled := map[string]any{"unset": true}
	previous, err := linked_replace(db, "gone", "matrix", "Alice", "@alice:example.org", map[string]any{"base": "https://example.org", "device": "DEV1", "token": "t1"}, func(held map[string]any) { settled = held })
	if err != nil {
		t.Fatalf("THE POINT: linking again over an account unlinked meanwhile failed: %v", err)
	}
	if previous != nil || settled != nil {
		t.Errorf("THE POINT: an account unlinked meanwhile was taken to hold data: replaced %v, generation settled from %v", previous, settled)
	}
	row, _ := db.row("select data from accounts where id='gone'")
	if row == nil || account_data(row)["token"] != "t1" {
		t.Errorf("THE POINT: the account was not linked afresh: %v", row)
	}
}
