// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
	"mellium.im/xmpp"
	"mellium.im/xmpp/jid"
	"nhooyr.io/websocket"
)

// TestLinkedCause: why a session ended is sorted into the reason the
// account's page translates, with the status a server answered.
func TestLinkedCause(t *testing.T) {
	dial := &url.Error{Op: "Get", URL: "https://example.org/", Err: &net.OpError{Op: "dial", Net: "tcp", Err: errors.New("connection refused")}}
	for _, c := range []struct {
		name   string
		err    error
		reason string
		status int
	}{
		{"a session that ended with no error", nil, "closed", 0},
		{"a connection that ended", fmt.Errorf("%w: %v", linked_closed, io.ErrUnexpectedEOF), "closed", 0},
		{"a server's error answer", linked_failure(503, []byte(`{"error":"busy"}`)), "status", 503},
		{"a host the owner blocks", &host_refusal{Host: "example.org", Reason: "blocked"}, "blocked", 0},
		{"a redirect to a blocked host", &url.Error{Op: "Get", URL: "https://example.org/", Err: &host_refusal{Host: "example.net", Reason: "blocked"}}, "blocked", 0},
		{"a request whose dial failed", dial, "unreachable", 0},
		{"a connection that could not be made", fmt.Errorf("%w: %w", linked_unreachable, errors.New("no route")), "unreachable", 0},
		{"a request that timed out", fmt.Errorf("the stream could not be opened: %w", context.DeadlineExceeded), "unreachable", 0},
		{"anything else", errors.New("the server's answer is not JSON"), "failed", 0},
	} {
		if reason, status := linked_cause(c.err); reason != c.reason || status != c.status {
			t.Errorf("THE POINT: %s (%v) = %s %d, want %s %d", c.name, c.err, reason, status, c.reason, c.status)
		}
	}
	if text := linked_failure(503, []byte(`{"error":"busy"}`)).Error(); text != "the server answered 503: busy" {
		t.Errorf("a server's error answer reads %q", text)
	}
}

// TestLinkedFailureShown: a linked account answers why it is not working as
// a reason, with the status and when it tries again where there are any; a
// sign-in the server no longer accepts outranks why its session is down.
func TestLinkedFailureShown(t *testing.T) {
	alice := create_linked_test_env(t)
	retry := time.Now().Add(time.Minute)
	s := &linked_session{}
	s.outage.Store(&linked_outage{reason: "status", status: 502, retry: retry, err: linked_failure(502, nil)})
	key := linked_session_key(alice.UID, "d1")
	linked_lock.Lock()
	linked_sessions[key] = s
	linked_lock.Unlock()
	defer func() {
		linked_lock.Lock()
		delete(linked_sessions, key)
		linked_lock.Unlock()
	}()

	present := account_present(alice, map[string]any{"id": "d1", "type": "mastodon", "data": json_encode(map[string]any{"server": "example.org"})})
	failure, _ := present["failure"].(map[string]any)
	if failure["reason"] != "status" || failure["status"] != 502 || failure["retry"] != retry.Unix() || present["error"] != "the server answered 502: " || present["connected"] != false {
		t.Errorf("THE POINT: a session that is down = %v", present)
	}
	present = account_present(alice, map[string]any{"id": "d1", "type": "mastodon", "data": json_encode(map[string]any{"server": "example.org", "error": linked_signed_out.Error()})})
	if failure, _ := present["failure"].(map[string]any); len(failure) != 1 || failure["reason"] != "signed_out" {
		t.Errorf("THE POINT: a sign-in no longer accepted, with the session down = %v", present["failure"])
	}
	present = account_present(alice, map[string]any{"id": "b1", "type": "bluesky", "data": json_encode(map[string]any{"server": "example.org", "error": linked_signed_out.Error()})})
	if failure, _ := present["failure"].(map[string]any); failure["reason"] != "signed_out" || present["error"] != linked_signed_out.Error() {
		t.Errorf("THE POINT: a linked account with no session whose sign-in is no longer accepted = %v", present)
	}
}

// TestLinkedBlueskyNamesItsIdentifier: a linked Bluesky account answers its
// did, which names its repository, as a hosted one does; what only a hosted
// account has stays out.
func TestLinkedBlueskyNamesItsIdentifier(t *testing.T) {
	alice := create_linked_test_env(t)
	did := "did:plc:3wrb42wxzi2jm7sbmaym4upy"
	present := account_present(alice, map[string]any{"id": "b1", "type": "bluesky", "data": json_encode(map[string]any{"server": "example.org", "did": did, "handle": "alice.example.org"})})
	if present["did"] != did {
		t.Errorf("THE POINT: a linked Bluesky account's did = %v, want %s", present["did"], did)
	}
	for _, key := range []string{"recovery", "labelers", "automated"} {
		if _, set := present[key]; set {
			t.Errorf("a linked Bluesky account answers %s = %v, which only a hosted one has", key, present[key])
		}
	}
}

// mastodon_stream_stub is a Mastodon server whose stream stays open until the
// test ends, counting the reads of its limits, with the conversations given.
func mastodon_stream_stub(t *testing.T, characters int, conversations ...any) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	release := make(chan struct{})
	reads := &atomic.Int64{}
	mux := http.NewServeMux()
	var server *httptest.Server
	mux.HandleFunc("GET /api/v1/instance", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"urls": map[string]any{"streaming_api": "ws://" + fake_host(server)}})
	})
	mux.HandleFunc("GET /api/v2/instance", func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		answer(w, 200, map[string]any{"configuration": map[string]any{"statuses": map[string]any{"max_characters": characters}}})
	})
	mux.HandleFunc("GET /api/v1/conversations", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, append([]any{}, conversations...))
	})
	mux.HandleFunc("GET /api/v1/streaming", func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"tok"}})
		if err != nil {
			return
		}
		go func() {
			for {
				if _, _, err := conn.Read(context.Background()); err != nil {
					return
				}
			}
		}()
		select {
		case <-release:
		case <-r.Context().Done():
		}
		conn.Close(websocket.StatusGoingAway, "")
	})
	server = httptest.NewServer(mux)
	t.Cleanup(func() {
		close(release)
		server.Close()
	})
	return server, reads
}

// mastodon_stream_link links a Mastodon account on a stub server to a user,
// its limits read when refreshed says.
func mastodon_stream_link(user *User, id string, server *httptest.Server, refreshed int64) {
	host := fake_host(server)
	db_user(user, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values (?, 'mastodon', 'Alice', ?, ?, 1, 1, 1)", id, "@alice@"+host, json_encode(map[string]any{"id": "https://" + host + "/@alice", "server": host, "token": "tok", "account": "a1", "refreshed": refreshed}))
}

// TestLinkedSessionsFollowSuspension: suspending a user ends their linked
// accounts' sessions, which would otherwise go on streaming to the apps for
// someone suspended, and activating them again starts the sessions, where
// before only a restart did.
func TestLinkedSessionsFollowSuspension(t *testing.T) {
	saved := networks_development
	t.Cleanup(func() { networks_development = saved })
	networks_development = true
	alice := create_linked_test_env(t)
	server, _ := mastodon_stream_stub(t, 500)
	mastodon_stream_link(alice, "d1", server, now())
	t.Cleanup(func() { linked_stop_user(alice.UID) })
	running := func() bool {
		linked_lock.Lock()
		defer linked_lock.Unlock()
		_, found := linked_sessions[linked_session_key(alice.UID, "d1")]
		return found
	}

	linked_resume_user(alice)
	wait(t, "the stream", func() bool { connected, _ := linked_connected(alice.UID, "d1"); return connected })
	user_suspend(alice.UID)
	if running() {
		t.Error("THE POINT: a suspended user's linked account goes on streaming")
	}
	user_activate(alice.UID)
	if !running() {
		t.Fatal("THE POINT: a user made active again has no session for their linked account until a restart")
	}
	wait(t, "the stream again", func() bool { connected, _ := linked_connected(alice.UID, "d1"); return connected })
}

// TestLinkedSessionsAfterClosureCancelled: closing ends the user's linked
// accounts' sessions, and nothing starts one while the user is closing - a
// restart, a restore's settling, or signing in with the account - as what
// it heard would be dropped while its position moved past it; cancelling the
// closure starts them again, each holding the user as active so that what it
// hears reaches the apps; resuming an account with a session running starts
// no second beside it; and a cancel that finds the account no longer closing
// starts none.
func TestLinkedSessionsAfterClosureCancelled(t *testing.T) {
	saved := networks_development
	t.Cleanup(func() { networks_development = saved })
	networks_development = true
	alice := create_linked_test_env(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	last := map[string]any{"id": "s1", "visibility": "direct", "content": "<p>hello</p>", "created_at": "2026-01-02T03:04:00Z", "account": map[string]any{"id": "b1", "acct": "bob@other.example", "display_name": "Bob"}, "mentions": []any{}, "media_attachments": []any{}}
	server, _ := mastodon_stream_stub(t, 500, map[string]any{"id": "c1", "accounts": []any{map[string]any{"id": "b1", "acct": "bob@other.example"}}, "last_status": last})
	mastodon_stream_link(alice, "d1", server, now())
	t.Cleanup(func() { linked_stop_user(alice.UID) })
	// Whether the user each batch the session heard was handed as was quiet,
	// which the apps are not handed (linked_inbound).
	var lock sync.Mutex
	var quiet []bool
	linked_inbound = func(user *User, account string, network string, events []map[string]any) bool {
		lock.Lock()
		defer lock.Unlock()
		quiet = append(quiet, user_quiet(user))
		return true
	}
	session := func() *linked_session {
		linked_lock.Lock()
		defer linked_lock.Unlock()
		return linked_sessions[linked_session_key(alice.UID, "d1")]
	}
	cancel := func(user *User, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
		c.Set("mochi_login", user)
		web_auth_close_cancel(c)
		if w.Code != want {
			t.Fatalf("cancel = %d %s, want %d", w.Code, w.Body.String(), want)
		}
	}

	// Closed, and the server restarted, which starts no session for a closing
	// user (linked_resume).
	if _, err := user_close(alice, ""); err != nil {
		t.Fatal(err)
	}
	linked_resume()
	if session() != nil {
		t.Fatal("CONTROL: a restart started a session for a closing user's linked account")
	}
	// Made active by a restore's settling, as read before the closing, or
	// signing in with the account, which renews its link.
	linked_resume_user(alice)
	if session() != nil {
		t.Error("THE POINT: resuming a closing user's linked accounts started a session")
	}
	host := fake_host(server)
	linked_store(user_by_uid(alice.UID), "mastodon", &linked_profile{ID: "https://" + host + "/@alice", Address: "@alice@" + host, Name: "Alice", Server: host}, map[string]any{"token": "tok", "account": "a1", "refreshed": now()})
	if session() != nil {
		t.Error("THE POINT: signing in with a closing user's linked account started its session")
	}
	// A cancel whose request read the account as closing, which is now being
	// restored, is refused and changes nothing.
	users := db_open("db/users.db")
	users.exec("update users set status='pending-restore' where uid=?", alice.UID)
	stale := user_by_uid(alice.UID)
	stale.Status = "closing"
	cancel(stale, http.StatusBadRequest)
	if session() != nil {
		t.Error("THE POINT: a cancel that found the account no longer closing started its linked sessions")
	}
	users.exec("update users set status='closing' where uid=?", alice.UID)

	cancel(user_by_uid(alice.UID), http.StatusOK)
	running := session()
	if running == nil {
		t.Fatal("THE POINT: cancelling the closure started no session for the linked account until a restart")
	}
	wait(t, "the session's first batch", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return len(quiet) > 0
	})
	lock.Lock()
	if quiet[0] {
		t.Error("THE POINT: the session holds the user as closing, so the apps are handed nothing it hears")
	}
	lock.Unlock()

	// Closing ends the session running, as nothing of a closing user is
	// taken in; cancelling starts one again, and resuming once more keeps
	// that one.
	if _, err := user_close(alice, ""); err != nil {
		t.Fatal(err)
	}
	select {
	case <-running.ended:
	case <-time.After(10 * time.Second):
		t.Error("THE POINT: closing left the linked account's session running")
	}
	if session() != nil {
		t.Error("THE POINT: closing left the linked account's session in place")
	}
	cancel(user_by_uid(alice.UID), http.StatusOK)
	again := session()
	if again == nil {
		t.Fatal("THE POINT: cancelling a closure after the session ended started none")
	}
	linked_resume_user(user_by_uid(alice.UID))
	if session() != again {
		t.Error("THE POINT: resuming started a second session for an account with one running")
	}
}

// TestLinkedMatrixOfflineAsSessionEnds: a linked Matrix account's session
// ended as its user closes their account, or is suspended, tells the
// account's server they are offline, though the ending cancels the session's
// own requests, the telling of the closing's among them.
func TestLinkedMatrixOfflineAsSessionEnds(t *testing.T) {
	saved := networks_development
	t.Cleanup(func() { networks_development = saved })
	networks_development = true
	alice := create_linked_test_env(t)
	// The test's users table predates the purge timestamp a closing sets.
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	db_open("db/sessions.db").exec("create table if not exists seen (user text not null primary key, time integer not null)")
	connections := presence_connections
	presence_connections = map[string]map[string]*presence_connection{}
	t.Cleanup(func() {
		presence_settle()
		presence_connections = connections
	})
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	// The presence the server keeps, by status: each is answered a moment
	// after it comes, and kept only where its client still waits for the
	// answer, as one cancelled tells the server nothing it acts on.
	var lock sync.Mutex
	kept := map[string]int{}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /_matrix/client/v3/sync", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(50 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		answer(w, 200, map[string]any{"next_batch": "s1"})
	})
	mux.HandleFunc("PUT /_matrix/client/v3/presence/{user}/status", func(w http.ResponseWriter, r *http.Request) {
		body := json_body(r)
		select {
		case <-time.After(100 * time.Millisecond):
		case <-r.Context().Done():
			return
		}
		lock.Lock()
		kept[as_string(body["presence"])]++
		lock.Unlock()
		answer(w, 200, map[string]any{})
	})
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	host := fake_host(server)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": server.URL, "token": "mt1"}))
	count := func(status string) int {
		lock.Lock()
		defer lock.Unlock()
		return kept[status]
	}
	cancel := func() {
		t.Helper()
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
		c.Set("mochi_login", user_by_uid(alice.UID))
		web_auth_close_cancel(c)
		if w.Code != 200 {
			t.Fatalf("cancel = %d %s", w.Code, w.Body.String())
		}
	}

	presence_connect(alice.UID, "w1", "", "web", "")
	linked_start(linked_get(alice, "m1"))
	wait(t, "CONTROL: the user shown online", func() bool { return count("online") > 0 })
	// An ending told for a user active again by then shows them nothing.
	matrix_offline(linked_get(alice, "m1"))
	if count("offline") != 0 {
		t.Errorf("THE POINT: the account's server kept %d offline presence for an active user", count("offline"))
	}
	if _, err := user_close(alice, ""); err != nil {
		t.Fatal(err)
	}
	if count("offline") != 1 {
		t.Errorf("THE POINT: the account's server kept %d offline presence as the user closed, want 1", count("offline"))
	}

	cancel()
	wait(t, "CONTROL: the user shown online again", func() bool { return count("online") > 1 })
	user_suspend(alice.UID)
	if count("offline") != 2 {
		t.Errorf("THE POINT: the account's server kept %d offline presence in all as the user was suspended, want 2", count("offline"))
	}
}

// TestMastodonLimitsKeptBySession: a linked Mastodon account's own session
// reads its server's limits when it connects where they are old, and again as
// they age while the stream stays up; limits read recently are not read again
// at connect; and the manager starts the sessions and returns, with no hourly
// walk over every user to find the accounts due.
func TestMastodonLimitsKeptBySession(t *testing.T) {
	saved_age, saved_switch := mastodon_limits_age, networks_development
	t.Cleanup(func() { mastodon_limits_age, networks_development = saved_age, saved_switch })
	mastodon_limits_age, networks_development = 2*time.Second, true
	alice := create_linked_test_env(t)
	old, old_reads := mastodon_stream_stub(t, 777)
	recent, recent_reads := mastodon_stream_stub(t, 888)
	mastodon_stream_link(alice, "d1", old, 1)
	mastodon_stream_link(alice, "d2", recent, now())
	// The sessions end, and are waited for, before anything they read is put
	// back.
	t.Cleanup(func() { linked_stop_user(alice.UID) })

	done := make(chan struct{})
	go func() {
		linked_manager()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("THE POINT: the manager did not return once the sessions were started: it walks every user on a timer")
	}
	for _, id := range []string{"d1", "d2"} {
		wait(t, "the stream of "+id, func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	}
	// The stub counts a read as it answers, before the session has the
	// answer, so what is waited for is the limits as the account keeps them.
	wait(t, "THE POINT: the limits read at connect, kept", func() bool {
		limits, _ := linked_get(alice, "d1").value("limits").(map[string]any)
		return as_int64(limits["characters"]) == 777
	})
	time.Sleep(300 * time.Millisecond)
	if n := recent_reads.Load(); n != 0 {
		t.Errorf("THE POINT: limits read a moment ago were read again at connect (%d reads)", n)
	}
	if n := old_reads.Load(); n != 1 {
		t.Errorf("THE POINT: limits just read were read again before they aged (%d reads)", n)
	}
	wait(t, "the limits read again as they aged, the stream still up", func() bool { return old_reads.Load() >= 2 })
}

// TestMastodonOutage: a Mastodon account whose stream the server refuses
// answers the status and when it tries again, and no time while it tries;
// once the stream is open it answers no failure, and when the stream ends,
// that it ended.
func TestMastodonOutage(t *testing.T) {
	alice := create_linked_test_env(t)
	saved := linked_retry
	linked_retry = 1500 * time.Millisecond
	defer func() { linked_retry = saved }()
	var lock sync.Mutex
	instances, streams := 0, 0
	hold := make(chan struct{})
	drop := make(chan struct{})
	var release, dropped sync.Once
	mux := http.NewServeMux()
	var server *httptest.Server
	mux.HandleFunc("GET /api/v1/instance", func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		instances++
		n := instances
		lock.Unlock()
		if n == 2 {
			<-hold
		}
		answer(w, 200, map[string]any{"urls": map[string]any{"streaming_api": "ws://" + fake_host(server)}})
	})
	mux.HandleFunc("GET /api/v1/conversations", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, []any{})
	})
	mux.HandleFunc("GET /api/v1/streaming", func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		streams++
		n := streams
		lock.Unlock()
		if n == 1 {
			w.WriteHeader(http.StatusGatewayTimeout)
			return
		}
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"tok"}})
		if err != nil {
			return
		}
		go func() {
			for {
				if _, _, err := conn.Read(context.Background()); err != nil {
					return
				}
			}
		}()
		<-drop
		conn.Close(websocket.StatusGoingAway, "")
	})
	server = httptest.NewServer(mux)
	defer server.Close()
	defer release.Do(func() { close(hold) })
	defer dropped.Do(func() { close(drop) })
	host := fake_host(server)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('d1', 'mastodon', 'Alice', ?, ?, 1, 1, 1)", "@alice@"+host, json_encode(map[string]any{"id": "https://" + host + "/@alice", "server": host, "token": "tok", "account": "a1"}))
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	present := func() map[string]any {
		return decoded(t)(api_account_get(thread, fn, sl.Tuple{sl.String("d1")}, nil))
	}
	linked_start(linked_get(alice, "d1"))
	defer linked_stop(alice.UID, "d1")

	var outage *linked_outage
	wait(t, "the refused stream", func() bool { _, outage = linked_connected(alice.UID, "d1"); return outage != nil })
	if outage.reason != "status" || outage.status != http.StatusGatewayTimeout {
		t.Errorf("THE POINT: a refused stream = %s %d (%v)", outage.reason, outage.status, outage)
	}
	if left := time.Until(outage.retry); left < linked_retry/2 {
		t.Errorf("THE POINT: the retry is %v away, want about %v", left, linked_retry)
	}
	shown := present()
	failure, _ := shown["failure"].(map[string]any)
	if failure["reason"] != "status" || failure["status"] != int64(http.StatusGatewayTimeout) || failure["retry"] != outage.retry.Unix() {
		t.Errorf("THE POINT: failure = %v", shown["failure"])
	}
	if text, _ := shown["error"].(string); !strings.Contains(text, "504") {
		t.Errorf("THE POINT: the error text older clients print = %q", text)
	}

	wait(t, "the second attempt", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return instances == 2
	})
	_, outage = linked_connected(alice.UID, "d1")
	if outage == nil || outage.reason != "status" || !outage.retry.IsZero() {
		t.Errorf("THE POINT: while trying again = %v", outage)
	}
	if failure, _ := present()["failure"].(map[string]any); failure["reason"] != "status" || failure["retry"] != nil {
		t.Errorf("THE POINT: failure while trying again = %v", failure)
	}
	release.Do(func() { close(hold) })

	wait(t, "the stream", func() bool { connected, _ := linked_connected(alice.UID, "d1"); return connected })
	if shown := present(); shown["failure"] != nil || shown["error"] != nil {
		t.Errorf("THE POINT: an open stream answers failure %v, error %v", shown["failure"], shown["error"])
	}
	dropped.Do(func() { close(drop) })

	wait(t, "the stream to end", func() bool {
		_, outage = linked_connected(alice.UID, "d1")
		return outage != nil && outage.reason == "closed"
	})
	if failure, _ := present()["failure"].(map[string]any); failure["reason"] != "closed" || failure["status"] != nil || failure["retry"] == nil {
		t.Errorf("THE POINT: failure once the stream ended = %v", failure)
	}
}

// TestXMPPOutage: an XMPP account whose server cannot be reached answers
// that, a connected one no failure, and one whose server ends the stream,
// cleanly or not, that it ended.
func TestXMPPOutage(t *testing.T) {
	alice := create_linked_test_env(t)
	saved := linked_retry
	linked_retry = 500 * time.Millisecond
	defer func() { linked_retry = saved }()
	fake := create_xmpp_fake(t, "secret")
	var up atomic.Bool
	xmpp_dial = func(ctx context.Context, address jid.JID) (net.Conn, error) {
		if !up.Load() {
			return nil, errors.New("no route to the server")
		}
		return fake.dial(ctx, address)
	}
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('x1', 'xmpp', 'alice', 'alice@example.org', ?, 1, 1, 1)", json_encode(map[string]any{"id": "xmpp:alice@example.org", "address": "alice@example.org", "server": "example.org", "password": "secret"}))
	linked_start(linked_get(alice, "x1"))
	defer linked_halted(t, alice.UID, "x1")

	var outage *linked_outage
	wait(t, "the failed dial", func() bool { _, outage = linked_connected(alice.UID, "x1"); return outage != nil })
	if outage.reason != "unreachable" {
		t.Errorf("THE POINT: a server that cannot be reached = %s (%v)", outage.reason, outage)
	}

	up.Store(true)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, "x1"); return connected })
	if _, outage := linked_connected(alice.UID, "x1"); outage != nil {
		t.Errorf("THE POINT: a connected session = %v", outage)
	}
	// The fake keeps a session once its side of the negotiation returns,
	// which can be after the client has said it is connected: the session
	// is waited for, and the next is one begun after those seen before.
	var session *xmpp.Session
	seen := 0
	newest := func() bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		if len(fake.sessions) <= seen {
			return false
		}
		session, seen = fake.sessions[len(fake.sessions)-1], len(fake.sessions)
		return true
	}
	wait(t, "the fake's session", newest)
	session.Close()
	wait(t, "the closed stream", func() bool {
		connected, outage := linked_connected(alice.UID, "x1")
		return !connected && outage != nil
	})
	if _, outage = linked_connected(alice.UID, "x1"); outage.reason != "closed" {
		t.Errorf("THE POINT: a stream the server ended = %s (%v)", outage.reason, outage)
	}

	wait(t, "the connection again", func() bool { connected, _ := linked_connected(alice.UID, "x1"); return connected })
	wait(t, "the fake's new session", newest)
	session.Conn().Write([]byte("<<not xml"))
	wait(t, "the broken stream", func() bool { connected, _ := linked_connected(alice.UID, "x1"); return !connected })
	wait(t, "the reason", func() bool { _, outage = linked_connected(alice.UID, "x1"); return outage != nil })
	if outage.reason != "closed" {
		t.Errorf("THE POINT: a stream that broke = %s (%v)", outage.reason, outage)
	}
}
