// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	sl "go.starlark.net/starlark"
)

// create_presence_test_env is create_linked_test_env with the seen table and
// an empty presence registry, restored afterwards.
func create_presence_test_env(t *testing.T) *User {
	t.Helper()
	alice := create_linked_test_env(t)
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
	saved := presence_connections
	presence_connections = map[string]map[string]*presence_connection{}
	// Registered after the linked environment's cleanups, so it runs before
	// them: a presence change notifies after the call that made it, and those
	// notifications read the globals the environment restores.
	t.Cleanup(func() {
		presence_settle()
		presence_connections = saved
	})
	return alice
}

// TestPresenceConnections: connections make a user present with the status of
// the most present one; a status set reaches one login session's connections
// and no other; the last connection ending leaves the user offline, seen at
// that moment or at their sessions' last access, whichever is later.
func TestPresenceConnections(t *testing.T) {
	alice := create_presence_test_env(t)
	if status, seen, connections := presence_user(alice.UID); status != "offline" || seen != 0 || len(connections) != 0 {
		t.Fatalf("a user never seen = %s %d %v", status, seen, connections)
	}
	presence_connect(alice.UID, "c1", "s1", "web", "")
	presence_connect(alice.UID, "c2", "", "xmpp", "phone")
	status, seen, connections := presence_user(alice.UID)
	if status != "online" || seen < now()-1 || len(connections) != 2 || connections[0].ID != "c1" || connections[1].Kind != "xmpp" || connections[1].Device != "phone" {
		t.Fatalf("two connections = %s %d %+v", status, seen, connections)
	}

	if changed := presence_set(alice.UID, "s1", "", "busy", "in a call"); changed != 1 {
		t.Errorf("set by session changed %d, want 1", changed)
	}
	if changed := presence_set(alice.UID, "", "", "nonsense", ""); changed != 0 {
		t.Errorf("an invalid status changed %d", changed)
	}
	status, _, connections = presence_user(alice.UID)
	if status != "online" || connections[0].Status != "busy" || connections[0].Message != "in a call" || connections[1].Status != "online" {
		t.Errorf("after one busy = %s %+v", status, connections)
	}
	if changed := presence_set(alice.UID, "", "c2", "away", ""); changed != 1 {
		t.Errorf("set by connection changed %d, want 1", changed)
	}
	if status, _, _ := presence_user(alice.UID); status != "busy" {
		t.Errorf("busy and away = %s, want busy", status)
	}
	if changed := presence_set(alice.UID, "", "", "away", ""); changed != 2 {
		t.Errorf("set for the user changed %d, want 2", changed)
	}
	if status, _, _ := presence_user(alice.UID); status != "away" {
		t.Errorf("all away = %s", status)
	}

	presence_disconnect(alice.UID, "c1")
	if status, _, connections := presence_user(alice.UID); status != "away" || len(connections) != 1 || connections[0].ID != "c2" {
		t.Errorf("one left = %s %+v", status, connections)
	}
	presence_disconnect(alice.UID, "c2")
	presence_disconnect(alice.UID, "c2")
	status, seen, connections = presence_user(alice.UID)
	if status != "offline" || len(connections) != 0 || seen < now()-1 {
		t.Errorf("none left = %s %d %v", status, seen, connections)
	}
	if _, found := presence_connections[alice.UID]; found {
		t.Error("an empty registry entry was kept")
	}

	// A later access of a session is the later moment.
	db := db_open("db/sessions.db")
	db.exec("update seen set time=? where user=?", now()-600, alice.UID)
	db.exec("insert into sessions (user, code, secret, expires, created, accessed) values (?, 'code1', '', ?, ?, ?)", alice.UID, now()+3600, now()-900, now()-300)
	if _, seen, _ := presence_user(alice.UID); seen != presence_seen(alice.UID) || seen < now()-301 || seen > now()-299 {
		t.Errorf("seen = %d, want the session's access %d", seen, now()-300)
	}
	db.exec("update seen set time=? where user=?", now()-100, alice.UID)
	if _, seen, _ := presence_user(alice.UID); seen < now()-101 || seen > now()-99 {
		t.Errorf("seen = %d, want the recorded moment %d", seen, now()-100)
	}
}

// TestPresenceAPI: the user's own presence is read with presence/read - the
// status, its text and when they were last seen - and their connections only
// with user/sessions/read as well; the status of this login session's
// connections is set with user/sessions/write; a bad status or no permission
// is refused.
func TestPresenceAPI(t *testing.T) {
	alice := create_presence_test_env(t)
	app := create_external_app("app1")
	thread := create_test_thread(alice, app)
	thread.SetLocal("session", "s1")
	fn := sl.NewBuiltin("test", nil)
	presence_connect(alice.UID, "c1", "s1", "web", "")
	presence_connect(alice.UID, "c2", "s2", "web", "")

	if _, err := api_presence_get(thread, fn, nil, nil); err == nil || !strings.Contains(err.Error(), "permission") {
		t.Errorf("get without permission: %v", err)
	}
	permission_grant(alice, app.id, "user/sessions/read")
	if _, err := api_presence_get(thread, fn, nil, nil); err == nil || !strings.Contains(err.Error(), "presence/read") {
		t.Errorf("get with the sessions permission alone: %v", err)
	}
	permission_revoke(alice, app.id, "user/sessions/read")
	permission_grant(alice, app.id, "presence/read")
	got := decoded(t)(api_presence_get(thread, fn, nil, nil))
	if _, listed := got["connections"]; got["status"] != "online" || listed {
		t.Errorf("get with presence/read alone = %v, want the status without the connections", got)
	}
	permission_grant(alice, app.id, "user/sessions/read")
	got = decoded(t)(api_presence_get(thread, fn, nil, nil))
	if connections, _ := got["connections"].([]any); got["status"] != "online" || len(connections) != 2 || connections[0].(map[string]any)["session"] != "s1" {
		t.Errorf("get = %v", got)
	}
	if _, err := api_presence_set(thread, fn, sl.Tuple{sl.String("away")}, nil); err == nil || !strings.Contains(err.Error(), "permission") {
		t.Errorf("set without permission: %v", err)
	}
	permission_grant(alice, app.id, "user/sessions/write")
	if value, err := api_presence_set(thread, fn, sl.Tuple{sl.String("away")}, linked_kwargs("message", "back soon")); err != nil || value.String() != "1" {
		t.Errorf("set = %v %v", value, err)
	}
	if _, err := api_presence_set(thread, fn, sl.Tuple{sl.String("invisible")}, nil); err == nil {
		t.Error("an unknown status was set")
	}
	if _, err := api_presence_set(thread, fn, sl.Tuple{sl.String("away")}, linked_kwargs("message", strings.Repeat("x", 201))); err == nil {
		t.Error("an over-long status text was set")
	}
	got = decoded(t)(api_presence_get(thread, fn, nil, nil))
	connections, _ := got["connections"].([]any)
	if got["status"] != "online" || connections[0].(map[string]any)["status"] != "away" || connections[0].(map[string]any)["message"] != "back soon" || connections[1].(map[string]any)["status"] != "online" {
		t.Errorf("after set = %v", got)
	}
	// The status text is the one of the connection that gives the status.
	presence_set(alice.UID, "s2", "", "online", "at my desk")
	if got = decoded(t)(api_presence_get(thread, fn, nil, nil)); got["message"] != "at my desk" {
		t.Errorf("message = %v, want the online connection's text", got["message"])
	}
	// With no login session on the call, every connection.
	thread.SetLocal("session", "")
	if value, _ := api_presence_set(thread, fn, sl.Tuple{sl.String("busy")}, nil); value.String() != "2" {
		t.Errorf("set from no session changed %v, want 2", value)
	}
}

// TestPresenceStatusTextBounded: a status text is held to the most it may
// be, cut on a character, from whichever way it is set: presence_set, which
// the Matrix client interface sets it through, and an XMPP client's status;
// mochi.presence.set refuses a longer one, saying the bound as it counts it.
func TestPresenceStatusTextBounded(t *testing.T) {
	long := strings.Repeat("a", presence_message_maximum-2) + "写写"
	alice := create_presence_test_env(t)
	presence_connect(alice.UID, "c1", "", "matrix", "")
	presence_set(alice.UID, "", "c1", "away", long)
	_, _, connections := presence_user(alice.UID)
	if message := connections[0].Message; message != strings.Repeat("a", presence_message_maximum-2) {
		t.Errorf("THE POINT: a status text set kept as %d bytes, want it cut to %d on a character", len(message), presence_message_maximum-2)
	}
	app := create_external_app("app1")
	permission_grant(alice, app.id, "user/sessions/write")
	if _, err := api_presence_set(create_test_thread(alice, app), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("away")}, linked_kwargs("message", long)); err == nil || !strings.Contains(err.Error(), "200 bytes") {
		t.Errorf("THE POINT: an over-long status text refused as %v", err)
	}
}

// TestXMPPStatusTextBounded: an XMPP client's status text is held to the most
// a status text may be.
func TestXMPPStatusTextBounded(t *testing.T) {
	env := create_xmpp_server_env(t)
	long := strings.Repeat("a", presence_message_maximum-2) + strings.Repeat("写", 1000)
	phone := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "phone")
	phone.send(`<presence xmlns="jabber:client"><show>away</show><status>` + long + `</status></presence>`)
	wait(t, "THE POINT: the client's status text held to its bound", func() bool {
		_, _, connections := presence_user(env.alice.UID)
		for _, c := range connections {
			if c.Kind == "xmpp" && c.Status == "away" {
				return c.Message == strings.Repeat("a", presence_message_maximum-2)
			}
		}
		return false
	})
}

// TestWebsocketPresence: a web socket opening makes the user present under the
// login session the browser presented, and closing it ends the presence.
func TestWebsocketPresence(t *testing.T) {
	alice := create_presence_test_env(t)
	websocket_open(alice, "chat", "w1", nil, "app1", "s1")
	// The connection's writer ends a moment after the connection, and may
	// send its presence change; it must be gone before the environment's own
	// cleanup waits for those.
	t.Cleanup(func() {
		websockets_lock.Lock()
		for _, clients := range websockets[alice.UID] {
			for _, client := range clients {
				client.cancel()
			}
		}
		delete(websockets, alice.UID)
		websockets_lock.Unlock()
		websocket_settle(t)
	})
	if !websocket_registered(alice, "chat", "w1") {
		t.Fatal("the connection is not registered")
	}
	status, _, connections := presence_user(alice.UID)
	if status != "online" || len(connections) != 1 || connections[0].ID != "w1" || connections[0].Session != "s1" || connections[0].Kind != "web" {
		t.Fatalf("presence after open = %s %+v", status, connections)
	}
	websocket_terminate(nil, alice, "chat", "w1")
	if status, seen, connections := presence_user(alice.UID); status != "offline" || len(connections) != 0 || seen < now()-1 {
		t.Errorf("presence after close = %s %d %v", status, seen, connections)
	}
}

// TestPresenceToldInOrder: a user's presence is told to each network one
// telling at a time, so the last told reads what the state came to; other
// users' are told meanwhile.
func TestPresenceToldInOrder(t *testing.T) {
	alice := create_presence_test_env(t)
	saved_signals, saved_chat := presence_signals, presence_chat
	t.Cleanup(func() { presence_signals, presence_chat = saved_signals, saved_chat })
	var lock sync.Mutex
	running, most, others := map[string]int{}, 0, 0
	tell := func(uid string) {
		lock.Lock()
		running[uid]++
		most = max(most, running[uid])
		if len(running) > 1 {
			others++
		}
		lock.Unlock()
		time.Sleep(50 * time.Millisecond)
		lock.Lock()
		if running[uid]--; running[uid] == 0 {
			delete(running, uid)
		}
		lock.Unlock()
	}
	presence_signals, presence_chat = tell, func(string) {}
	for range 4 {
		presence_notify(alice.UID)
	}
	presence_notify("u-other")
	presence_settle()
	if most != 1 {
		t.Errorf("THE POINT: %d tellings of one user's presence ran at once", most)
	}
	if others == 0 {
		t.Error("CONTROL: another user's presence waited for this one's")
	}
}

// TestPresenceShareInTurn: a hosted Matrix account's showing of the user's
// presence, changed by an app, is told in turn with the other tellings of
// the user's presence to Matrix, so the last to run reads what the state came
// to.
func TestPresenceShareInTurn(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
	saved := presence_connections
	presence_connections = map[string]map[string]*presence_connection{}
	t.Cleanup(func() {
		presence_settle()
		presence_connections = saved
	})
	shown := func() string {
		row, _ := networks_database().row("select shown from presence where account='m1'")
		return row_string(row, "shown")
	}
	h := matrix_hosted_of(alice, account_hosted_get(alice, "m1"))
	if h == nil {
		t.Fatal("alice has no hosted Matrix account")
	}
	presence_connect(alice.UID, "w1", "", "web", "")
	wait(t, "CONTROL: the hosted Matrix account shows the user online", func() bool { return shown() == "online\n" })

	// A telling of alice's presence to Matrix is under way.
	value, _ := presence_order.LoadOrStore(alice.UID+" signals", &sync.Mutex{})
	telling := value.(*sync.Mutex)
	var held sync.Once
	release := func() { held.Do(telling.Unlock) }
	telling.Lock()
	t.Cleanup(release)
	signals_share(h, false)
	time.Sleep(300 * time.Millisecond)
	if shown() != "online\n" {
		t.Errorf("THE POINT: the sharing changed was told while another telling was under way: %q", shown())
	}
	release()
	wait(t, "CONTROL: the sharing changed told once the other is done", func() bool { return shown() == "offline\n" })
}

// TestPresenceToldOfRemoved: a hosted Matrix account's telling, waiting for
// its turn while the account is removed, tells nothing: the account's
// presence was forgotten with it for the next account at the address.
func TestPresenceToldOfRemoved(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
	saved := presence_connections
	presence_connections = map[string]map[string]*presence_connection{}
	t.Cleanup(func() {
		presence_settle()
		presence_connections = saved
	})
	h := matrix_hosted_of(alice, account_hosted_get(alice, "m1"))
	if h == nil {
		t.Fatal("alice has no hosted Matrix account")
	}
	value, _ := presence_order.LoadOrStore(alice.UID+" signals", &sync.Mutex{})
	telling := value.(*sync.Mutex)
	var held sync.Once
	release := func() { held.Do(telling.Unlock) }
	telling.Lock()
	t.Cleanup(release)
	signals_presence_told(h, signals_always)
	db_user(alice, "user").exec("delete from accounts where id='m1'")
	clients_forget(alice, "m1", h.address)
	release()
	presence_settle()
	if row, _ := networks_database().row("select shown from presence where account='m1'"); row != nil {
		t.Errorf("THE POINT: the removed account's presence was kept again: %v", row)
	}
}

// TestPresenceQuietWhileClosing: of a user closing their account other
// networks are shown nothing while Mochi is open: their hosted Matrix account
// tells its rooms and this server's clients that they are offline, their
// hosted XMPP account shows nothing, and a linked account shows offline.
// Closing tells them at once, and cancelling the closure shows the user
// again.
func TestPresenceQuietWhileClosing(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
	db_open("db/sessions.db").exec("create table if not exists sessions (user text not null, code text not null)")
	db_open("db/users.db").exec("alter table users add column purge integer not null default 0")
	saved := presence_connections
	presence_connections = map[string]map[string]*presence_connection{}
	t.Cleanup(func() {
		presence_settle()
		presence_connections = saved
	})
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', '', '@alice:matrix.example', '{}', 1, 1, 1)")
	shown := func() string {
		row, _ := networks_database().row("select shown from presence where account='m1'")
		return row_string(row, "shown")
	}
	linked := func() string {
		status, _ := linked_presence(&linked{user: alice, id: "l1"})
		return status
	}
	chat := func() bool {
		_, _, shown := xmpp_mochi_shown(&xmpp_account{user: alice, id: "x1"})
		return shown
	}

	presence_connect(alice.UID, "w1", "", "web", "")
	wait(t, "CONTROL: the hosted Matrix account shows the user online", func() bool { return shown() == "online\n" })
	if linked() != "online" || !chat() {
		t.Fatalf("CONTROL: an active user's linked account shows %q, XMPP shows them %v", linked(), chat())
	}

	if _, err := user_close(alice, ""); err != nil {
		t.Fatal(err)
	}
	wait(t, "THE POINT: closing shows the user offline to the Matrix account's rooms", func() bool { return shown() == "offline\n" })
	if linked() != "offline" {
		t.Errorf("THE POINT: a closing user's linked account shows %q", linked())
	}
	if chat() {
		t.Error("THE POINT: a closing user's XMPP account shows them")
	}
	presence_set(alice.UID, "", "", "busy", "Here")
	presence_settle()
	if shown() != "offline\n" {
		t.Errorf("THE POINT: a closing user's status change shown to the Matrix account's rooms as %q", shown())
	}
	// Suspended as well, they are no less quiet.
	db_open("db/users.db").exec("update users set suspended=1 where uid=?", alice.UID)
	if linked() != "offline" || chat() {
		t.Errorf("THE POINT: a closing user also suspended shows %q to a linked account, and to XMPP %v", linked(), chat())
	}
	db_open("db/users.db").exec("update users set suspended=0 where uid=?", alice.UID)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("POST", "http://example.com/_/auth/close/cancel", nil)
	c.Set("mochi_login", user_by_uid(alice.UID))
	web_auth_close_cancel(c)
	if w.Code != 200 {
		t.Fatalf("cancel = %d %s", w.Code, w.Body.String())
	}
	wait(t, "THE POINT: cancelling the closure shows the user again", func() bool { return shown() == "unavailable\nHere" })
	if linked() != "busy" || !chat() {
		t.Errorf("after cancelling, the linked account shows %q, XMPP shows them %v", linked(), chat())
	}
}

// TestPresenceQuietWhileSuspended: of a suspended user other networks are
// shown nothing, as of a closing one: suspending tells their hosted Matrix
// account's rooms that they are offline, their hosted XMPP account shows
// nothing, and a linked account shows offline. Lifting the suspension shows
// the user again.
func TestPresenceQuietWhileSuspended(t *testing.T) {
	alice, _ := create_matrix_test_env(t)
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
	saved := presence_connections
	presence_connections = map[string]map[string]*presence_connection{}
	t.Cleanup(func() {
		presence_settle()
		presence_connections = saved
	})
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l1', 'matrix', '', '@alice:matrix.example', '{}', 1, 1, 1)")
	shown := func() string {
		row, _ := networks_database().row("select shown from presence where account='m1'")
		return row_string(row, "shown")
	}
	linked := func() string {
		status, _ := linked_presence(&linked{user: alice, id: "l1"})
		return status
	}
	chat := func() bool {
		_, _, shown := xmpp_mochi_shown(&xmpp_account{user: alice, id: "x1"})
		return shown
	}

	presence_connect(alice.UID, "w1", "", "web", "")
	wait(t, "CONTROL: the hosted Matrix account shows the user online", func() bool { return shown() == "online\n" })
	if linked() != "online" || !chat() {
		t.Fatalf("CONTROL: an active user's linked account shows %q, XMPP shows them %v", linked(), chat())
	}

	user_suspend(alice.UID)
	wait(t, "THE POINT: suspending shows the user offline to the Matrix account's rooms", func() bool { return shown() == "offline\n" })
	if linked() != "offline" {
		t.Errorf("THE POINT: a suspended user's linked account shows %q", linked())
	}
	if chat() {
		t.Error("THE POINT: a suspended user's XMPP account shows them")
	}

	user_activate(alice.UID)
	wait(t, "THE POINT: lifting the suspension shows the user again", func() bool { return shown() == "online\n" })
	if linked() != "online" || !chat() {
		t.Errorf("THE POINT: once the suspension is lifted, the linked account shows %q, XMPP shows them %v", linked(), chat())
	}
}
