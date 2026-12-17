// Mochi server: core's push frames and the frames a client sends
// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"nhooyr.io/websocket"
)

// A notification pushed to the on-device distributor goes to the connection
// the notifications app's token opened, as the Android client opens its push
// channel, and not to another app's page holding a socket on the same key:
// the frame carries the notification's title and body, whatever app sent it.
func TestUnifiedPushReachesOnlyTheNotificationsApp(t *testing.T) {
	create_test_routing_env(t)
	websocket_registry_reset(t)
	defer websocket_registry_reset(t)

	version := &AppVersion{Version: "1.0", Paths: []string{"notifications"}, Services: []string{"notifications"}}
	notifications := &App{id: "notifications-app", internal: version}
	version.app = notifications
	apps_lock.Lock()
	apps[notifications.id] = notifications
	apps_lock.Unlock()
	resolution_invalidate()

	mine := websocket_ends(t, "u1", notifications.id, "unifiedpush", "mine")
	theirs := websocket_ends(t, "u1", "app-hostile", "unifiedpush", "theirs")

	data := map[string]any{"endpoint": "/notifications/-/push/inbound/abc123"}
	if ok, _, _ := account_deliver_unifiedpush(&User{UID: "u1"}, "42", data, "Title", "the secret body", "", "tag", "", ""); !ok {
		t.Fatal("the local delivery reported failure")
	}

	read, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, frame, err := mine.Read(read)
	if err != nil || !strings.Contains(string(frame), "the secret body") {
		t.Fatalf("THE POINT: the notifications app's push connection received %q, %v; want the push", frame, err)
	}
	quiet, stop := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer stop()
	if _, data, err := theirs.Read(quiet); err == nil {
		t.Errorf("THE POINT: another app's connection on the push key received %q", data)
	}
}

// The push channel's app is the one the notifications service names, which a
// client asks /_/token for by service: an app that only holds the
// notifications path, as a domain's route target holds every path it covers,
// gets no frame.
func TestUnifiedPushFollowsTheServiceNotThePath(t *testing.T) {
	create_test_routing_env(t)
	websocket_registry_reset(t)
	defer websocket_registry_reset(t)

	for _, version := range []*AppVersion{
		{Version: "1.0", Paths: []string{"inbox"}, Services: []string{"notifications"}},
		{Version: "1.0", Paths: []string{"notifications"}},
	} {
		id := "service-app"
		if len(version.Services) == 0 {
			id = "path-app"
		}
		a := &App{id: id, internal: version}
		version.app = a
		apps_lock.Lock()
		apps[a.id] = a
		apps_lock.Unlock()
	}
	resolution_invalidate()
	if a := app_for_path(&User{UID: "u1"}, "notifications"); a == nil || a.id != "path-app" {
		t.Fatalf("CONTROL: the notifications path resolves to %v, want the app holding it", a)
	}

	service := websocket_ends(t, "u1", "service-app", "unifiedpush", "service")
	path := websocket_ends(t, "u1", "path-app", "unifiedpush", "path")
	data := map[string]any{"endpoint": "/notifications/-/push/inbound/abc123"}
	if ok, _, _ := account_deliver_unifiedpush(&User{UID: "u1"}, "42", data, "Title", "the secret body", "", "tag", "", ""); !ok {
		t.Fatal("the local delivery reported failure")
	}
	read, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, frame, err := service.Read(read); err != nil || !strings.Contains(string(frame), "the secret body") {
		t.Errorf("THE POINT: the notifications service's push connection received %q, %v; want the push", frame, err)
	}
	quiet, stop := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer stop()
	if _, frame, err := path.Read(quiet); err == nil {
		t.Errorf("THE POINT: the app holding the notifications path received %q", frame)
	}
}

// A frame a client sends is activity on the connection and nothing more: it is
// not written to the log, where any signed-in page could otherwise write as
// much as its socket carries.
func TestWebsocketFramesAreNotLogged(t *testing.T) {
	create_test_users_db(t)
	sessions := db_open("db/sessions.db")
	sessions.exec("create table sessions (user text not null, code text not null, secret text not null default '', expires integer not null, created integer not null default 0, accessed integer not null default 0, address text not null default '', agent text not null default '', host text not null default '', primary key (user, code))")
	sessions.exec("create table if not exists seen (user text primary key, time integer not null)")
	users := db_open("db/users.db")
	users.exec("create table entities (id text not null primary key, private text not null, fingerprint text not null, user text not null references users(uid) on delete cascade, parent text not null default '', class text not null, name text not null, privacy text not null default 'public', data text not null default '', published integer not null default 0)")
	users.exec("insert into users (uid, username) values ('u1', 'one@example.com')")
	users.exec("insert into entities (id, private, fingerprint, user, class, name) values ('e1', '', 'fp1', 'u1', 'person', 'One')")
	sessions.exec("insert into sessions (user, code, secret, expires) values ('u1', ?, 'secret-frames-1234567890', ?)", session_hash("frames1"), now()+3600)

	var handlers sync.WaitGroup
	t.Cleanup(func() {
		handlers.Wait()
		websocket_settle(t)
		presence_settle()
	})
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/_/websocket", func(c *gin.Context) {
		handlers.Add(1)
		defer handlers.Done()
		websocket_connection(c)
	})
	server := httptest.NewServer(engine)
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	address := "ws" + strings.TrimPrefix(server.URL, "http") + "/_/websocket?key=notifications"
	connection, _, err := websocket.Dial(ctx, address, &websocket.DialOptions{HTTPHeader: http.Header{"Cookie": {"session=frames1"}}})
	if err != nil {
		t.Fatalf("handshake: %v", err)
	}
	// Captured from here, while the connection is the only thing writing.
	captured := log_captured(t)
	const marker = "a-frame-the-client-sent"
	for i := 0; i < 3; i++ {
		if err := connection.Write(ctx, websocket.MessageText, []byte(marker)); err != nil {
			t.Fatalf("writing a frame: %v", err)
		}
	}
	connection.Close(websocket.StatusNormalClosure, "")
	handlers.Wait()

	if logged := strings.Join(captured.lines, "\n"); strings.Contains(logged, marker) {
		t.Errorf("THE POINT: a frame the client sent reached the log: %q", logged)
	}
}
