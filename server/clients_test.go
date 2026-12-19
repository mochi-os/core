// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/matrix-org/gomatrixserverlib"
	"github.com/matrix-org/gomatrixserverlib/fclient"
	"github.com/matrix-org/gomatrixserverlib/spec"
	sl "go.starlark.net/starlark"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/pushrules"
)

// A clients_transport hands a Matrix client's requests to the client engine
// as requests to example.com.
type clients_transport struct {
	// host is the Host the request comes by: example.com where empty.
	host string
}

func (transport clients_transport) RoundTrip(request *http.Request) (*http.Response, error) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	request.Host = "example.com"
	if transport.host != "" {
		request.Host = transport.host
	}
	if request.Body == nil {
		request.Body = http.NoBody
	}
	c.Request = request
	if !clients_route(c) {
		return nil, fmt.Errorf("the client engine did not answer %s", request.URL.Path)
	}
	// A status set and not yet sent is sent as gin sends it after the handler.
	c.Writer.WriteHeaderNow()
	return w.Result(), nil
}

// create_clients_test_env is create_matrix_test_env with the sign-in
// tables, and root holding a hosted account @root:example.com ("m2") as
// alice holds @alice:example.com ("m1").
func create_clients_test_env(t *testing.T) (*User, *User) {
	t.Helper()
	alice, _ := create_matrix_test_env(t)
	db_open("db/users.db").exec("create table if not exists tokens (hash text primary key not null, user text not null, app text not null, name text not null default '', scopes text not null default '', action text not null default '', entity text not null default '', created integer not null, expires integer not null default 0, kind text not null default '', client text not null default '', account text not null default '', network text not null default '', jkt text not null default '', refresh text not null default '', device text not null default '', scram text not null default '', password text not null default '')")
	db_open("db/sessions.db").exec("create table if not exists accesses (hash text primary key not null, user text not null, used integer not null default 0)")
	db_open("db/sessions.db").exec("create table if not exists seen (user text primary key, time integer not null)")
	root := user_by_uid("u-root")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'root', 'u-root', 'handle', 1)")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m2', 'matrix', 'Root', '@root:example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "root", "domain": "example.com"}))
	actor_register(root, "m2", "matrix", "example.com", "root")
	// A client's syncs make its user present (clients_present), which must
	// not outlast the test.
	presence_lock.Lock()
	present := presence_connections
	presence_connections = map[string]map[string]*presence_connection{}
	presence_lock.Unlock()
	t.Cleanup(func() {
		sliding_lock.Lock()
		sliding_connections = bounded_create[string, *bounded[string, *sliding_connection]](sliding_tokens_maximum, sliding_idle, nil)
		sliding_lock.Unlock()
		presence_settle()
		presence_lock.Lock()
		presence_connections = present
		presence_lock.Unlock()
	})
	return alice, root
}

// clients_client is a mautrix client signed in to an account as a device,
// with a token minted as the sign-in server mints one.
func clients_client(t *testing.T, user *User, account string, address string, device string) *mautrix.Client {
	t.Helper()
	m, _ := signin_mint(user, "", "Test", "matrix", account, clients_api_scopes[0], "", device, false, "")
	if m == nil {
		t.Fatal("no token")
	}
	cli, err := mautrix.NewClient("http://example.com", id.UserID(address), m.token)
	if err != nil {
		t.Fatal(err)
	}
	cli.Client = &http.Client{Transport: clients_transport{}}
	cli.DeviceID = id.DeviceID(m.device)
	cli.DefaultHTTPRetries = 0
	return cli
}

// clients_request sends a client request as JSON and answers the status and
// body.
func clients_request(t *testing.T, cli *mautrix.Client, method string, path string, body any) (int, map[string]any) {
	t.Helper()
	return clients_request_at(t, cli, "example.com", method, path, body)
}

// clients_request_at is clients_request on the host given.
func clients_request_at(t *testing.T, cli *mautrix.Client, host string, method string, path string, body any) (int, map[string]any) {
	t.Helper()
	var reader io.Reader = http.NoBody
	if body != nil {
		data, _ := json.Marshal(body)
		reader = strings.NewReader(string(data))
	}
	request := httptest.NewRequest(method, "http://"+host+path, reader)
	if cli != nil {
		request.Header.Set("Authorization", "Bearer "+cli.AccessToken)
	}
	response, err := clients_transport{host: host}.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	var answer map[string]any
	data, _ := io.ReadAll(response.Body)
	json.Unmarshal(data, &answer)
	return response.StatusCode, answer
}

// TestClientsMedia: the authenticated media paths a client of spec v1.11
// uses answer as the old ones do; a file from another server keeps the name
// that server gave it; and a file from a server without federation media is
// fetched at that server's unauthenticated download.
func TestClientsMedia(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	saved := cache_dir
	cache_dir = t.TempDir()
	defer func() { cache_dir = saved }()
	cli := clients_client(t, alice, "m1", "@alice:example.com", "")
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	r.lock.Lock()
	r.media["named"], r.names["named"] = []byte("a remote picture"), "🐔.png"
	r.legacy["older"], r.names["older"] = []byte("an older server's file"), "older.txt"
	r.lock.Unlock()
	fetch := func(path string) (int, string, string) {
		t.Helper()
		request := httptest.NewRequest("GET", "http://example.com"+path, http.NoBody)
		request.Header.Set("Authorization", "Bearer "+cli.AccessToken)
		response, err := clients_transport{}.RoundTrip(request)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(response.Body)
		return response.StatusCode, response.Header.Get("Content-Disposition"), string(data)
	}
	if status, body := clients_request(t, cli, "GET", "/_matrix/media/v3/config", nil); status != 200 || body["m.upload.size"] == nil {
		t.Fatalf("CONTROL: the old media config = %d %v", status, body)
	}
	if status, body := clients_request(t, cli, "GET", "/_matrix/client/v1/media/config", nil); status != 200 || body["m.upload.size"] == nil {
		t.Errorf("THE POINT: the authenticated media config = %d %v", status, body)
	}
	status, disposition, data := fetch("/_matrix/client/v1/media/download/" + string(r.name) + "/named")
	if status != 200 || data != "a remote picture" {
		t.Errorf("THE POINT: an authenticated download = %d %q", status, data)
	}
	if !strings.Contains(disposition, "filename*=utf-8''"+url.PathEscape("🐔.png")) {
		t.Errorf("THE POINT: a remote file's name was not kept: %q", disposition)
	}
	if status, _, data := fetch("/_matrix/client/v1/media/thumbnail/" + string(r.name) + "/named?width=32&height=32"); status != 200 || data != "a remote picture" {
		t.Errorf("THE POINT: an authenticated thumbnail = %d %q", status, data)
	}
	status, disposition, data = fetch("/_matrix/client/v1/media/download/" + string(r.name) + "/older")
	if status != 200 || data != "an older server's file" || !strings.Contains(disposition, "older.txt") {
		t.Errorf("THE POINT: a file from a server without federation media = %d %q %q", status, data, disposition)
	}

	// A file held already, fetched before or this server's own, is sent from
	// the file: a range and a revalidation answered as asked, and the cache's
	// copy marked as read.
	ask := func(path string, headers ...string) (*http.Response, string) {
		t.Helper()
		request := httptest.NewRequest("GET", "http://example.com"+path, http.NoBody)
		request.Header.Set("Authorization", "Bearer "+cli.AccessToken)
		for i := 0; i+1 < len(headers); i += 2 {
			request.Header.Set(headers[i], headers[i+1])
		}
		response, err := clients_transport{}.RoundTrip(request)
		if err != nil {
			t.Fatal(err)
		}
		data, _ := io.ReadAll(response.Body)
		return response, string(data)
	}
	named := "/_matrix/client/v1/media/download/" + string(r.name) + "/named"
	cached := content_cached(alice, string(r.name), "named")
	earlier := time.Now().Add(-time.Hour)
	os.Chtimes(cached, earlier, earlier)
	response, body := ask(named, "Range", "bytes=0-1")
	if response.StatusCode != http.StatusPartialContent || body != "a " || response.Header.Get("Content-Range") != "bytes 0-1/16" {
		t.Errorf("THE POINT: a range of a fetched file = %d %q %q", response.StatusCode, body, response.Header.Get("Content-Range"))
	}
	if information, err := os.Stat(cached); err != nil || !information.ModTime().After(earlier) {
		t.Errorf("THE POINT: the cache's copy was not marked as read")
	}
	tag := response.Header.Get("ETag")
	if tag != `"`+string(r.name)+`/named"` {
		t.Errorf("THE POINT: a fetched file's validator = %q", tag)
	}
	// The copy's time is its last read, so it is no validator: a range
	// conditioned on the time it was last sent is not refused.
	if response.Header.Get("Last-Modified") != "" {
		t.Errorf("THE POINT: a fetched file's last read sent as its time, %q", response.Header.Get("Last-Modified"))
	}
	if response, body := ask(named, "Range", "bytes=0-1", "If-Unmodified-Since", earlier.UTC().Format(http.TimeFormat)); response.StatusCode != http.StatusPartialContent || body != "a " {
		t.Errorf("THE POINT: a range conditioned on the copy's time = %d %q", response.StatusCode, body)
	}
	if response, body := ask(named, "If-None-Match", tag); response.StatusCode != http.StatusNotModified || body != "" {
		t.Errorf("THE POINT: a revalidation of a fetched file = %d %q", response.StatusCode, body)
	}
	own := decoded(t)(api_account_upload(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m1"), sl.Bytes("our own file"), sl.String("text/plain")}, nil))
	address, _ := own["url"].(string)
	if response, body := ask("/_matrix/client/v1/media/download/example.com/"+strings.TrimPrefix(address, "mxc://example.com/"), "Range", "bytes=0-2"); response.StatusCode != http.StatusPartialContent || body != "our" {
		t.Errorf("THE POINT: a range of this server's own file = %d %q", response.StatusCode, body)
	}
}

// TestContentParseRefusesDotServers: a file's address naming "." or ".." as
// its server names no server, and never a directory above the cache's own.
func TestContentParseRefusesDotServers(t *testing.T) {
	for _, server := range []string{".", ".."} {
		if _, _, err := content_parse("https://" + server + "/_matrix/federation/v1/media/download/abc"); err == nil {
			t.Errorf("THE POINT: %q taken as a server", server)
		}
	}
	if server, id, err := content_parse(content_address("mxc://remote.example/abc")); err != nil || server != "remote.example" || id != "abc" {
		t.Errorf("a file's address = %q %q %v", server, id, err)
	}
}

// clients_bodies is the bodies of a list of events' messages, in order.
func clients_bodies(events []*event.Event) []string {
	var out []string
	for _, e := range events {
		if body, ok := e.Content.Raw["body"].(string); ok && e.Type == event.EventMessage {
			out = append(out, body)
		}
	}
	return out
}

// TestClientsConversation: alice's client makes a direct room and invites
// root; root's client is told of the invitation by its sync, joins, and is
// given alice's message, counted unread until its receipt passes it; a
// device sending one transaction twice sends one event, and is told which
// of the timeline's events it sent; typing reaches the other side; history
// pages back newest first; and a sync waiting for something new answers as
// soon as there is.
func TestClientsConversation(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")

	who, err := a.Whoami(ctx)
	if err != nil || who.UserID != "@alice:example.com" || who.DeviceID != "ALICE" {
		t.Fatalf("whoami = %+v %v", who, err)
	}
	first, err := r.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "trusted_private_chat", Name: "Plans", Invite: []id.UserID{"@root:example.com"}, IsDirect: true})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	invited, err := r.SyncRequest(ctx, 0, first.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	invite := invited.Rooms.Invite[room]
	if invite == nil {
		t.Fatalf("THE POINT: root's sync was not told of the invitation: %+v", invited.Rooms)
	}
	named := false
	for _, e := range invite.State.Events {
		named = named || (e.Type == event.StateRoomName && e.Content.Raw["name"] == "Plans")
	}
	if !named {
		t.Errorf("the invitation does not show the room's name: %+v", invite.State.Events)
	}
	if _, err := r.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	joined, err := r.SyncRequest(ctx, 0, invited.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if joined.Rooms.Join[room] == nil {
		t.Fatalf("root's sync did not give the room it joined: %+v", joined.Rooms)
	}

	// One transaction sent twice is one event; the device that sent it is
	// told its transaction.
	sent, err := a.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": "hello"}, mautrix.ReqSendEvent{TransactionID: "t1"})
	if err != nil {
		t.Fatal(err)
	}
	again, err := a.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": "hello"}, mautrix.ReqSendEvent{TransactionID: "t1"})
	if err != nil || again.EventID != sent.EventID {
		t.Errorf("THE POINT: a transaction sent twice made a second event: %v %v", again, err)
	}
	told, err := r.SyncRequest(ctx, 0, joined.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	entry := told.Rooms.Join[room]
	if entry == nil || fmt.Sprint(clients_bodies(entry.Timeline.Events)) != "[hello]" {
		t.Fatalf("THE POINT: root's sync timeline = %+v", entry)
	}
	if entry.UnreadNotifications == nil || entry.UnreadNotifications.NotificationCount != 1 {
		t.Errorf("THE POINT: the message is not counted unread: %+v", entry.UnreadNotifications)
	}
	if entry.Timeline.Events[len(entry.Timeline.Events)-1].Unsigned.TransactionID != "" {
		t.Error("root is told alice's transaction")
	}
	mine, err := a.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	transaction := ""
	for _, e := range mine.Rooms.Join[room].Timeline.Events {
		if e.ID == sent.EventID {
			transaction = e.Unsigned.TransactionID
		}
	}
	if transaction != "t1" {
		t.Errorf("THE POINT: alice's device is not told the transaction it sent by: %q", transaction)
	}

	// A receipt passing the message reads it, and alice is told of it.
	if err := r.SendReceipt(ctx, room, sent.EventID, event.ReceiptTypeRead, nil); err != nil {
		t.Fatal(err)
	}
	read, err := r.SyncRequest(ctx, 0, told.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if entry := read.Rooms.Join[room]; entry == nil || entry.UnreadNotifications == nil || entry.UnreadNotifications.NotificationCount != 0 {
		t.Errorf("THE POINT: the receipt did not read the notification: %+v", entry)
	}
	receipted, err := a.SyncRequest(ctx, 0, mine.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	found := false
	if entry := receipted.Rooms.Join[room]; entry != nil {
		for _, e := range entry.Ephemeral.Events {
			if e.Type == event.EphemeralEventReceipt {
				var content map[string]map[string]map[string]any
				json.Unmarshal(e.Content.VeryRaw, &content)
				_, found = content[string(sent.EventID)]["m.read"]["@root:example.com"]
			}
		}
	}
	if !found {
		t.Errorf("THE POINT: alice is not told root read the message: %+v", receipted.Rooms.Join[room])
	}

	// Typing reaches the other side.
	if _, err := r.UserTyping(ctx, room, true, 30*time.Second); err != nil {
		t.Fatal(err)
	}
	typed, err := a.SyncRequest(ctx, 0, receipted.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	typing := false
	if entry := typed.Rooms.Join[room]; entry != nil {
		for _, e := range entry.Ephemeral.Events {
			if e.Type == event.EphemeralEventTyping {
				ids, _ := e.Content.Raw["user_ids"].([]any)
				typing = slices.Contains(ids, any("@root:example.com"))
			}
		}
	}
	if !typing {
		t.Errorf("THE POINT: alice is not told root is typing: %+v", typed.Rooms.Join[room])
	}

	// History pages back from the end, newest first.
	if _, err := a.SendText(ctx, room, "second"); err != nil {
		t.Fatal(err)
	}
	page, err := a.Messages(ctx, room, "", "", mautrix.DirectionBackward, nil, 2)
	if err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(clients_bodies(page.Chunk)) != "[second hello]" || page.End == "" {
		t.Errorf("THE POINT: history = %v end %q", clients_bodies(page.Chunk), page.End)
	}
	rest, err := a.Messages(ctx, room, page.End, "", mautrix.DirectionBackward, nil, 50)
	if err != nil || slices.Contains(clients_bodies(rest.Chunk), "hello") || len(rest.Chunk) == 0 {
		t.Errorf("the next page repeats the first or is empty: %v %v", clients_bodies(rest.Chunk), err)
	}

	// A sync waiting for something new answers as soon as there is: root's
	// own presence, which syncing gave, told first.
	presence_settle()
	latest, err := r.SyncRequest(ctx, 0, typed.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	var wait sync.WaitGroup
	var waited *mautrix.RespSync
	var waited_error error
	started := time.Now()
	wait.Add(1)
	go func() {
		defer wait.Done()
		waited, waited_error = r.SyncRequest(ctx, 20000, latest.NextBatch, "", false, "")
	}()
	time.Sleep(200 * time.Millisecond)
	if _, err := a.SendText(ctx, room, "while you wait"); err != nil {
		t.Fatal(err)
	}
	wait.Wait()
	if waited_error != nil || waited.Rooms.Join[room] == nil || !slices.Contains(clients_bodies(waited.Rooms.Join[room].Timeline.Events), "while you wait") || time.Since(started) > 10*time.Second {
		t.Errorf("THE POINT: the waiting sync = %+v %v after %v", waited, waited_error, time.Since(started))
	}

	// What root's client sent is root's in its chat too.
	if rooms_membership(string(room), "@root:example.com") != spec.Join {
		t.Errorf("root's membership = %q", rooms_membership(string(room), "@root:example.com"))
	}
}

// TestClientsAuthentication: a request without a token, with a token of
// another kind or network, or with one lacking the client interface's scope
// is refused, and one with the token in the query is taken.
func TestClientsAuthentication(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	if status, body := clients_request(t, nil, "GET", "/_matrix/client/v3/account/whoami", nil); status != 401 || body["errcode"] != "M_MISSING_TOKEN" {
		t.Errorf("THE POINT: no token: %d %v", status, body)
	}
	fediverse, _ := signin_mint(alice, "", "Other", "fediverse", "f1", "read", "", "", false, "")
	request := httptest.NewRequest("GET", "http://example.com/_matrix/client/v3/account/whoami", nil)
	request.Header.Set("Authorization", "Bearer "+fediverse.token)
	response, _ := clients_transport{}.RoundTrip(request)
	var body map[string]any
	json.NewDecoder(response.Body).Decode(&body)
	if response.StatusCode != 401 || body["errcode"] != "M_UNKNOWN_TOKEN" {
		t.Errorf("THE POINT: another network's token: %d %v", response.StatusCode, body)
	}
	narrow, _ := signin_mint(alice, "", "Narrow", "matrix", "m1", "openid", "", "NARROW", false, "")
	request = httptest.NewRequest("GET", "http://example.com/_matrix/client/v3/account/whoami", nil)
	request.Header.Set("Authorization", "Bearer "+narrow.token)
	response, _ = clients_transport{}.RoundTrip(request)
	body = nil
	json.NewDecoder(response.Body).Decode(&body)
	if response.StatusCode != 403 {
		t.Errorf("THE POINT: a token without the interface's scope: %d %v", response.StatusCode, body)
	}
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	request = httptest.NewRequest("GET", "http://example.com/_matrix/client/v3/account/whoami?access_token="+url.QueryEscape(a.AccessToken), nil)
	response, _ = clients_transport{}.RoundTrip(request)
	body = nil
	json.NewDecoder(response.Body).Decode(&body)
	if response.StatusCode != 200 || body["user_id"] != "@alice:example.com" {
		t.Errorf("a token in the query: %d %v", response.StatusCode, body)
	}
}

// TestClientsSuspended: a suspended user's clients are answered as the
// specification has a locked account's: 401 M_USER_LOCKED with soft_logout
// set, which tells a client to keep its device and its keys, and nothing of
// the account is served. A token past its life and a refresh token are
// answered the same, and kept, so once the suspension is lifted the same
// devices carry on, a suspension longer than a refresh token lasts unused
// counting nothing toward it, at the refresh or in the sweep. A revoked
// token, and a token of a user gone, end the device. A restoring user's
// refresh token is kept, and they are asked to come back.
func TestClientsSuspended(t *testing.T) {
	alice, root := create_clients_test_env(t)
	users := db_open("db/users.db")
	sessions := db_open("db/sessions.db")
	client := func(token string) *mautrix.Client {
		cli, _ := mautrix.NewClient("http://example.com", "@alice:example.com", token)
		return cli
	}
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	revoked := clients_client(t, alice, "m1", "@alice:example.com", "REVOKED")
	phone, _ := signin_mint(alice, "", "Phone", "matrix", "m1", clients_api_scopes[0], "", "PHONE", true, "")
	if phone == nil || phone.refresh == "" {
		t.Fatal("no expiring token")
	}
	for _, cli := range []*mautrix.Client{a, revoked, client(phone.token)} {
		if status, body := clients_request(t, cli, "GET", "/_matrix/client/v3/account/whoami", nil); status != 200 {
			t.Fatalf("CONTROL: a signed-in device = %d %v", status, body)
		}
	}
	locked := func(status int, body map[string]any) bool {
		return status == 401 && body["errcode"] == "M_USER_LOCKED" && body["soft_logout"] == true
	}
	ended := func(status int, body map[string]any) bool {
		return status == 401 && body["errcode"] == "M_UNKNOWN_TOKEN" && body["soft_logout"] == false
	}

	user_suspend(alice.UID)
	for _, path := range []string{"/_matrix/client/v3/account/whoami", "/_matrix/client/v3/sync", "/_matrix/client/v3/joined_rooms", "/_matrix/client/v1/media/config"} {
		if status, body := clients_request(t, a, "GET", path, nil); !locked(status, body) {
			t.Errorf("THE POINT: %s of a suspended user = %d %v", path, status, body)
		}
	}
	users.exec("update tokens set expires=? where hash=?", now()-1, token_hash(phone.token))
	if status, body := clients_request(t, client(phone.token), "GET", "/_matrix/client/v3/account/whoami", nil); !locked(status, body) {
		t.Errorf("THE POINT: a suspended user's token past its life = %d %v", status, body)
	}
	if status, body := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": phone.refresh}); !locked(status, body) {
		t.Errorf("THE POINT: a suspended user's refresh token = %d %v", status, body)
	}
	if n := users.integer("select count(*) from tokens where refresh=?", token_hash(phone.refresh)); n != 1 {
		t.Errorf("THE POINT: a suspended user's refresh token was not kept: %d", n)
	}
	// The suspension lasts longer than a refresh token lasts unused: the
	// access token's life is long past, and the rest is held as it was when
	// the suspension began (tokens_lapsed).
	long := now() - signin_refresh_lifetime - 86400
	users.exec("update tokens set created=?, expires=? where hash=?", long, long+signin_access_lifetime, token_hash(phone.token))
	if used := sessions.integer64("select used from accesses where hash=?", token_hash(phone.token)); used >= 0 {
		t.Errorf("THE POINT: a suspended user's sign-in's rest not held: used %d", used)
	}
	if status, body := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": phone.refresh}); !locked(status, body) {
		t.Errorf("THE POINT: a suspended user's refresh token rested past its life = %d %v", status, body)
	}
	tokens_sweep()
	if n := users.integer("select count(*) from tokens where refresh=?", token_hash(phone.refresh)); n != 1 {
		t.Errorf("THE POINT: the sweep ended a suspended user's sign-in: %d", n)
	}
	token_delete(token_hash(revoked.AccessToken))
	if status, body := clients_request(t, revoked, "GET", "/_matrix/client/v3/account/whoami", nil); !ended(status, body) {
		t.Errorf("THE POINT: a suspended user's revoked token = %d %v", status, body)
	}

	user_activate(alice.UID)
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v3/account/whoami", nil); status != 200 || body["device_id"] != "ALICE" {
		t.Errorf("THE POINT: the device once the suspension is lifted = %d %v", status, body)
	}
	if _, body := clients_request(t, client(phone.token), "GET", "/_matrix/client/v3/account/whoami", nil); body["errcode"] != "M_UNKNOWN_TOKEN" || body["soft_logout"] != true {
		t.Errorf("CONTROL: a token past its life once the suspension is lifted = %v", body)
	}
	tokens_sweep()
	if n := users.integer("select count(*) from tokens where refresh=?", token_hash(phone.refresh)); n != 1 {
		t.Errorf("THE POINT: the sweep ended a sign-in kept through the suspension: %d", n)
	}
	status, body := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": phone.refresh})
	if status != 200 {
		t.Errorf("THE POINT: the refresh token kept through the suspension = %d %v", status, body)
	}

	// A user whose files a restore is replacing is asked to come back, and
	// keeps the refresh token.
	renewed, _ := body["refresh_token"].(string)
	users.exec("update users set status='pending-restore' where uid=?", alice.UID)
	request := httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/refresh", strings.NewReader(json_encode(map[string]any{"refresh_token": renewed})))
	response, err := clients_transport{}.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	body = nil
	json.NewDecoder(response.Body).Decode(&body)
	if response.StatusCode != 503 || body["errcode"] != "M_UNKNOWN" || response.Header.Get("Retry-After") == "" {
		t.Errorf("THE POINT: a restoring user's refresh = %d %v, Retry-After %q", response.StatusCode, body, response.Header.Get("Retry-After"))
	}
	if n := users.integer("select count(*) from tokens where refresh=?", token_hash(renewed)); n != 1 {
		t.Errorf("THE POINT: a restoring user's refresh token was not kept: %d", n)
	}
	users.exec("update users set status='active' where uid=?", alice.UID)
	if status, body := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": renewed}); status != 200 {
		t.Errorf("THE POINT: the refresh token kept through the restore = %d %v", status, body)
	}

	// A user gone.
	b := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	users.exec("delete from users where uid=?", root.UID)
	if status, body := clients_request(t, b, "GET", "/_matrix/client/v3/account/whoami", nil); !ended(status, body) {
		t.Errorf("THE POINT: the token of a user gone = %d %v", status, body)
	}
}

// TestClientsSuspendedLogout: a suspended user may still sign a device out,
// with its token past its life too, and every device: their tokens and
// pushers end at once, and their keys stay, told to no one, until the
// suspension is lifted, when they go and the change is told. A closing
// user's device loses its keys as it signs out. A device a user signed out
// while suspended leaves nothing behind once the user is deleted.
func TestClientsSuspendedLogout(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	users, networks := db_open("db/users.db"), networks_database()
	address := "@alice:example.com"
	device := func(name string) *mautrix.Client {
		t.Helper()
		cli := clients_client(t, alice, "m1", address, name)
		networks.exec("update devices set keys=? where user=? and device=?", `{"device_id":"`+name+`"}`, address, name)
		networks.exec("insert into onetime (user, device, id, key) values (?, ?, 'signed_curve25519:AAAA', '{}')", address, name)
		return cli
	}
	keyed := func(name string) bool {
		held, _ := networks.exists("select 1 from devices where user=? and device=? and keys!=''", address, name)
		claimable, _ := networks.exists("select 1 from onetime where user=? and device=?", address, name)
		return held && claimable
	}
	signed := func(name string) int {
		return users.integer("select count(*) from tokens where user=? and device=?", alice.UID, name)
	}
	changes := func() int {
		return networks.integer("select count(*) from changes where user=?", address)
	}
	logout := func(cli *mautrix.Client, path string) int {
		t.Helper()
		status, _ := clients_request(t, cli, "POST", "/_matrix/client/v3/"+path, nil)
		return status
	}
	tablet, phone, desk := device("TABLET"), device("PHONE"), device("DESK")
	if status, answer := clients_request(t, tablet, "POST", "/_matrix/client/v3/pushers/set", map[string]any{"kind": "http", "app_id": "org.example.app", "pushkey": "tablet-key", "data": map[string]any{"url": "https://push.example/_matrix/push/v1/notify"}}); status != 200 {
		t.Fatalf("pushers/set = %d %v", status, answer)
	}
	pushed := func() int {
		return db_user_brief(alice, "networks").integer("select count(*) from pushers where user=?", address) + networks.integer("select count(*) from pushers where user=?", address)
	}
	if pushed() != 2 {
		t.Fatalf("CONTROL: the tablet's pusher = %d", pushed())
	}

	user_suspend(alice.UID)
	told := changes()
	if status := logout(tablet, "logout"); status != 200 {
		t.Errorf("THE POINT: a suspended user signing a device out = %d", status)
	}
	if signed("TABLET") != 0 || pushed() != 0 {
		t.Errorf("THE POINT: the device signed out while suspended kept %d tokens and %d pushers", signed("TABLET"), pushed())
	}
	if !keyed("TABLET") || changes() != told {
		t.Errorf("THE POINT: the device signed out while suspended lost its keys (%v) or was told of (%d changes, was %d)", !keyed("TABLET"), changes(), told)
	}
	if status, body := clients_request(t, desk, "GET", "/_matrix/client/v3/account/whoami", nil); status != 401 || body["errcode"] != "M_USER_LOCKED" {
		t.Errorf("CONTROL: the suspended user's other device = %d %v", status, body)
	}
	if status := logout(&mautrix.Client{AccessToken: "mochi-" + uid()}, "logout"); status == 200 {
		t.Error("CONTROL: a token never given signed out")
	}
	users.exec("update tokens set expires=? where hash=?", now()-1, token_hash(phone.AccessToken))
	if status := logout(phone, "logout/all"); status != 200 {
		t.Errorf("THE POINT: a suspended user signing every device out with a token past its life = %d", status)
	}
	if signed("PHONE") != 0 || signed("DESK") != 0 {
		t.Errorf("THE POINT: the devices signed out while suspended kept %d and %d tokens", signed("PHONE"), signed("DESK"))
	}
	if !keyed("PHONE") || !keyed("DESK") || changes() != told {
		t.Errorf("THE POINT: the devices signed out while suspended lost their keys or were told of: %v %v, %d changes, was %d", keyed("PHONE"), keyed("DESK"), changes(), told)
	}

	// Lifting the suspension deletes the keys of the devices signed out
	// meanwhile, and tells of each.
	password := password_mint(alice, "m1", "matrix", "Desk")
	user_activate(alice.UID)
	for _, name := range []string{"TABLET", "PHONE", "DESK"} {
		if keyed(name) {
			t.Errorf("THE POINT: %s, signed out while suspended, kept its keys once the suspension was lifted", name)
		}
	}
	if changes() != told+3 {
		t.Errorf("THE POINT: the devices signed out while suspended were told of %d times once it was lifted, want 3", changes()-told)
	}

	// A sign-in naming DESK after the lift puts up keys of its own, which
	// are kept, with its one-time key alone, and served.
	status, desk := clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK once the suspension was lifted = %d", status)
	}
	key := create_olm_key(t)
	if status, counted := clients_departure_upload(t, desk, key, "BBBB"); status != 200 || counted != float64(1) {
		t.Errorf("THE POINT: DESK, signed in to again, putting up its keys = %d, %v one-time keys", status, counted)
	}
	if kept, _ := networks.exists("select 1 from devices where user=? and device='DESK' and keys like ?", address, "%"+key.public+"%"); !kept {
		t.Error("THE POINT: the keys DESK put up once signed in to again were not kept")
	}
	if served := clients_departure_served(t, desk, "DESK"); served != key.public {
		t.Errorf("THE POINT: DESK, signed in to again, is served with key %q, not its own", served)
	}
	users.exec("delete from tokens where user=? and device='DESK'", alice.UID)

	if n := db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'"); n != 0 {
		t.Errorf("THE POINT: %d devices still wait once the suspension is lifted", n)
	}

	// A closing user's device loses its keys as it signs out.
	laptop := device("LAPTOP")
	users.exec("update users set status='closing' where uid=?", alice.UID)
	if status := logout(laptop, "logout"); status != 200 || keyed("LAPTOP") {
		t.Errorf("THE POINT: a closing user's device signed out = %d, keyed %v", status, keyed("LAPTOP"))
	}
	users.exec("update users set status='active' where uid=?", alice.UID)

	// A user deleted while a device waits leaves nothing of it behind.
	pad := device("PAD")
	user_suspend(alice.UID)
	if status := logout(pad, "logout"); status != 200 || !keyed("PAD") {
		t.Fatalf("CONTROL: the pad signed out while suspended = %d, keyed %v", status, keyed("PAD"))
	}
	if n := db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'"); n != 1 {
		t.Fatalf("CONTROL: %d devices wait, want the pad", n)
	}
	// The rest of core's schema, which a purge goes through.
	db_create()
	if _, err := user_delete(alice.UID); err != nil {
		t.Fatal(err)
	}
	if found, _ := networks.exists("select 1 from devices where user=? and device='PAD'", address); found {
		t.Error("THE POINT: a deleted user's device signed out while suspended was kept")
	}
	if file_exists(fmt.Sprintf("%s/users/%s/user.db", data_dir, alice.UID)) {
		t.Error("THE POINT: a deleted user's record of the devices waiting was kept")
	}
}

// TestClientsSignOutAsSuspensionChanges: a device signed out by a request
// that read its user suspended, the suspension lifted before the keys are
// decided on, loses its keys at once and leaves nothing waiting for an
// activation already done; one signed out by a request that read the user
// active, suspended since, keeps them for the activation. The keys are
// decided on with the user's closure held, as an activation holds it.
func TestClientsSignOutAsSuspensionChanges(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	device := func(name string) {
		t.Helper()
		clients_client(t, alice, "m1", address, name)
		networks.exec("update devices set keys=? where user=? and device=?", `{"device_id":"`+name+`"}`, address, name)
	}
	keyed := func(name string) bool {
		held, _ := networks.exists("select 1 from devices where user=? and device=? and keys!=''", address, name)
		return held
	}
	waiting := func() int {
		return db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'")
	}
	// A request's session, its user as read when it began.
	session := func() *clients_session {
		t.Helper()
		user := user_held(alice.UID)
		h := matrix_hosted_of(user, account_hosted_get(user, "m1"))
		if h == nil {
			t.Fatal("CONTROL: no Matrix account")
		}
		return &clients_session{user: user, h: h}
	}
	device("TABLET")
	device("PHONE")
	device("DESK")

	user_suspend(alice.UID)
	stale := session()
	user_activate(alice.UID)
	clients_device_delete(stale, "TABLET")
	if keyed("TABLET") || waiting() != 0 {
		t.Errorf("THE POINT: a device signed out as the suspension was lifted kept its keys (%v), %d devices waiting", keyed("TABLET"), waiting())
	}

	stale = session()
	user_suspend(alice.UID)
	clients_device_delete(stale, "PHONE")
	if !keyed("PHONE") || waiting() != 1 {
		t.Errorf("THE POINT: a device signed out as its user was suspended lost its keys (%v), %d devices waiting", !keyed("PHONE"), waiting())
	}

	desk := session()
	unlock := closure_holding(alice.UID)
	done := make(chan bool, 1)
	go func() { done <- clients_device_delete(desk, "DESK") }()
	select {
	case <-done:
		unlock()
		t.Fatal("THE POINT: a device's keys decided on while the user's closure was held")
	case <-time.After(300 * time.Millisecond):
	}
	unlock()
	<-done
	user_activate(alice.UID)
	if keyed("PHONE") || keyed("DESK") || waiting() != 0 {
		t.Errorf("CONTROL: the devices signed out while suspended kept their keys once it was lifted: %v %v, %d waiting", keyed("PHONE"), keyed("DESK"), waiting())
	}
}

// clients_departure_login signs a device of alice's account m1 in through the
// client interface's password sign-in, naming it as a client signing in again
// names its device: the status, and the client where it signed in.
func clients_departure_login(t *testing.T, password string, device string) (int, *mautrix.Client) {
	t.Helper()
	status, body := clients_request(t, nil, "POST", "/_matrix/client/v3/login", map[string]any{"type": "m.login.password", "identifier": map[string]any{"type": "m.id.user", "user": "@alice:example.com"}, "password": password, "device_id": device})
	if status != 200 {
		return status, nil
	}
	token, _ := body["access_token"].(string)
	cli, err := mautrix.NewClient("http://example.com", id.UserID("@alice:example.com"), token)
	if err != nil {
		t.Fatal(err)
	}
	cli.Client = &http.Client{Transport: clients_transport{}}
	cli.DeviceID = id.DeviceID(device)
	cli.DefaultHTTPRetries = 0
	return status, cli
}

// clients_departure_upload puts up the keys of a client's device, signed by
// key, with a one-time key of the id given: the status, and how many one-time
// keys the device has.
func clients_departure_upload(t *testing.T, cli *mautrix.Client, key *olm_key, onetime string) (int, any) {
	t.Helper()
	device := string(cli.DeviceID)
	status, body := clients_request(t, cli, "POST", "/_matrix/client/v3/keys/upload", map[string]any{
		"device_keys":   key.device_keys(t, "@alice:example.com", device),
		"one_time_keys": map[string]any{"signed_curve25519:" + onetime: key.sign(t, map[string]any{"key": onetime}, "@alice:example.com", "ed25519:"+device)},
	})
	counts, _ := body["one_time_key_counts"].(map[string]any)
	return status, counts["signed_curve25519"]
}

// clients_departure_served is the ed25519 key keys/query serves a client for
// one of alice's devices, or "".
func clients_departure_served(t *testing.T, cli *mautrix.Client, device string) string {
	t.Helper()
	_, body := clients_request(t, cli, "POST", "/_matrix/client/v3/keys/query", map[string]any{"device_keys": map[string]any{"@alice:example.com": []any{}}})
	users, _ := body["device_keys"].(map[string]any)
	devices, _ := users["@alice:example.com"].(map[string]any)
	object, _ := devices[device].(map[string]any)
	keys, _ := object["keys"].(map[string]any)
	served, _ := keys["ed25519:"+device].(string)
	return served
}

// TestClientsDepartureBeforeLift: the keys of a device signed out while its
// user was suspended go before the suspension is lifted, while a sign-in
// naming the device is refused and the user's other devices are told their
// account is locked, keeping their sessions; so a sign-in naming it once the
// suspension is lifted finds them gone, and the keys it puts up, with its
// one-time key, are kept and served.
func TestClientsDepartureBeforeLift(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	laptop := clients_client(t, alice, "m1", address, "LAPTOP")
	password := password_mint(alice, "m1", "matrix", "Desk")
	status, desk := clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK = %d", status)
	}
	if status, counted := clients_departure_upload(t, desk, create_olm_key(t), "AAAA"); status != 200 || counted != float64(1) {
		t.Fatalf("CONTROL: DESK putting up its keys = %d, %v one-time keys", status, counted)
	}
	user_suspend(alice.UID)
	if status, _ := clients_request(t, desk, "POST", "/_matrix/client/v3/logout", nil); status != 200 {
		t.Fatalf("CONTROL: DESK signing out while suspended = %d", status)
	}

	saved := clients_retiring
	t.Cleanup(func() { clients_retiring = saved })
	retired, suspended, landed := 0, false, 0
	var locked map[string]any
	clients_retiring = func() {
		retired++
		suspended = user_suspended(alice.UID)
		landed, _ = clients_departure_login(t, password, "DESK")
		_, locked = clients_request(t, laptop, "GET", "/_matrix/client/v3/account/whoami", nil)
	}
	user_activate(alice.UID)
	clients_retiring = saved
	if retired != 1 {
		t.Fatalf("CONTROL: %d devices lost their keys as the suspension was lifted, want DESK", retired)
	}
	if !suspended {
		t.Error("THE POINT: DESK lost its keys after the suspension was lifted")
	}
	if landed == 200 {
		t.Error("THE POINT: a sign-in naming DESK landed as its keys went")
	}
	if locked["errcode"] != "M_USER_LOCKED" || locked["soft_logout"] != true {
		t.Errorf("THE POINT: the user's other device, asking as DESK's keys went = %v", locked)
	}
	if user_suspended(alice.UID) {
		t.Fatal("CONTROL: the suspension was not lifted")
	}

	status, desk = clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK once the suspension was lifted = %d", status)
	}
	key := create_olm_key(t)
	if status, counted := clients_departure_upload(t, desk, key, "BBBB"); status != 200 || counted != float64(1) {
		t.Errorf("THE POINT: DESK, signed in to again, putting up its keys = %d, %v one-time keys", status, counted)
	}
	if kept, _ := networks.exists("select 1 from devices where user=? and device='DESK' and keys like ?", address, "%"+key.public+"%"); !kept {
		t.Error("THE POINT: the keys DESK put up once signed in to again were not kept")
	}
	if claimable, _ := networks.exists("select 1 from onetime where user=? and device='DESK' and id='signed_curve25519:BBBB'", address); !claimable {
		t.Error("THE POINT: the one-time key DESK put up once signed in to again was not kept")
	}
	if served := clients_departure_served(t, laptop, "DESK"); served != key.public {
		t.Errorf("THE POINT: DESK, signed in to again, is served with key %q, not its own", served)
	}
}

// TestClientsDepartureOutlived: a record of a device signed out while its
// user was suspended that outlives the activation that was to take it
// deletes the device only as it was signed out. Where the deletion failed,
// the keys and the record stay, and a later sign-in naming the device
// deletes them and tells of it before its tokens are minted, so the keys its
// session puts up are taken; where the keys went and the record stayed, a
// later session's device of the same id keeps the keys it put up, whether an
// activation or a sign-in finds the record.
// TestClientsDepartureReadFailure: a read of the user's accounts that fails
// as an activation settles a device signed out while suspended keeps the
// record and the keys, rather than dropping the record as for an account
// gone. A sign-in naming the device while the record cannot be settled is
// asked to come back, rather than minted a session whose keys could never go
// up beside the old ones; once it can be, the sign-in takes the old keys and
// the new session puts up its own.
func TestClientsDepartureReadFailure(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	password := password_mint(alice, "m1", "matrix", "Desk")
	holds := func(key *olm_key) bool {
		kept, _ := networks.exists("select 1 from devices where user=? and device='DESK' and keys like ?", address, "%"+key.public+"%")
		return kept
	}
	waiting := func() int {
		return db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'")
	}
	status, desk := clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK = %d", status)
	}
	old := create_olm_key(t)
	if status, _ := clients_departure_upload(t, desk, old, "AAAA"); status != 200 {
		t.Fatalf("CONTROL: DESK putting up its keys = %d", status)
	}
	networks.exec("update devices set created=created-100 where user=? and device='DESK'", address)
	user_suspend(alice.UID)
	if status, _ := clients_request(t, desk, "POST", "/_matrix/client/v3/logout", nil); status != 200 {
		t.Fatalf("CONTROL: DESK signing out while suspended = %d", status)
	}
	if waiting() != 1 {
		t.Fatalf("CONTROL: %d records of DESK", waiting())
	}

	// The accounts read fails as the record is settled.
	saved := clients_retiring
	t.Cleanup(func() { clients_retiring = saved })
	var restore func()
	clients_retiring = func() {
		if restore == nil {
			restore = signin_test_failing(db_user_brief(alice, "user"), "accounts")
		}
	}
	user_activate(alice.UID)
	clients_retiring = saved
	if restore == nil {
		t.Fatal("CONTROL: the activation settled no record")
	}
	restore()
	if user_suspended(alice.UID) {
		t.Fatal("CONTROL: the suspension was not lifted")
	}
	if waiting() != 1 || !holds(old) {
		t.Errorf("THE POINT: a failed read of the accounts left %d records and DESK's keys %v, want the record kept", waiting(), holds(old))
	}

	// The record cannot be read as DESK signs in again: come back.
	allow := signin_test_failing(db_user_brief(alice, "user"), "settings")
	status, _ = clients_departure_login(t, password, "DESK")
	allow()
	if status != http.StatusServiceUnavailable {
		t.Errorf("THE POINT: signing in as DESK while its record could not be read = %d, want 503", status)
	}

	status, desk = clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK once it could be read = %d", status)
	}
	later := create_olm_key(t)
	if status, _ := clients_departure_upload(t, desk, later, "BBBB"); status != 200 || !holds(later) || holds(old) || waiting() != 0 {
		t.Errorf("THE POINT: the later session putting up its keys = %d, its keys held %v, the old %v, %d records", status, holds(later), holds(old), waiting())
	}
}

// TestClientsDepartureSweptAtSignIn: the record of a device signed out while
// its user was suspended, left by an activation whose settling failed, is
// settled by the account's next sign-in whatever device that names, since a
// client choosing a new device id each time never names the old one again;
// one whose device was made again since keeps that later session's keys.
func TestClientsDepartureSweptAtSignIn(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	departed, keyed, waiting := clients_departure_records(alice)
	// OLD as it was signed out; LATER signed out too, then made again by a
	// later session, whose keys are its own.
	departed("OLD", 100)
	departed("LATER", 200)
	if !keyed("OLD") || !keyed("LATER") || waiting() != 2 {
		t.Fatalf("CONTROL: OLD keyed %v, LATER keyed %v, %d records", keyed("OLD"), keyed("LATER"), waiting())
	}
	password := password_mint(alice, "m1", "matrix", "Desk")
	if status, _ := clients_departure_login(t, password, "NEW"); status != 200 {
		t.Fatalf("CONTROL: signing in as NEW = %d", status)
	}
	if keyed("OLD") || waiting() != 0 {
		t.Errorf("THE POINT: a sign-in as another device left OLD keyed %v, %d records", keyed("OLD"), waiting())
	}
	if !keyed("LATER") {
		t.Error("THE POINT: the sign-in took the keys of LATER's later session")
	}
}

// clients_departure_records stands in the records of devices of alice's m1
// signed out while she was suspended, each made at 100 and kept with the
// created given (a later session's where it differs), with checks of a
// device's keys and of the records waiting.
func clients_departure_records(alice *User) (func(string, int64), func(string) bool, func() int) {
	networks := networks_database()
	address := "@alice:example.com"
	departed := func(device string, created int64) {
		networks.exec("insert or ignore into devices (user, device, name, created) values (?, ?, ?, ?)", address, device, device, created)
		networks.exec("update devices set keys=?, created=? where user=? and device=?", `{"device_id":"`+device+`"}`, created, address, device)
		db_user_brief(alice, "user").exec("replace into settings (key, text, number) values (?, ?, ?)", "logout/m1/"+device, json_encode(map[string]any{"account": "m1", "address": address, "device": device, "created": 100}), now())
	}
	keyed := func(device string) bool {
		held, _ := networks.exists("select 1 from devices where user=? and device=? and keys!=''", address, device)
		return held
	}
	waiting := func() int {
		return db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'")
	}
	return departed, keyed, waiting
}

// TestClientsDepartureSweptByClient: a client's sign-in naming no device
// settles the account's records as a password sign-in does.
func TestClientsDepartureSweptByClient(t *testing.T) {
	alice := create_signin_test_env(t)
	departed, keyed, waiting := clients_departure_records(alice)
	departed("OLDER", 100)
	if !keyed("OLDER") || waiting() != 1 {
		t.Fatalf("CONTROL: OLDER keyed %v, %d records", keyed("OLDER"), waiting())
	}
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("s", 43)
	scope := "urn:matrix:org.matrix.msc2967.client:api:*"
	w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=s&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "m1", "")
	if w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil); w.Code != 200 || token["access_token"] == nil {
		t.Fatalf("CONTROL: the client's sign-in = %d %v", w.Code, token)
	}
	if keyed("OLDER") || waiting() != 0 {
		t.Errorf("THE POINT: a client's sign-in naming no device left OLDER keyed %v, %d records", keyed("OLDER"), waiting())
	}
}

// TestClientsDepartureRestoring: an activation leaves the records of a user
// mid-restore for the restore's settling, which takes the devices as they
// were signed out once the accounts are settled.
func TestClientsDepartureRestoring(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	password := password_mint(alice, "m1", "matrix", "Desk")
	holds := func(key *olm_key) bool {
		kept, _ := networks.exists("select 1 from devices where user=? and device='DESK' and keys like ?", address, "%"+key.public+"%")
		return kept
	}
	waiting := func() int {
		return db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'")
	}
	status, desk := clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK = %d", status)
	}
	old := create_olm_key(t)
	if status, _ := clients_departure_upload(t, desk, old, "AAAA"); status != 200 {
		t.Fatalf("CONTROL: DESK putting up its keys = %d", status)
	}
	networks.exec("update devices set created=created-100 where user=? and device='DESK'", address)
	user_suspend(alice.UID)
	if status, _ := clients_request(t, desk, "POST", "/_matrix/client/v3/logout", nil); status != 200 {
		t.Fatalf("CONTROL: DESK signing out while suspended = %d", status)
	}

	// Mid-restore, the activation leaves the record and the keys.
	db_open("db/users.db").exec("update users set status='pending-restore' where uid=?", alice.UID)
	user_activate(alice.UID)
	if waiting() != 1 || !holds(old) {
		t.Fatalf("CONTROL: the activation of a restoring user left %d records and DESK's keys %v", waiting(), holds(old))
	}

	db_open("db/users.db").exec("update users set status='active' where uid=?", alice.UID)
	user := user_by_uid(alice.UID)
	if user == nil {
		t.Fatal("CONTROL: the restored user not loaded")
	}
	restore_complete(user)
	if waiting() != 0 || holds(old) {
		t.Errorf("THE POINT: the restore's settling left %d records and DESK's keys %v", waiting(), holds(old))
	}
}

// TestClientsDepartureNamedAsCrossSigning: a device's id is its client's to
// choose, so one may share a cross-signing key's key id. Its deletion takes
// neither the signatures that key made on the account's other devices nor
// those on the master key, which are the key's and not the device's.
func TestClientsDepartureNamedAsCrossSigning(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	clients_client(t, alice, "m1", address, "LAPTOP")
	plain := func() *olm_key {
		for {
			if k := create_olm_key(t); !strings.ContainsAny(k.public, "/ ") {
				return k
			}
		}
	}
	master, self := plain(), plain()
	networks.exec("insert into signing (user, purpose, key) values (?, 'master', ?)", address, json_encode(master.signing_key(address, "master")))
	networks.exec("insert into signing (user, purpose, key) values (?, 'self_signing', ?)", address, json_encode(self.signing_key(address, "self_signing")))
	networks.exec("insert into signatures (user, target, signer, id, value) values (?, 'LAPTOP', ?, ?, 'the self-signing key on LAPTOP')", address, address, "ed25519:"+self.public)
	networks.exec("insert into signatures (user, target, signer, id, value) values (?, ?, '@bob:elsewhere.test', 'ed25519:BOBUSK', 'bob on the master key')", address, master.public)
	signatures := func() int {
		return networks.integer("select count(*) from signatures where user=?", address)
	}
	if signatures() != 2 {
		t.Fatalf("CONTROL: %d signatures", signatures())
	}
	for _, named := range []*olm_key{self, master} {
		password := password_mint(alice, "m1", "matrix", "Named")
		status, cli := clients_departure_login(t, password, named.public)
		if status != 200 {
			t.Fatalf("CONTROL: signing in as device %s = %d", named.public, status)
		}
		if status, _ := clients_request(t, cli, "POST", "/_matrix/client/v3/logout", nil); status != 200 {
			t.Fatalf("CONTROL: signing out = %d", status)
		}
		if known, _ := networks.exists("select 1 from devices where user=? and device=?", address, named.public); known {
			t.Fatalf("CONTROL: device %s kept after signing out", named.public)
		}
		if signatures() != 2 {
			t.Errorf("THE POINT: a device named as a cross-signing key signing out left %d of the 2 signatures", signatures())
		}
	}
}

func TestClientsDepartureOutlived(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	laptop := clients_client(t, alice, "m1", address, "LAPTOP")
	password := password_mint(alice, "m1", "matrix", "Desk")
	holds := func(key *olm_key) bool {
		kept, _ := networks.exists("select 1 from devices where user=? and device='DESK' and keys like ?", address, "%"+key.public+"%")
		return kept
	}
	claimable := func(onetime string) bool {
		found, _ := networks.exists("select 1 from onetime where user=? and device='DESK' and id=?", address, "signed_curve25519:"+onetime)
		return found
	}
	waiting := func() int {
		return db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'")
	}
	changes := func() int {
		return networks.integer("select count(*) from changes where user=?", address)
	}
	status, desk := clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK = %d", status)
	}
	old := create_olm_key(t)
	if status, _ := clients_departure_upload(t, desk, old, "AAAA"); status != 200 {
		t.Fatalf("CONTROL: DESK putting up its keys = %d", status)
	}
	// Made a while before its user is suspended, as a device is.
	networks.exec("update devices set created=created-100 where user=? and device='DESK'", address)
	user_suspend(alice.UID)
	if status, _ := clients_request(t, desk, "POST", "/_matrix/client/v3/logout", nil); status != 200 {
		t.Fatalf("CONTROL: DESK signing out while suspended = %d", status)
	}
	record := db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%' and text like '%\"created\":%'")
	if record != 1 {
		t.Fatalf("CONTROL: %d records of DESK as it was made", record)
	}
	row, _ := db_user_brief(alice, "user").row("select key, text, number from settings where key like 'logout/%'")

	// The deletion fails: the keys and the record stay.
	allow := encryption_refusing(t, networks, "onetime")
	user_activate(alice.UID)
	allow()
	if !holds(old) || !claimable("AAAA") || waiting() != 1 {
		t.Errorf("THE POINT: a deletion that failed left DESK's keys %v, its one-time key %v, %d records", holds(old), claimable("AAAA"), waiting())
	}
	// A later sign-in naming DESK deletes them as the session signed out
	// left them, and tells of it, so the keys the new session puts up are
	// taken.
	told := changes()
	status, desk = clients_departure_login(t, password, "DESK")
	if status != 200 {
		t.Fatalf("CONTROL: signing in as DESK once the suspension was lifted = %d", status)
	}
	if holds(old) || claimable("AAAA") || waiting() != 0 || changes() != told+1 {
		t.Errorf("THE POINT: a later sign-in naming DESK left its keys %v, its one-time key %v, %d records, %d changes told (want 1)", holds(old), claimable("AAAA"), waiting(), changes()-told)
	}
	later := create_olm_key(t)
	if status, counted := clients_departure_upload(t, desk, later, "BBBB"); status != 200 || counted != float64(1) {
		t.Errorf("THE POINT: the later session putting up its keys = %d, %v one-time keys", status, counted)
	}

	// The record outlives an activation that took the keys: the later
	// session's device of the same id keeps the keys it put up.
	db_user_brief(alice, "user").exec("replace into settings (key, text, number) values (?, ?, ?)", row["key"], row["text"], row["number"])
	told = changes()
	user_activate(alice.UID)
	if !holds(later) || !claimable("BBBB") || changes() != told {
		t.Errorf("THE POINT: a record that outlived its activation took the later session's keys (%v), its one-time key (%v), %d changes told", !holds(later), !claimable("BBBB"), changes()-told)
	}
	if waiting() != 0 {
		t.Errorf("THE POINT: %d records outlived their activation twice", waiting())
	}
	// So does a sign-in naming the device that finds such a record.
	db_user_brief(alice, "user").exec("replace into settings (key, text, number) values (?, ?, ?)", row["key"], row["text"], row["number"])
	if status, _ := clients_departure_login(t, password, "DESK"); status != 200 {
		t.Fatalf("CONTROL: signing in as DESK again = %d", status)
	}
	if !holds(later) || !claimable("BBBB") || changes() != told || waiting() != 0 {
		t.Errorf("THE POINT: a sign-in finding a record that outlived its activation took the later session's keys (%v), its one-time key (%v), %d changes told, %d records", !holds(later), !claimable("BBBB"), changes()-told, waiting())
	}
	if served := clients_departure_served(t, laptop, "DESK"); served != later.public {
		t.Errorf("THE POINT: DESK is served with key %q, not the later session's", served)
	}
}

// TestClientsDepartureDropRefused: a record of a device signed out while its
// user was suspended that cannot be dropped as the device's keys go is kept,
// and the activation goes on to lift the suspension; the next drops it,
// finding the device gone, and tells of nothing more.
func TestClientsDepartureDropRefused(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	desk := clients_client(t, alice, "m1", address, "DESK")
	networks.exec("update devices set keys=? where user=? and device='DESK'", `{"device_id":"DESK"}`, address)
	settings := db_user_brief(alice, "user")
	waiting := func() int {
		return settings.integer("select count(*) from settings where key like 'logout/%'")
	}
	changes := func() int {
		return networks.integer("select count(*) from changes where user=?", address)
	}
	user_suspend(alice.UID)
	if status, _ := clients_request(t, desk, "POST", "/_matrix/client/v3/logout", nil); status != 200 || waiting() != 1 {
		t.Fatalf("CONTROL: DESK signing out while suspended = %d, %d records", status, waiting())
	}
	settings.exec(`create trigger "refuse dropping departures" before delete on settings when old.key like 'logout/%' begin select raise(abort, 'refused'); end`)
	t.Cleanup(func() { settings.exec(`drop trigger if exists "refuse dropping departures"`) })
	told := changes()
	unpanicked(t, "an activation whose record of a device signed out could not be dropped", func() { user_activate(alice.UID) })
	settings.exec(`drop trigger "refuse dropping departures"`)
	if user_suspended(alice.UID) {
		t.Error("THE POINT: the activation did not lift the suspension")
	}
	if keyed, _ := networks.exists("select 1 from devices where user=? and device='DESK'", address); keyed || waiting() != 1 || changes() != told+1 {
		t.Errorf("THE POINT: the activation left DESK %v, %d records (want the one it could not drop), %d changes told (want 1)", keyed, waiting(), changes()-told)
	}
	user_activate(alice.UID)
	if waiting() != 0 || changes() != told+1 {
		t.Errorf("THE POINT: the next activation left %d records, %d changes told (want the first alone)", waiting(), changes()-told)
	}
}

// TestClientsAuthenticateAsSuspensionLifts: a request of a suspended user's
// device whose read of the user meets the suspension being lifted is
// answered from that one read, as the account locked with its session kept,
// never as a token gone; and one whose read of the user fails is asked to
// come back, its session kept.
func TestClientsAuthenticateAsSuspensionLifts(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	laptop := clients_client(t, alice, "m1", "@alice:example.com", "LAPTOP")
	users := db_open("db/users.db")
	whoami := func() (int, map[string]any) {
		t.Helper()
		return clients_request(t, laptop, "GET", "/_matrix/client/v3/account/whoami", nil)
	}

	users.exec("alter table users rename to users_away")
	users.exec("create view users as select uid, username, role, methods, disabled, status, abs(-9223372036854775807 - overflow) as suspended from (select *, 1 as overflow from users_away)")
	status, body := whoami()
	users.exec("drop view users")
	users.exec("alter table users_away rename to users")
	if status != 503 || body["errcode"] != "M_UNKNOWN" {
		t.Errorf("THE POINT: a request whose read of the user failed = %d %v", status, body)
	}
	if status, body := whoami(); status != 200 {
		t.Errorf("THE POINT: the session asked to come back = %d %v", status, body)
	}

	// So is a request whose read of the token, of where its account is
	// reached or of the account failed, rather than told its token is
	// unknown, on which a client discards its session and its keys.
	unreadable := func(db *DB, table string, view string) func() {
		db.exec("alter table " + table + " rename to " + table + "_away")
		db.exec("create view " + table + " as " + view + " from (select *, 1 as overflow from " + table + "_away)")
		return func() {
			db.exec("drop view " + table)
			db.exec("alter table " + table + "_away rename to " + table)
		}
	}
	overflow := "abs(-9223372036854775807 - overflow)"
	networks_database().exec("insert into standins (id, domain, entity, name, user, created) values ('@standing:example.com', 'example.com', 'e', 'Standing', 'u', 1)")
	for _, read := range []struct {
		name  string
		db    *DB
		table string
		view  string
	}{
		{"token", users, "tokens", "select hash, user, app, name, scopes, action, entity, created, " + overflow + " as expires, kind, client, account, network, jkt, refresh, device, scram, password"},
		// The domain kept a Matrix domain by a stand-in on it, so the request
		// reaches the read of where its account is reached.
		{"account's domain", networks_database(), "actors", "select id, user, network, domain, " + overflow + " as deleted"},
		{"account", db_user_brief(alice, "user"), "accounts", "select id, type, label, identifier, data, created, " + overflow + " as verified, enabled"},
	} {
		restore := unreadable(read.db, read.table, read.view)
		status, body := whoami()
		restore()
		if status != 503 || body["errcode"] != "M_UNKNOWN" {
			t.Errorf("THE POINT: a request whose read of the %s failed = %d %v", read.name, status, body)
		}
		if status, body := whoami(); status != 200 {
			t.Errorf("THE POINT: the session asked to come back after the %s = %d %v", read.name, status, body)
		}
	}
	networks_database().exec("delete from standins where id='@standing:example.com'")

	user_suspend(alice.UID)
	saved := clients_deciding
	t.Cleanup(func() { clients_deciding = saved })
	lifted := false
	clients_deciding = func() {
		if !lifted {
			lifted = true
			user_activate(alice.UID)
		}
	}
	status, body = whoami()
	clients_deciding = saved
	if !lifted || user_suspended(alice.UID) {
		t.Fatal("CONTROL: the suspension was not lifted as the request was answered")
	}
	if status != 401 || body["errcode"] != "M_USER_LOCKED" || body["soft_logout"] != true {
		t.Errorf("THE POINT: a request meeting the suspension being lifted = %d %v", status, body)
	}
	if status, body := whoami(); status != 200 {
		t.Errorf("THE POINT: the session once the suspension was lifted = %d %v", status, body)
	}

	// A suspended user signing out whose account cannot be read is asked to
	// come back, not answered as the locked request the sign-out is not.
	user_suspend(alice.UID)
	restore := unreadable(db_user_brief(alice, "user"), "accounts", "select id, type, label, identifier, data, created, "+overflow+" as verified, enabled")
	status, body = clients_request(t, laptop, "POST", "/_matrix/client/v3/logout", map[string]any{})
	restore()
	if status != 503 || body["errcode"] != "M_UNKNOWN" {
		t.Errorf("THE POINT: a suspended user's sign-out whose read of the account failed = %d %v", status, body)
	}
	if status, body := clients_request(t, laptop, "POST", "/_matrix/client/v3/logout", map[string]any{}); status != 200 {
		t.Errorf("CONTROL: the suspended user's sign-out = %d %v", status, body)
	}
}

// clients_state_of is a room's state event content as a client reads it.
func clients_state_of(t *testing.T, cli *mautrix.Client, room id.RoomID, kind string, key string) map[string]any {
	t.Helper()
	var content map[string]any
	if err := cli.StateEvent(t.Context(), room, event.NewEventType(kind), key, &content); err != nil {
		return nil
	}
	return content
}

// TestClientsRooms: a room made public with an alias is found by the alias
// and in the directory, and joined by it; its state changes are given with
// what they replaced; reactions and replies in a thread are found by what
// they relate to; a redacted event says what redacted it; search finds a
// message; someone removed is told they left; an upgrade closes the room
// with a tombstone and moves its alias to the room that replaces it, which
// names its predecessor; and a space is walked to its children.
func TestClientsRooms(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")

	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Visibility: "public", RoomAliasName: "plans", Name: "Plans", Topic: "What next"})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	resolved, err := r.ResolveAlias(ctx, "#plans:example.com")
	if err != nil || resolved.RoomID != room {
		t.Fatalf("THE POINT: the alias resolves to %+v %v", resolved, err)
	}
	if _, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{RoomAliasName: "plans"}); err == nil {
		t.Error("a second room took the same alias")
	}
	listed, err := r.PublicRooms(ctx, &mautrix.ReqPublicRooms{})
	if err != nil || len(listed.Chunk) != 1 || listed.Chunk[0].RoomID != room || listed.Chunk[0].Name != "Plans" || listed.Chunk[0].Topic != "What next" {
		t.Errorf("THE POINT: the directory = %+v %v", listed, err)
	}
	if _, err := r.JoinRoom(ctx, "#plans:example.com", nil); err != nil || rooms_membership(string(room), "@root:example.com") != spec.Join {
		t.Fatalf("THE POINT: joining by the alias: %v", err)
	}
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v3/directory/list/room/"+url.PathEscape(string(room)), nil); status != 200 || body["visibility"] != "public" {
		t.Errorf("the room's listing = %d %v", status, body)
	}
	if status, _ := clients_request(t, r, "PUT", "/_matrix/client/v3/directory/list/room/"+url.PathEscape(string(room)), map[string]any{"visibility": "private"}); status != 403 {
		t.Errorf("THE POINT: someone without the power unlisted the room: %d", status)
	}

	// A change of state is given with what it replaced.
	before, err := r.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendStateEvent(ctx, room, event.StateTopic, "", map[string]any{"topic": "Later"}); err != nil {
		t.Fatal(err)
	}
	if content := clients_state_of(t, r, room, "m.room.topic", ""); content["topic"] != "Later" {
		t.Errorf("the topic read back = %v", content)
	}
	after, err := r.SyncRequest(ctx, 0, before.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	replaced := false
	for _, e := range after.Rooms.Join[room].Timeline.Events {
		if e.Type == event.StateTopic && e.Unsigned.PrevContent != nil && e.Unsigned.PrevContent.Raw["topic"] == "What next" {
			replaced = true
		}
	}
	if !replaced {
		t.Errorf("THE POINT: the topic's change does not say what it replaced: %+v", after.Rooms.Join[room])
	}

	// Reactions and replies in a thread are found by what they relate to.
	hello, err := a.SendText(ctx, room, "hello there")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.SendMessageEvent(ctx, room, event.EventReaction, map[string]any{"m.relates_to": map[string]any{"rel_type": "m.annotation", "event_id": hello.EventID, "key": "👍"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": "in a thread", "m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": hello.EventID}}); err != nil {
		t.Fatal(err)
	}
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/relations/"+url.PathEscape(string(hello.EventID))+"/m.annotation", nil); status != 200 || len(body["chunk"].([]any)) != 1 || body["chunk"].([]any)[0].(map[string]any)["type"] != "m.reaction" {
		t.Errorf("THE POINT: the annotations = %d %v", status, body)
	}
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/threads", nil); status != 200 || len(body["chunk"].([]any)) != 1 || body["chunk"].([]any)[0].(map[string]any)["event_id"] != string(hello.EventID) {
		t.Errorf("THE POINT: the threads = %d %v", status, body)
	}
	around, err := a.Context(ctx, room, hello.EventID, nil, 4)
	if err != nil || around.Event == nil || around.Event.ID != hello.EventID || len(around.EventsAfter) != 2 || len(around.EventsBefore) == 0 {
		t.Errorf("the context = %+v %v", around, err)
	}

	// Search finds a message by its words, and not by others.
	if status, body := clients_request(t, r, "POST", "/_matrix/client/v3/search", map[string]any{"search_categories": map[string]any{"room_events": map[string]any{"search_term": "THERE hello"}}}); status != 200 || fmt.Sprint(body["search_categories"].(map[string]any)["room_events"].(map[string]any)["count"]) != "1" {
		t.Errorf("THE POINT: search = %d %v", status, body)
	}
	if _, body := clients_request(t, r, "POST", "/_matrix/client/v3/search", map[string]any{"search_categories": map[string]any{"room_events": map[string]any{"search_term": "hello nowhere"}}}); fmt.Sprint(body["search_categories"].(map[string]any)["room_events"].(map[string]any)["count"]) != "0" {
		t.Errorf("search matched a message missing a word: %v", body)
	}

	// A redacted event says what redacted it.
	redaction, err := a.RedactEvent(ctx, room, hello.EventID, mautrix.ReqRedact{Reason: "oops"})
	if err != nil {
		t.Fatal(err)
	}
	gone, err := r.GetEvent(ctx, room, hello.EventID)
	if err != nil || gone.Content.Raw["body"] != nil || gone.Unsigned.RedactedBecause == nil || gone.Unsigned.RedactedBecause.ID != redaction.EventID {
		t.Errorf("THE POINT: the redacted event = %+v %v", gone, err)
	}

	// Someone removed is told they left.
	kicked, err := r.SyncRequest(ctx, 0, after.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.KickUser(ctx, room, &mautrix.ReqKickUser{UserID: "@root:example.com", Reason: "tidying"}); err != nil {
		t.Fatal(err)
	}
	left, err := r.SyncRequest(ctx, 0, kicked.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if left.Rooms.Leave[room] == nil || left.Rooms.Join[room] != nil {
		t.Errorf("THE POINT: root's sync after the kick = %+v", left.Rooms)
	}
	if _, err := r.SendText(ctx, room, "still here?"); err == nil {
		t.Error("someone removed could still send")
	}

	// An upgrade replaces the room.
	var upgraded struct {
		Replacement string `json:"replacement_room"`
	}
	status, body := clients_request(t, a, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(string(room))+"/upgrade", map[string]any{"new_version": "11"})
	upgraded.Replacement, _ = body["replacement_room"].(string)
	if status != 200 || upgraded.Replacement == "" {
		t.Fatalf("upgrade = %d %v", status, body)
	}
	if tombstone := clients_state_of(t, a, room, "m.room.tombstone", ""); tombstone["replacement_room"] != upgraded.Replacement {
		t.Errorf("THE POINT: the tombstone = %v", tombstone)
	}
	create := clients_state_of(t, a, id.RoomID(upgraded.Replacement), "m.room.create", "")
	if predecessor, _ := create["predecessor"].(map[string]any); predecessor["room_id"] != string(room) || create["room_version"] != "11" {
		t.Errorf("THE POINT: the replacement's creation = %v", create)
	}
	if name := clients_state_of(t, a, id.RoomID(upgraded.Replacement), "m.room.name", ""); name["name"] != "Plans" {
		t.Errorf("the replacement lost the name: %v", name)
	}
	if resolved, err := r.ResolveAlias(ctx, "#plans:example.com"); err != nil || string(resolved.RoomID) != upgraded.Replacement {
		t.Errorf("THE POINT: the alias did not move: %+v %v", resolved, err)
	}

	// A space is walked to its children.
	space, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Home", Preset: "public_chat", CreationContent: map[string]any{"type": "m.space"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendStateEvent(ctx, space.RoomID, event.StateSpaceChild, upgraded.Replacement, map[string]any{"via": []string{"example.com"}}); err != nil {
		t.Fatal(err)
	}
	walked, err := a.Hierarchy(ctx, space.RoomID, &mautrix.ReqHierarchy{})
	if err != nil {
		t.Fatal(err)
	}
	var walked_rooms []string
	for _, entry := range walked.Rooms {
		walked_rooms = append(walked_rooms, string(entry.RoomID))
	}
	if !slices.Equal(walked_rooms, []string{string(space.RoomID), upgraded.Replacement}) || walked.Rooms[0].RoomType != "m.space" || len(walked.Rooms[0].ChildrenState) != 1 {
		t.Errorf("THE POINT: the space's walk = %v %+v", walked_rooms, walked.Rooms)
	}
}

// TestClientsCreators: in room version 12, as Synapse makes it, the people a
// trusted private room is made with are its creators and only creators may
// replace a room; power levels naming a creator or past canonical JSON's
// integers, or a new create event, are a bad request; the create event is
// had whole with its room's id; an invitation shows stripped events; and a
// creator in no power levels may upgrade, others' power carried over and the
// new room's creators left out of it.
func TestClientsCreators(t *testing.T) {
	alice, root := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	status, body := clients_request(t, a, "POST", "/_matrix/client/v3/createRoom", map[string]any{"room_version": "12", "preset": "trusted_private_chat", "is_direct": true, "invite": []string{"@root:example.com"}})
	made, _ := body["room_id"].(string)
	if status != 200 || made == "" {
		t.Fatalf("createRoom = %d %v", status, body)
	}
	room := id.RoomID(made)
	if create := clients_state_of(t, a, room, spec.MRoomCreate, ""); fmt.Sprint(create["additional_creators"]) != "[@root:example.com]" {
		t.Errorf("THE POINT: the invited are creators: %v", create)
	}
	levels := clients_state_of(t, a, room, spec.MRoomPowerLevels, "")
	if users, _ := levels["users"].(map[string]any); len(users) != 0 {
		t.Errorf("THE POINT: creators listed with power: %v", levels)
	}
	if events, _ := levels["events"].(map[string]any); events["m.room.tombstone"] != 150.0 {
		t.Errorf("THE POINT: a tombstone needs %v, want 150", events["m.room.tombstone"])
	}

	// The invitation as root's sync shows it: stripped events, the create
	// event among them.
	status, body = clients_request(t, r, "GET", "/_matrix/client/v3/sync?timeout=0", nil)
	invited, _ := body["rooms"].(map[string]any)["invite"].(map[string]any)[made].(map[string]any)
	shown, _ := invited["invite_state"].(map[string]any)["events"].([]any)
	stripped, created := len(shown) > 0, false
	for _, item := range shown {
		event, _ := item.(map[string]any)
		stripped = stripped && event["origin_server_ts"] == nil && event["event_id"] == nil
		created = created || event["type"] == spec.MRoomCreate
	}
	if status != 200 || !stripped || !created {
		t.Errorf("THE POINT: the invitation's state = %d %v", status, shown)
	}
	if _, err := r.JoinRoom(t.Context(), made, nil); err != nil {
		t.Fatal(err)
	}

	path := "/_matrix/client/v3/rooms/" + url.PathEscape(made) + "/state/"
	for _, c := range []struct {
		kind    string
		content map[string]any
		why     string
	}{
		{spec.MRoomPowerLevels, map[string]any{"users": map[string]any{"@alice:example.com": 100}}, "power levels naming a creator"},
		{spec.MRoomPowerLevels, map[string]any{"users": map[string]any{"@carol:example.com": int64(9007199254740992)}}, "a power past canonical JSON's integers"},
		{spec.MRoomCreate, map[string]any{"room_version": "12", "entropy": 1}, "a new create event"},
	} {
		if status, body := clients_request(t, a, "PUT", path+c.kind+"/", c.content); status != 400 || body["errcode"] != "M_BAD_JSON" {
			t.Errorf("THE POINT: %s = %d %v", c.why, status, body)
		}
	}
	if status, body := clients_request(t, a, "GET", path+spec.MRoomCreate+"/?format=event", nil); status != 200 || body["room_id"] != made || body["type"] != spec.MRoomCreate {
		t.Errorf("THE POINT: the whole create event = %d %v", status, body)
	}

	// Alice, a creator in no power levels, upgrades the room, carol's power
	// carried over and root, named a creator again, left out of it.
	if status, body := clients_request(t, a, "PUT", path+spec.MRoomPowerLevels+"/", map[string]any{"users": map[string]any{"@carol:example.com": 50}}); status != 200 {
		t.Fatalf("power levels = %d %v", status, body)
	}
	status, body = clients_request(t, a, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(made)+"/upgrade", map[string]any{"new_version": "12", "additional_creators": []string{"@root:example.com"}})
	replacement, _ := body["replacement_room"].(string)
	if status != 200 || replacement == "" {
		t.Fatalf("THE POINT: a creator's upgrade = %d %v", status, body)
	}
	if create := clients_state_of(t, a, id.RoomID(replacement), spec.MRoomCreate, ""); fmt.Sprint(create["additional_creators"]) != "[@root:example.com]" {
		t.Errorf("THE POINT: the new room's creators = %v", create)
	}
	if users, _ := clients_state_of(t, a, id.RoomID(replacement), spec.MRoomPowerLevels, "")["users"].(map[string]any); len(users) != 1 || users["@carol:example.com"] != 50.0 {
		t.Errorf("THE POINT: the new room's power = %v", users)
	}

	// A version 11 room, where alice and root have power, upgraded to 12 with
	// root a creator too: both are left out of the new room's power.
	status, body = clients_request(t, a, "POST", "/_matrix/client/v3/createRoom", map[string]any{"room_version": "11", "preset": "private_chat", "invite": []string{"@root:example.com"}})
	older, _ := body["room_id"].(string)
	if status != 200 {
		t.Fatalf("createRoom = %d %v", status, body)
	}
	if status, body := clients_request(t, a, "PUT", "/_matrix/client/v3/rooms/"+url.PathEscape(older)+"/state/"+spec.MRoomPowerLevels+"/", map[string]any{"users": map[string]any{"@alice:example.com": 100, "@root:example.com": 100, "@carol:example.com": 50}}); status != 200 {
		t.Fatalf("power levels = %d %v", status, body)
	}
	status, body = clients_request(t, a, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(older)+"/upgrade", map[string]any{"new_version": "12", "additional_creators": []string{"@root:example.com"}})
	replacement, _ = body["replacement_room"].(string)
	if status != 200 || replacement == "" {
		t.Fatalf("THE POINT: an upgrade to version 12 = %d %v", status, body)
	}
	if users, _ := clients_state_of(t, a, id.RoomID(replacement), spec.MRoomPowerLevels, "")["users"].(map[string]any); len(users) != 1 || users["@carol:example.com"] != 50.0 {
		t.Errorf("THE POINT: the upgraded room's power = %v", users)
	}
}

// TestClientsPast: a room joined on another server shows a client its past
// before the join, which paging back past fetches more of; an event of it
// is had with those around it; the event nearest a time is found among it,
// and asked of the room's servers where it is not held; and those servers
// are answered the same.
func TestClientsPast(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	room := r.room("Past", "public")
	bob := r.user("bob")
	var said []gomatrixserverlib.PDU
	for i := range rooms_history + 10 {
		time.Sleep(2 * time.Millisecond)
		said = append(said, r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": fmt.Sprintf("said %d", i)}))
	}
	time.Sleep(2 * time.Millisecond)
	if _, err := a.JoinRoom(ctx, room, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	page := func(from string, limit int) (int, map[string]any) {
		path := "/_matrix/client/v3/rooms/" + url.PathEscape(room) + "/messages?dir=b&limit=" + strconv.Itoa(limit)
		if from != "" {
			path += "&from=" + url.QueryEscape(from)
		}
		return clients_request(t, a, "GET", path, nil)
	}
	bodies := func(chunk []any) []string {
		var out []string
		for _, item := range chunk {
			if content, _ := item.(map[string]any)["content"].(map[string]any); content["body"] != nil {
				out = append(out, fmt.Sprint(content["body"]))
			}
		}
		return out
	}
	status, body := page("", 20)
	if seen := bodies(body["chunk"].([]any)); status != 200 || !slices.Contains(seen, fmt.Sprintf("said %d", rooms_history+9)) {
		t.Errorf("THE POINT: the past before the join, at the latest = %d %v", status, seen)
	}
	// Paging back through all of it, and past what the join fetched.
	var seen []string
	from := ""
	for range 10 {
		status, body = page(from, 30)
		if status != 200 {
			t.Fatalf("messages = %d %v", status, body)
		}
		seen = append(seen, bodies(body["chunk"].([]any))...)
		end, _ := body["end"].(string)
		if end == "" {
			break
		}
		from = end
	}
	if !slices.Contains(seen, "said 0") || !slices.Contains(seen, fmt.Sprintf("said %d", rooms_history+9)) {
		t.Errorf("THE POINT: paging back reaches the room's start: %d messages, the first %v", len(seen), slices.Contains(seen, "said 0"))
	}
	// Paging forward from the start begins at the room's own.
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/messages?dir=f&limit=20", nil); status != 200 || len(bodies(body["chunk"].([]any))) == 0 || bodies(body["chunk"].([]any))[0] != "said 0" {
		t.Errorf("THE POINT: paging forward from the start = %d %v", status, body["chunk"])
	}
	// An event of the past with those around it.
	middle := said[30]
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/context/"+url.PathEscape(middle.EventID())+"?limit=2", nil); status != 200 || body["event"].(map[string]any)["event_id"] != middle.EventID() {
		t.Errorf("THE POINT: the context of an event of the past = %d %v", status, body)
	}
	// Paging back from the context's end, and forward from its start, takes
	// the event in, the ends being between events.
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/context/"+url.PathEscape(middle.EventID())+"?limit=0", nil); status == 200 {
		for _, c := range []struct{ token, direction string }{{fmt.Sprint(body["end"]), "b"}, {fmt.Sprint(body["start"]), "f"}} {
			_, page := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/messages?dir="+c.direction+"&limit=1&from="+url.QueryEscape(c.token), nil)
			if chunk, _ := page["chunk"].([]any); len(chunk) != 1 || chunk[0].(map[string]any)["event_id"] != middle.EventID() {
				t.Errorf("THE POINT: paging %s from the context's %s = %v", c.direction, c.token, page["chunk"])
			}
		}
	}
	// The event nearest a time, among the past.
	nearest := func(when int64, direction string) (int, map[string]any) {
		return clients_request(t, a, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(room)+"/timestamp_to_event?ts="+strconv.FormatInt(when, 10)+"&dir="+direction, nil)
	}
	if status, body := nearest(int64(middle.OriginServerTS()), "f"); status != 200 || body["event_id"] != middle.EventID() {
		t.Errorf("THE POINT: the event at a time in the past = %d %v, want %s", status, body, middle.EventID())
	}
	if status, body := nearest(int64(middle.OriginServerTS())+1, "b"); status != 200 || body["event_id"] != middle.EventID() {
		t.Errorf("THE POINT: the event before a time in the past = %d %v, want %s", status, body, middle.EventID())
	}
	// Answered to a server in the room as here.
	if status, body := r.call(t, "GET", "/_matrix/federation/v1/timestamp_to_event/"+url.PathEscape(room)+"?ts="+strconv.FormatInt(int64(middle.OriginServerTS()), 10)+"&dir=f", nil); status != 200 || body["event_id"] != middle.EventID() {
		t.Errorf("THE POINT: timestamp_to_event over federation = %d %v", status, body)
	}
}

// TestClientsNearestRemote: where nothing held is near a time, the room's
// servers are asked, and the history before their answer fetched.
func TestClientsNearestRemote(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	room := r.room("Remote past", "public")
	bob := r.user("bob")
	time.Sleep(2 * time.Millisecond)
	early := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "early"})
	for i := range rooms_history + 5 {
		time.Sleep(time.Millisecond)
		r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": fmt.Sprintf("later %d", i)})
	}
	if _, err := a.JoinRoom(ctx, room, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	if rooms_event(early.EventID()) != nil {
		t.Fatal("CONTROL: the early message came with the join")
	}
	status, body := clients_request(t, a, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(room)+"/timestamp_to_event?ts="+strconv.FormatInt(int64(early.OriginServerTS()), 10)+"&dir=b", nil)
	if status != 200 || body["event_id"] != early.EventID() {
		t.Errorf("THE POINT: the event nearest a time asked of the room's server = %d %v, want %s", status, body, early.EventID())
	}
	if clients_position(early.EventID()) >= 0 {
		t.Errorf("THE POINT: the answer's history was not fetched below the timeline: position %d", clients_position(early.EventID()))
	}
}

// TestClientsPresence: a client sets its presence, which goes to the servers
// it shares a room with and to the people here who share one; another
// server's presence reaches the clients sharing a room with its user and is
// had on asking; and a client that stops syncing lapses offline.
func TestClientsPresence(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	room := r.room("Presence", "public")
	bob := r.user("bob")
	for _, cli := range []*mautrix.Client{a, o} {
		if _, err := cli.JoinRoom(ctx, room, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
			t.Fatal(err)
		}
	}
	presence_settle()
	start, err := o.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	shown := func(since string, person string) map[string]any {
		t.Helper()
		presence_settle()
		status, body := clients_request(t, o, "GET", "/_matrix/client/v3/sync?timeout=0&since="+url.QueryEscape(since), nil)
		if status != 200 {
			t.Fatalf("sync = %d %v", status, body)
		}
		for _, item := range body["presence"].(map[string]any)["events"].([]any) {
			if event := item.(map[string]any); event["sender"] == person {
				return event["content"].(map[string]any)
			}
		}
		return nil
	}

	// Alice sets hers.
	if status, body := clients_request(t, a, "PUT", "/_matrix/client/v3/presence/"+url.PathEscape("@alice:example.com")+"/status", map[string]any{"presence": "unavailable", "status_msg": "Lunch"}); status != 200 {
		t.Fatalf("presence = %d %v", status, body)
	}
	if content := shown(start.NextBatch, "@alice:example.com"); content["presence"] != "unavailable" || content["status_msg"] != "Lunch" {
		t.Errorf("THE POINT: alice's presence as root's sync shows it = %v", content)
	}
	wait(t, "alice's presence at bob's server", func() bool {
		for _, edu := range r.edus_of("m.presence") {
			if strings.Contains(string(edu.Content), `"@alice:example.com"`) && strings.Contains(string(edu.Content), `"Lunch"`) && strings.Contains(string(edu.Content), `"unavailable"`) {
				return true
			}
		}
		return false
	})

	// Bob's, from his server.
	r.signal(t, "presence", matrix_edu("m.presence", map[string]any{"push": []any{map[string]any{"user_id": bob, "presence": "online", "status_msg": "Here", "currently_active": true, "last_active_ago": 0}}}))
	if content := shown(start.NextBatch, bob); content["presence"] != "online" || content["status_msg"] != "Here" || content["currently_active"] != true {
		t.Errorf("THE POINT: bob's presence as root's sync shows it = %v", content)
	}
	if status, body := clients_request(t, o, "GET", "/_matrix/client/v3/presence/"+url.PathEscape(bob)+"/status", nil); status != 200 || body["presence"] != "online" || body["status_msg"] != "Here" {
		t.Errorf("THE POINT: bob's presence asked for = %d %v", status, body)
	}

	// Alice's client stops syncing, and lapses.
	presence_lock.Lock()
	for _, c := range presence_connections[alice.UID] {
		if c.Kind == "matrix" {
			c.Seen -= clients_presence_lapsed + 1
		}
	}
	presence_lock.Unlock()
	clients_presence_lapse()
	if content := shown(start.NextBatch, "@alice:example.com"); content["presence"] != "offline" {
		t.Errorf("THE POINT: alice's presence once her client lapsed = %v", content)
	}
}

// TestClientsMethods: a known path asked with a method it does not take is
// told so, an unknown one is unknown.
func TestClientsMethods(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	for _, c := range []struct {
		method string
		path   string
		status int
	}{
		{"PUT", "/_matrix/client/v3/login", 405},
		{"PATCH", "/_matrix/media/v3/upload", 405},
		{"DELETE", "/_matrix/client/v3/account/whoami", 405},
		{"GET", "/_matrix/client/v3/unknown", 404},
	} {
		if status, body := clients_request(t, a, c.method, c.path, nil); status != c.status || body["errcode"] != "M_UNRECOGNIZED" {
			t.Errorf("THE POINT: %s %s = %d %v, want %d", c.method, c.path, status, body, c.status)
		}
	}
}

// TestClientsHistory: a public room is made with the preset's rules but no
// guest access to forbid, and with state asked in place of the preset's, as
// Synapse makes one; and a server joining it late is given what it may not
// see of the room's history redacted, the walk going on past it to the
// room's start.
func TestClientsHistory(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: []*event.Event{{Type: event.StateHistoryVisibility, StateKey: new(string), Content: event.Content{Raw: map[string]any{"history_visibility": "joined"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	current, _ := rooms_current(room)
	if current[rooms_key("m.room.guest_access", "")] != "" {
		t.Error("THE POINT: a public room forbids guests with an event")
	}
	visibilities := 0
	for _, event := range rooms_walk(room, []string{current[rooms_key(spec.MRoomHistoryVisibility, "")]}, map[string]bool{}, 50, 0, true) {
		if event.Type() == spec.MRoomHistoryVisibility {
			visibilities++
		}
	}
	if visibilities != 1 {
		t.Errorf("THE POINT: history visibility set %d times, want once, as asked", visibilities)
	}
	// The same state again from its sender is no new event.
	held := current[rooms_key(spec.MRoomHistoryVisibility, "")]
	if status, body := clients_request(t, a, "PUT", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/state/"+spec.MRoomHistoryVisibility+"/", map[string]any{"history_visibility": "joined"}); status != 200 || body["event_id"] != held {
		t.Errorf("THE POINT: the same visibility again = %d %v, want %s", status, body, held)
	}
	if _, err := a.SendText(ctx, made.RoomID, "before bob came"); err != nil {
		t.Fatal(err)
	}
	matrix_remote_join(t, r, room, r.user("bob"))
	r.lock.Lock()
	joined := r.edge[room][0]
	r.lock.Unlock()
	check := func(name string, events []any) {
		t.Helper()
		var message map[string]any
		started := false
		for _, item := range events {
			event, _ := item.(map[string]any)
			if event["type"] == "m.room.message" {
				message = event
			}
			started = started || event["type"] == spec.MRoomCreate
		}
		if content, _ := message["content"].(map[string]any); message == nil || len(content) != 0 {
			t.Errorf("THE POINT: %s gives the message bob may not see as %v", name, message)
		}
		if !started {
			t.Errorf("THE POINT: %s stops short of the room's start: %d events", name, len(events))
		}
	}
	status, body := r.call(t, "GET", "/_matrix/federation/v1/backfill/"+url.PathEscape(room)+"?v="+url.QueryEscape(joined)+"&limit=20", nil)
	if status != 200 {
		t.Fatalf("backfill = %d %v", status, body)
	}
	check("backfill", body["pdus"].([]any))
	status, body = r.call(t, "POST", "/_matrix/federation/v1/get_missing_events/"+url.PathEscape(room), map[string]any{"earliest_events": []string{}, "latest_events": []string{joined}, "limit": 20})
	if status != 200 {
		t.Fatalf("missing events = %d %v", status, body)
	}
	check("missing events", body["events"].([]any))
}

// clients_readable_by is what a client reads of a room paging back through
// all of it: the messages' bodies, oldest first, and the other events, each
// as its type and state key.
func clients_readable_by(t *testing.T, cli *mautrix.Client, room id.RoomID) ([]string, []string) {
	t.Helper()
	var bodies, others []string
	from := ""
	for range 50 {
		path := "/_matrix/client/v3/rooms/" + url.PathEscape(string(room)) + "/messages?dir=b&limit=3"
		if from != "" {
			path += "&from=" + url.QueryEscape(from)
		}
		status, body := clients_request(t, cli, "GET", path, nil)
		if status != 200 {
			t.Fatalf("messages = %d %v", status, body)
		}
		for _, item := range body["chunk"].([]any) {
			e := item.(map[string]any)
			if content, _ := e["content"].(map[string]any); e["type"] == "m.room.message" {
				bodies = append(bodies, fmt.Sprint(content["body"]))
			} else {
				others = append(others, fmt.Sprint(e["type"], " ", e["state_key"]))
			}
		}
		end, _ := body["end"].(string)
		if end == "" {
			break
		}
		from = end
	}
	slices.Reverse(bodies)
	return bodies, others
}

// clients_bodies_of is the bodies of the messages among events.
func clients_bodies_of(events []*event.Event) []string {
	var out []string
	for _, e := range events {
		if e.Type == event.EventMessage {
			out = append(out, fmt.Sprint(e.Content.Raw["body"]))
		}
	}
	return out
}

// TestClientsHistoryVisibility: what a user may read of a room is decided
// for each event, by the history visibility in force at it and their
// membership there. One invited who declines reads, under joined or shared
// history, only their own membership, and under invited history what was
// said while they were invited, in every reader and in the leave their sync
// gives. One who left and came back does not read what was said while they
// were out where history is for the joined; history shared from a point on
// shows one joining later only what was said after it, there and in what
// their app is told of the room; and one who left reads the room's state as
// it was when they left.
func TestClientsHistoryVisibility(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	log := &inbound_log{}
	log.install(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	invitee := id.UserID("@root:example.com")
	visible := func(visibility string) []*event.Event {
		return []*event.Event{{Type: event.StateHistoryVisibility, StateKey: new(string), Content: event.Content{Raw: map[string]any{"history_visibility": visibility}}}}
	}
	path := func(room id.RoomID, rest string) string {
		return "/_matrix/client/v3/rooms/" + url.PathEscape(string(room)) + "/" + rest
	}
	searched := func(cli *mautrix.Client, term string, state bool) map[string]any {
		t.Helper()
		status, body := clients_request(t, cli, "POST", "/_matrix/client/v3/search", map[string]any{"search_categories": map[string]any{"room_events": map[string]any{"search_term": term, "include_state": state}}})
		if status != 200 {
			t.Fatalf("search = %d %v", status, body)
		}
		return body["search_categories"].(map[string]any)["room_events"].(map[string]any)
	}

	// Invited and declining, under each visibility.
	for _, c := range []struct {
		visibility string
		want       []string
	}{{"joined", nil}, {"invited", []string{"invited invited"}}, {"shared", nil}} {
		made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "private_chat", InitialState: visible(c.visibility)})
		if err != nil {
			t.Fatal(err)
		}
		room := made.RoomID
		before, err := a.SendText(ctx, room, "before "+c.visibility)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.SendMessageEvent(ctx, room, event.EventReaction, map[string]any{"m.relates_to": map[string]any{"rel_type": "m.annotation", "event_id": before.EventID, "key": "x"}}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": "threaded " + c.visibility, "m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": before.EventID}}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.InviteUser(ctx, room, &mautrix.ReqInviteUser{UserID: invitee}); err != nil {
			t.Fatal(err)
		}
		start, err := o.SyncRequest(ctx, 0, "", "", false, "")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.SendText(ctx, room, "invited "+c.visibility); err != nil {
			t.Fatal(err)
		}
		if _, err := o.LeaveRoom(ctx, room); err != nil {
			t.Fatal(err)
		}
		left, err := o.SyncRequest(ctx, 0, start.NextBatch, "", false, "")
		if err != nil || left.Rooms.Leave[room] == nil {
			t.Fatalf("CONTROL: root's sync after declining %s = %+v %v", c.visibility, left, err)
		}
		if got := clients_bodies_of(left.Rooms.Leave[room].Timeline.Events); !slices.Equal(got, c.want) {
			t.Errorf("THE POINT: the leave of a %s room root declined gives %v, want %v", c.visibility, got, c.want)
		}
		bodies, others := clients_readable_by(t, o, room)
		if !slices.Equal(bodies, c.want) {
			t.Errorf("THE POINT: root, who declined, reads %v of a %s room, want %v", bodies, c.visibility, c.want)
		}
		if strings.Join(others, ",") != "m.room.member @root:example.com,m.room.member @root:example.com" {
			t.Errorf("THE POINT: root, who declined, reads %v of a %s room's other events, want their own invitation and leave", others, c.visibility)
		}
		for _, rest := range []string{"event/", "context/"} {
			if status, body := clients_request(t, o, "GET", path(room, rest+url.PathEscape(string(before.EventID))), nil); status != 404 {
				t.Errorf("THE POINT: root reads %s of what came before their invitation to a %s room: %d %v", rest, c.visibility, status, body)
			}
		}
		if status, body := clients_request(t, o, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/relations/"+url.PathEscape(string(before.EventID)), nil); status != 200 || len(body["chunk"].([]any)) != 0 {
			t.Errorf("THE POINT: root reads the relations of what came before their invitation to a %s room: %d %v", c.visibility, status, body)
		}
		if status, body := clients_request(t, o, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/threads", nil); status != 200 || len(body["chunk"].([]any)) != 0 {
			t.Errorf("THE POINT: root reads the threads of a %s room from before their invitation: %d %v", c.visibility, status, body)
		}
		if found := searched(o, "before "+c.visibility, false); fmt.Sprint(found["count"]) != "0" {
			t.Errorf("THE POINT: root's search finds what came before their invitation to a %s room: %v", c.visibility, found)
		}
		if status, body := clients_request(t, o, "POST", path(room, "report/"+url.PathEscape(string(before.EventID))), map[string]any{"reason": "unseen"}); status != 404 {
			t.Errorf("THE POINT: root reports what came before their invitation to a %s room: %d %v", c.visibility, status, body)
		}
		sent, err := a.GetEvent(ctx, room, before.EventID)
		if err != nil {
			t.Fatal(err)
		}
		if status, body := clients_request(t, o, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/timestamp_to_event?dir=f&ts="+strconv.FormatInt(sent.Timestamp, 10), nil); status != 200 || body["event_id"] == string(before.EventID) {
			t.Errorf("THE POINT: root finds by time what came before their invitation to a %s room: %d %v", c.visibility, status, body)
		}
	}

	// Leaving and coming back where history is for the joined.
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: visible("joined")})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	said := func(body string) id.EventID {
		t.Helper()
		sent, err := a.SendText(ctx, room, body)
		if err != nil {
			t.Fatal(err)
		}
		return sent.EventID
	}
	threaded := func(body string, root id.EventID) {
		t.Helper()
		if _, err := a.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": body, "m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": root}}); err != nil {
			t.Fatal(err)
		}
	}
	said("ahead")
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	in := said("in")
	if _, err := o.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	said("out")
	unseen := said("out root")
	threaded("out thread", in)
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	said("back")
	threaded("back thread", unseen)
	again := []string{"in", "back", "back thread"}
	if bodies, _ := clients_readable_by(t, o, room); !slices.Equal(bodies, again) {
		t.Errorf("THE POINT: root, back in a room for the joined, reads %v, want %v", bodies, again)
	}
	if whole, err := o.SyncRequest(ctx, 0, "", "", false, ""); err != nil || !slices.Equal(clients_bodies_of(whole.Rooms.Join[room].Timeline.Events), again) {
		t.Errorf("THE POINT: root's first sync, back in a room for the joined, gives %v %v", whole.Rooms.Join[room], err)
	}
	// A thread is listed where its root and its replies are root's to see.
	if status, body := clients_request(t, o, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/threads", nil); status != 200 || len(body["chunk"].([]any)) != 0 {
		t.Errorf("THE POINT: root, back in a room for the joined, is listed threads he may not see the root or replies of: %d %v", status, body)
	}
	status, body := clients_request(t, o, "POST", "/_matrix/client/v3/search", map[string]any{"search_categories": map[string]any{"room_events": map[string]any{"search_term": "back", "event_context": map[string]any{"before_limit": 10, "after_limit": 10}}}})
	results, _ := body["search_categories"].(map[string]any)["room_events"].(map[string]any)["results"].([]any)
	if status != 200 || len(results) != 2 {
		t.Fatalf("CONTROL: root's search = %d %v", status, body)
	}
	for _, result := range results {
		around, _ := result.(map[string]any)["context"].(map[string]any)
		for _, side := range []string{"events_before", "events_after"} {
			for _, item := range around[side].([]any) {
				if content, _ := item.(map[string]any)["content"].(map[string]any); strings.HasPrefix(fmt.Sprint(content["body"]), "out") || content["body"] == "ahead" {
					t.Errorf("THE POINT: root's search gives, around what he may see, %v", content)
				}
			}
		}
	}
	status, body = clients_sliding(t, o, "", 0, map[string]any{"room_subscriptions": map[string]any{string(room): map[string]any{"timeline_limit": 10}}})
	var slid []string
	if entry, _ := body["rooms"].(map[string]any)[string(room)].(map[string]any); entry != nil {
		for _, item := range entry["timeline"].([]any) {
			if e := item.(map[string]any); e["type"] == "m.room.message" {
				slid = append(slid, fmt.Sprint(e["content"].(map[string]any)["body"]))
			}
		}
	}
	if status != 200 || !slices.Equal(slid, again) {
		t.Errorf("THE POINT: root's sliding sync, back in a room for the joined, gives %d %v", status, slid)
	}

	// Nothing past the leaving, even of history anyone may read.
	made, err = a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: visible("world_readable")})
	if err != nil {
		t.Fatal(err)
	}
	room = made.RoomID
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	said("open")
	if _, err := o.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	past := said("after root left")
	if bodies, _ := clients_readable_by(t, o, room); !slices.Equal(bodies, []string{"open"}) {
		t.Errorf("THE POINT: root, who left a world-readable room, reads %v, want [open]", bodies)
	}
	if status, body := clients_request(t, o, "GET", path(room, "event/"+url.PathEscape(string(past))), nil); status != 404 {
		t.Errorf("THE POINT: root, who left a world-readable room, reads an event after his leaving: %d %v", status, body)
	}

	// History shared from a point on.
	made, err = a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: visible("joined")})
	if err != nil {
		t.Fatal(err)
	}
	room = made.RoomID
	said("early")
	if _, err := a.SendStateEvent(ctx, room, event.StateHistoryVisibility, "", map[string]any{"history_visibility": "shared"}); err != nil {
		t.Fatal(err)
	}
	said("later")
	rooted := linked_thread(root)
	if joined := decoded(t)(api_account_room_join(rooted, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("m2"), sl.String(string(room))}, nil)); joined["conversation"] != string(room) {
		t.Fatalf("root joining = %v", joined)
	}
	if bodies, _ := clients_readable_by(t, o, room); !slices.Equal(bodies, []string{"later"}) {
		t.Errorf("THE POINT: root, joining after history became shared, reads %v, want [later]", bodies)
	}
	told := map[string]bool{}
	for _, e := range log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["account"] == "m2" }) {
		told[fmt.Sprint(e["body"])] = true
	}
	if told["early"] || !told["later"] {
		t.Errorf("THE POINT: root's app, joining after history became shared, is told %v, want later alone", told)
	}

	// The state of a room left, as it was at the leaving.
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	made, err = a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", Topic: "Before"})
	if err != nil {
		t.Fatal(err)
	}
	room = made.RoomID
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	said("seen by root")
	if _, err := o.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendStateEvent(ctx, room, event.StateTopic, "", map[string]any{"topic": "After"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendStateEvent(ctx, room, event.StateMember, "@alice:example.com", map[string]any{"membership": "join", "displayname": "Renamed after"}); err != nil {
		t.Fatal(err)
	}
	bob := r.user("bob")
	matrix_remote_join(t, r, string(room), bob)
	if content := clients_state_of(t, o, room, "m.room.topic", ""); content["topic"] != "Before" {
		t.Errorf("THE POINT: root, who left, reads the topic as %v, want it as it was when they left", content)
	}
	// A page with its senders' members, as a client loading them lazily
	// asks: as they were when root left.
	status, body = clients_request(t, o, "GET", path(room, "messages")+"?dir=b&filter="+url.QueryEscape(`{"lazy_load_members":true}`), nil)
	if members := fmt.Sprint(body["state"]); status != 200 || !strings.Contains(members, "@alice:example.com") || !strings.Contains(members, "@root:example.com") {
		t.Errorf("CONTROL: root's page of the room he left, with its senders' members = %d %v", status, body)
	} else if strings.Contains(members, "Renamed after") {
		t.Errorf("THE POINT: root, who left, is given a sender's member event from after his leaving: %s", members)
	}
	request := httptest.NewRequest("GET", "http://example.com"+path(room, "state"), nil)
	request.Header.Set("Authorization", "Bearer "+o.AccessToken)
	response, err := clients_transport{}.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	data, _ := io.ReadAll(response.Body)
	if listed := string(data); response.StatusCode != 200 || !strings.Contains(listed, "Before") || strings.Contains(listed, "After") || strings.Contains(listed, bob) {
		t.Errorf("THE POINT: root, who left, reads the room's state as %d %s", response.StatusCode, listed)
	}
	if status, body := clients_request(t, o, "GET", path(room, "members"), nil); status != 200 || strings.Contains(fmt.Sprint(body), bob) {
		t.Errorf("THE POINT: root, who left, reads the members as %d %v, bob among them", status, body)
	}
	if status, body := clients_request(t, o, "GET", path(room, "joined_members"), nil); status != 403 {
		t.Errorf("THE POINT: root, who left, reads the joined members: %d %v", status, body)
	}
	if found := searched(o, "seen by root", true); fmt.Sprint(found["count"]) != "1" || !strings.Contains(fmt.Sprint(found["state"]), "Before") || strings.Contains(fmt.Sprint(found["state"]), "After") {
		t.Errorf("THE POINT: root's search, with the state of the room they left = %v", found)
	}
	if status, body := clients_request(t, a, "GET", path(room, "joined_members"), nil); status != 200 || !strings.Contains(fmt.Sprint(body), bob) {
		t.Errorf("CONTROL: alice reads the joined members as %d %v", status, body)
	}
}

// rooms_visible_reference is the history visibility check as it was before
// rooms_judge: worked out from scratch for each event, reading every member's
// membership. The judge must give the same answer for every event.
func rooms_visible_reference(server spec.ServerName, event gomatrixserverlib.PDU) bool {
	room := event.RoomID().String()
	current, _ := rooms_current(room)
	at, ok := rooms_after(event.EventID())
	if !ok {
		at = current
	}
	visibility := "shared"
	if id := at[rooms_key(spec.MRoomHistoryVisibility, "")]; id != "" {
		if e := rooms_event(id); e != nil {
			if value, err := e.HistoryVisibility(); err == nil {
				visibility = string(value)
			}
		}
	}
	if visibility == "world_readable" {
		return true
	}
	present := func(state rooms_state, memberships ...string) bool {
		for member, membership := range rooms_members(state) {
			if user, err := spec.NewUserID(member, true); err == nil && user.Domain() == server && slices.Contains(memberships, membership) {
				return true
			}
		}
		return false
	}
	if present(at, spec.Join) || (visibility == "invited" && present(at, spec.Join, spec.Invite)) {
		return true
	}
	return visibility == "shared" && present(current, spec.Join)
}

// TestRoomsJudgeAgreesWithEachEventsOwnCheck: a page of history is judged
// once per state its events are read against, and every event gets the
// answer its own check gives, for a server joined then, one joined now, one
// joined later, and one never in the room, across every history visibility,
// members joining, leaving and coming back, and a state event the room
// rejected; and what backfill hands each server is what that check hands it.
func TestRoomsJudgeAgreesWithEachEventsOwnCheck(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	first := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	second := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: []*event.Event{{Type: event.StateHistoryVisibility, StateKey: new(string), Content: event.Content{Raw: map[string]any{"history_visibility": "shared"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	say := func(text string) {
		t.Helper()
		if _, err := a.SendText(ctx, made.RoomID, text); err != nil {
			t.Fatal(err)
		}
	}
	visibility := func(value string) {
		t.Helper()
		if status, body := clients_request(t, a, "PUT", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/state/"+spec.MRoomHistoryVisibility+"/", map[string]any{"history_visibility": value}); status != 200 {
			t.Fatalf("history visibility %s = %d %v", value, status, body)
		}
	}
	bob, carol := first.user("bob"), second.user("carol")
	leave := func(r *matrix_remote, user string, id string) {
		t.Helper()
		r.push(t, id, r.event(room, user, spec.MRoomMember, &user, map[string]any{"membership": "leave"}))
	}

	say("shared, before anyone came")
	visibility("joined")
	say("joined, before anyone came")
	matrix_remote_join(t, first, room, bob)
	say("joined, bob here")
	first.push(t, "bob-speaks", first.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "bob speaks"}))
	visibility("invited")
	say("invited, bob here")
	matrix_remote_join(t, second, room, carol)
	say("invited, both here")
	leave(first, bob, "bob-leaves")
	say("invited, bob gone")
	// A state event bob may no longer send, which the room rejects: read
	// against the state before it, so the history it would open stays shut.
	empty := ""
	opened := first.event(room, bob, spec.MRoomHistoryVisibility, &empty, map[string]any{"history_visibility": "world_readable"})
	first.push(t, "bob-opens", opened)
	visibility("world_readable")
	say("world readable")
	visibility("shared")
	say("shared again")
	leave(second, carol, "carol-leaves")
	say("shared, carol gone")
	matrix_remote_join(t, first, room, bob)
	say("shared, bob back")
	if !rooms_rejected(opened.EventID()) {
		t.Fatal("CONTROL: the room took a state event from someone who had left it")
	}
	// A second room answered in the same breath, sharing its history with
	// servers joined now, which bob's is in the first room and not this one;
	// and an event the server never stored, read against the room's state
	// now.
	second_room, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: []*event.Event{{Type: event.StateHistoryVisibility, StateKey: new(string), Content: event.Content{Raw: map[string]any{"history_visibility": "shared"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendText(ctx, second_room.RoomID, "in the other room"); err != nil {
		t.Fatal(err)
	}
	first.lock.Lock()
	unstored := first.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "never stored"}, first.edge[room], first.state[room])
	first.lock.Unlock()

	var lists [2][]gomatrixserverlib.PDU
	bodies := map[string]gomatrixserverlib.PDU{}
	for i, id := range []string{room, string(second_room.RoomID)} {
		rows, _ := networks_database().rows("select id from events where room=?", id)
		for _, row := range rows {
			if e := rooms_event(row_string(row, "id")); e != nil {
				lists[i] = append(lists[i], e)
				if body := rooms_body(e); body != "" {
					bodies[body] = e
				}
			}
		}
	}
	var events []gomatrixserverlib.PDU
	for i := 0; i < max(len(lists[0]), len(lists[1])); i++ {
		for _, list := range lists {
			if i < len(list) {
				events = append(events, list[i])
			}
		}
	}
	if len(lists[1]) == 0 || bodies["in the other room"] == nil {
		t.Fatal("CONTROL: the second room's events are not here")
	}
	if found, _ := networks_database().exists("select 1 from events where id=?", unstored.EventID()); found {
		t.Fatal("CONTROL: the unstored event is stored")
	}
	events = append(events, unstored)
	bodies["never stored"] = unstored
	var local spec.ServerName
	for _, e := range events {
		if e.Type() == spec.MRoomCreate {
			local = spec.ServerName(strings.SplitN(string(e.SenderID()), ":", 2)[1])
		}
	}
	if local == "" {
		t.Fatal("CONTROL: the room has no create event here")
	}
	stranger := spec.ServerName("stranger.example")

	// The room covers what the check tells apart.
	for _, c := range []struct {
		server spec.ServerName
		body   string
		want   bool
	}{
		{first.name, "shared, before anyone came", true},
		{first.name, "joined, before anyone came", false},
		{first.name, "invited, bob gone", false},
		{second.name, "invited, bob here", false},
		{second.name, "invited, both here", true},
		{second.name, "shared, before anyone came", false},
		{stranger, "world readable", true},
		{stranger, "shared again", false},
		{stranger, "invited, bob gone", false},
		{local, "joined, before anyone came", true},
		{first.name, "in the other room", false},
		{local, "in the other room", true},
		{first.name, "never stored", true},
		{stranger, "never stored", false},
	} {
		e := bodies[c.body]
		if e == nil {
			t.Fatalf("CONTROL: no event %q", c.body)
		}
		if got := rooms_visible_reference(c.server, e); got != c.want {
			t.Fatalf("CONTROL: %s sees %q = %v, want %v", c.server, c.body, got, c.want)
		}
	}

	reversed := slices.Clone(events)
	slices.Reverse(reversed)
	for _, server := range []spec.ServerName{local, first.name, second.name, stranger} {
		for _, order := range [][]gomatrixserverlib.PDU{events, reversed} {
			judge := rooms_judging(server)
			for _, e := range order {
				if got, want := judge.visible(e), rooms_visible_reference(server, e); got != want {
					t.Errorf("THE POINT: %s judged %s (%s %q) %v, its own check %v", server, e.EventID(), e.Type(), rooms_body(e), got, want)
				}
			}
		}
		given := rooms_given(server, events)
		for i, e := range events {
			want := json.RawMessage(e.JSON())
			if !rooms_visible_reference(server, e) {
				version, _ := gomatrixserverlib.GetRoomVersion(e.Version())
				want, _ = version.RedactEventJSON(e.JSON())
			}
			if i >= len(given) || string(given[i]) != string(want) {
				t.Errorf("THE POINT: %s is given %s otherwise than its own check gives it", server, e.EventID())
			}
		}
	}
}

// rooms_body is a message event's body, or "".
func rooms_body(e gomatrixserverlib.PDU) string {
	var content struct {
		Body string `json:"body"`
	}
	json.Unmarshal(e.Content(), &content)
	if e.Type() != "m.room.message" {
		return ""
	}
	return content.Body
}

// TestClientsKnocking: someone knocks on a room whose rule is to knock and
// their client is told it waits; the room's members are told of the knock;
// and once invited they join.
func TestClientsKnocking(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Club", InitialState: []*event.Event{{Type: event.StateJoinRules, StateKey: new(string), Content: event.Content{Raw: map[string]any{"join_rule": "knock"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	if _, err := r.JoinRoomByID(ctx, room); err == nil {
		t.Fatal("THE POINT: someone joined a room whose rule is to knock")
	}
	start, err := a.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	waiting, err := r.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.KnockRoom(ctx, string(room), &mautrix.ReqKnockRoom{Reason: "let me in"}); err != nil {
		t.Fatal(err)
	}
	knocked, err := r.SyncRequest(ctx, 0, waiting.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if knocked.Rooms.Knock[room] == nil || len(knocked.Rooms.Knock[room].State.Events) == 0 {
		t.Errorf("THE POINT: the knocker's sync = %+v", knocked.Rooms)
	}
	heard, err := a.SyncRequest(ctx, 0, start.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	knock := false
	for _, e := range heard.Rooms.Join[room].Timeline.Events {
		knock = knock || (e.Type == event.StateMember && e.GetStateKey() == "@root:example.com" && e.Content.Raw["membership"] == "knock" && e.Content.Raw["reason"] == "let me in")
	}
	if !knock {
		t.Errorf("THE POINT: the room was not told of the knock: %+v", heard.Rooms.Join[room])
	}
	// The knock withdrawn, and made again.
	if _, err := r.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	if membership := rooms_membership(string(room), "@root:example.com"); membership != spec.Leave {
		t.Errorf("THE POINT: the withdrawn knock left root's membership %q", membership)
	}
	withdrawn, err := r.SyncRequest(ctx, 0, knocked.NextBatch, "", false, "")
	if err != nil || !clients_left_with(withdrawn, string(room), "@root:example.com") {
		t.Errorf("THE POINT: the knocker's sync of the withdrawn knock = %+v %v", withdrawn.Rooms, err)
	}
	if _, err := r.KnockRoom(ctx, string(room), &mautrix.ReqKnockRoom{}); err != nil || rooms_membership(string(room), "@root:example.com") != "knock" {
		t.Errorf("knocking again: %v", err)
	}
	if _, err := a.InviteUser(ctx, room, &mautrix.ReqInviteUser{UserID: "@root:example.com"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.JoinRoomByID(ctx, room); err != nil || rooms_membership(string(room), "@root:example.com") != spec.Join {
		t.Errorf("joining once invited: %v", err)
	}
}

// clients_sliding sends a sliding sync request from a position.
func clients_sliding(t *testing.T, cli *mautrix.Client, position string, timeout int, body map[string]any) (int, map[string]any) {
	t.Helper()
	path := "/_matrix/client/unstable/org.matrix.simplified_msc3575/sync?timeout=" + fmt.Sprint(timeout)
	if position != "" {
		path += "&pos=" + url.QueryEscape(position)
	}
	return clients_request(t, cli, "POST", path, body)
}

// TestClientsSliding: sliding sync gives a list's count and the rooms in its
// window, newest activity first, each whole with the state asked for the
// first time and only what is new after; an unknown position is refused,
// the previous one answered again; a request that waits answers when there
// is something new; the extensions carry the account's data and what was
// sent to the device; and a room left is given its leaving.
func TestClientsSliding(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	older, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Older", Invite: []id.UserID{"@root:example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	newer, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Newer", Invite: []id.UserID{"@root:example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, room := range []id.RoomID{older.RoomID, newer.RoomID} {
		if _, err := r.JoinRoomByID(ctx, room); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.SendText(ctx, older.RoomID, "bump"); err != nil {
		t.Fatal(err)
	}
	if err := r.SetAccountData(ctx, "org.example.setting", map[string]any{"on": true}); err != nil {
		t.Fatal(err)
	}
	request := map[string]any{
		"conn_id": "main",
		"lists": map[string]any{"all": map[string]any{
			"ranges":         [][]int{{0, 0}},
			"required_state": [][]string{{"m.room.name", ""}, {"m.room.member", "$LAZY"}},
			"timeline_limit": 5,
		}},
		"extensions": map[string]any{"account_data": map[string]any{"enabled": true}, "to_device": map[string]any{"enabled": true}, "e2ee": map[string]any{"enabled": true}},
	}
	status, first := clients_sliding(t, r, "", 0, request)
	if status != 200 || first["pos"] == nil {
		t.Fatalf("first = %d %v", status, first)
	}
	lists := first["lists"].(map[string]any)
	if fmt.Sprint(lists["all"].(map[string]any)["count"]) != "2" {
		t.Errorf("THE POINT: the list's count = %v", lists)
	}
	rooms := first["rooms"].(map[string]any)
	given, _ := rooms[string(older.RoomID)].(map[string]any)
	if len(rooms) != 1 || given == nil {
		t.Fatalf("THE POINT: the window of one holds %v, want the room with the latest activity", rooms)
	}
	if given["initial"] != true || given["name"] != "Older" || len(given["timeline"].([]any)) == 0 {
		t.Errorf("THE POINT: the room given whole = %v", given)
	}
	names := 0
	for _, e := range given["required_state"].([]any) {
		if e.(map[string]any)["type"] == "m.room.name" {
			names++
		}
	}
	if names != 1 {
		t.Errorf("the state asked for = %v", given["required_state"])
	}
	global := first["extensions"].(map[string]any)["account_data"].(map[string]any)["global"].([]any)
	found := false
	for _, e := range global {
		found = found || e.(map[string]any)["type"] == "org.example.setting"
	}
	if !found {
		t.Errorf("THE POINT: the account's data is not in the extension: %v", global)
	}
	position := first["pos"].(string)

	// Nothing new: a request that waits answers when there is.
	var wait sync.WaitGroup
	var waited map[string]any
	wait.Add(1)
	go func() {
		defer wait.Done()
		_, waited = clients_sliding(t, r, position, 20000, map[string]any{"conn_id": "main"})
	}()
	time.Sleep(200 * time.Millisecond)
	if _, err := a.SendText(ctx, older.RoomID, "news"); err != nil {
		t.Fatal(err)
	}
	wait.Wait()
	entry, _ := waited["rooms"].(map[string]any)[string(older.RoomID)].(map[string]any)
	if entry == nil || entry["initial"] == true || len(entry["timeline"].([]any)) != 1 || entry["timeline"].([]any)[0].(map[string]any)["content"].(map[string]any)["body"] != "news" {
		t.Errorf("THE POINT: what is new = %v", waited)
	}
	next := waited["pos"].(string)

	// A room asked with no timeline is given where paging back starts, and
	// paging from there gives its newest event first.
	_, bare := clients_sliding(t, r, "", 0, map[string]any{"conn_id": "bare", "room_subscriptions": map[string]any{string(older.RoomID): map[string]any{"timeline_limit": 0}}})
	entry, _ = bare["rooms"].(map[string]any)[string(older.RoomID)].(map[string]any)
	if entry == nil || entry["prev_batch"] == nil {
		t.Fatalf("CONTROL: a room asked with no timeline = %v", bare)
	}
	status, paged := clients_request(t, r, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(string(older.RoomID))+"/messages?dir=b&limit=1&from="+url.QueryEscape(fmt.Sprint(entry["prev_batch"])), nil)
	chunk, _ := paged["chunk"].([]any)
	if status != 200 || len(chunk) != 1 || chunk[0].(map[string]any)["content"].(map[string]any)["body"] != "news" {
		t.Errorf("THE POINT: paging back from a room given no timeline = %d %v, want its newest event", status, paged)
	}

	// The previous position is answered again; an unknown one is refused.
	if status, again := clients_sliding(t, r, position, 0, map[string]any{"conn_id": "main"}); status != 200 || again["rooms"].(map[string]any)[string(older.RoomID)] == nil {
		t.Errorf("THE POINT: the previous position = %d %v", status, again)
	}
	if status, body := clients_sliding(t, r, "999", 0, map[string]any{"conn_id": "main"}); status != 400 || body["errcode"] != "M_UNKNOWN_POS" {
		t.Errorf("THE POINT: an unknown position = %d %v", status, body)
	}
	if status, body := clients_sliding(t, r, next, 0, map[string]any{"conn_id": "other"}); status != 400 || body["errcode"] != "M_UNKNOWN_POS" {
		t.Errorf("another connection's position = %d %v", status, body)
	}

	// A room scrolled into the window is given whole; one left is given its
	// leaving.
	request["lists"] = map[string]any{"all": map[string]any{"ranges": [][]int{{0, 1}}, "required_state": [][]string{{"m.room.name", ""}}, "timeline_limit": 5}}
	_, both := clients_sliding(t, r, "", 0, request)
	if room := both["rooms"].(map[string]any)[string(newer.RoomID)]; room == nil || room.(map[string]any)["initial"] != true {
		t.Errorf("the room scrolled into the window = %v", both["rooms"])
	}
	// A room the user is invited to shows its invitation, and is given whole
	// once they join.
	offer, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Offer", Invite: []id.UserID{"@root:example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	request["lists"] = map[string]any{"all": map[string]any{"ranges": [][]int{{0, 9}}, "required_state": [][]string{{"m.room.name", ""}}, "timeline_limit": 5}}
	_, offered := clients_sliding(t, r, both["pos"].(string), 0, request)
	if room, _ := offered["rooms"].(map[string]any)[string(offer.RoomID)].(map[string]any); room == nil || room["invite_state"] == nil {
		t.Fatalf("the invitation = %v", offered["rooms"])
	}
	if _, err := r.JoinRoomByID(ctx, offer.RoomID); err != nil {
		t.Fatal(err)
	}
	_, accepted := clients_sliding(t, r, offered["pos"].(string), 0, map[string]any{"conn_id": "main"})
	if room, _ := accepted["rooms"].(map[string]any)[string(offer.RoomID)].(map[string]any); room == nil || room["initial"] != true || room["name"] != "Offer" || len(room["timeline"].([]any)) == 0 {
		t.Errorf("THE POINT: the room joined after its invitation = %v", accepted["rooms"])
	}
	if _, err := r.LeaveRoom(ctx, newer.RoomID); err != nil {
		t.Fatal(err)
	}
	_, gone := clients_sliding(t, r, accepted["pos"].(string), 0, map[string]any{"conn_id": "main"})
	leaving, _ := gone["rooms"].(map[string]any)[string(newer.RoomID)].(map[string]any)
	if leaving == nil {
		t.Fatalf("THE POINT: the room left is not given its leaving: %v", gone)
	}
	timeline := leaving["timeline"].([]any)
	last := timeline[len(timeline)-1].(map[string]any)
	if last["type"] != "m.room.member" || last["content"].(map[string]any)["membership"] != "leave" {
		t.Errorf("the leaving = %v", last)
	}
	if fmt.Sprint(gone["lists"].(map[string]any)["all"].(map[string]any)["count"]) != "2" {
		t.Errorf("the count after leaving = %v", gone["lists"])
	}
}

// TestClientsPush: the push rules a client reads are well-formed, with the
// defaults and the user's own; a room rule that does nothing stops the
// room's messages notifying; a pusher is sent each notification, and one
// whose gateway refuses its key is removed; and the notifications are
// listed.
func TestClientsPush(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	rules, err := r.GetPushRules(ctx)
	if err != nil {
		t.Fatalf("THE POINT: the rules do not parse: %v", err)
	}
	ids := []string{}
	for _, rule := range rules.Override {
		ids = append(ids, rule.RuleID)
	}
	if len(ids) == 0 || ids[0] != ".m.rule.master" || !slices.Contains(ids, ".m.rule.is_user_mention") || len(rules.Underride) == 0 {
		t.Errorf("the default rules = %v", ids)
	}

	pushed := make(chan map[string]any, 10)
	refuse := false
	var lock sync.Mutex
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
		var body map[string]any
		json.NewDecoder(request.Body).Decode(&body)
		lock.Lock()
		refusing := refuse
		lock.Unlock()
		if refusing {
			json.NewEncoder(w).Encode(map[string]any{"rejected": []string{"phone-key"}})
		} else {
			json.NewEncoder(w).Encode(map[string]any{"rejected": []string{}})
		}
		pushed <- body
	}))
	t.Cleanup(gateway.Close)
	if status, body := clients_request(t, r, "POST", "/_matrix/client/v3/pushers/set", map[string]any{"kind": "http", "app_id": "org.example.app", "pushkey": "phone-key", "app_display_name": "App", "device_display_name": "Phone", "lang": "en", "data": map[string]any{"url": gateway.URL + "/_matrix/push/v1/notify", "format": "event_id_only"}}); status != 200 {
		t.Fatalf("pusher = %d %v", status, body)
	}
	if status, _ := clients_request(t, r, "POST", "/_matrix/client/v3/pushers/set", map[string]any{"kind": "http", "app_id": "x", "pushkey": "k", "data": map[string]any{"url": "http://example.org/elsewhere"}}); status != 400 {
		t.Errorf("THE POINT: a gateway not at the push path was taken: %d", status)
	}
	if _, body := clients_request(t, r, "GET", "/_matrix/client/v3/pushers", nil); len(body["pushers"].([]any)) != 1 {
		t.Errorf("pushers = %v", body)
	}

	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Invite: []id.UserID{"@root:example.com"}, IsDirect: true})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	select {
	case <-pushed:
	case <-time.After(5 * time.Second):
		t.Fatal("THE POINT: the invitation was not pushed")
	}
	if _, err := r.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	sent, err := a.SendText(ctx, room, "ping")
	if err != nil {
		t.Fatal(err)
	}
	select {
	case body := <-pushed:
		notification, _ := body["notification"].(map[string]any)
		devices, _ := notification["devices"].([]any)
		if notification["event_id"] != string(sent.EventID) || notification["room_id"] != string(room) || len(devices) != 1 || devices[0].(map[string]any)["pushkey"] != "phone-key" || notification["content"] != nil {
			t.Errorf("THE POINT: the push = %v", body)
		}
		if counts, _ := notification["counts"].(map[string]any); fmt.Sprint(counts["unread"]) != "1" {
			t.Errorf("the push's unread count = %v", notification["counts"])
		}
	case <-time.After(5 * time.Second):
		t.Fatal("THE POINT: the message was not pushed")
	}
	if _, body := clients_request(t, r, "GET", "/_matrix/client/v3/notifications", nil); len(body["notifications"].([]any)) != 2 {
		t.Errorf("THE POINT: the notifications list = %v", body)
	}

	// A room rule that does nothing stops the room notifying.
	if err := r.PutPushRule(ctx, "global", "room", string(room), &mautrix.ReqPutPushRule{Actions: []*pushrules.PushAction{}}); err != nil {
		t.Fatal(err)
	}
	quiet := notifications_unread(t, "@root:example.com", room)
	if _, err := a.SendText(ctx, room, "hush"); err != nil {
		t.Fatal(err)
	}
	if notifications_unread(t, "@root:example.com", room) != quiet {
		t.Error("THE POINT: the room rule did not stop the notification")
	}
	select {
	case body := <-pushed:
		t.Errorf("a silenced message was pushed: %v", body)
	case <-time.After(300 * time.Millisecond):
	}
	if status, _ := clients_request(t, r, "DELETE", "/_matrix/client/v3/pushrules/global/room/"+url.PathEscape(string(room)), nil); status != 200 {
		t.Errorf("removing the rule: %d", status)
	}
	if status, _ := clients_request(t, r, "DELETE", "/_matrix/client/v3/pushrules/global/override/.m.rule.master", nil); status != 404 {
		t.Errorf("a default rule was removed: %d", status)
	}

	// A gateway refusing the key has the pusher removed.
	lock.Lock()
	refuse = true
	lock.Unlock()
	if _, err := a.SendText(ctx, room, "again"); err != nil {
		t.Fatal(err)
	}
	<-pushed
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if _, body := clients_request(t, r, "GET", "/_matrix/client/v3/pushers", nil); len(body["pushers"].([]any)) == 0 {
			return
		}
	}
	t.Error("THE POINT: the refused pusher stayed")
}

// notifications_unread is a room's unread notifications for a user.
func notifications_unread(t *testing.T, user string, room id.RoomID) int64 {
	t.Helper()
	count, _ := notifications_counts(user, string(room))
	return count
}

// TestClientsDomainsApart: a Matrix client signs in, and its token is taken,
// only on its account's domain: through another domain the server answers
// for, the address and password are wrong, the token is unknown, as one
// never given, expired or not, and the refresh token is neither taken nor
// ended there.
func TestClientsDomainsApart(t *testing.T) {
	alice, root := create_clients_test_env(t)
	users := db_open("db/users.db")
	users.exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	// other.example is a Matrix domain of the server's too.
	users.exec("insert or ignore into handles (domain, name, user, kind, created) values ('other.example', 'root', 'u-root', 'handle', 1)")
	db_user(root, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m3', 'matrix', 'Root', '@root:other.example', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "root", "domain": "other.example"}))
	actor_register(root, "m3", "matrix", "other.example", "root")
	at := func(host string, token string, method string, path string, body any) (int, string, map[string]any) {
		t.Helper()
		var reader io.Reader = http.NoBody
		if body != nil {
			data, _ := json.Marshal(body)
			reader = strings.NewReader(string(data))
		}
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(method, "http://"+host+path, reader)
		if token != "" {
			c.Request.Header.Set("Authorization", "Bearer "+token)
		}
		if !clients_route(c) {
			t.Fatalf("%s %s was not answered", method, path)
		}
		c.Writer.WriteHeaderNow()
		var answer map[string]any
		json.Unmarshal(w.Body.Bytes(), &answer)
		return w.Code, w.Body.String(), answer
	}
	password := password_mint(alice, "m1", "matrix", "Laptop")
	login := map[string]any{"type": "m.login.password", "identifier": map[string]any{"type": "m.id.user", "user": "@alice:example.com"}, "password": password, "refresh_token": true}
	if looked := sought(func() {
		if status, _, answer := at("other.example", "", "POST", "/_matrix/client/v3/login", login); status != 403 || answer["errcode"] != "M_FORBIDDEN" {
			t.Errorf("THE POINT: signing in through another domain = %d %v", status, answer)
		}
	}); looked != 0 {
		t.Errorf("THE POINT: an address on another domain was looked up %d times before it was refused", looked)
	}
	if used := db_open("db/sessions.db").integer("select used from accesses where hash=?", token_hash(password)); used != 0 {
		t.Errorf("THE POINT: the right password tried through another domain was marked used at %d", used)
	}
	var status int
	var signed map[string]any
	if looked := sought(func() { status, _, signed = at("example.com", "", "POST", "/_matrix/client/v3/login", login) }); looked == 0 {
		t.Error("CONTROL: an address on the account's domain was not looked up")
	}
	if status != 200 {
		t.Fatalf("signing in on the account's domain = %d %v", status, signed)
	}
	access, refresh := signed["access_token"].(string), signed["refresh_token"].(string)
	if status, _, answer := at("example.com", access, "GET", "/_matrix/client/v3/account/whoami", nil); status != 200 {
		t.Fatalf("the token on its account's domain = %d %v", status, answer)
	}
	_, unknown, _ := at("other.example", token_generate(), "GET", "/_matrix/client/v3/account/whoami", nil)
	if status, body, _ := at("other.example", access, "GET", "/_matrix/client/v3/account/whoami", nil); status != 401 || body != unknown {
		t.Errorf("THE POINT: the token through another domain = %d %s, as one never given: %s", status, body, unknown)
	}
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest("GET", "http://other.example/_matrix/client/v3/profile/@bob:remote.example", nil)
	c.Request.Header.Set("Authorization", "Bearer "+access)
	if clients_identified(c) {
		t.Error("THE POINT: the token through another domain identified its device")
	}
	if status, _, answer := at("other.example", "", "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": refresh}); status != 401 || answer["errcode"] != "M_UNKNOWN_TOKEN" {
		t.Errorf("THE POINT: renewing through another domain = %d %v", status, answer)
	}
	status, _, renewed := at("example.com", "", "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": refresh})
	if status != 200 {
		t.Fatalf("THE POINT: renewing on the account's domain, after the other refused it = %d %v", status, renewed)
	}
	access = renewed["access_token"].(string)
	users.exec("update tokens set expires=? where hash=?", now()-1, token_hash(access))
	if _, _, answer := at("example.com", access, "GET", "/_matrix/client/v3/account/whoami", nil); answer["soft_logout"] != true {
		t.Fatalf("an expired token on its account's domain = %v", answer)
	}
	if status, body, _ := at("other.example", access, "GET", "/_matrix/client/v3/account/whoami", nil); status != 401 || body != unknown {
		t.Errorf("THE POINT: an expired token through another domain = %d %s", status, body)
	}

	// Wrong passwords through one domain leave the other's tries as they
	// were, and Mochi's own sign-in's.
	saved := rate_limit_login
	rate_limit_login = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 300}
	t.Cleanup(func() { rate_limit_login = saved })
	wrong := func(address string) map[string]any {
		return map[string]any{"type": "m.login.password", "identifier": map[string]any{"type": "m.id.user", "user": address}, "password": "mochi-wrong"}
	}
	for range 2 {
		at("example.com", "", "POST", "/_matrix/client/v3/login", wrong("@alice:example.com"))
	}
	if status, _, answer := at("example.com", "", "POST", "/_matrix/client/v3/login", wrong("@alice:example.com")); status != http.StatusTooManyRequests {
		t.Fatalf("CONTROL: a password past the limit = %d %v", status, answer)
	}
	if status, _, answer := at("other.example", "", "POST", "/_matrix/client/v3/login", wrong("@root:other.example")); status != http.StatusForbidden {
		t.Errorf("THE POINT: a password through another domain after the first's limit = %d %v", status, answer)
	}
	if !rate_limit_login.allow(rate_limit_prefix("192.0.2.1")) || !rate_limit_login.allow(rate_limit_prefix("192.0.2.1")) {
		t.Error("THE POINT: the Matrix passwords were charged to Mochi's own sign-in")
	}
}

// TestClientsAccount: a device signs in the old way with a password Mochi
// minted for it, asking for a token that expires, and renews it; a device
// is removed only with that password, and its token ends with it; the
// account's name changes on Matrix and its rooms are told; the account's
// data and a room's tags are kept and given by sync; a kept filter shapes a
// sync; and someone is found by their handle.
func TestClientsAccount(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	users := db_open("db/users.db")
	users.exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	users.exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'root', 'u-root', 'handle', 1)")
	password := password_mint(alice, "m1", "matrix", "Laptop")
	anonymous, _ := mautrix.NewClient("http://example.com", "", "")
	anonymous.Client = &http.Client{Transport: clients_transport{}}
	anonymous.DefaultHTTPRetries = 0
	if _, err := anonymous.Login(ctx, &mautrix.ReqLogin{Type: mautrix.AuthTypePassword, Identifier: mautrix.UserIdentifier{Type: mautrix.IdentifierTypeUser, User: "alice"}, Password: "mochi-wrong"}); err == nil {
		t.Error("THE POINT: a wrong password signed in")
	}
	login, err := anonymous.Login(ctx, &mautrix.ReqLogin{Type: mautrix.AuthTypePassword, Identifier: mautrix.UserIdentifier{Type: mautrix.IdentifierTypeUser, User: "alice"}, Password: password, DeviceID: "LAPTOP", RefreshToken: true})
	if err != nil || login.UserID != "@alice:example.com" || login.DeviceID != "LAPTOP" || login.RefreshToken == "" {
		t.Fatalf("THE POINT: login = %+v %v", login, err)
	}
	a, _ := mautrix.NewClient("http://example.com", login.UserID, login.AccessToken)
	a.Client = &http.Client{Transport: clients_transport{}}
	a.DefaultHTTPRetries = 0
	if who, err := a.Whoami(ctx); err != nil || who.DeviceID != "LAPTOP" {
		t.Fatalf("whoami = %+v %v", who, err)
	}
	status, renewed := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": login.RefreshToken})
	if status != 200 || renewed["access_token"] == nil || renewed["access_token"] == login.AccessToken {
		t.Fatalf("THE POINT: refresh = %d %v", status, renewed)
	}
	if _, err := a.Whoami(ctx); err == nil {
		t.Error("THE POINT: the token renewed away still works")
	}
	a.AccessToken = renewed["access_token"].(string)
	if status, _ := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": login.RefreshToken}); status != 401 {
		t.Errorf("the used refresh token renewed again: %d", status)
	}

	// A device is removed only with the password.
	other := clients_client(t, alice, "m1", "@alice:example.com", "PHONE")
	devices, err := a.GetDevicesInfo(ctx)
	if err != nil || len(devices.Devices) != 2 {
		t.Fatalf("devices = %+v %v", devices, err)
	}
	if status, body := clients_request(t, a, "DELETE", "/_matrix/client/v3/devices/PHONE", map[string]any{}); status != 401 || body["flows"] == nil || body["session"] == nil {
		t.Errorf("THE POINT: removing a device without the password = %d %v", status, body)
	}
	if status, _ := clients_request(t, a, "DELETE", "/_matrix/client/v3/devices/PHONE", map[string]any{"auth": map[string]any{"type": "m.login.password", "password": "mochi-wrong"}}); status != 401 {
		t.Errorf("THE POINT: a wrong password removed the device: %d", status)
	}
	if status, body := clients_request(t, a, "DELETE", "/_matrix/client/v3/devices/PHONE", map[string]any{"auth": map[string]any{"type": "m.login.password", "password": password}}); status != 200 {
		t.Fatalf("removing the device = %d %v", status, body)
	}
	if _, err := other.Whoami(ctx); err == nil {
		t.Error("THE POINT: the removed device's token still works")
	}

	// The name changes on Matrix, and the rooms are told.
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Invite: []id.UserID{"@root:example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	if err := a.SetDisplayName(ctx, "Alice B"); err != nil {
		t.Fatal(err)
	}
	if profile, err := r.GetProfile(ctx, "@alice:example.com"); err != nil || profile.DisplayName != "Alice B" {
		t.Errorf("THE POINT: the profile = %+v %v", profile, err)
	}
	if member := clients_state_of(t, r, made.RoomID, "m.room.member", "@alice:example.com"); member["displayname"] != "Alice B" {
		t.Errorf("THE POINT: the room was not told the name: %v", member)
	}

	// The account's data and a room's tags are kept and given by sync.
	if err := a.SetAccountData(ctx, "org.example.theme", map[string]any{"dark": true}); err != nil {
		t.Fatal(err)
	}
	if err := a.AddTag(ctx, made.RoomID, "m.favourite", 0.5); err != nil {
		t.Fatal(err)
	}
	synced, err := a.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	theme, tagged := false, false
	for _, e := range synced.AccountData.Events {
		theme = theme || (e.Type.Type == "org.example.theme" && e.Content.Raw["dark"] == true)
	}
	for _, e := range synced.Rooms.Join[made.RoomID].AccountData.Events {
		if e.Type == event.AccountDataRoomTags {
			tags, _ := e.Content.Raw["tags"].(map[string]any)
			tagged = tags["m.favourite"] != nil
		}
	}
	if !theme || !tagged {
		t.Errorf("THE POINT: sync's account data: theme %v, tags %v", theme, tagged)
	}

	// A kept filter shapes a sync.
	for _, text := range []string{"one", "two", "three"} {
		if _, err := a.SendText(ctx, made.RoomID, text); err != nil {
			t.Fatal(err)
		}
	}
	filter, err := a.CreateFilter(ctx, &mautrix.Filter{Room: &mautrix.RoomFilter{Timeline: &mautrix.FilterPart{Limit: 2}}})
	if err != nil {
		t.Fatal(err)
	}
	limited, err := a.SyncRequest(ctx, 0, "", filter.FilterID, false, "")
	if err != nil {
		t.Fatal(err)
	}
	if timeline := limited.Rooms.Join[made.RoomID].Timeline; len(timeline.Events) != 2 || !timeline.Limited || fmt.Sprint(clients_bodies(timeline.Events)) != "[two three]" {
		t.Errorf("THE POINT: the filtered timeline = %v limited %v", clients_bodies(timeline.Events), timeline.Limited)
	}

	// Someone is found by their handle.
	if found, err := r.SearchUserDirectory(ctx, "alic", 10); err != nil || len(found.Results) != 1 || found.Results[0].UserID != "@alice:example.com" {
		t.Errorf("the directory = %+v %v", found, err)
	}
	if status, _ := clients_request(t, nil, "POST", "/_matrix/client/v3/register", map[string]any{}); status != 403 {
		t.Errorf("registration was not refused: %d", status)
	}
}

// TestClientsPasswordRevoked: revoking the minted password a Matrix client
// signed in with signs it out, renewed or not, and its refresh token renews no
// more; a client signed in with the account's other password stays.
func TestClientsPasswordRevoked(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	laptop := password_mint(alice, "m1", "matrix", "Laptop")
	phone := password_mint(alice, "m1", "matrix", "Phone")
	anonymous, _ := mautrix.NewClient("http://example.com", "", "")
	anonymous.Client = &http.Client{Transport: clients_transport{}}
	anonymous.DefaultHTTPRetries = 0
	signin := func(password string, device string) (*mautrix.Client, string) {
		t.Helper()
		login, err := anonymous.Login(ctx, &mautrix.ReqLogin{Type: mautrix.AuthTypePassword, Identifier: mautrix.UserIdentifier{Type: mautrix.IdentifierTypeUser, User: "alice"}, Password: password, DeviceID: id.DeviceID(device), RefreshToken: true})
		if err != nil {
			t.Fatalf("login = %v", err)
		}
		c, _ := mautrix.NewClient("http://example.com", login.UserID, login.AccessToken)
		c.Client = &http.Client{Transport: clients_transport{}}
		c.DefaultHTTPRetries = 0
		return c, login.RefreshToken
	}
	a, refresh := signin(laptop, "LAPTOP")
	status, renewed := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": refresh})
	if status != 200 {
		t.Fatalf("refresh = %d %v", status, renewed)
	}
	a.AccessToken = renewed["access_token"].(string)
	b, _ := signin(phone, "PHONE")

	token_delete(token_hash(laptop))
	if _, err := a.Whoami(ctx); err == nil {
		t.Error("THE POINT: a renewed sign-in outlived the password it was made with")
	}
	if status, _ := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": renewed["refresh_token"]}); status != 401 {
		t.Errorf("THE POINT: the sign-in's refresh token renewed it after its password was revoked: %d", status)
	}
	if _, err := anonymous.Login(ctx, &mautrix.ReqLogin{Type: mautrix.AuthTypePassword, Identifier: mautrix.UserIdentifier{Type: mautrix.IdentifierTypeUser, User: "alice"}, Password: laptop}); err == nil {
		t.Error("the revoked password signed in")
	}
	if who, err := b.Whoami(ctx); err != nil || who.DeviceID != "PHONE" {
		t.Errorf("the other password's sign-in ended: %+v %v", who, err)
	}

	// A sign-in whose password went while it was being renewed renews no
	// more, and leaves nothing behind.
	_, stale := signin(phone, "STALE")
	users := db_open("db/users.db")
	users.exec("update tokens set password='gone' where refresh=?", token_hash(stale))
	if status, _ := clients_request(t, nil, "POST", "/_matrix/client/v3/refresh", map[string]any{"refresh_token": stale}); status != 401 {
		t.Errorf("THE POINT: a sign-in renewed under a password revoked meanwhile: %d", status)
	}
	if n := users.integer("select count(*) from tokens where password='gone'"); n != 0 {
		t.Errorf("THE POINT: %d sign-ins outlived the password revoked while they were renewed", n)
	}

	// Revoked after the sign-in read the password and before it was written.
	racing := password_mint(alice, "m1", "matrix", "Racing")
	saved := password_read
	password_read = func(hash string) { token_delete(hash) }
	t.Cleanup(func() { password_read = saved })
	if _, err := anonymous.Login(ctx, &mautrix.ReqLogin{Type: mautrix.AuthTypePassword, Identifier: mautrix.UserIdentifier{Type: mautrix.IdentifierTypeUser, User: "alice"}, Password: racing}); err == nil {
		t.Error("THE POINT: a sign-in whose password was revoked while it was made went through")
	}
	if n := users.integer("select count(*) from tokens where password=?", token_hash(racing)); n != 0 {
		t.Errorf("THE POINT: %d sign-ins outlived the password revoked while they were made", n)
	}
}

// TestClientsRegistration: with [development] registration on, the client
// interface asks the dummy stage, then makes a user, their handle and a
// hosted Matrix account on the domain the request came by, signs a device in
// and keeps the password to sign in with again; a name taken, a guest and a
// domain the server does not serve are refused. Every domain the server
// serves is a Matrix one before anyone registers on it, and a host with no
// row the first request comes by is registered as one, as a test suite
// reaches the server by the name it gave it.
func TestClientsRegistration(t *testing.T) {
	create_clients_test_env(t)
	// A registration's user and identity live where any user's do.
	db_create()
	saved := clients_registration
	clients_registration = true
	t.Cleanup(func() { clients_registration = saved })

	// Before anyone registers, a served domain is a Matrix one the server
	// signs as, which the first registration's rooms need.
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('fresh.example', 1, 1, 1)")
	if !federation_local("fresh.example") || !slices.Contains(federation_domains(), spec.ServerName("fresh.example")) {
		t.Errorf("THE POINT: a served domain is a Matrix domain before anyone registers: %v %v", federation_local("fresh.example"), federation_domains())
	}
	clients_registration = false
	if federation_local("fresh.example") || slices.Contains(federation_domains(), spec.ServerName("fresh.example")) {
		t.Errorf("CONTROL: with registration off, a domain no one holds is not a Matrix one")
	}
	if status, _ := clients_request_at(t, nil, "unknown.example", "GET", "/_matrix/client/versions", nil); status != 404 || domain_get("unknown.example") != nil {
		t.Errorf("CONTROL: with registration off, a host with no row answered %d and was registered: %v", status, domain_get("unknown.example"))
	}
	clients_registration = true
	if status, _ := clients_request_at(t, nil, "hs1", "GET", "/_matrix/client/versions", nil); status != 200 {
		t.Errorf("THE POINT: a test suite's first request by the name it gave the server answered %d", status)
	}
	if d := domain_get("hs1"); d == nil || d.Verified != 1 {
		t.Errorf("THE POINT: the host a registration server is reached by was not registered, verified: %+v", d)
	}
	if status, answer := clients_request_at(t, nil, "hs1", "POST", "/_matrix/client/v3/register", map[string]any{"username": "frank", "auth": map[string]any{"type": "m.login.dummy"}}); status != 200 || answer["user_id"] != "@frank:hs1" {
		t.Errorf("THE POINT: a registration on the host it came by: %d %v", status, answer)
	}
	for _, host := range []string{"localhost", "127.0.0.1"} {
		clients_request_at(t, nil, host, "GET", "/_matrix/client/versions", nil)
		if domain_get(host) != nil {
			t.Errorf("%s, no domain name, was registered", host)
		}
	}

	asked := map[string]any{"username": "carol", "password": "secret-carol-1"}
	if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/register", asked); status != 401 || answer["session"] == nil {
		t.Fatalf("THE POINT: the first request is asked the dummy stage: %d %v", status, answer)
	}
	asked["auth"] = map[string]any{"type": "m.login.dummy"}
	status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/register", asked)
	token, _ := answer["access_token"].(string)
	if status != 200 || answer["user_id"] != "@carol:example.com" || token == "" || answer["device_id"] == nil {
		t.Fatalf("THE POINT: the registration makes the account and signs a device in: %d %v", status, answer)
	}
	cli, err := mautrix.NewClient("http://example.com", id.UserID("@carol:example.com"), token)
	if err != nil {
		t.Fatal(err)
	}
	if status, answer := clients_request(t, cli, "GET", "/_matrix/client/v3/account/whoami", nil); status != 200 || answer["user_id"] != "@carol:example.com" {
		t.Errorf("THE POINT: the token is the account's: %d %v", status, answer)
	}
	if signed, _ := db_open("db/users.db").row("select password from tokens where hash=?", token_hash(token)); signed == nil || !password_held(row_string(signed, "password")) {
		t.Errorf("THE POINT: the registration's sign-in does not end with the password it chose: %v", signed)
	}
	login := map[string]any{"type": "m.login.password", "identifier": map[string]any{"type": "m.id.user", "user": "carol"}, "password": "secret-carol-1"}
	if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/login", login); status != 200 || answer["user_id"] != "@carol:example.com" {
		t.Errorf("THE POINT: the password given signs in again: %d %v", status, answer)
	}
	if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/register", asked); status != 400 || answer["errcode"] != "M_USER_IN_USE" {
		t.Errorf("a name taken: %d %v", status, answer)
	}
	db_open("db/users.db").exec("insert into handles (domain, name, user, parent, kind, created) values ('example.com', 'held', 'u-root', '', 'handle', 1)")
	if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/register", map[string]any{"username": "held", "auth": map[string]any{"type": "m.login.dummy"}}); status != 400 || answer["errcode"] != "M_USER_IN_USE" {
		t.Errorf("THE POINT: a name someone holds in Mochi is taken: %d %v", status, answer)
	}
	if status, answer := clients_request(t, nil, "GET", "/_matrix/client/v3/register/available?username=carol", nil); status != 400 || answer["errcode"] != "M_USER_IN_USE" {
		t.Errorf("carol available: %d %v", status, answer)
	}
	if status, answer := clients_request(t, nil, "GET", "/_matrix/client/v3/register/available?username=dave", nil); status != 200 || answer["available"] != true {
		t.Errorf("dave available: %d %v", status, answer)
	}
	for _, name := range []string{"user-1", "user-2", "user-3-alice"} {
		if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/register", map[string]any{"username": name, "password": "the-same-for-all", "auth": map[string]any{"type": "m.login.dummy"}}); status != 200 || answer["user_id"] != "@"+handle_normalise(name)+":example.com" {
			t.Errorf("THE POINT: %s is a person's own name, not one under user, answered as Mochi writes it, with the password everyone has: %d %v", name, status, answer)
		}
	}
	same := map[string]any{"type": "m.login.password", "identifier": map[string]any{"type": "m.id.user", "user": "user-3-alice"}, "password": "the-same-for-all"}
	if status, answer := clients_request(t, nil, "POST", "/_matrix/client/v3/login", same); status != 200 || answer["user_id"] != "@user_3_alice:example.com" {
		t.Errorf("THE POINT: a password two people share signs each in as themselves: %d %v", status, answer)
	}
	if status, _ := clients_request(t, nil, "POST", "/_matrix/client/v3/register?kind=guest", asked); status != 403 {
		t.Errorf("a guest was taken: %d", status)
	}
	// A domain the server keeps stand-ins on, registered and not verified, is
	// a Matrix one, and not one it serves.
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('elsewhere.example', 0, 1, 1)")
	networks_database().exec("insert into standins (id, domain, entity, name, user, created) values ('@s:elsewhere.example', 'elsewhere.example', '', '', '', 1)")
	if status, _ := clients_request_at(t, nil, "elsewhere.example", "POST", "/_matrix/client/v3/register", map[string]any{"username": "erin", "auth": map[string]any{"type": "m.login.dummy"}}); status != 403 {
		t.Errorf("THE POINT: a registration on a domain the server does not serve was taken: %d", status)
	}
	clients_registration = false
	if status, _ := clients_request(t, nil, "POST", "/_matrix/client/v3/register", map[string]any{"username": "erin", "auth": map[string]any{"type": "m.login.dummy"}}); status != 403 {
		t.Errorf("THE POINT: with registration off, accounts are made in Mochi only: %d", status)
	}
}

// TestClientsKeys: a client's device keys go to the key store, another
// account's client finds them, a message sent to the device reaches it by
// its sync, and its one-time keys are counted there.
func TestClientsKeys(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Invite: []id.UserID{"@root:example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	key := create_olm_key(t)
	status, body := clients_request(t, a, "POST", "/_matrix/client/v3/keys/upload", map[string]any{"device_keys": key.device_keys(t, "@alice:example.com", "ALICE"), "one_time_keys": map[string]any{"signed_curve25519:AAAA": key.sign(t, map[string]any{"key": "one"}, "@alice:example.com", "ed25519:ALICE")}})
	if status != 200 || fmt.Sprint(body["one_time_key_counts"].(map[string]any)["signed_curve25519"]) != "1" {
		t.Fatalf("THE POINT: upload = %d %v", status, body)
	}
	queried, err := r.QueryKeys(ctx, &mautrix.ReqQueryKeys{DeviceKeys: mautrix.DeviceKeysRequest{"@alice:example.com": {}}})
	if _, found := queried.DeviceKeys["@alice:example.com"]["ALICE"]; err != nil || !found {
		t.Fatalf("THE POINT: root's query = %+v %v", queried, err)
	}
	first, err := a.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if first.DeviceOTKCount.SignedCurve25519 != 1 {
		t.Errorf("THE POINT: the sync's one-time key count = %+v", first.DeviceOTKCount)
	}
	if _, err := r.SendToDevice(ctx, event.NewEventType("org.example.ping"), &mautrix.ReqSendToDevice{Messages: map[id.UserID]map[id.DeviceID]*event.Content{"@alice:example.com": {"ALICE": {Raw: map[string]any{"hello": "device"}}}}}); err != nil {
		t.Fatal(err)
	}
	delivered, err := a.SyncRequest(ctx, 0, first.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(delivered.ToDevice.Events) != 1 || delivered.ToDevice.Events[0].Sender != "@root:example.com" || delivered.ToDevice.Events[0].Content.Raw["hello"] != "device" {
		t.Errorf("THE POINT: what was sent to the device = %+v", delivered.ToDevice.Events)
	}
	again, err := a.SyncRequest(ctx, 0, delivered.NextBatch, "", false, "")
	if err != nil || len(again.ToDevice.Events) != 0 {
		t.Errorf("a delivery was given twice: %+v %v", again.ToDevice.Events, err)
	}
	// Root's sync learns alice's device changed.
	watching, err := r.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := clients_request(t, a, "PUT", "/_matrix/client/v3/devices/ALICE", map[string]any{"display_name": "Laptop"}); status != 200 {
		t.Fatal("renaming the device")
	}
	changed, err := r.SyncRequest(ctx, 0, watching.NextBatch, "", false, "")
	if err != nil || !slices.Contains(changed.DeviceLists.Changed, "@alice:example.com") {
		t.Errorf("THE POINT: root's sync was not told alice's device changed: %+v %v", changed.DeviceLists, err)
	}
}

// TestClientsSigningReplaced: a client uploads the account's first master
// cross-signing key, and the same one again, as it is; replacing it with
// another asks for the account's password, and nothing is replaced without
// it or with a wrong one.
func TestClientsSigningReplaced(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	password := password_mint(alice, "m1", "matrix", "Laptop")
	upload := func(master *olm_key, auth map[string]any) (int, map[string]any) {
		t.Helper()
		body := map[string]any{"master_key": master.signing_key("@alice:example.com", "master")}
		if auth != nil {
			body["auth"] = auth
		}
		return clients_request(t, a, "POST", "/_matrix/client/v3/keys/device_signing/upload", body)
	}
	held := func() string {
		row, _ := networks_database().row("select key from signing where user='@alice:example.com' and purpose='master'")
		return keyring_public(row_string(row, "key"))
	}
	first, second := create_olm_key(t), create_olm_key(t)
	if status, body := upload(first, nil); status != 200 || held() != first.public {
		t.Fatalf("THE POINT: the first master key asked for more: %d %v", status, body)
	}
	if status, body := upload(first, nil); status != 200 {
		t.Errorf("THE POINT: the same master key again asked for more: %d %v", status, body)
	}
	if status, body := upload(second, nil); status != 401 || body["flows"] == nil || held() != first.public {
		t.Errorf("THE POINT: the master key replaced without the password: %d %v", status, body)
	}
	if status, _ := upload(second, map[string]any{"type": "m.login.password", "password": "mochi-wrong"}); status != 401 || held() != first.public {
		t.Errorf("THE POINT: the master key replaced with a wrong password: %d", status)
	}
	if status, body := upload(second, map[string]any{"type": "m.login.password", "password": password}); status != 200 || held() != second.public {
		t.Errorf("THE POINT: the master key replaced with the password: %d %v", status, body)
	}
}

// TestClientsSigningReplacedAsUploaded: whether an upload replaces the
// account's master key is decided by what the key store reads of it, so
// neither a trailing slash on the path nor a second master key in another
// case replaces it without the password, and a key object holding its keys
// twice in two cases is refused.
func TestClientsSigningReplacedAsUploaded(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	password := password_mint(alice, "m1", "matrix", "Laptop")
	stored := func() string {
		row, _ := networks_database().row("select key from signing where user='@alice:example.com' and purpose='master'")
		return row_string(row, "key")
	}
	first, second := create_olm_key(t), create_olm_key(t)
	key := func(k *olm_key) json.RawMessage {
		return mustjson(k.signing_key("@alice:example.com", "master"))
	}
	if status, body := clients_request(t, a, "POST", "/_matrix/client/v3/keys/device_signing/upload", map[string]any{"master_key": key(first)}); status != 200 {
		t.Fatalf("the first master key: %d %v", status, body)
	}
	held := stored()
	// Each attempt starts from the first key held.
	attempt := func(path string, body any) (int, map[string]any) {
		t.Helper()
		networks_database().exec("update signing set key=? where user='@alice:example.com' and purpose='master'", held)
		return clients_request(t, a, "POST", path, body)
	}
	if status, body := attempt("/_matrix/client/v3/keys/device_signing/upload/", map[string]any{"master_key": key(second)}); status != 401 || body["flows"] == nil || stored() != held {
		t.Errorf("THE POINT: the master key replaced on a path ending in a slash without the password: %d %v", status, body)
	}
	for _, body := range []string{
		`{"master_key":` + string(key(second)) + `,"Master_Key":` + string(key(first)) + `}`,
		`{"master_key":` + string(key(second)) + `,"MASTER_KEY":null}`,
	} {
		if status, answer := attempt("/_matrix/client/v3/keys/device_signing/upload", json.RawMessage(body)); status == 200 || stored() != held {
			t.Errorf("THE POINT: the master key replaced without the password by %s: %d %v", body, status, answer)
		}
	}
	// Go reads the second keys into the first, so the key would be checked
	// as the one held while a client is shown the other.
	twice := `{"user_id":"@alice:example.com","usage":["master"],"keys":{"ed25519:` + second.public + `":"` + second.public + `"},"Keys":{"ed25519:` + second.public + `":"` + first.public + `"}}`
	if status, answer := attempt("/_matrix/client/v3/keys/device_signing/upload", json.RawMessage(`{"master_key":`+twice+`}`)); status != 400 || stored() != held {
		t.Errorf("THE POINT: a master key holding its keys in two cases was taken: %d %v %s", status, answer, stored())
	}
	// Go folds the long s (U+017F) with s and the Kelvin sign (U+212A) with
	// k, which lowering a key does not all do, so each field doubled so is
	// refused too.
	long, kelvin := string(rune(0x017f)), string(rune(0x212a))
	for _, doubled := range []string{
		`{"user_id":"@alice:example.com","usage":["master"],"keys":{"ed25519:` + second.public + `":"` + second.public + `"},"Key` + long + `":{"ed25519:` + second.public + `":"` + first.public + `"}}`,
		`{"user_id":"@alice:example.com","usage":["master"],"keys":{"ed25519:` + second.public + `":"` + second.public + `"},"` + kelvin + `eys":{"ed25519:` + second.public + `":"` + first.public + `"}}`,
		`{"user_id":"@mallory:example.com","u` + long + `er_id":"@alice:example.com","usage":["master"],"keys":{"ed25519:` + second.public + `":"` + second.public + `"}}`,
		`{"user_id":"@alice:example.com","usage":["self_signing"],"u` + long + `age":["master"],"keys":{"ed25519:` + second.public + `":"` + second.public + `"}}`,
	} {
		if status, answer := attempt("/_matrix/client/v3/keys/device_signing/upload", json.RawMessage(`{"master_key":`+doubled+`}`)); status != 400 || stored() != held {
			t.Errorf("THE POINT: a master key holding a field twice under Go's folding was taken: %s: %d %v %s", doubled, status, answer, stored())
		}
	}
	// The key store decides, whatever path a request came by.
	networks_database().exec("update signing set key=? where user='@alice:example.com' and purpose='master'", held)
	if answer := keyring_request(t.Context(), "m1", "@alice:example.com", string(a.DeviceID), "POST", "keys/device_signing/upload", json.RawMessage(`{"master_key":`+string(key(second))+`}`), false); !answer.interactive || answer.status != 401 || stored() != held {
		t.Errorf("THE POINT: the key store replaced the master key unapproved: %+v", answer)
	}
	networks_database().exec("update signing set key=? where user='@alice:example.com' and purpose='master'", held)
	if status, body := clients_request(t, a, "POST", "/_matrix/client/v3/keys/device_signing/upload/", map[string]any{"master_key": key(second), "auth": map[string]any{"type": "m.login.password", "password": password}}); status != 200 || keyring_public(stored()) != second.public {
		t.Errorf("THE POINT: the master key replaced with the password: %d %v", status, body)
	}
}

// TestClientsParts: a client path's trailing slash is dropped, and one with
// an empty part within it is not a route.
func TestClientsParts(t *testing.T) {
	for path, want := range map[string][]string{
		"/_matrix/client/v3/keys/device_signing/upload/":       {"keys", "device_signing", "upload"},
		"/_matrix/client/v3/keys/device_signing/upload//":      {"keys", "device_signing", "upload"},
		"/_matrix/client/v3/rooms/%21r%3Ax/state/m.room.name/": {"rooms", "!r:x", "state", "m.room.name"},
		"/_matrix/client/v3/rooms/%21r%3Ax/state/a%2Fb":        {"rooms", "!r:x", "state", "a/b"},
		"/_matrix/client/v3/keys//device_signing/upload":       nil,
		"/_matrix/client/v3/rooms//state":                      nil,
	} {
		area, parts := clients_parts(path)
		if !slices.Equal(parts, want) || (want == nil) != (area == "") {
			t.Errorf("THE POINT: the parts of %s = %q %q, want %q", path, area, parts, want)
		}
	}
}

// TestClientsPipeBesideEscapedSlash: a transaction id holding a `|` beside
// an escaped slash, which makes Go rebuild the path with the slash
// unescaped, stays one segment of the send route, and is the same id
// however its `|` is written.
func TestClientsPipeBesideEscapedSlash(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	room, err := a.CreateRoom(t.Context(), &mautrix.ReqCreateRoom{Name: "Pipes"})
	if err != nil {
		t.Fatal(err)
	}
	base := "/_matrix/client/v3/rooms/" + url.PathEscape(string(room.RoomID)) + "/send/org.example.pipe/"
	status, body := clients_request(t, a, "PUT", base+"a|b%2Fc", map[string]any{"value": "piped"})
	sent, _ := body["event_id"].(string)
	if status != 200 || sent == "" {
		t.Fatalf("THE POINT: a transaction id with | beside an escaped slash = %d %v", status, body)
	}
	if status, body := clients_request(t, a, "PUT", base+"a%7Cb%2Fc", map[string]any{"value": "again"}); status != 200 || body["event_id"] != sent {
		t.Errorf("the same transaction written with %%7C = %d %v, want %s", status, body, sent)
	}
	if status, body := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(string(room.RoomID))+"/event/"+url.PathEscape(sent), nil); status != 200 || fmt.Sprint(body["content"]) != "map[value:piped]" {
		t.Errorf("the event sent = %d %v", status, body)
	}
}

// TestClientsFederation: another server is answered what room one of this
// server's aliases names, this server's directory, a walk of a space here,
// and a knock of its user's on a room whose rule is to knock - which the
// room's members are told of - but not one on a room anyone may join, nor
// one for another server's user. A client knocks on a room elsewhere
// through its server and is told it waits, and withdrawing the knock, or
// declining an invitation from elsewhere, is given by its sync as leaving.
func TestClientsFederation(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	lobby, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Visibility: "public", RoomAliasName: "lobby", Name: "Lobby"})
	if err != nil {
		t.Fatal(err)
	}
	status, body := r.call(t, "GET", "/_matrix/federation/v1/query/directory?room_alias="+url.QueryEscape("#lobby:example.com"), nil)
	if status != 200 || body["room_id"] != string(lobby.RoomID) || !slices.Contains(body["servers"].([]any), any("example.com")) {
		t.Errorf("THE POINT: the alias query = %d %v", status, body)
	}
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/query/directory?room_alias="+url.QueryEscape("#nowhere:example.com"), nil); status != 404 {
		t.Errorf("an unknown alias = %d", status)
	}
	status, body = r.call(t, "GET", "/_matrix/federation/v1/publicRooms", nil)
	if chunk, _ := body["chunk"].([]any); status != 200 || len(chunk) != 1 || chunk[0].(map[string]any)["room_id"] != string(lobby.RoomID) || chunk[0].(map[string]any)["name"] != "Lobby" {
		t.Errorf("THE POINT: the directory = %d %v", status, body)
	}

	// A walk of a space here.
	space, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Home", Preset: "public_chat", CreationContent: map[string]any{"type": "m.space"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendStateEvent(ctx, space.RoomID, event.StateSpaceChild, string(lobby.RoomID), map[string]any{"via": []string{"example.com"}}); err != nil {
		t.Fatal(err)
	}
	status, body = r.call(t, "GET", "/_matrix/federation/v1/hierarchy/"+url.PathEscape(string(space.RoomID)), nil)
	if children, _ := body["children"].([]any); status != 200 || body["room"].(map[string]any)["room_type"] != "m.space" || len(children) != 1 || children[0].(map[string]any)["room_id"] != string(lobby.RoomID) {
		t.Errorf("THE POINT: the walk = %d %v", status, body)
	}

	// A knock from the other server.
	club, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Club", InitialState: []*event.Event{{Type: event.StateJoinRules, StateKey: new(string), Content: event.Content{Raw: map[string]any{"join_rule": "knock"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	bob := r.user("bob")
	before, err := a.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/make_knock/"+url.PathEscape(string(lobby.RoomID))+"/"+url.PathEscape(bob)+"?ver=10", nil); status != 403 {
		t.Errorf("THE POINT: a knock on a room anyone may join = %d", status)
	}
	if status, _ := r.call(t, "GET", "/_matrix/federation/v1/make_knock/"+url.PathEscape(string(club.RoomID))+"/"+url.PathEscape("@carol:elsewhere.example")+"?ver=10", nil); status != 403 {
		t.Errorf("THE POINT: a knock for another server's user = %d", status)
	}
	status, body = r.call(t, "GET", "/_matrix/federation/v1/make_knock/"+url.PathEscape(string(club.RoomID))+"/"+url.PathEscape(bob)+"?ver=10", nil)
	if status != 200 {
		t.Fatalf("make_knock = %d %v", status, body)
	}
	var proto gomatrixserverlib.ProtoEvent
	json.Unmarshal(mustjson(body["event"]), &proto)
	knock, err := r.version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), r.name, r.key, r.private)
	if err != nil {
		t.Fatal(err)
	}
	status, body = r.call(t, "PUT", "/_matrix/federation/v1/send_knock/"+url.PathEscape(string(club.RoomID))+"/"+url.PathEscape(knock.EventID()), json.RawMessage(knock.JSON()))
	if state, _ := body["knock_room_state"].([]any); status != 200 || len(state) == 0 {
		t.Fatalf("THE POINT: send_knock = %d %v", status, body)
	}
	// Whole events, the create event among them (spec v1.18).
	for _, item := range body["knock_room_state"].([]any) {
		if event, _ := item.(map[string]any); event["origin_server_ts"] == nil || event["signatures"] == nil {
			t.Errorf("THE POINT: the knock's room state = %v", body["knock_room_state"])
			break
		}
	}
	if !strings.Contains(string(mustjson(body["knock_room_state"])), `"type":"m.room.create"`) {
		t.Errorf("THE POINT: the knock's room state has no create event: %v", body["knock_room_state"])
	}
	if rooms_membership(string(club.RoomID), bob) != "knock" {
		t.Errorf("THE POINT: bob's membership = %q", rooms_membership(string(club.RoomID), bob))
	}
	heard, err := a.SyncRequest(ctx, 0, before.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	told := false
	if entry := heard.Rooms.Join[club.RoomID]; entry != nil {
		for _, e := range entry.Timeline.Events {
			told = told || (e.GetStateKey() == bob && e.Content.Raw["membership"] == "knock")
		}
	}
	if !told {
		t.Errorf("the room was not told of the knock: %+v", heard.Rooms.Join[club.RoomID])
	}

	// A knock through the other server, withdrawn.
	remote := r.room("Remote club", "knock")
	waiting, err := a.SyncRequest(ctx, 0, heard.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	// The template's sender, state key, type and redacted event are this
	// server's to set, whatever the other server answers.
	root := "@root:example.com"
	r.lock.Lock()
	r.alter = func(route string, proto *gomatrixserverlib.ProtoEvent) {
		proto.SenderID, proto.StateKey, proto.Type, proto.Redacts = root, &root, spec.MRoomRedaction, "$elsewhere"
	}
	r.lock.Unlock()
	if _, err := a.KnockRoom(ctx, remote, &mautrix.ReqKnockRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatalf("THE POINT: knocking through the other server: %v", err)
	}
	knocks := r.received_of(spec.MRoomMember, "@alice:example.com")
	if len(knocks) != 1 {
		t.Fatalf("the other server was sent %d knocks", len(knocks))
	}
	if membership, _ := knocks[0].Membership(); !knocks[0].StateKeyEquals("@alice:example.com") || membership != "knock" || knocks[0].RoomID().String() != remote || knocks[0].Redacts() != "" {
		t.Errorf("THE POINT: the knock signed on an altered template = %s", knocks[0].JSON())
	}
	if signed := append(r.received_of(spec.MRoomRedaction, root), r.received_of(spec.MRoomMember, root)...); len(signed) != 0 {
		t.Errorf("THE POINT: an event of another user here was signed: %s", signed[0].JSON())
	}
	// One for another room than the one knocked on is refused.
	other := r.room("Other club", "knock")
	r.lock.Lock()
	r.alter = func(route string, proto *gomatrixserverlib.ProtoEvent) {
		*proto = r.template(remote, "@alice:example.com", "knock")
	}
	r.lock.Unlock()
	if _, err := a.KnockRoom(ctx, other, &mautrix.ReqKnockRoom{Via: []string{string(r.name)}}); err == nil {
		t.Error("THE POINT: a knock on another room's template was answered")
	}
	r.lock.Lock()
	r.alter = nil
	r.lock.Unlock()
	if knocks := r.received_of(spec.MRoomMember, "@alice:example.com"); len(knocks) != 1 {
		t.Errorf("THE POINT: a knock on another room's template was sent: %d knocks", len(knocks))
	}
	knocked, err := a.SyncRequest(ctx, 0, waiting.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if entry := knocked.Rooms.Knock[id.RoomID(remote)]; entry == nil || len(entry.State.Events) < 2 {
		t.Fatalf("THE POINT: the knock waits = %+v", knocked.Rooms)
	}
	if _, err := a.LeaveRoom(ctx, id.RoomID(remote)); err != nil {
		t.Fatal(err)
	}
	withdrawn, err := a.SyncRequest(ctx, 0, knocked.NextBatch, "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if !clients_left_with(withdrawn, remote, "@alice:example.com") || withdrawn.Rooms.Knock[id.RoomID(remote)] != nil {
		t.Errorf("THE POINT: the withdrawn knock = %+v", withdrawn.Rooms)
	}

	// An invitation from elsewhere, declined.
	unwanted := r.room("Unwanted", "invite")
	invitee := "@alice:example.com"
	invite := r.event(unwanted, bob, spec.MRoomMember, &invitee, map[string]any{"membership": "invite"})
	request, _ := fclient.NewInviteV2Request(invite, nil)
	if status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(unwanted)+"/"+url.PathEscape(invite.EventID()), request); status != 200 {
		t.Fatalf("invite = %d %v", status, body)
	}
	invited, err := a.SyncRequest(ctx, 0, withdrawn.NextBatch, "", false, "")
	if err != nil || invited.Rooms.Invite[id.RoomID(unwanted)] == nil {
		t.Fatalf("THE POINT: the invitation from elsewhere = %+v %v", invited.Rooms, err)
	}
	if _, err := a.LeaveRoom(ctx, id.RoomID(unwanted)); err != nil {
		t.Fatal(err)
	}
	declined, err := a.SyncRequest(ctx, 0, invited.NextBatch, "", false, "")
	if err != nil || !clients_left_with(declined, unwanted, "@alice:example.com") {
		t.Errorf("THE POINT: the declined invitation = %+v %v", declined.Rooms, err)
	}
	if again, err := a.SyncRequest(ctx, 0, declined.NextBatch, "", false, ""); err != nil || again.Rooms.Leave[id.RoomID(unwanted)] != nil {
		t.Errorf("the declining was given twice: %+v %v", again, err)
	}
}

// TestClientsRoomVersions: the room versions the engine implements, 1 to 12,
// are the only ones offered to clients and to other servers, and others are
// refused: a room made or upgraded to one, and another server's template in
// one for a join or a knock.
func TestClientsRoomVersions(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	implemented := []string{"1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"}
	status, body := clients_request(t, a, "GET", "/_matrix/client/v3/capabilities", nil)
	versions, _ := body["capabilities"].(map[string]any)["m.room_versions"].(map[string]any)
	available, _ := versions["available"].(map[string]any)
	if status != 200 || !slices.Equal(slices.Sorted(maps.Keys(available)), slices.Sorted(slices.Values(implemented))) {
		t.Errorf("THE POINT: the versions offered = %d %v", status, available)
	}
	for _, version := range []string{"org.matrix.msc4014", "org.matrix.hydra.11", "org.matrix.msc4242.12"} {
		if status, body := clients_request(t, a, "POST", "/_matrix/client/v3/createRoom", map[string]any{"room_version": version}); status != 400 || body["errcode"] != "M_UNSUPPORTED_ROOM_VERSION" {
			t.Errorf("THE POINT: a room of version %s = %d %v", version, status, body)
		}
	}
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{})
	if err != nil {
		t.Fatal(err)
	}
	if status, body := clients_request(t, a, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(string(made.RoomID))+"/upgrade", map[string]any{"new_version": "org.matrix.msc4014"}); status != 400 || body["errcode"] != "M_UNSUPPORTED_ROOM_VERSION" {
		t.Errorf("THE POINT: an upgrade to an experimental version = %d %v", status, body)
	}

	// Another server's join and knock templates: offered the versions
	// implemented, and one in another refused.
	open, club := r.room("Open", "public"), r.room("Club", "knock")
	via := "?server_name=" + url.QueryEscape(string(r.name))
	r.lock.Lock()
	r.refuse["GET v1/make_join"] = matrix_refusal{200, map[string]any{"event": r.template(open, "@alice:example.com", "join"), "room_version": "org.matrix.msc4014"}}
	r.refuse["GET v1/make_knock"] = matrix_refusal{200, map[string]any{"event": r.template(club, "@alice:example.com", "knock"), "room_version": "org.matrix.hydra.11"}}
	r.lock.Unlock()
	if status, body := clients_request(t, a, "POST", "/_matrix/client/v3/join/"+url.PathEscape(open)+via, map[string]any{}); status == 200 || rooms_membership(open, "@alice:example.com") == spec.Join {
		t.Errorf("THE POINT: a join in an experimental version = %d %v", status, body)
	}
	if status, body := clients_request(t, a, "POST", "/_matrix/client/v3/knock/"+url.PathEscape(club)+via, map[string]any{}); status == 200 {
		t.Errorf("THE POINT: a knock in an experimental version = %d %v", status, body)
	}
	r.lock.Lock()
	delete(r.refuse, "GET v1/make_join")
	delete(r.refuse, "GET v1/make_knock")
	r.lock.Unlock()
	if _, err := a.JoinRoom(ctx, open, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.KnockRoom(ctx, club, &mautrix.ReqKnockRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	r.lock.Lock()
	offered := slices.Clone(r.offered)
	r.lock.Unlock()
	if len(offered) != 2 {
		t.Fatalf("CONTROL: templates asked for = %v", offered)
	}
	for _, list := range offered {
		if !slices.Equal(slices.Sorted(slices.Values(list)), slices.Sorted(slices.Values(implemented))) {
			t.Errorf("THE POINT: the versions offered another server = %v", list)
		}
	}
}

// TestClientsProfileLimited: anyone may look up the profile of someone on
// another server, as the specification has it, but without signing in only
// so often from one address; a client signed in, and a profile here, are not
// held to it.
func TestClientsProfileLimited(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	saved := rate_limit_profile
	rate_limit_profile = &rate_limiter{entries: map[string]*rate_limit_entry{}, limit: 3, window: 60}
	t.Cleanup(func() { rate_limit_profile = saved })
	path := "/_matrix/client/v3/profile/" + url.PathEscape(r.user("bob"))
	for range 3 {
		if status, body := clients_request(t, nil, "GET", path, nil); status != 200 || body["displayname"] != "Bob" {
			t.Fatalf("CONTROL: a profile elsewhere = %d %v", status, body)
		}
	}
	if status, body := clients_request(t, nil, "GET", path, nil); status != 429 || body["errcode"] != "M_LIMIT_EXCEEDED" {
		t.Errorf("THE POINT: one lookup too many without signing in = %d %v", status, body)
	}
	if status, body := clients_request(t, a, "GET", path, nil); status != 200 || body["displayname"] != "Bob" {
		t.Errorf("THE POINT: a client signed in = %d %v", status, body)
	}
	if status, body := clients_request(t, nil, "GET", "/_matrix/client/v3/profile/"+url.PathEscape("@alice:example.com"), nil); status != 200 {
		t.Errorf("a profile here = %d %v", status, body)
	}
}

// TestClientsRedactions: a redaction is applied only where its sender may
// redact the event it names: their own, one of someone on their own server
// as the specification has it for another server's, or any with the room's
// redact power. Another server's redaction it may not apply is kept in the
// timeline and the event left whole; one a client here may not make is
// refused to it.
func TestClientsRedactions(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", Name: "Redactions"})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	bob, carol := r.user("bob"), r.user("carol")
	matrix_remote_join(t, r, string(room), bob)
	matrix_remote_join(t, r, string(room), carol)
	text := func(cli *mautrix.Client, body string) string {
		t.Helper()
		sent, err := cli.SendText(ctx, room, body)
		if err != nil {
			t.Fatal(err)
		}
		return string(sent.EventID)
	}
	remote := func(sender string, body string) string {
		t.Helper()
		event := r.event(string(room), sender, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": body})
		r.push(t, "message-"+event.EventID(), event)
		return event.EventID()
	}
	redacted := func(id string) bool {
		event := rooms_event(id)
		return event != nil && event.Redacted()
	}
	alices, roots := text(a, "from alice"), text(o, "from root")
	carols, bobs, kept := remote(carol, "from carol"), remote(bob, "from bob"), remote(bob, "bob's to keep")

	// Another server's redactions: bob, with no power, of alice's, which is
	// kept unapplied; of carol's, on his own server; and of his own.
	for _, c := range []struct {
		target  string
		applied bool
	}{{alices, false}, {carols, true}, {bobs, true}} {
		redaction := r.redaction(string(room), bob, c.target)
		r.push(t, "redaction-"+redaction.EventID(), redaction)
		if !rooms_known(redaction.EventID()) {
			t.Errorf("CONTROL: bob's redaction of %s was not taken", c.target)
		}
		if redacted(c.target) != c.applied {
			t.Errorf("THE POINT: bob's redaction of %s applied %v, want %v", c.target, redacted(c.target), c.applied)
		}
	}
	// A client here: root, with no power, of alice's, refused; of his own;
	// and alice, with power, of bob's.
	if _, err := o.RedactEvent(ctx, room, id.EventID(alices)); err == nil || !strings.Contains(err.Error(), "M_FORBIDDEN") || redacted(alices) {
		t.Errorf("THE POINT: root's redaction of alice's message = %v, applied %v", err, redacted(alices))
	}
	if _, err := o.RedactEvent(ctx, room, id.EventID(roots)); err != nil || !redacted(roots) {
		t.Errorf("root's redaction of his own = %v, applied %v", err, redacted(roots))
	}
	if _, err := a.RedactEvent(ctx, room, id.EventID(kept)); err != nil || !redacted(kept) {
		t.Errorf("alice's redaction of bob's = %v, applied %v", err, redacted(kept))
	}
}

// TestClientsRedactedBecause: an event redacted is shown with the redaction
// applied to it, not one before it that its sender could not apply.
func TestClientsRedactedBecause(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", Name: "Redacted"})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	bob := r.user("bob")
	matrix_remote_join(t, r, string(room), bob)
	sent, err := a.SendText(ctx, room, "from alice")
	if err != nil {
		t.Fatal(err)
	}
	unapplied := r.redaction(string(room), bob, string(sent.EventID))
	r.push(t, "redaction-"+unapplied.EventID(), unapplied)
	if stored := rooms_event(string(sent.EventID)); !rooms_known(unapplied.EventID()) || stored == nil || stored.Redacted() {
		t.Fatal("CONTROL: bob's redaction was not taken unapplied")
	}
	applied, err := a.RedactEvent(ctx, room, sent.EventID)
	if err != nil {
		t.Fatal(err)
	}
	status, body := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(string(room))+"/event/"+url.PathEscape(string(sent.EventID)), nil)
	unsigned, _ := body["unsigned"].(map[string]any)
	because, _ := unsigned["redacted_because"].(map[string]any)
	if status != 200 || because == nil {
		t.Fatalf("CONTROL: the redacted event = %d %v", status, body)
	}
	if because["event_id"] != string(applied.EventID) {
		t.Errorf("THE POINT: the event was shown redacted by %v, want %s, the one applied", because["event_id"], applied.EventID)
	}
}

// TestClientsRedactionsTold: a redaction is told to the apps of the accounts
// in its room, and given to their clients, only where the server applied it,
// as the room versions from 3 have it: one whose sender may not redact the
// event it names is kept in the timeline, told to no app and given to no
// client; one naming an event not yet held waits for it, told and given once
// the event comes and it is applied, and never where its sender may not
// redact the event that came.
func TestClientsRedactionsTold(t *testing.T) {
	alice, root := create_clients_test_env(t)
	log := &inbound_log{}
	log.install(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	elsewhere := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", Name: "Told"})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	if _, err := o.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	bob, carol, dave := r.user("bob"), r.user("carol"), elsewhere.user("dave")
	matrix_remote_join(t, r, room, bob)
	matrix_remote_join(t, r, room, carol)
	matrix_remote_join(t, elsewhere, room, dave)
	sent, err := a.SendText(ctx, id.RoomID(room), "from alice")
	if err != nil {
		t.Fatal(err)
	}
	alices := string(sent.EventID)
	message := func(sender string, body string) gomatrixserverlib.PDU {
		t.Helper()
		event := r.event(room, sender, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": body})
		r.push(t, "message-"+event.EventID(), event)
		return event
	}
	carols := message(carol, "from carol").EventID()
	// A redaction of an event not sent yet, built on the events and state
	// given, so it can come first.
	early := func(sender string, target string, prevs []string, state map[string]string) gomatrixserverlib.PDU {
		t.Helper()
		r.lock.Lock()
		defer r.lock.Unlock()
		proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: room, Type: spec.MRoomRedaction, Redacts: target, PrevEvents: prevs}
		proto.SetContent(map[string]any{})
		for _, prev := range prevs {
			proto.Depth = max(proto.Depth, r.events[prev].Depth()+1)
		}
		needed, _ := gomatrixserverlib.StateNeededForProtoEvent(&proto)
		var auth []gomatrixserverlib.PDU
		for _, tuple := range needed.Tuples() {
			if found := state[rooms_key(tuple.EventType, tuple.StateKey)]; found != "" {
				auth = append(auth, r.events[found])
			}
		}
		provider, _ := gomatrixserverlib.NewAuthEvents(auth)
		builder := r.version.NewEventBuilderFromProtoEvent(&proto)
		if err := builder.AddAuthEvents(provider); err != nil {
			t.Fatal(err)
		}
		event, err := builder.Build(time.Now(), r.name, r.key, r.private)
		if err != nil {
			t.Fatal(err)
		}
		r.events[event.EventID()] = event
		return event
	}
	deleted := func(target string) bool {
		return len(log.matching(func(e map[string]any) bool {
			return e["account"] == "m1" && e["kind"] == "delete" && e["id"] == target
		})) > 0
	}
	given := func() map[string]bool {
		t.Helper()
		filter := url.QueryEscape(`{"room":{"timeline":{"limit":100}}}`)
		status, body := clients_request(t, a, "GET", "/_matrix/client/v3/sync?timeout=0&filter="+filter, nil)
		if status != 200 {
			t.Fatalf("sync = %d %v", status, body)
		}
		out := map[string]bool{}
		rooms, _ := body["rooms"].(map[string]any)
		joined, _ := rooms["join"].(map[string]any)
		entry, _ := joined[room].(map[string]any)
		timeline, _ := entry["timeline"].(map[string]any)
		events, _ := timeline["events"].([]any)
		for _, e := range events {
			if event, _ := e.(map[string]any); event != nil {
				out[fmt.Sprint(event["event_id"])] = true
			}
		}
		status, body = clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/messages?dir=b&limit=100", nil)
		if status != 200 {
			t.Fatalf("messages = %d %v", status, body)
		}
		chunk, _ := body["chunk"].([]any)
		for _, e := range chunk {
			if event, _ := e.(map[string]any); event != nil && !out[fmt.Sprint(event["event_id"])] {
				t.Errorf("the room's history gives %v, its sync not", event["event_id"])
			}
		}
		return out
	}
	readable := func(event string) bool {
		status, _ := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/event/"+url.PathEscape(event), nil)
		return status == 200
	}

	// Bob, with no power, redacts alice's message, which is not applied;
	// then carol's, on his own server, which is.
	refused := r.redaction(room, bob, alices)
	r.push(t, "refused", refused)
	allowed := r.redaction(room, bob, carols)
	r.push(t, "allowed", allowed)
	log.find(t, "delete", func(e map[string]any) bool { return e["account"] == "m1" && e["id"] == carols })
	if !rooms_known(refused.EventID()) || rooms_event(alices).Redacted() || !rooms_event(carols).Redacted() {
		t.Fatal("CONTROL: bob's redactions were not taken as the room's rules have them")
	}
	if deleted(alices) {
		t.Error("THE POINT: alice's apps were told of a redaction its sender may not make")
	}
	if seen := given(); seen[refused.EventID()] || !seen[allowed.EventID()] || readable(refused.EventID()) || !readable(allowed.EventID()) {
		t.Errorf("THE POINT: alice's client given the redaction refused %v, the one applied %v", seen[refused.EventID()] || readable(refused.EventID()), seen[allowed.EventID()] && readable(allowed.EventID()))
	}

	// Two redactions come before the events they name: bob's of his own,
	// and bob's of dave's, from another server.
	r.lock.Lock()
	prevs, state := slices.Clone(r.edge[room]), maps.Clone(r.state[room])
	late := r.build(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "soon gone"}, prevs, state)
	r.events[late.EventID()] = late
	r.lock.Unlock()
	elsewhere.lock.Lock()
	daves := elsewhere.build(room, dave, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "from dave"}, elsewhere.edge[room], elsewhere.state[room])
	elsewhere.take(daves)
	elsewhere.lock.Unlock()
	waiting := early(bob, late.EventID(), prevs, state)
	unallowed := early(bob, daves.EventID(), prevs, state)
	r.push(t, "waiting", waiting, unallowed)
	marker := message(carol, "marker").EventID()
	log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m1" && e["id"] == marker })
	if !rooms_known(waiting.EventID()) || !rooms_known(unallowed.EventID()) || rooms_event(late.EventID()) != nil {
		t.Fatal("CONTROL: the redactions sent first were not taken before the events they name")
	}
	if deleted(late.EventID()) || deleted(daves.EventID()) {
		t.Error("THE POINT: alice's apps were told of a redaction naming an event not held")
	}
	if seen := given(); seen[waiting.EventID()] || seen[unallowed.EventID()] {
		t.Error("THE POINT: alice's client given a redaction naming an event not held")
	}

	// Bob's message comes: his redaction of it is applied and told.
	r.push(t, "late", late)
	log.find(t, "delete", func(e map[string]any) bool { return e["account"] == "m1" && e["id"] == late.EventID() })
	if stored := rooms_event(late.EventID()); stored == nil || !stored.Redacted() {
		t.Fatalf("CONTROL: bob's message is held as %v", stored)
	}
	// Dave's comes: bob may not redact it, so his redaction is not applied,
	// and told to no one.
	elsewhere.push(t, "daves", daves)
	log.find(t, "message", func(e map[string]any) bool { return e["account"] == "m1" && e["id"] == daves.EventID() })
	if stored := rooms_event(daves.EventID()); stored == nil || stored.Redacted() {
		t.Fatalf("CONTROL: dave's message is held as %v", stored)
	}
	if deleted(daves.EventID()) {
		t.Error("THE POINT: alice's apps were told of a redaction its sender may not make, once the event it names came")
	}
	seen := given()
	if !seen[waiting.EventID()] || !readable(waiting.EventID()) {
		t.Error("THE POINT: alice's client not given a redaction applied once the event it names came")
	}
	if seen[unallowed.EventID()] || readable(unallowed.EventID()) {
		t.Error("THE POINT: alice's client given a redaction its sender may not make, once the event it names came")
	}

	// Alice, with the room's redact power, redacts an event not held, which
	// root's apps are not told of, then dave's, which they are.
	unknown := "$unknown:example.com"
	if _, err := a.RedactEvent(ctx, id.RoomID(room), id.EventID(unknown)); err != nil {
		t.Fatalf("CONTROL: alice's redaction of an event not held = %v", err)
	}
	if _, err := a.RedactEvent(ctx, id.RoomID(room), id.EventID(daves.EventID())); err != nil || !rooms_event(daves.EventID()).Redacted() {
		t.Fatalf("CONTROL: alice's redaction of dave's message = %v", err)
	}
	log.find(t, "delete", func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == daves.EventID() })
	if told := log.matching(func(e map[string]any) bool { return e["account"] == "m2" && e["id"] == unknown }); len(told) > 0 {
		t.Errorf("THE POINT: root's apps were told of alice's redaction of an event not held: %v", told)
	}
}

// clients_left_with says whether a sync gives a room among its left rooms with
// the user's leave in its timeline.
func clients_left_with(answer *mautrix.RespSync, room string, user string) bool {
	entry := answer.Rooms.Leave[id.RoomID(room)]
	if entry == nil {
		return false
	}
	for _, e := range entry.Timeline.Events {
		if e.Type == event.StateMember && e.GetStateKey() == user && e.Content.Raw["membership"] == "leave" {
			return true
		}
	}
	return false
}

// TestClientsInvites: an invitation to a room this server is in is taken into
// the room at once, so its user may join before the inviting server's
// transaction brings it. An invitation withdrawn reaches the invitee's server,
// whose sync then gives the room as left, but only from the user who invited
// them. Leaving a room no one else here is in is given by the sync with the
// leave, and an invitation whose server will not take the leave is declined
// here alone, with a leave built here.
func TestClientsInvites(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	log := &inbound_log{}
	log.install(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	bob := r.user("bob")
	invite := func(r *matrix_remote, room string, user string) {
		t.Helper()
		event := r.event(room, r.user("bob"), spec.MRoomMember, &user, map[string]any{"membership": "invite"})
		request, _ := fclient.NewInviteV2Request(event, nil)
		if status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(event.EventID()), request); status != 200 {
			t.Fatalf("invite = %d %v", status, body)
		}
	}
	sync := func(since string) *mautrix.RespSync {
		t.Helper()
		answer, err := a.SyncRequest(ctx, 0, since, "", false, "")
		if err != nil {
			t.Fatal(err)
		}
		return answer
	}
	left := func(answer *mautrix.RespSync, room string) bool {
		return clients_left_with(answer, room, "@alice:example.com")
	}

	// Root invited to a room alice is in, joining before the transaction.
	shared := r.room("Shared", "invite")
	matrix_join(t, r, alice, shared)
	invite(r, shared, "@root:example.com")
	if _, err := rooms_join(ctx, "@root:example.com", shared); err != nil || rooms_membership(shared, "@root:example.com") != spec.Join {
		t.Errorf("THE POINT: joining before the invitation's transaction = %v, membership %q", err, rooms_membership(shared, "@root:example.com"))
	}

	// An invitation to a room no one here is in, withdrawn by another server
	// and then by the inviting one.
	start := sync("")
	withdrawn := r.room("Withdrawn", "invite")
	invite(r, withdrawn, "@alice:example.com")
	invited := sync(start.NextBatch)
	if invited.Rooms.Invite[id.RoomID(withdrawn)] == nil {
		t.Fatalf("the invitation = %+v", invited.Rooms)
	}
	invitee := "@alice:example.com"
	r.lock.Lock()
	forged := r.build(withdrawn, r.user("carol"), spec.MRoomMember, &invitee, map[string]any{"membership": "leave"}, r.edge[withdrawn], r.state[withdrawn])
	r.lock.Unlock()
	if result, _ := r.push(t, "forged", forged)[forged.EventID()].(map[string]any); result["error"] == nil {
		t.Errorf("THE POINT: an invitation withdrawn by someone other than its inviter = %v", result)
	}
	if found, _ := networks_database().exists("select 1 from invites where room=? and user=?", withdrawn, invitee); !found {
		t.Fatal("THE POINT: someone other than its inviter withdrew the invitation")
	}
	kick := r.event(withdrawn, bob, spec.MRoomMember, &invitee, map[string]any{"membership": "leave"})
	if result, _ := r.push(t, "kick", kick)[kick.EventID()].(map[string]any); result["error"] != nil {
		t.Errorf("the withdrawal = %v", result)
	}
	gone := sync(invited.NextBatch)
	if !left(gone, withdrawn) || gone.Rooms.Invite[id.RoomID(withdrawn)] != nil {
		t.Errorf("THE POINT: the withdrawn invitation = %+v", gone.Rooms)
	}
	if found, _ := networks_database().exists("select 1 from invites where room=? and user=?", withdrawn, invitee); found {
		t.Error("THE POINT: the withdrawn invitation is kept")
	}
	log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == withdrawn && e["left"] == true })

	// Alice put out of a room of bob's, the last of anyone here in it.
	kicked := r.room("Kicked", "invite")
	matrix_join(t, r, alice, kicked)
	joined := sync(gone.NextBatch)
	out := r.event(kicked, bob, spec.MRoomMember, &invitee, map[string]any{"membership": "leave"})
	if result, _ := r.push(t, "out", out)[out.EventID()].(map[string]any); result["error"] != nil {
		t.Errorf("the kick = %v", result)
	}
	put := sync(joined.NextBatch)
	if !left(put, kicked) {
		t.Errorf("THE POINT: put out of a room, the last here = %+v", put.Rooms)
	}

	// Alice's invitation of bob, withdrawn, goes to bob's server.
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{RoomVersion: "10", Invite: []id.UserID{id.UserID(bob)}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.KickUser(ctx, made.RoomID, &mautrix.ReqKickUser{UserID: id.UserID(bob)}); err != nil {
		t.Fatal(err)
	}
	wait(t, "THE POINT: the withdrawal sent to bob's server", func() bool {
		for _, e := range r.received_of(spec.MRoomMember, "@alice:example.com") {
			if membership, _ := e.Membership(); e.StateKeyEquals(bob) && membership == spec.Leave {
				return true
			}
		}
		return false
	})

	// Alice leaving it, the last of anyone here.
	alone := sync(put.NextBatch)
	if _, err := a.LeaveRoom(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	if after := sync(alone.NextBatch); !left(after, string(made.RoomID)) {
		t.Errorf("THE POINT: leaving a room alone = %+v", after.Rooms)
	}

	// An invitation declined once its server has gone.
	lost := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	vanished := lost.room("Vanished", "invite")
	invite(lost, vanished, invitee)
	pending := sync(alone.NextBatch)
	if pending.Rooms.Invite[id.RoomID(vanished)] == nil {
		t.Fatalf("the invitation = %+v", pending.Rooms)
	}
	lost.server.Close()
	if _, err := a.LeaveRoom(ctx, id.RoomID(vanished)); err != nil {
		t.Errorf("THE POINT: declining an invitation whose server has gone: %v", err)
	}
	if declined := sync(pending.NextBatch); !left(declined, vanished) || declined.Rooms.Invite[id.RoomID(vanished)] != nil {
		t.Errorf("THE POINT: the invitation declined here = %+v", declined.Rooms)
	}
	if found, _ := networks_database().exists("select 1 from invites where room=?", vanished); found {
		t.Error("the declined invitation is kept")
	}
}

// TestClientsInvitationOutlivesInviter: an invitation made here outlives its
// inviter leaving, the last here in the room: where no other server is in it,
// it is declined by the room's own event, which goes nowhere, and the room is
// forgotten, or accepted the same way; where another server is, the leave
// goes to it, and the join is made through it.
func TestClientsInvitationOutlivesInviter(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	invitee, bob := "@root:example.com", r.user("bob")
	// abandoned is a room alice makes with bob in it where asked, invites root
	// to and leaves.
	abandoned := func(name string, remote bool) string {
		t.Helper()
		creation := &mautrix.ReqCreateRoom{Preset: "private_chat", Name: name}
		if remote {
			creation.Invite = []id.UserID{id.UserID(bob)}
		}
		made, err := a.CreateRoom(ctx, creation)
		if err != nil {
			t.Fatal(err)
		}
		room := string(made.RoomID)
		if remote {
			matrix_remote_join(t, r, room, bob)
		}
		if _, err := a.InviteUser(ctx, made.RoomID, &mautrix.ReqInviteUser{UserID: id.UserID(invitee)}); err != nil {
			t.Fatal(err)
		}
		if _, err := a.LeaveRoom(ctx, made.RoomID); err != nil {
			t.Fatal(err)
		}
		if rooms_local(room) != "" || rooms_membership(room, invitee) != spec.Invite {
			t.Fatalf("CONTROL: %s here = %q, root's membership %q", name, rooms_local(room), rooms_membership(room, invitee))
		}
		if remote {
			wait(t, "alice's leave at bob's server", func() bool {
				for _, e := range r.received_of(spec.MRoomMember, "@alice:example.com") {
					if membership, _ := e.Membership(); membership == spec.Leave && e.RoomID().String() == room {
						return true
					}
				}
				return false
			})
		}
		return room
	}
	declined := func(room string) {
		t.Helper()
		start, err := o.SyncRequest(ctx, 0, "", "", false, "")
		if err != nil || start.Rooms.Invite[id.RoomID(room)] == nil {
			t.Fatalf("CONTROL: root's invitation = %+v %v", start.Rooms, err)
		}
		if _, err := o.LeaveRoom(ctx, id.RoomID(room)); err != nil {
			t.Fatal(err)
		}
		after, err := o.SyncRequest(ctx, 0, start.NextBatch, "", false, "")
		if err != nil || !clients_left_with(after, room, invitee) {
			t.Errorf("THE POINT: root declining = %+v %v", after.Rooms, err)
		}
		if full, err := o.SyncRequest(ctx, 0, "", "", false, ""); err != nil || full.Rooms.Invite[id.RoomID(room)] != nil {
			t.Errorf("THE POINT: the declined invitation is still given = %+v %v", full.Rooms, err)
		}
	}

	// No other server in the room.
	alone := abandoned("Alone", false)
	declined(alone)
	if row, _ := networks_database().row("select state from rooms where id=?", alone); row_int(row, "state") != -1 {
		t.Errorf("THE POINT: the room no one here is in any more is kept: %v", row)
	}
	accepted := abandoned("Alone, accepted", false)
	if _, err := o.JoinRoomByID(ctx, id.RoomID(accepted)); err != nil || rooms_membership(accepted, invitee) != spec.Join {
		t.Errorf("THE POINT: root joining = %v, membership %q", err, rooms_membership(accepted, invitee))
	}

	// Bob's server still in the room.
	shared := abandoned("Shared", true)
	declined(shared)
	wait(t, "THE POINT: root's leave at bob's server", func() bool {
		for _, e := range r.received_of(spec.MRoomMember, invitee) {
			if membership, _ := e.Membership(); membership == spec.Leave && e.RoomID().String() == shared {
				return true
			}
		}
		return false
	})
	through := abandoned("Shared, accepted", true)
	// The room goes on at bob's server, unseen here.
	r.event(through, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "while no one there was here"})
	if _, err := o.JoinRoomByID(ctx, id.RoomID(through)); err != nil || rooms_membership(through, invitee) != spec.Join {
		t.Errorf("THE POINT: root joining through bob's server = %v, membership %q", err, rooms_membership(through, invitee))
	}
	if rows, _ := networks_database().rows("select event from extremities where room=?", through); len(rows) != 1 || row_string(rows[0], "event") != rooms_current_view(through)[rooms_key(spec.MRoomMember, invitee)] {
		t.Errorf("THE POINT: the room's edge after joining through bob's server = %v, want root's join alone", rows)
	}
	r.lock.Lock()
	asked := slices.ContainsFunc(r.asked, func(request string) bool {
		return strings.HasPrefix(request, "PUT /_matrix/federation/v2/send_join/"+through) || strings.HasPrefix(request, "PUT /_matrix/federation/v2/send_join/"+url.PathEscape(through))
	})
	r.lock.Unlock()
	if !asked {
		t.Error("THE POINT: root's join was not made through bob's server")
	}
}

// TestClientsInvitationsHeld: an invitation to a room this server is in is
// held by the room's state alone: one in another version than the room's is
// refused before it is read; one the room refuses, from a server with no one
// in it, leaves nothing here that shows the room or marks it one-to-one; one
// it takes is declined for good. One to a room no one here is in, in a
// version this server does not implement, is refused; two servers'
// invitations to such a room are each kept and told, each withdrawn by its
// own sender alone, and a join is tried through the room's own server where
// the latest invitation's is not in the room.
func TestClientsInvitationsHeld(t *testing.T) {
	alice, root := create_clients_test_env(t)
	log := &inbound_log{}
	log.install(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	stranger := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	bob, mallory, invitee := r.user("bob"), stranger.user("mallory"), "@root:example.com"
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "private_chat", Name: "Held", Invite: []id.UserID{id.UserID(bob)}})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	matrix_remote_join(t, r, room, bob)
	invite := func(remote *matrix_remote, version gomatrixserverlib.RoomVersion, sender string, room string, membership string, prevs []string, auth []string) gomatrixserverlib.PDU {
		t.Helper()
		implementation, err := gomatrixserverlib.GetRoomVersion(version)
		if err != nil {
			t.Fatal(err)
		}
		proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: room, Type: spec.MRoomMember, StateKey: &invitee, PrevEvents: prevs, AuthEvents: auth, Depth: 20}
		proto.SetContent(map[string]any{"membership": membership, "is_direct": true})
		event, err := implementation.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), remote.name, remote.key, remote.private)
		if err != nil {
			t.Fatal(err)
		}
		return event
	}
	put := func(remote *matrix_remote, room string, event gomatrixserverlib.PDU) (int, map[string]any) {
		t.Helper()
		request, err := fclient.NewInviteV2Request(event, nil)
		if err != nil {
			t.Fatal(err)
		}
		return remote.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(room)+"/"+url.PathEscape(event.EventID()), request)
	}
	held := func(room string) bool {
		found, _ := networks_database().exists("select 1 from invites where room=? and user=?", room, invitee)
		return found
	}

	// In another version than the room's.
	state := maps.Clone(rooms_current_view(room))
	edge, _ := rooms_edge(rooms_version(room), room)
	if status, body := put(r, room, invite(r, gomatrixserverlib.RoomVersionV1, bob, room, spec.Invite, []string{}, []string{})); status != 400 || body["errcode"] != "M_INCOMPATIBLE_ROOM_VERSION" || rooms_membership(room, invitee) != "" {
		t.Errorf("THE POINT: an invitation in another version than the room's = %d %v, membership %q", status, body, rooms_membership(room, invitee))
	}
	// From a server with no one in the room.
	forged := invite(stranger, gomatrixserverlib.RoomVersionV10, mallory, room, spec.Invite, edge, []string{state[rooms_key(spec.MRoomCreate, "")], state[rooms_key(spec.MRoomPowerLevels, "")], state[rooms_key(spec.MRoomJoinRules, "")]})
	if status, _ := put(stranger, room, forged); status != 403 || held(room) || rooms_membership(room, invitee) != "" || rooms_direct(invitee, room) {
		t.Errorf("THE POINT: an invitation the room refuses = %d, kept %v, membership %q, one-to-one %v", status, held(room), rooms_membership(room, invitee), rooms_direct(invitee, room))
	}
	if status, summary := clients_request(t, o, "GET", "/_matrix/client/v1/room_summary/"+url.PathEscape(room), nil); status == 200 {
		t.Errorf("THE POINT: a private room's summary shown on an invitation it refused: %v", summary)
	}
	// From a member: the room's own, declined for good.
	start, err := o.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	asked := r.event(room, bob, spec.MRoomMember, &invitee, map[string]any{"membership": spec.Invite})
	if status, body := put(r, room, asked); status != 200 || held(room) || rooms_membership(room, invitee) != spec.Invite {
		t.Fatalf("THE POINT: an invitation from a member = %d %v, kept %v, membership %q", status, body, held(room), rooms_membership(room, invitee))
	}
	if invited, err := o.SyncRequest(ctx, 0, start.NextBatch, "", false, ""); err != nil || invited.Rooms.Invite[id.RoomID(room)] == nil {
		t.Errorf("the invitation in root's sync = %+v %v", invited.Rooms, err)
	}
	if _, err := o.LeaveRoom(ctx, id.RoomID(room)); err != nil {
		t.Fatal(err)
	}
	if again, err := o.SyncRequest(ctx, 0, "", "", false, ""); err != nil || again.Rooms.Invite[id.RoomID(room)] != nil {
		t.Errorf("THE POINT: the declined invitation came back = %+v %v", again.Rooms, err)
	}

	// A room no one here is in, in a version this server does not implement.
	elsewhere := r.room("Elsewhere", "invite")
	if status, body := put(r, elsewhere, invite(r, gomatrixserverlib.RoomVersionPseudoIDs, bob, elsewhere, spec.Invite, []string{}, []string{})); status != 400 || body["errcode"] != "M_INCOMPATIBLE_ROOM_VERSION" || held(elsewhere) {
		t.Errorf("THE POINT: an invitation in a version this server does not implement = %d %v", status, body)
	}
	// Each of two servers' invitations is kept and told: nothing here says
	// which sender is in the room.
	away := r.room("Away", "invite")
	status, body := put(r, away, r.event(away, bob, spec.MRoomMember, &invitee, map[string]any{"membership": spec.Invite}))
	if status != 200 {
		t.Fatalf("invite = %d %v", status, body)
	}
	// The room holds the invitation countersigned, as its server keeps it.
	countersigned, err := r.version.NewEventFromUntrustedJSON(mustjson(body["event"]))
	if err != nil {
		t.Fatal(err)
	}
	r.lock.Lock()
	r.take(countersigned)
	r.lock.Unlock()
	if status, body := put(stranger, away, invite(stranger, gomatrixserverlib.RoomVersionV10, mallory, away, spec.Invite, []string{}, []string{})); status != 200 || body["event"] == nil {
		t.Errorf("a second server's invitation = %d %v, want it countersigned", status, body)
	}
	senders := func(room string) []string {
		rows, _ := networks_database().rows("select sender from invites where room=? and user=?", room, invitee)
		var out []string
		for _, row := range rows {
			out = append(out, row_string(row, "sender"))
		}
		slices.Sort(out)
		return out
	}
	if kept := senders(away); !slices.Equal(kept, []string{bob, mallory}) {
		t.Errorf("THE POINT: the invitations kept are from %v, want bob's and mallory's", kept)
	}
	if told := log.matching(func(e map[string]any) bool { return e["kind"] == "invite" && e["conversation"] == away }); len(told) != 2 {
		t.Errorf("THE POINT: invitations told = %v, want bob's and mallory's", told)
	}
	// Each sender withdraws their own alone: someone who sent none withdraws
	// nothing, and mallory's withdrawal leaves bob's standing, root still
	// invited.
	eve := stranger.user("eve")
	refused := invite(stranger, gomatrixserverlib.RoomVersionV10, eve, away, spec.Leave, []string{}, []string{})
	if result, _ := stranger.push(t, "refused", refused)[refused.EventID()].(map[string]any); result["error"] == nil || len(senders(away)) != 2 {
		t.Errorf("THE POINT: someone who invited no one withdrew an invitation: %v, kept from %v", result, senders(away))
	}
	withdrawal := invite(stranger, gomatrixserverlib.RoomVersionV10, mallory, away, spec.Leave, []string{}, []string{})
	if result, _ := stranger.push(t, "withdrawal", withdrawal)[withdrawal.EventID()].(map[string]any); result == nil || result["error"] != nil || !slices.Equal(senders(away), []string{bob}) {
		t.Errorf("THE POINT: mallory's withdrawal of her own invitation = %v, kept from %v, want bob's alone", result, senders(away))
	}
	if left := log.matching(func(e map[string]any) bool {
		return e["kind"] == "room" && e["conversation"] == away && e["left"] == true
	}); len(left) != 0 {
		t.Errorf("THE POINT: root told he left a room bob's invitation to stands: %v", left)
	}

	// A join asks the room's own server before any invitation's: mallory's,
	// the latest, whose server is not in the room, is never asked.
	pair := r.room("Pair", "invite")
	status, body = put(r, pair, r.event(pair, bob, spec.MRoomMember, &invitee, map[string]any{"membership": spec.Invite}))
	if status != 200 {
		t.Fatalf("invite = %d %v", status, body)
	}
	if countersigned, err = r.version.NewEventFromUntrustedJSON(mustjson(body["event"])); err != nil {
		t.Fatal(err)
	}
	r.lock.Lock()
	r.take(countersigned)
	r.lock.Unlock()
	if status, body := put(stranger, pair, invite(stranger, gomatrixserverlib.RoomVersionV10, mallory, pair, spec.Invite, []string{}, []string{})); status != 200 {
		t.Fatalf("CONTROL: mallory's invitation = %d %v", status, body)
	}
	networks_database().exec("update invites set created=created+60 where room=? and sender=?", pair, mallory)
	if _, err := o.JoinRoomByID(ctx, id.RoomID(pair)); err != nil || rooms_membership(pair, invitee) != spec.Join {
		t.Errorf("THE POINT: root's join with mallory's the latest invitation = %v, membership %q", err, rooms_membership(pair, invitee))
	}
	stranger.lock.Lock()
	answered := slices.ContainsFunc(stranger.asked, func(request string) bool {
		return strings.Contains(request, "make_join/"+url.PathEscape(pair)) || strings.Contains(request, "make_join/"+pair)
	})
	stranger.lock.Unlock()
	if answered {
		t.Error("THE POINT: the join asked mallory's server, whose invitation came after bob's, before the room's own")
	}
	if held(pair) {
		t.Errorf("THE POINT: invitations kept once root joined: %v", senders(pair))
	}
	// A decline goes through each invitation's server.
	twice := r.room("Twice", "invite")
	for _, sent := range []struct {
		remote *matrix_remote
		event  gomatrixserverlib.PDU
	}{{r, r.event(twice, bob, spec.MRoomMember, &invitee, map[string]any{"membership": spec.Invite})}, {stranger, invite(stranger, gomatrixserverlib.RoomVersionV10, mallory, twice, spec.Invite, []string{}, []string{})}} {
		if status, body := put(sent.remote, twice, sent.event); status != 200 {
			t.Fatalf("CONTROL: an invitation to decline = %d %v", status, body)
		}
	}
	if _, err := o.LeaveRoom(ctx, id.RoomID(twice)); err != nil {
		t.Fatal(err)
	}
	for _, remote := range []*matrix_remote{r, stranger} {
		remote.lock.Lock()
		asked := slices.ContainsFunc(remote.asked, func(request string) bool {
			return strings.Contains(request, "make_leave/"+url.PathEscape(twice)) || strings.Contains(request, "make_leave/"+twice)
		})
		remote.lock.Unlock()
		if !asked {
			t.Errorf("THE POINT: the decline was not sent through %s", remote.name)
		}
	}
	if held(twice) {
		t.Errorf("THE POINT: invitations kept once declined: %v", senders(twice))
	}

	// An invitation kept from before someone here joined the room speaks for
	// root no longer once the room's timeline has his membership: withdrawn
	// there, it does not come back.
	matrix_join(t, r, alice, away)
	if !held(away) {
		t.Fatal("CONTROL: the invitation from before alice joined is not kept")
	}
	withdrawn := r.event(away, bob, spec.MRoomMember, &invitee, map[string]any{"membership": spec.Leave})
	if result, _ := r.push(t, "withdrawn", withdrawn)[withdrawn.EventID()].(map[string]any); result == nil || result["error"] != nil || rooms_membership(away, invitee) != spec.Leave {
		t.Errorf("CONTROL: the withdrawal = %v, membership %q", result, rooms_membership(away, invitee))
	}
	if again, err := o.SyncRequest(ctx, 0, "", "", false, ""); err != nil || held(away) || again.Rooms.Invite[id.RoomID(away)] != nil {
		t.Errorf("THE POINT: the withdrawn invitation came back = %+v %v, kept %v", again.Rooms, err, held(away))
	}
}

// TestRoomsThroughAsksTheRoomFirst: a join asks the servers it is given and
// the room id's own before any invitation's server, and the invitations'
// servers in the order they were first seen, a sender's invitation sent
// again keeping its place, so a later invitation from someone who knows the
// room's id never answers the join ahead of them. A join no invitation
// drives asks the servers it is given alone, and the room id's server only
// where it is given none.
func TestRoomsThroughAsksTheRoomFirst(t *testing.T) {
	snapshots_test_store(t)
	const room, user = "!r:origin.example", "@u:example.com"
	keep := func(sender string, body string) {
		t.Helper()
		if err := rooms_invite_keep(room, user, "10", sender, body, "[]"); err != nil {
			t.Fatalf("CONTROL: %s's invitation not kept: %v", sender, err)
		}
	}
	keep("@bob:genuine.example", "{}")
	networks_database().exec("update invites set created=created-60 where sender='@bob:genuine.example'")
	keep("@mallory:mallory.example", "{}")
	networks_database().exec("update invites set created=created-30 where sender='@mallory:mallory.example'")
	keep("@bob:genuine.example", `{"again":true}`)
	if row, _ := networks_database().row("select body from invites where room=? and user=? and sender='@bob:genuine.example'", room, user); row_string(row, "body") != `{"again":true}` {
		t.Errorf("CONTROL: bob's invitation sent again was kept as %v", row)
	}
	for _, c := range []struct {
		given []spec.ServerName
		want  []spec.ServerName
	}{
		{[]spec.ServerName{"via.example"}, []spec.ServerName{"via.example", "origin.example", "genuine.example", "mallory.example"}},
		{nil, []spec.ServerName{"origin.example", "genuine.example", "mallory.example"}},
	} {
		if got := rooms_through(room, user, c.given); !slices.Equal(got, c.want) {
			t.Errorf("THE POINT: a join given %v asks %v, want %v", c.given, got, c.want)
		}
	}
	if got := rooms_through("!v12room", user, []spec.ServerName{"via.example"}); !slices.Equal(got, []spec.ServerName{"via.example"}) {
		t.Errorf("a join to a room whose id names no server asks %v", got)
	}
	if got := rooms_through("!other:origin.example", user, []spec.ServerName{"via.example"}); !slices.Equal(got, []spec.ServerName{"via.example"}) {
		t.Errorf("a join no invitation drives, given a server, asks %v, want it alone", got)
	}
	if got := rooms_through("!other:origin.example", user, nil); !slices.Equal(got, []spec.ServerName{"origin.example"}) {
		t.Errorf("a join no invitation drives, given none, asks %v, want the room id's server", got)
	}
}

// TestRoomsInvitationFirstSeenShown: of two servers' invitations to a room no
// one here is in, a sync shows the one first seen, its sender and the state
// it carries, and a leave built here alone follows it, so a later invitation
// from a stranger's server, which may name any room, changes neither.
func TestRoomsInvitationFirstSeenShown(t *testing.T) {
	_, root := create_clients_test_env(t)
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	stranger := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	// The genuine sender sorts after the stranger's, so the order of first
	// sight alone puts the genuine invitation first.
	genuine, mallory, invitee := r.user("zoe"), stranger.user("mallory"), "@root:example.com"
	room := "!shown:" + string(r.name)
	invite := func(remote *matrix_remote, sender string, prior string) gomatrixserverlib.PDU {
		t.Helper()
		proto := gomatrixserverlib.ProtoEvent{SenderID: sender, RoomID: room, Type: spec.MRoomMember, StateKey: &invitee, PrevEvents: []string{prior}, AuthEvents: []string{prior}, Depth: 5}
		proto.SetContent(map[string]any{"membership": spec.Invite})
		event, err := remote.version.NewEventBuilderFromProtoEvent(&proto).Build(time.Now(), remote.name, remote.key, remote.private)
		if err != nil {
			t.Fatal(err)
		}
		return event
	}
	first, later := invite(r, genuine, "$genuine"), invite(stranger, mallory, "$forged")
	keep := func(event gomatrixserverlib.PDU, sender string, name string, created int64) {
		t.Helper()
		state := json_encode([]any{map[string]any{"type": spec.MRoomName, "state_key": "", "sender": sender, "content": map[string]any{"name": name}}})
		if err := rooms_invite_keep(room, invitee, "10", sender, string(event.JSON()), state); err != nil {
			t.Fatalf("CONTROL: %s's invitation not kept: %v", sender, err)
		}
		networks_database().exec("update invites set created=? where room=? and user=? and sender=?", created, room, invitee, sender)
	}
	keep(first, genuine, "Genuine", 100)
	keep(later, mallory, "Forged", 200)

	user := user_held(root.UID)
	h := matrix_hosted_of(user, account_hosted_get(user, "m2"))
	if h == nil {
		t.Fatal("CONTROL: no Matrix account")
	}
	shown := sync_invited(&clients_session{user: user, h: h}, room, sync_position{}, sync_position{}, true)
	state, _ := shown["invite_state"].(map[string]any)
	events, _ := state["events"].([]any)
	if len(events) != 2 {
		t.Fatalf("CONTROL: the invitation shown = %v", shown)
	}
	name, _ := events[0].(map[string]any)
	content, _ := name["content"].(map[string]any)
	sent, _ := events[1].(map[string]any)
	if content["name"] != "Genuine" || sent["sender"] != genuine {
		t.Errorf("THE POINT: the invitation shown names the room %v, from %v; want the first seen, %q from %s", content["name"], sent["sender"], "Genuine", genuine)
	}

	leave := rooms_outofband(invitee, room, map[string]any{"membership": spec.Leave})
	if leave == nil {
		t.Fatal("CONTROL: no leave built")
	}
	if prior := leave.PrevEventIDs(); !slices.Equal(prior, []string{first.EventID()}) || !slices.Contains(leave.AuthEventIDs(), "$genuine") || slices.Contains(leave.AuthEventIDs(), "$forged") {
		t.Errorf("THE POINT: the leave built here follows %v, authorised by %v; want the first seen invitation %s", prior, leave.AuthEventIDs(), first.EventID())
	}
}

// TestRoomsInvitesBounded: a user's invitations to rooms no one here is in
// are bounded across the rooms, and those from one server within that, and a
// new one is never refused. A server past its share puts out its own oldest,
// whatever room it names, never another's: the genuine member's invitation
// to a room a stranger filled with throwaway senders is kept. A user past
// the bound has the oldest of the server holding the most put out, of
// servers holding as many the one first seen latest, so the invitation first
// seen stays. One sent again puts out nothing, another user's are their own,
// and a user left invited to a room no more is told: their syncs leave it
// and their apps are told they left it.
func TestRoomsInvitesBounded(t *testing.T) {
	snapshots_test_store(t)
	const room, user = "!r:origin.example", "@u:example.com"
	matrix_test_owners(t, user)
	var told []string
	saved := linked_inbound
	linked_inbound = func(_ *User, _ string, _ string, events []map[string]any) bool {
		for _, e := range events {
			if e["left"] == true {
				told = append(told, fmt.Sprint(e["conversation"]))
			}
		}
		return true
	}
	t.Cleanup(func() { linked_inbound = saved })
	db := networks_database()
	// Each new invitation is first seen a moment after the last.
	moment := int64(0)
	send := func(room string, user string, sender string) error {
		err := rooms_invite_keep(room, user, "10", sender, "{}", "[]")
		moment++
		db.exec("update invites set created=? where room=? and user=? and sender=? and created>1000000", moment, room, user, sender)
		return err
	}
	keep := func(room string, user string, sender string) {
		t.Helper()
		if err := send(room, user, sender); err != nil {
			t.Fatalf("CONTROL: %s's invitation to %s not kept: %v", sender, room, err)
		}
	}
	held := func(room string, sender string) bool {
		found, _ := db.exists("select 1 from invites where room=? and user=? and sender=?", room, user, sender)
		return found
	}
	count := func(where string) int {
		return db.integer("select count(*) from invites where user=? and "+where, user)
	}

	keep("!v:origin.example", "@v:example.com", "@s0:stranger.example")
	for i := range rooms_invites_server {
		send(room, user, "@s"+strconv.Itoa(i)+":stranger.example")
	}
	if err := send(room, user, "@bob:genuine.example"); err != nil || !held(room, "@bob:genuine.example") {
		t.Fatalf("THE POINT: the genuine member's invitation to a room a stranger filled was not kept: %v", err)
	}
	keep(room, user, "@over:stranger.example")
	keep("!q:origin.example", user, "@other:stranger.example")
	if held(room, "@s0:stranger.example") || held(room, "@s1:stranger.example") || !held(room, "@bob:genuine.example") {
		t.Errorf("THE POINT: a stranger past its share put out its oldest %v %v, the genuine invitation %v", !held(room, "@s0:stranger.example"), !held(room, "@s1:stranger.example"), !held(room, "@bob:genuine.example"))
	}
	if n := count("sender like '%:stranger.example'"); n != rooms_invites_server {
		t.Errorf("THE POINT: the stranger holds %d of the user's invitations, want %d", n, rooms_invites_server)
	}
	keep(room, user, "@s5:stranger.example")
	if n := count("1"); n != rooms_invites_server+1 || !held(room, "@s2:stranger.example") {
		t.Errorf("an invitation sent again put one out: %d held", n)
	}
	if len(told) != 0 {
		t.Errorf("CONTROL: told of %v, every room still holding an invitation", told)
	}

	// Servers holding one each, to the bound: past it the stranger, holding
	// the most, gives up its oldest.
	first := count("1")
	for i := first; i < rooms_invites_maximum; i++ {
		keep("!x"+strconv.Itoa(i)+":x.example", user, "@x:x"+strconv.Itoa(i)+".example")
	}
	keep("!new:new.example", user, "@new:new.example")
	if n := count("1"); n != rooms_invites_maximum {
		t.Errorf("THE POINT: %d invitations held past the bound, want %d", n, rooms_invites_maximum)
	}
	if held(room, "@s2:stranger.example") || !held(room, "@bob:genuine.example") || !held("!new:new.example", "@new:new.example") {
		t.Errorf("THE POINT: past the bound the stranger's oldest went %v, the genuine invitation stays %v, the new one is kept %v", !held(room, "@s2:stranger.example"), held(room, "@bob:genuine.example"), held("!new:new.example", "@new:new.example"))
	}

	// With every server holding one, the server first seen latest gives up
	// its invitation, and the user, invited to its room no more, is told.
	db.exec("delete from invites where user=? and sender like '%:stranger.example'", user)
	last := ""
	for i := 0; count("1") < rooms_invites_maximum; i++ {
		last = "!y" + strconv.Itoa(i) + ":y.example"
		keep(last, user, "@y:y"+strconv.Itoa(i)+".example")
	}
	keep("!late:late.example", user, "@late:late.example")
	earliest := strconv.Itoa(first)
	if found, _ := db.exists("select 1 from invites where room=? and user=?", last, user); found || !held(room, "@bob:genuine.example") || !held("!x"+earliest+":x.example", "@x:x"+earliest+".example") || !held("!late:late.example", "@late:late.example") {
		t.Errorf("THE POINT: among servers holding one each, the one first seen latest kept its invitation %v, the genuine one went %v", found, !held(room, "@bob:genuine.example"))
	}
	if !slices.Equal(told, []string{last}) {
		t.Errorf("THE POINT: the apps were told the user left %v, want %s alone", told, last)
	}
	owned := clients_database(user)
	if owned == nil {
		t.Fatal("CONTROL: the user's own networks.db did not open")
	}
	defer owned.close()
	if row, _ := owned.row("select kind from pending where room=? and user=?", last, user); row_string(row, "kind") != spec.Leave {
		t.Errorf("THE POINT: the user's syncs hold %v for the room invited to no more, want it left", row)
	}
	if found, _ := db.exists("select 1 from invites where room='!v:origin.example' and user='@v:example.com'"); !found {
		t.Error("another user's invitation was put out")
	}
}

// TestClientsRefusals: a join, a knock or an invitation another server
// refuses is answered to the client with that server's own status, code and
// message, and one that server fails on without an answer of its own as a bad
// gateway; never with the refusal's raw body.
func TestClientsRefusals(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	room := r.room("Closed", "knock")
	via := "?server_name=" + url.QueryEscape(string(r.name))
	r.lock.Lock()
	r.refuse["GET v1/make_join"] = matrix_refusal{403, map[string]any{"errcode": "M_FORBIDDEN", "error": "This room is closed"}}
	r.refuse["GET v1/make_knock"] = matrix_refusal{404, map[string]any{"errcode": "M_NOT_FOUND", "error": "No such room"}}
	r.refuse["PUT v2/invite"] = matrix_refusal{403, map[string]any{"errcode": "M_FORBIDDEN", "error": "Invitations are not accepted"}}
	r.lock.Unlock()
	check := func(what string, status int, body map[string]any, want int, code string, message string) {
		t.Helper()
		if status != want || body["errcode"] != code || body["error"] != message {
			t.Errorf("THE POINT: %s = %d %v, want %d %s %q", what, status, body, want, code, message)
		}
	}
	status, body := clients_request(t, a, "POST", "/_matrix/client/v3/join/"+url.PathEscape(room)+via, map[string]any{})
	check("a refused join", status, body, 403, "M_FORBIDDEN", "This room is closed")
	status, body = clients_request(t, a, "POST", "/_matrix/client/v3/knock/"+url.PathEscape(room)+via, map[string]any{})
	check("a refused knock", status, body, 404, "M_NOT_FOUND", "No such room")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{})
	if err != nil {
		t.Fatal(err)
	}
	status, body = clients_request(t, a, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(string(made.RoomID))+"/invite", map[string]any{"user_id": r.user("bob")})
	check("a refused invitation", status, body, 403, "M_FORBIDDEN", "Invitations are not accepted")
	r.lock.Lock()
	r.refuse["GET v1/make_knock"] = matrix_refusal{500, map[string]any{}}
	r.lock.Unlock()
	status, body = clients_request(t, a, "POST", "/_matrix/client/v3/knock/"+url.PathEscape(room)+via, map[string]any{})
	check("a knock the server failed on", status, body, 502, "M_UNKNOWN", "the other server answered 500")
}

// TestClientsRestricted: a room that admits the members of another is joined
// here naming a member here who may invite as letting them in, refused here
// to someone in no room it admits, and joined through the server of someone
// who may invite where no one here may; a join through the servers named
// never tries the room's own; a member's join of a room they are in names no
// one; in a public room a client makes only those with power may invite, in a
// private one anyone; and another server's join of a room whose allow list is
// not one is refused, not failed.
func TestClientsRestricted(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	b := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	empty := ""
	rules := func(allow any) map[string]any { return map[string]any{"join_rule": "restricted", "allow": allow} }
	allowed, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", RoomVersion: "10"})
	if err != nil {
		t.Fatal(err)
	}
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", RoomVersion: "10", InitialState: []*event.Event{{Type: event.StateJoinRules, StateKey: &empty, Content: event.Content{Raw: rules([]any{map[string]any{"type": "m.room_membership", "room_id": string(allowed.RoomID)}})}}}})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)

	// Root, in no room it admits, is refused here, where alice may invite,
	// and the server of a member who may not is not asked.
	gate, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", RoomVersion: "10"})
	if err != nil {
		t.Fatal(err)
	}
	matrix_remote_join(t, r, string(gate.RoomID), r.user("bob"))
	if _, err := a.SendStateEvent(ctx, gate.RoomID, event.StateJoinRules, "", rules([]any{map[string]any{"type": "m.room_membership", "room_id": string(allowed.RoomID)}})); err != nil {
		t.Fatal(err)
	}
	if _, err := b.JoinRoomByID(ctx, gate.RoomID); err == nil {
		t.Error("THE POINT: root joined a room admitting the members of one they are not in")
	}
	r.lock.Lock()
	asked := slices.ContainsFunc(r.asked, func(request string) bool { return strings.Contains(request, "make_join/"+string(gate.RoomID)) })
	r.lock.Unlock()
	if asked {
		t.Error("THE POINT: the server of a member who may not invite was asked to let root in")
	}

	// In a public room a client makes only those with power may invite; in a
	// private one anyone.
	private, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "private_chat", Invite: []id.UserID{"@root:example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.JoinRoomByID(ctx, private.RoomID); err != nil {
		t.Fatal(err)
	}
	if status, body := clients_request(t, b, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(string(private.RoomID))+"/invite", map[string]any{"user_id": "@carol:example.com"}); status != 200 {
		t.Errorf("THE POINT: an invitation by a member of a private room = %d %v", status, body)
	}
	if _, err := b.JoinRoomByID(ctx, allowed.RoomID); err != nil {
		t.Fatal(err)
	}
	if status, body := clients_request(t, b, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(string(allowed.RoomID))+"/invite", map[string]any{"user_id": "@carol:example.com"}); status != 403 {
		t.Errorf("THE POINT: an invitation by a member without power = %d %v", status, body)
	}

	// Root, in the allowed room, joins, let in by alice.
	if _, err := b.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatalf("THE POINT: joining a room root's other room admits them to: %v", err)
	}
	current, _ := rooms_current(room)
	joined := rooms_event(current[rooms_key(spec.MRoomMember, "@root:example.com")])
	if joined == nil || !strings.Contains(string(joined.Content()), `"join_authorised_via_users_server":"@alice:example.com"`) {
		t.Errorf("THE POINT: root's join names no one here as letting them in: %v", joined)
	}

	// Root's join of the room they are in names no one.
	if _, err := b.SendStateEvent(ctx, made.RoomID, event.StateMember, "@root:example.com", map[string]any{"membership": "join", "displayname": "Rooty", "join_authorised_via_users_server": "unused"}); err != nil {
		t.Fatal(err)
	}
	current, _ = rooms_current(room)
	again := rooms_event(current[rooms_key(spec.MRoomMember, "@root:example.com")])
	if again == nil || strings.Contains(string(again.Content()), "join_authorised_via_users_server") {
		t.Errorf("THE POINT: a join of a room root is in names someone: %v", again)
	} else if err := gomatrixserverlib.VerifyEventSignatures(ctx, again, federation_keyring(), federation_sender); err != nil {
		t.Errorf("THE POINT: other servers would drop root's join: %v", err)
	}

	// Another server's join of a room whose allow list is not a list, or
	// holds what is not a rule, is refused as admitting no one.
	for _, allow := range []any{"invalid", []any{"invalid"}} {
		if _, err := a.SendStateEvent(ctx, made.RoomID, event.StateJoinRules, "", rules(allow)); err != nil {
			t.Fatal(err)
		}
		if status, body := r.call(t, "GET", "/_matrix/federation/v1/make_join/"+url.PathEscape(room)+"/"+url.PathEscape(r.user("bob"))+"?ver=10", nil); status != 403 {
			t.Errorf("THE POINT: another server's join of a room allowing %v = %d %v", allow, status, body)
		}
	}

	// A room elsewhere that admits the members of a room no one here is in:
	// root's join goes through a server in it, which lets them in. Its id
	// names no server, from version 12, so only the room's members do.
	r12 := create_matrix_remote(t, gomatrixserverlib.RoomVersionV12)
	other := r12.room("Elsewhere", "public")
	club := r12.room("Club", "invite")
	r12.event(club, r12.user("bob"), spec.MRoomJoinRules, &empty, rules([]any{map[string]any{"type": "m.room_membership", "room_id": other}}))
	r12.event(club, r12.user("bob"), spec.MRoomPowerLevels, &empty, map[string]any{"users": map[string]any{}, "invite": 50, "redact": 50, "ban": 50, "kick": 50, "state_default": 50, "events_default": 0, "users_default": 0})
	matrix_join(t, r12, alice, club)
	if _, err := rooms_join(ctx, "@root:example.com", club); err != nil || rooms_membership(club, "@root:example.com") != spec.Join {
		t.Errorf("THE POINT: joining through a server that may let root in = %v, membership %q", err, rooms_membership(club, "@root:example.com"))
	}

	// A join through the servers named never tries the room's own.
	refusing := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	refusing.lock.Lock()
	refusing.refuse["GET v1/make_join"] = matrix_refusal{403, map[string]any{"errcode": "M_FORBIDDEN", "error": "This server cannot let you in"}}
	refusing.lock.Unlock()
	open := r.room("Open", "public")
	if _, err := rooms_join(ctx, "@root:example.com", open, refusing.name); err == nil || rooms_membership(open, "@root:example.com") == spec.Join {
		t.Errorf("THE POINT: a join through a server that refused it went through the room's own: %v", err)
	}
	r.lock.Lock()
	asked = slices.ContainsFunc(r.asked, func(request string) bool { return strings.Contains(request, "make_join/"+open) })
	r.lock.Unlock()
	if asked {
		t.Error("THE POINT: the room's own server was asked")
	}
}

// TestClientsHierarchy: a walk of a space goes depth first, siblings in the
// space's order, expanding spaces alone and listing only the rooms the user
// may see, a page at a time; it is answered to someone not in a space they
// may see, and refused for one they may not; a room's summary carries what
// it admits and the user's membership, the directory does not, and a room
// elsewhere is summed up only to someone it would show; and another server
// is told of a private child once it has someone invited, and of a
// restricted one once it has someone in a room the child admits.
func TestClientsHierarchy(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	b := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	create := func(cli *mautrix.Client, name string, preset string, space bool, state ...*event.Event) string {
		t.Helper()
		request := &mautrix.ReqCreateRoom{Name: name, Preset: preset, RoomVersion: "10", InitialState: state}
		if space {
			request.CreationContent = map[string]any{"type": "m.space"}
		}
		made, err := cli.CreateRoom(ctx, request)
		if err != nil {
			t.Fatal(err)
		}
		return string(made.RoomID)
	}
	link := func(parent string, child string, content map[string]any) {
		t.Helper()
		content["via"] = []string{"example.com"}
		if _, err := a.SendStateEvent(ctx, id.RoomID(parent), event.StateSpaceChild, child, content); err != nil {
			t.Fatal(err)
		}
	}
	empty := ""
	top := create(a, "Root", "public_chat", true)
	r1 := create(a, "R1", "public_chat", false)
	ss1 := create(a, "SS1", "public_chat", true)
	r2 := create(a, "R2", "public_chat", false)
	r5 := create(a, "R5", "public_chat", false)
	ss2 := create(a, "SS2", "public_chat", true)
	r3 := create(a, "R3", "public_chat", false)
	r4 := create(b, "R4", "public_chat", false, &event.Event{Type: event.StateHistoryVisibility, StateKey: &empty, Content: event.Content{Raw: map[string]any{"history_visibility": "world_readable"}}})
	private := create(a, "Private", "private_chat", false)
	restricted := create(a, "Restricted", "public_chat", false, &event.Event{Type: event.StateJoinRules, StateKey: &empty, Content: event.Content{Raw: map[string]any{"join_rule": "restricted", "allow": []any{map[string]any{"type": "m.room_membership", "room_id": top}}}}})
	link(top, r1, map[string]any{"order": "1", "suggested": true})
	link(top, ss1, map[string]any{"order": "2"})
	link(top, r2, map[string]any{"order": "3", "suggested": true})
	link(top, private, map[string]any{"order": "4"})
	link(top, restricted, map[string]any{"order": "5"})
	link(r2, r5, map[string]any{})
	link(ss1, ss2, map[string]any{})
	link(ss2, r3, map[string]any{})
	link(ss2, r4, map[string]any{"order": "a"})
	names := map[string]string{top: "Root", r1: "R1", ss1: "SS1", r2: "R2", r5: "R5", ss2: "SS2", r3: "R3", r4: "R4", private: "Private", restricted: "Restricted"}
	walk := func(cli *mautrix.Client, room string, query string) (int, []string, map[string]any) {
		t.Helper()
		status, body := clients_request(t, cli, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(room)+"/hierarchy"+query, nil)
		var order []string
		list, _ := body["rooms"].([]any)
		for _, item := range list {
			entry := item.(map[string]any)
			order = append(order, names[entry["room_id"].(string)])
		}
		return status, order, body
	}
	entry := func(body map[string]any, room string) map[string]any {
		list, _ := body["rooms"].([]any)
		for _, item := range list {
			if found := item.(map[string]any); found["room_id"] == room {
				return found
			}
		}
		return nil
	}

	// Depth first, siblings by their order key and then those without one,
	// R2's link to R5 passed over since R2 is no space.
	status, order, body := walk(a, top, "")
	if want := []string{"Root", "R1", "SS1", "SS2", "R4", "R3", "R2", "Private", "Restricted"}; status != 200 || !slices.Equal(order, want) {
		t.Errorf("THE POINT: the walk = %d %v, want %v", status, order, want)
	}
	if children, _ := entry(body, r2)["children_state"].([]any); len(children) != 0 {
		t.Errorf("THE POINT: a room that is no space has children: %v", children)
	}
	if found := entry(body, restricted); found == nil || found["allowed_room_ids"] != nil {
		t.Errorf("a walk's restricted entry = %v", found)
	}
	if children, _ := entry(body, top)["children_state"].([]any); len(children) != 5 || children[0].(map[string]any)["state_key"] != r1 || children[0].(map[string]any)["event_id"] != nil {
		t.Errorf("THE POINT: the space's children = %v", children)
	}

	// A page at a time.
	status, order, body = walk(a, top, "?limit=4")
	token, _ := body["next_batch"].(string)
	if want := []string{"Root", "R1", "SS1", "SS2"}; status != 200 || !slices.Equal(order, want) || token == "" {
		t.Errorf("THE POINT: the first page = %d %v %q", status, order, token)
	}
	status, order, body = walk(a, top, "?from="+url.QueryEscape(token))
	if want := []string{"R4", "R3", "R2", "Private", "Restricted"}; status != 200 || !slices.Equal(order, want) || body["next_batch"] != nil {
		t.Errorf("THE POINT: the next page = %d %v %v", status, order, body["next_batch"])
	}
	if status, _, _ := walk(a, top, "?max_depth=1&from="+url.QueryEscape(token)); status != 400 {
		t.Errorf("a page asked differently = %d", status)
	}
	if status, _, _ := walk(a, top, "?from=nothing"); status != 400 {
		t.Errorf("an unknown page = %d", status)
	}

	// As deep as asked, a space's links listed even where they go no deeper.
	_, order, body = walk(a, top, "?max_depth=1")
	if want := []string{"Root", "R1", "SS1", "R2", "Private", "Restricted"}; !slices.Equal(order, want) {
		t.Errorf("THE POINT: one deep = %v, want %v", order, want)
	}
	if children, _ := entry(body, ss1)["children_state"].([]any); len(children) != 1 {
		t.Errorf("one deep, SS1's links = %v", children)
	}

	// Root, in none of it, is answered the public space, without the private
	// room or the one admitting the space's members; joining the space and
	// being invited to the private room shows both.
	status, order, _ = walk(b, top, "")
	if want := []string{"Root", "R1", "SS1", "SS2", "R4", "R3", "R2"}; status != 200 || !slices.Equal(order, want) {
		t.Errorf("THE POINT: the walk for someone in none of it = %d %v, want %v", status, order, want)
	}
	if _, err := b.JoinRoomByID(ctx, id.RoomID(top)); err != nil {
		t.Fatal(err)
	}
	if _, err := a.InviteUser(ctx, id.RoomID(private), &mautrix.ReqInviteUser{UserID: "@root:example.com"}); err != nil {
		t.Fatal(err)
	}
	if _, order, _ = walk(b, top, ""); !slices.Contains(order, "Private") || !slices.Contains(order, "Restricted") {
		t.Errorf("THE POINT: the walk once invited and in the space = %v", order)
	}
	// A space they may not see is refused.
	hidden := create(a, "Hidden", "private_chat", true)
	if status, _, _ := walk(b, hidden, ""); status != 403 {
		t.Errorf("THE POINT: a walk of a space root may not see = %d", status)
	}

	// The summary of a room: what it admits, its version and the user's
	// membership; one they may not see is not found.
	status, summary := clients_request(t, a, "GET", "/_matrix/client/v1/room_summary/"+url.PathEscape(restricted), nil)
	if allowed, _ := summary["allowed_room_ids"].([]any); status != 200 || summary["join_rule"] != "restricted" || len(allowed) != 1 || allowed[0] != top || summary["membership"] != "join" || summary["room_version"] != "10" {
		t.Errorf("THE POINT: the summary of a restricted room = %d %v", status, summary)
	}
	if status, summary := clients_request(t, a, "GET", "/_matrix/client/v1/room_summary/"+url.PathEscape(r1), nil); status != 200 || summary["allowed_room_ids"] != nil {
		t.Errorf("THE POINT: the summary of a public room = %d %v", status, summary)
	}
	if status, summary := clients_request(t, b, "GET", "/_matrix/client/v1/room_summary/"+url.PathEscape(r3), nil); status != 200 || summary["membership"] != "leave" {
		t.Errorf("the summary of a room root is not in = %d %v", status, summary)
	}
	if status, _ := clients_request(t, b, "GET", "/_matrix/client/v1/room_summary/"+url.PathEscape(hidden), nil); status != 404 {
		t.Errorf("THE POINT: the summary of a room root may not see = %d", status)
	}
	// The directory says nothing of what a room admits.
	if status, body := clients_request(t, a, "PUT", "/_matrix/client/v3/directory/list/room/"+url.PathEscape(restricted), map[string]any{"visibility": "public"}); status != 200 {
		t.Fatalf("publishing = %d %v", status, body)
	}
	_, listed := clients_request(t, a, "GET", "/_matrix/client/v3/publicRooms", nil)
	chunk, _ := listed["chunk"].([]any)
	for _, item := range chunk {
		if found := item.(map[string]any); found["room_id"] == restricted && found["allowed_room_ids"] != nil {
			t.Errorf("THE POINT: the directory's entry = %v", found)
		}
	}

	// A private room elsewhere is summed up to alice only once she is
	// invited to it.
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	elsewhere := r.room("Elsewhere", "invite")
	via := "?via=" + url.QueryEscape(string(r.name))
	if status, _ := clients_request(t, a, "GET", "/_matrix/client/v1/room_summary/"+url.PathEscape(elsewhere)+via, nil); status != 404 {
		t.Errorf("THE POINT: the summary of a private room elsewhere = %d", status)
	}
	invitee := "@alice:example.com"
	invite := r.event(elsewhere, r.user("bob"), spec.MRoomMember, &invitee, map[string]any{"membership": "invite"})
	request, _ := fclient.NewInviteV2Request(invite, nil)
	if status, body := r.call(t, "PUT", "/_matrix/federation/v2/invite/"+url.PathEscape(elsewhere)+"/"+url.PathEscape(invite.EventID()), request); status != 200 {
		t.Fatalf("invite = %d %v", status, body)
	}
	if status, summary := clients_request(t, a, "GET", "/_matrix/client/v1/room_summary/"+url.PathEscape(elsewhere)+via, nil); status != 200 || summary["name"] != "Elsewhere" || summary["membership"] != "invite" {
		t.Errorf("THE POINT: the summary of a private room elsewhere alice is invited to = %d %v", status, summary)
	}

	// Another server sees the private room as a child once it has someone
	// invited to it, and the restricted one once it has someone in the
	// space it admits the members of.
	children := func() ([]string, []string, map[string]any) {
		t.Helper()
		status, body := r.call(t, "GET", "/_matrix/federation/v1/hierarchy/"+url.PathEscape(top), nil)
		if status != 200 {
			t.Fatalf("the federation walk = %d %v", status, body)
		}
		var described []string
		entries := map[string]any{}
		list, _ := body["children"].([]any)
		for _, item := range list {
			name := names[item.(map[string]any)["room_id"].(string)]
			described = append(described, name)
			entries[name] = item
		}
		var hidden []string
		inaccessible, _ := body["inaccessible_children"].([]any)
		for _, item := range inaccessible {
			hidden = append(hidden, names[item.(string)])
		}
		return described, hidden, entries
	}
	if described, hidden, _ := children(); slices.Contains(described, "Restricted") || slices.Contains(described, "Private") || !slices.Contains(hidden, "Restricted") || !slices.Contains(hidden, "Private") {
		t.Errorf("THE POINT: another server with no one in the space told of %v, not of %v", described, hidden)
	}
	if _, err := a.InviteUser(ctx, id.RoomID(private), &mautrix.ReqInviteUser{UserID: id.UserID(r.user("carol"))}); err != nil {
		t.Fatal(err)
	}
	matrix_remote_join(t, r, top, r.user("bob"))
	told, untold, entries := children()
	if !slices.Contains(told, "Restricted") || slices.Contains(untold, "Restricted") || !slices.Contains(told, "Private") {
		t.Errorf("THE POINT: another server with someone invited and in the space told of %v, not of %v", told, untold)
	}
	if allowed, _ := entries["Restricted"].(map[string]any)["allowed_room_ids"].([]any); len(allowed) != 1 || allowed[0] != top {
		t.Errorf("THE POINT: the restricted child told another server = %v", entries["Restricted"])
	}
}

// TestClientsDevicesOnJoin: a join tells the servers it newly shares a room
// with of each of the joiner's devices, as the spec has it, and not those
// already sharing one.
func TestClientsDevicesOnJoin(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	told := func() int {
		n := 0
		for _, edu := range r.edus_of("m.device_list_update") {
			var content map[string]any
			json.Unmarshal(edu.Content, &content)
			if content["user_id"] == "@alice:example.com" && content["device_id"] == "ALICE" {
				n++
			}
		}
		return n
	}
	first := r.room("First", "invite")
	matrix_join(t, r, alice, first)
	wait(t, "THE POINT: alice's device told to the server she newly shares a room with", func() bool { return told() == 1 })

	// A second room with the same server: it hears of her devices already.
	second := r.room("Second", "invite")
	matrix_join(t, r, alice, second)
	sent, err := a.SendText(ctx, id.RoomID(second), "after joining")
	if err != nil {
		t.Fatal(err)
	}
	wait(t, "the message after the second join", func() bool {
		r.lock.Lock()
		defer r.lock.Unlock()
		for _, event := range r.received {
			if event.EventID() == string(sent.EventID) {
				return true
			}
		}
		return false
	})
	if n := told(); n != 1 {
		t.Errorf("THE POINT: a server already hearing of alice's devices was told %d times", n)
	}
}

// TestClientsPusherTakenFromOtherAccounts: a phone's push token set for one
// account is taken from every other account here that had it, from its own
// owner's networks.db, unless the client asks to add it beside them; the
// server keeps only which accounts hold each token.
func TestClientsPusherTakenFromOtherAccounts(t *testing.T) {
	alice, root := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	set := func(client *mautrix.Client, append bool) {
		t.Helper()
		body := map[string]any{"kind": "http", "app_id": "org.example.app", "pushkey": "shared-phone", "append": append, "data": map[string]any{"url": "https://push.example/_matrix/push/v1/notify"}}
		if status, answer := clients_request(t, client, "POST", "/_matrix/client/v3/pushers/set", body); status != 200 {
			t.Fatalf("pushers/set = %d %v", status, answer)
		}
	}
	held := func(user *User, address string) int64 {
		return int64(db_user_brief(user, "networks").integer("select count(*) from pushers where user=? and app='org.example.app' and key='shared-phone'", address))
	}
	keys := func() int64 {
		return int64(networks_database().integer("select count(*) from pushers where app='org.example.app' and key='shared-phone'"))
	}
	set(a, false)
	if held(alice, "@alice:example.com") != 1 || keys() != 1 {
		t.Fatalf("alice's pusher = %d, keys %d", held(alice, "@alice:example.com"), keys())
	}
	set(r, false)
	if held(alice, "@alice:example.com") != 0 {
		t.Error("THE POINT: the token root's phone now holds was left on alice's account, which would push her messages to it")
	}
	if held(root, "@root:example.com") != 1 || keys() != 1 {
		t.Errorf("root's pusher = %d, keys %d, want 1 and 1", held(root, "@root:example.com"), keys())
	}
	set(a, true)
	if held(root, "@root:example.com") != 1 || held(alice, "@alice:example.com") != 1 || keys() != 2 {
		t.Errorf("THE POINT: added beside, root's = %d, alice's = %d, keys %d", held(root, "@root:example.com"), held(alice, "@alice:example.com"), keys())
	}
	// An owner suspended or closing loses the token as anyone does, so their
	// own file keeps no phone another account now holds when they return.
	users := db_open("db/users.db")
	for _, state := range []struct{ name, update string }{
		{"suspended", "update users set suspended=1 where uid=?"},
		{"closing", "update users set status='closing' where uid=?"},
	} {
		users.exec("update users set status='active', suspended=0 where uid=?", alice.UID)
		set(a, false)
		users.exec(state.update, alice.UID)
		set(r, false)
		if held(alice, "@alice:example.com") != 0 {
			t.Errorf("THE POINT: a %s owner kept the token root's phone now holds", state.name)
		}
	}
	users.exec("update users set status='active', suspended=0 where uid=?", alice.UID)
}

// TestClientsRestoredPushersAreKnown: the pushers a restored Matrix account
// brings are known to the server's key table, so another account's taking a
// phone's token takes it from the restored account too.
func TestClientsRestoredPushersAreKnown(t *testing.T) {
	alice, root := create_clients_test_env(t)
	r := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	// As a restore swaps in alice's networks.db: her pusher, of which the
	// server knows nothing, on an account whose handle is hers again here.
	db_user_brief(alice, "networks").exec("insert into pushers (user, app, key, device, kind, body, created) values ('@alice:example.com', 'org.example.app', 'restored-phone', 'ALICE', 'http', '{}', 1)")
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, created) values ('example.com', 'alice', ?, 1)", alice.UID)
	restore_hosted(alice)
	if account_hosted_get(alice, "m1") == nil {
		t.Fatal("alice's Matrix account did not carry over")
	}
	body := map[string]any{"kind": "http", "app_id": "org.example.app", "pushkey": "restored-phone", "data": map[string]any{"url": "https://push.example/_matrix/push/v1/notify"}}
	if status, answer := clients_request(t, r, "POST", "/_matrix/client/v3/pushers/set", body); status != 200 {
		t.Fatalf("pushers/set = %d %v", status, answer)
	}
	if db_user_brief(alice, "networks").integer("select count(*) from pushers where key='restored-phone'") != 0 {
		t.Error("THE POINT: the restored account kept the token root's phone now holds")
	}
}

// TestClientsClosingOwnerKeepsAccountData: a closing owner's clients still
// sign in, read, and keep what stays with the account, but send nothing
// others would see, as nothing of a closing user is published (review #777).
func TestClientsClosingOwnerKeepsAccountData(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	made, err := a.CreateRoom(t.Context(), &mautrix.ReqCreateRoom{})
	if err != nil {
		t.Fatal(err)
	}
	room := url.PathEscape(string(made.RoomID))
	db_open("db/users.db").exec("update users set status='closing' where uid=?", alice.UID)
	// Leaving goes last: once out of the room, the requests in it would be
	// refused for that alone.
	for _, request := range []struct{ name, method, path string }{
		{"a message", "PUT", "/_matrix/client/v3/rooms/" + room + "/send/m.room.message/closing-1"},
		{"a state", "PUT", "/_matrix/client/v3/rooms/" + room + "/state/m.room.topic/"},
		{"typing", "PUT", "/_matrix/client/v3/rooms/" + room + "/typing/@alice:example.com"},
		{"presence", "PUT", "/_matrix/client/v3/presence/@alice:example.com/status"},
		{"a profile", "PUT", "/_matrix/client/v3/profile/@alice:example.com/displayname"},
		{"a new room", "POST", "/_matrix/client/v3/createRoom"},
		{"leaving", "POST", "/_matrix/client/v3/rooms/" + room + "/leave"},
	} {
		if status, answer := clients_request(t, a, request.method, request.path, map[string]any{"msgtype": "m.text", "body": "while closing", "topic": "while closing", "typing": true, "presence": "online", "displayname": "Closing"}); status != http.StatusForbidden || answer["errcode"] != "M_FORBIDDEN" {
			t.Errorf("THE POINT: a closing owner's client sent %s: %d %v", request.name, status, answer)
		}
	}
	if status, answer := clients_request(t, a, "POST", "/_matrix/media/v3/upload", map[string]any{"while": "closing"}); status != http.StatusForbidden || answer["errcode"] != "M_FORBIDDEN" {
		t.Errorf("THE POINT: a closing owner's client uploaded: %d %v", status, answer)
	}
	// A sync reads on, but shows the owner as present to no one.
	if status, answer := clients_request(t, a, "GET", "/_matrix/client/v3/sync?timeout=0", nil); status != 200 {
		t.Fatalf("a closing owner's sync = %d %v", status, answer)
	}
	if _, _, connections := presence_user(alice.UID); slices.ContainsFunc(connections, func(c presence_connection) bool { return strings.HasPrefix(c.ID, "matrix:") }) {
		t.Errorf("THE POINT: a closing owner's sync made them present: %v", connections)
	}
	status, answer := clients_request(t, a, "GET", "/_matrix/client/v3/rooms/"+room+"/messages?dir=b&limit=50", nil)
	if status != 200 {
		t.Fatalf("a closing owner's read = %d %v", status, answer)
	}
	if strings.Contains(fmt.Sprint(answer["chunk"]), "while closing") {
		t.Error("THE POINT: a closing owner's event reached the room")
	}
	t.Cleanup(func() { db_open("db/users.db").exec("update users set status='active' where uid=?", alice.UID) })
	path := "/_matrix/client/v3/user/@alice:example.com/account_data/org.example.kept"
	if status, answer := clients_request(t, a, "PUT", path, map[string]any{"kept": true}); status != 200 {
		t.Fatalf("PUT = %d %v", status, answer)
	}
	if status, answer := clients_request(t, a, "GET", path, nil); status != 200 || answer["kept"] != true {
		t.Errorf("THE POINT: a closing owner's account data was dropped: %d %v", status, answer)
	}
	// Mid-restore, the owner's files are being replaced: none is opened.
	db_open("db/users.db").exec("update users set status='pending-restore' where uid=?", alice.UID)
	if db := clients_database("@alice:example.com"); db != nil {
		db.close()
		t.Error("THE POINT: a restoring owner's networks.db, which the restore is replacing, was opened")
	}
}

// TestClientsClosingAllowed: what a closing user's client may still do is
// named, and anything else that is not a read is refused, a route added later
// included.
func TestClientsClosingAllowed(t *testing.T) {
	for _, c := range []struct {
		method  string
		path    string
		allowed bool
	}{
		{"GET", "rooms/!r:example.com/messages", true},
		{"GET", "sync", true},
		{"POST", "sync", true},
		{"POST", "search", true},
		{"POST", "keys/query", true},
		{"POST", "keys/claim", false},
		{"PUT", "room_keys/keys", true},
		{"PUT", "user/@a:example.com/account_data/m.direct", true},
		{"PUT", "user/@a:example.com/rooms/!r:example.com/account_data/org.example", true},
		{"PUT", "user/@a:example.com/rooms/!r:example.com/tags/u.work", true},
		{"POST", "user/@a:example.com/filter", true},
		{"POST", "pushers/set", true},
		{"PUT", "pushrules/global/override/x", true},
		{"POST", "rooms/!r:example.com/forget", true},
		{"POST", "rooms/!r:example.com/receipt/m.read.private/$e", true},
		{"POST", "rooms/!r:example.com/report/$e", true},
		{"POST", "users/@b:example.com/report", true},
		{"DELETE", "devices/DEVICE", true},
		{"PUT", "devices/DEVICE", false},
		{"POST", "logout", true},
		{"POST", "delete_devices", true},
		{"PUT", "rooms/!r:example.com/send/m.room.message/t", false},
		{"PUT", "rooms/!r:example.com/state/m.room.topic/", false},
		{"PUT", "rooms/!r:example.com/redact/$e/t", false},
		{"POST", "rooms/!r:example.com/join", false},
		{"POST", "rooms/!r:example.com/leave", false},
		{"POST", "rooms/!r:example.com/invite", false},
		{"POST", "rooms/!r:example.com/upgrade", false},
		{"POST", "rooms/!r:example.com/receipt/m.read/$e", false},
		{"POST", "rooms/!r:example.com/read_markers", false},
		{"PUT", "rooms/!r:example.com/typing/@a:example.com", false},
		{"POST", "join/!r:example.com", false},
		{"POST", "knock/!r:example.com", false},
		{"POST", "createRoom", false},
		{"PUT", "profile/@a:example.com/displayname", false},
		{"PUT", "presence/@a:example.com/status", false},
		{"PUT", "sendToDevice/m.room.encrypted/t", false},
		{"POST", "keys/upload", false},
		{"POST", "keys/device_signing/upload", false},
		{"POST", "keys/signatures/upload", false},
		{"PUT", "directory/room/#a:example.com", false},
		{"PUT", "directory/list/room/!r:example.com", false},
		{"POST", "org.example.future/route", false},
	} {
		if got := clients_closing_allowed(c.method, strings.Split(c.path, "/")); got != c.allowed {
			t.Errorf("%s %s allowed = %v, want %v", c.method, c.path, got, c.allowed)
		}
	}
}

// TestClientsNotificationsKept: notifications are kept for an account only
// once a Matrix client is signed in to it.
func TestClientsNotificationsKept(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Invite: []id.UserID{"@root:example.com"}})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rooms_join(ctx, "@root:example.com", string(made.RoomID)); err != nil {
		t.Fatal(err)
	}
	kept := func() int64 {
		row, _ := db_user_brief(root, "networks").row("select count(*) as n from notifications where user='@root:example.com'")
		return row_int(row, "n")
	}
	if _, err := a.SendText(ctx, made.RoomID, "before"); err != nil {
		t.Fatal(err)
	}
	if kept() != 0 {
		t.Errorf("THE POINT: notifications kept for an account no client is signed in to: %d", kept())
	}
	clients_client(t, root, "m2", "@root:example.com", "ROOT")
	if _, err := a.SendText(ctx, made.RoomID, "after"); err != nil {
		t.Fatal(err)
	}
	if kept() != 1 {
		t.Errorf("notifications once a client is signed in = %d", kept())
	}
}

// TestClientsPositions: an order's position never goes back when its rows
// go - the invitations' when the invited user joins - so a client's token is
// never ahead of the server's.
func TestClientsPositions(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	clients_pending("!a:example.com", "@alice:example.com", "invite", "", "")
	clients_pending("!b:example.com", "@alice:example.com", "invite", "", "")
	before := sync_latest(alice).invites
	if before < 2 {
		t.Fatalf("invites position = %d after two invitations", before)
	}
	db_user_brief(alice, "networks").exec("delete from pending")
	if after := sync_latest(alice).invites; after != before {
		t.Errorf("invites position went from %d to %d when the rows went", before, after)
	}
	clients_pending("!c:example.com", "@alice:example.com", "invite", "", "")
	if next := sync_latest(alice).invites; next != before+1 {
		t.Errorf("the next invitation is at %d, want %d", next, before+1)
	}
}

// TestClientsPresenceConcurrent: presence recorded for one user from many
// goroutines at once keeps one row, each change at a new position, and never
// fails, as a delete and an insert racing did, taking the server down.
func TestClientsPresenceConcurrent(t *testing.T) {
	create_clients_test_env(t)
	before := sync_last(networks_database(), "presences")
	var group sync.WaitGroup
	for i := range 50 {
		group.Add(1)
		go func() {
			defer group.Done()
			clients_presence_record("@alice:example.com", []string{"online", "unavailable"}[i%2], fmt.Sprint(i), i%2 == 0)
		}()
	}
	group.Wait()
	if row, _ := networks_database().row("select count(*) as count from presences where user='@alice:example.com'"); row_int(row, "count") != 1 {
		t.Errorf("THE POINT: rows for one user = %v", row)
	}
	if sync_last(networks_database(), "presences") <= before {
		t.Error("THE POINT: the changes took no new position")
	}
}

// TestClientsReceipts: a receipt's thread is the room's main timeline or an
// event of the room, of an identifier's length; a public read receipt is
// kept only of a member joined now, as only one in the room tells it, while
// one who left keeps their own markers and private receipts; and markers set
// at once are kept none of them where one is refused.
func TestClientsReceipts(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	if _, err := o.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	hello, err := a.SendText(ctx, made.RoomID, "hello")
	if err != nil {
		t.Fatal(err)
	}
	later, err := a.SendText(ctx, made.RoomID, "later")
	if err != nil {
		t.Fatal(err)
	}
	receipt := func(kind string, event id.EventID, body map[string]any) (int, map[string]any) {
		t.Helper()
		return clients_request(t, o, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/receipt/"+kind+"/"+url.PathEscape(string(event)), body)
	}
	kept := func(kind string) int {
		row, _ := networks_database().row("select count(*) as count from receipts where room=? and user='@root:example.com' and type=?", room, kind)
		return int(row_int(row, "count"))
	}
	for _, c := range []struct {
		thread string
		status int
	}{
		{"$nothing:example.com", 400},
		{"$" + strings.Repeat("x", 300), 400},
		{"main", 200},
		{string(hello.EventID), 200},
	} {
		if status, body := receipt("m.read", later.EventID, map[string]any{"thread_id": c.thread}); status != c.status {
			t.Errorf("THE POINT: a receipt in thread %.40s = %d %v, want %d", c.thread, status, body, c.status)
		}
	}
	if n := kept("m.read"); n != 2 {
		t.Errorf("THE POINT: root's read receipts kept = %d, want the main timeline's and the thread's", n)
	}
	// An event of the room whose id is longer than an identifier may be, as
	// a server of the first room versions could name one.
	long := "$" + strings.Repeat("y", 300)
	networks_database().exec("insert into events (id, room, type, sender, depth, body, received) values (?, ?, 'm.room.message', '@alice:example.com', 1, '{}', 1)", long, room)
	if status, body := receipt("m.read", later.EventID, map[string]any{"thread_id": long}); status != 400 {
		t.Errorf("THE POINT: a receipt in a thread named past an identifier's length = %d %v", status, body)
	}

	// Root leaves: their markers and private receipts stay theirs, the room
	// is told of no read of theirs.
	if _, err := o.LeaveRoom(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	before := kept("m.read")
	if status, body := receipt("m.read", hello.EventID, nil); status != 403 {
		t.Errorf("THE POINT: a read receipt from root, who left = %d %v", status, body)
	}
	for _, kind := range []string{"m.read.private", "m.fully_read"} {
		if status, body := receipt(kind, hello.EventID, nil); status != 200 {
			t.Errorf("THE POINT: root's own %s, having left = %d %v", kind, status, body)
		}
	}
	if status, body := clients_request(t, o, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/read_markers", map[string]any{"m.fully_read": string(later.EventID), "m.read": string(later.EventID)}); status != 403 {
		t.Errorf("THE POINT: read markers with a read receipt from root, who left = %d %v", status, body)
	}
	if marker := string(clients_setting("@root:example.com", room, "m.fully_read")); !strings.Contains(marker, string(hello.EventID)) {
		t.Errorf("THE POINT: markers refused moved root's fully read marker to %s", marker)
	}
	if n := kept("m.read"); n != before {
		t.Errorf("THE POINT: root's read receipts went from %d to %d having left", before, n)
	}
}

// TestClientsPresenceShared: someone's presence is answered to themselves
// and to those sharing a joined room with them, as /sync shows it, and to
// no one else.
func TestClientsPresenceShared(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	asked := func(person string) int {
		t.Helper()
		status, _ := clients_request(t, o, "GET", "/_matrix/client/v3/presence/"+url.PathEscape(person)+"/status", nil)
		return status
	}
	if status := asked("@alice:example.com"); status != 403 {
		t.Errorf("THE POINT: root, sharing no room with alice, asked her presence: %d", status)
	}
	if status := asked("@stranger:example.org"); status != 403 {
		t.Errorf("THE POINT: root asked a stranger's presence: %d", status)
	}
	if status := asked("@root:example.com"); status != 200 {
		t.Errorf("root asking his own presence = %d", status)
	}
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	if status := asked("@alice:example.com"); status != 200 {
		t.Errorf("CONTROL: root, in a room with alice, asking her presence = %d", status)
	}
	if _, err := o.LeaveRoom(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	if status := asked("@alice:example.com"); status != 403 {
		t.Errorf("THE POINT: root, having left the room he shared with alice, asked her presence: %d", status)
	}
}

// TestClientsForgetAgain: a room forgotten and then joined and left again is
// given as left, the mark naming the leave forgotten; and a mark from before
// marks named their leave is stale, and goes.
func TestClientsForgetAgain(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	shown := func(since string) bool {
		t.Helper()
		path := "/_matrix/client/v3/sync?timeout=0&filter=" + url.QueryEscape(`{"room":{"include_leave":true}}`)
		if since != "" {
			path += "&since=" + url.QueryEscape(since)
		}
		status, body := clients_request(t, o, "GET", path, nil)
		if status != 200 {
			t.Fatalf("sync = %d %v", status, body)
		}
		_, found := body["rooms"].(map[string]any)["leave"].(map[string]any)[string(room)]
		return found
	}
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	if _, err := o.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	if status, body := clients_request(t, o, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(string(room))+"/forget", map[string]any{}); status != 200 {
		t.Fatalf("forget = %d %v", status, body)
	}
	if shown("") {
		t.Error("CONTROL: the room forgotten is given as left")
	}
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	start, err := o.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	if !shown(start.NextBatch) {
		t.Error("THE POINT: the room joined and left again after it was forgotten is not given as left")
	}

	// A mark naming no leave.
	clients_setting_set("@root:example.com", string(room), "org.mochi.forgotten", json.RawMessage(`{"forgotten":true}`))
	if !shown("") {
		t.Error("THE POINT: a mark naming no leave hid the room")
	}
	if clients_setting("@root:example.com", string(room), "org.mochi.forgotten") != nil {
		t.Error("THE POINT: the stale mark was kept")
	}
}

// TestClientsRestoring: a client of a user whose files a restore is
// replacing is asked to come back later, keeping its session, and their
// files are not opened.
func TestClientsRestoring(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	db_open("db/users.db").exec("update users set status='pending-restore' where uid=?", alice.UID)
	t.Cleanup(func() { db_open("db/users.db").exec("update users set status='active' where uid=?", alice.UID) })
	request := httptest.NewRequest("GET", "http://example.com/_matrix/client/v3/account/whoami", nil)
	request.Header.Set("Authorization", "Bearer "+a.AccessToken)
	response, err := clients_transport{}.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	var body map[string]any
	json.NewDecoder(response.Body).Decode(&body)
	if response.StatusCode != 503 || body["errcode"] != "M_UNKNOWN" || response.Header.Get("Retry-After") == "" {
		t.Errorf("THE POINT: a restoring user's client = %d %v %v", response.StatusCode, body, response.Header)
	}
}

// TestClientsSyncLimit: a filter's timeline limit is held to a page of
// history's, however large it asks, the room marked limited.
func TestClientsSyncLimit(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	made, err := a.CreateRoom(t.Context(), &mautrix.ReqCreateRoom{Preset: "private_chat"})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	for i := range clients_history_maximum + 5 {
		if _, err := rooms_message(t.Context(), "m1", "@alice:example.com", room, "m.room.message", map[string]any{"msgtype": "m.text", "body": fmt.Sprint("said ", i)}, ""); err != nil {
			t.Fatal(err)
		}
	}
	status, body := clients_request(t, a, "GET", "/_matrix/client/v3/sync?timeout=0&filter="+url.QueryEscape(`{"room":{"timeline":{"limit":9223372036854775807}}}`), nil)
	if status != 200 {
		t.Fatalf("sync = %d %v", status, body)
	}
	timeline := body["rooms"].(map[string]any)["join"].(map[string]any)[room].(map[string]any)["timeline"].(map[string]any)
	if events := timeline["events"].([]any); len(events) != clients_history_maximum || timeline["limited"] != true {
		t.Errorf("THE POINT: a sync asking every event of a room was given %d, limited %v, want %d and limited", len(events), timeline["limited"], clients_history_maximum)
	}
}

// TestClientsSlidingBounded: a sliding sync asking for more lists, ranges or
// state entries than a connection holds, or too much in all, is refused; the
// same state entry asked by several lists, or by ranges overlapping, is held
// once; and a sign-in holds eight connections, the least recently used let
// go past them.
func TestClientsSlidingBounded(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	made, err := a.CreateRoom(t.Context(), &mautrix.ReqCreateRoom{Preset: "private_chat", Name: "Bounded"})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	refused := func(why string, body map[string]any) {
		t.Helper()
		if status, answer := clients_sliding(t, a, "", 0, body); status != 400 || answer["errcode"] != "M_INVALID_PARAM" {
			t.Errorf("THE POINT: %s = %d %v", why, status, answer)
		}
	}
	lists := map[string]any{}
	for i := range sliding_lists_maximum + 1 {
		lists[fmt.Sprint(i)] = map[string]any{"ranges": [][]int{{0, 0}}}
	}
	refused("a request with too many lists", map[string]any{"lists": lists})
	var ranges [][]int
	for range sliding_ranges_maximum + 1 {
		ranges = append(ranges, []int{0, 0})
	}
	refused("a list with too many ranges", map[string]any{"lists": map[string]any{"all": map[string]any{"ranges": ranges}}})
	var state [][]string
	for i := range sliding_state_maximum + 1 {
		state = append(state, []string{"m.room.name", fmt.Sprint(i)})
	}
	refused("a list asking too much state", map[string]any{"lists": map[string]any{"all": map[string]any{"ranges": [][]int{{0, 0}}, "required_state": state}}})
	refused("a subscription asking too much state", map[string]any{"room_subscriptions": map[string]any{room: map[string]any{"required_state": state}}})
	refused("a request asking too much in all", map[string]any{"room_subscriptions": map[string]any{room: map[string]any{"required_state": [][]string{{"m.room.name", strings.Repeat("x", sliding_request_maximum)}}}}})

	connections := func() *bounded[string, *sliding_connection] {
		held, _ := sliding_connections.get(token_hash(a.AccessToken))
		return held
	}
	twice := []string{"m.room.name", ""}
	if status, body := clients_sliding(t, a, "", 0, map[string]any{"conn_id": "once", "lists": map[string]any{
		"one": map[string]any{"ranges": [][]int{{0, 0}, {0, 0}}, "required_state": [][]string{twice, twice}},
		"two": map[string]any{"ranges": [][]int{{0, 0}}, "required_state": [][]string{twice}},
	}}); status != 200 {
		t.Fatalf("sliding sync = %d %v", status, body)
	}
	if held, _ := connections().get("once"); held == nil || held.rooms[room].state != `[["m.room.name",""]]` {
		t.Errorf("THE POINT: the state the room is held as asked for = %+v", held)
	}

	status, first := clients_sliding(t, a, "", 0, map[string]any{"conn_id": "first"})
	if status != 200 {
		t.Fatalf("sliding sync = %d %v", status, first)
	}
	for i := range sliding_connections_maximum {
		if status, body := clients_sliding(t, a, "", 0, map[string]any{"conn_id": fmt.Sprint("later ", i)}); status != 200 {
			t.Fatalf("sliding sync = %d %v", status, body)
		}
	}
	if n := connections().length(); n != sliding_connections_maximum {
		t.Errorf("THE POINT: the sign-in holds %d connections, want %d", n, sliding_connections_maximum)
	}
	if status, body := clients_sliding(t, a, fmt.Sprint(first["pos"]), 0, map[string]any{"conn_id": "first"}); status != 400 || body["errcode"] != "M_UNKNOWN_POS" {
		t.Errorf("THE POINT: the connection least recently used, past the bound = %d %v", status, body)
	}
}

// TestClientsHierarchyWalks: a user holds sixteen walks of spaces at most,
// the least recently used let go past them, and a walk past its time goes as
// another is kept, whether or not its client pages on.
func TestClientsHierarchyWalks(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	saved := clients_walks
	clients_walks = bounded_create[string, *bounded[string, *clients_walk]](clients_walkers_maximum, clients_walk_kept, nil)
	t.Cleanup(func() { clients_walks = saved })
	space, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: "Home", Preset: "public_chat", CreationContent: map[string]any{"type": "m.space"}})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"One", "Two"} {
		child, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Name: name, Preset: "public_chat"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := a.SendStateEvent(ctx, space.RoomID, event.StateSpaceChild, string(child.RoomID), map[string]any{"via": []string{"example.com"}}); err != nil {
			t.Fatal(err)
		}
	}
	walked := func(from string) (int, string) {
		t.Helper()
		path := "/_matrix/client/v1/rooms/" + url.PathEscape(string(space.RoomID)) + "/hierarchy?limit=1"
		if from != "" {
			path += "&from=" + url.QueryEscape(from)
		}
		status, body := clients_request(t, a, "GET", path, nil)
		next, _ := body["next_batch"].(string)
		return status, next
	}
	walks := func() int {
		held := clients_walks_of("@alice:example.com", false)
		if held == nil {
			return 0
		}
		return held.length()
	}
	_, first := walked("")
	var last string
	for range clients_walks_maximum {
		_, last = walked("")
	}
	if n := walks(); n != clients_walks_maximum {
		t.Errorf("THE POINT: alice holds %d walks, want %d", n, clients_walks_maximum)
	}
	if status, _ := walked(first); status != 400 {
		t.Errorf("THE POINT: the walk least recently used, past the bound, paged on = %d", status)
	}
	if status, _ := walked(last); status != 200 {
		t.Errorf("CONTROL: the latest walk paged on = %d", status)
	}

	clients_walks = bounded_create[string, *bounded[string, *clients_walk]](clients_walkers_maximum, clients_walk_kept, nil)
	clients_walks_of("@alice:example.com", true).put("past", &clients_walk{user: "@alice:example.com"}, time.Millisecond)
	time.Sleep(10 * time.Millisecond)
	walked("")
	if n := walks(); n != 1 {
		t.Errorf("THE POINT: a walk past its time kept as another is: %d walks, want 1", n)
	}
}

// TestClientsInvitationWithdrawn: a room no one here is joined to, held for
// an invitation still pending, takes the invitee's member event from a
// server in it, so the invitation withdrawn reaches them and their sync
// gives the room left; nothing else of the room is taken.
func TestClientsInvitationWithdrawn(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	invitee, bob := "@root:example.com", r.user("bob")
	room := r.room("Withdrawn", "public")
	if _, err := a.JoinRoom(ctx, room, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.InviteUser(ctx, id.RoomID(room), &mautrix.ReqInviteUser{UserID: id.UserID(invitee)}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.LeaveRoom(ctx, id.RoomID(room)); err != nil {
		t.Fatal(err)
	}
	if rooms_local(room) != "" || rooms_membership(room, invitee) != spec.Invite {
		t.Fatalf("CONTROL: the room here = %q, root's membership %q", rooms_local(room), rooms_membership(room, invitee))
	}
	wait(t, "alice's leave at bob's server", func() bool {
		for _, e := range r.received_of(spec.MRoomMember, "@alice:example.com") {
			if membership, _ := e.Membership(); membership == spec.Leave && e.RoomID().String() == room {
				return true
			}
		}
		return false
	})
	start, err := o.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil || start.Rooms.Invite[id.RoomID(room)] == nil {
		t.Fatalf("CONTROL: root's invitation = %+v %v", start.Rooms, err)
	}
	unheard := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "unheard"})
	if result, _ := r.push(t, "unheard", unheard)[unheard.EventID()].(map[string]any); result["error"] == nil || rooms_known(unheard.EventID()) {
		t.Errorf("THE POINT: a message of a room held only for an invitation = %v, taken %v", result, rooms_known(unheard.EventID()))
	}
	withdrawn := r.event(room, bob, spec.MRoomMember, &invitee, map[string]any{"membership": "leave"})
	r.lock.Lock()
	asked := len(r.asked)
	r.lock.Unlock()
	if result, _ := r.push(t, "withdrawn", withdrawn)[withdrawn.EventID()].(map[string]any); result["error"] != nil {
		t.Errorf("THE POINT: the invitation's withdrawal = %v", result)
	}
	after, err := o.SyncRequest(ctx, 0, start.NextBatch, "", false, "")
	if err != nil || !clients_left_with(after, room, invitee) {
		t.Errorf("THE POINT: root's sync after the invitation was withdrawn = %+v %v", after.Rooms, err)
	}
	if full, err := o.SyncRequest(ctx, 0, "", "", false, ""); err != nil || full.Rooms.Invite[id.RoomID(room)] != nil {
		t.Errorf("THE POINT: the withdrawn invitation is still given = %+v %v", full.Rooms, err)
	}
	// What the withdrawal follows is had only as the state it needs, never
	// asked for to be taken into the room.
	r.lock.Lock()
	filled := slices.ContainsFunc(r.asked[asked:], func(request string) bool { return strings.Contains(request, "/get_missing_events/") })
	r.lock.Unlock()
	if filled {
		t.Error("THE POINT: the events the withdrawal follows were asked for to be taken into the room")
	}
}

// TestClientsNearestRemoteSeen: another server's answer to the event nearest
// a time is taken only where the user may see it, and is asked for only
// for a user in the room now.
func TestClientsNearestRemoteSeen(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	bob := r.user("bob")
	empty := ""
	past := func(name string, visibility string) (string, gomatrixserverlib.PDU) {
		t.Helper()
		room := r.room(name, "public")
		r.event(room, bob, spec.MRoomHistoryVisibility, &empty, map[string]any{"history_visibility": visibility})
		time.Sleep(2 * time.Millisecond)
		early := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "early"})
		for i := range rooms_history + 5 {
			time.Sleep(time.Millisecond)
			r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": fmt.Sprint("later ", i)})
		}
		return room, early
	}
	nearest := func(cli *mautrix.Client, room string, early gomatrixserverlib.PDU) (int, map[string]any) {
		return clients_request(t, cli, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(room)+"/timestamp_to_event?ts="+strconv.FormatInt(int64(early.OriginServerTS()), 10)+"&dir=b", nil)
	}

	// History for the joined: the answer is not the user's to see.
	hidden, early := past("Hidden past", "joined")
	if _, err := a.JoinRoom(ctx, hidden, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	if status, body := nearest(a, hidden, early); body["event_id"] == early.EventID() {
		t.Errorf("THE POINT: alice was answered an event from before she joined a room for the joined: %d %v", status, body)
	}

	// One who left: the room's servers are not asked.
	shared, early := past("Shared past", "shared")
	for _, cli := range []*mautrix.Client{a, o} {
		if _, err := cli.JoinRoom(ctx, shared, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := o.LeaveRoom(ctx, id.RoomID(shared)); err != nil {
		t.Fatal(err)
	}
	asked := func() int {
		r.lock.Lock()
		defer r.lock.Unlock()
		n := 0
		for _, request := range r.asked {
			if strings.Contains(request, "/timestamp_to_event/") {
				n++
			}
		}
		return n
	}
	before := asked()
	if status, body := nearest(o, shared, early); status != 404 || asked() != before {
		t.Errorf("THE POINT: root, who left, had the room's servers asked: %d %v, asked %d times", status, body, asked()-before)
	}
	if status, body := nearest(a, shared, early); status != 200 || body["event_id"] != early.EventID() {
		t.Errorf("CONTROL: alice, in the room, asking the event nearest a time of its past = %d %v", status, body)
	}
}

// TestClientsReadablePages: a page read short of what the user may see, at
// the scan's end, ends where the reading stopped, so paging on reaches what
// lies past the events read there that are not theirs to see: in /messages
// and in search, a room read to its scan's end keeping any other room's
// matches below where it stopped for a later page.
func TestClientsReadablePages(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	saved := clients_scan
	clients_scan = 5
	t.Cleanup(func() { clients_scan = saved })
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: []*event.Event{{Type: event.StateHistoryVisibility, StateKey: new(string), Content: event.Content{Raw: map[string]any{"history_visibility": "joined"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	said := func(body string) {
		t.Helper()
		if _, err := a.SendText(ctx, room, body); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	said("alpha in")
	if _, err := o.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	for i := range 2 * clients_scan {
		said(fmt.Sprint("alpha out ", i))
	}
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	said("alpha back")
	if bodies, _ := clients_readable_by(t, o, room); !slices.Equal(bodies, []string{"alpha in", "alpha back"}) {
		t.Errorf("THE POINT: paging back past more unseen events than one page reads gives %v", bodies)
	}
	var found []string
	next := ""
	for range 20 {
		path := "/_matrix/client/v3/search"
		if next != "" {
			path += "?next_batch=" + url.QueryEscape(next)
		}
		status, body := clients_request(t, o, "POST", path, map[string]any{"search_categories": map[string]any{"room_events": map[string]any{"search_term": "alpha"}}})
		if status != 200 {
			t.Fatalf("search = %d %v", status, body)
		}
		events := body["search_categories"].(map[string]any)["room_events"].(map[string]any)
		for _, result := range events["results"].([]any) {
			found = append(found, fmt.Sprint(result.(map[string]any)["result"].(map[string]any)["content"].(map[string]any)["body"]))
		}
		next, _ = events["next_batch"].(string)
		if next == "" {
			break
		}
	}
	if !slices.Equal(found, []string{"alpha back", "alpha in"}) {
		t.Errorf("THE POINT: paging a search past more unseen matches than one page reads finds %v", found)
	}
}

// TestClientsRelationsNarrowed: the events relating to one are read through
// their relations, by the relation and type asked, so a page holds the
// newest of those however many others relate to it or come after; it pages
// on from where its reading stopped; an event of another room naming it is
// not among them; and a redacted event relates to nothing its content named.
func TestClientsRelationsNarrowed(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	hello, err := a.SendText(ctx, room, "hello")
	if err != nil {
		t.Fatal(err)
	}
	edit, err := a.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": "* hi", "m.new_content": map[string]any{"msgtype": "m.text", "body": "hi"}, "m.relates_to": map[string]any{"rel_type": "m.replace", "event_id": hello.EventID}})
	if err != nil {
		t.Fatal(err)
	}
	var reactions []id.EventID
	for i := range 6 {
		sent, err := o.SendMessageEvent(ctx, room, event.EventReaction, map[string]any{"m.relates_to": map[string]any{"rel_type": "m.annotation", "event_id": hello.EventID, "key": strconv.Itoa(i)}})
		if err != nil {
			t.Fatal(err)
		}
		reactions = append(reactions, sent.EventID)
	}
	if _, err := o.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": "in a thread", "m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": hello.EventID}}); err != nil {
		t.Fatal(err)
	}
	elsewhere, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendMessageEvent(ctx, elsewhere.RoomID, event.EventReaction, map[string]any{"m.relates_to": map[string]any{"rel_type": "m.annotation", "event_id": hello.EventID, "key": "x"}}); err != nil {
		t.Fatal(err)
	}
	// Fewer events are read a page than come after the edit, so reading the
	// timeline and sorting after would find it on no page.
	saved := clients_scan
	clients_scan = 3
	t.Cleanup(func() { clients_scan = saved })
	related := func(rest string) ([]string, string) {
		t.Helper()
		status, body := clients_request(t, a, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/relations/"+url.PathEscape(string(hello.EventID))+rest, nil)
		if status != 200 {
			t.Fatalf("relations%s = %d %v", rest, status, body)
		}
		var ids []string
		for _, e := range body["chunk"].([]any) {
			ids = append(ids, e.(map[string]any)["event_id"].(string))
		}
		next, _ := body["next_batch"].(string)
		return ids, next
	}
	if found, _ := related("/m.replace"); !slices.Equal(found, []string{string(edit.EventID)}) {
		t.Errorf("THE POINT: the edits past more reactions than a page reads = %v, want %s", found, edit.EventID)
	}
	if found, _ := related("/m.annotation/m.room.message"); len(found) != 0 {
		t.Errorf("THE POINT: annotations of a type none has = %v", found)
	}
	// Paged, newest first, each page on from where the last stopped.
	var paged []string
	next := ""
	for range 6 {
		query := "/m.annotation/m.reaction?limit=2"
		if next != "" {
			query += "&from=" + url.QueryEscape(next)
		}
		found, more := related(query)
		paged = append(paged, found...)
		if next = more; next == "" {
			break
		}
	}
	want := []string{}
	for i := len(reactions) - 1; i >= 0; i-- {
		want = append(want, string(reactions[i]))
	}
	if !slices.Equal(paged, want) {
		t.Errorf("THE POINT: the reactions paged = %v, want %v", paged, want)
	}
	// A reaction redacted relates to nothing.
	if _, err := o.RedactEvent(ctx, room, reactions[5], mautrix.ReqRedact{}); err != nil {
		t.Fatal(err)
	}
	if found, _ := related("/m.annotation?limit=2"); !slices.Equal(found, []string{string(reactions[4]), string(reactions[3])}) {
		t.Errorf("THE POINT: the reactions once the newest was redacted = %v", found)
	}
	// A redaction in another room naming it is not its redaction; its own
	// redaction is not among what relates to it.
	if _, err := a.RedactEvent(ctx, elsewhere.RoomID, hello.EventID, mautrix.ReqRedact{}); err != nil {
		t.Fatal(err)
	}
	if stored := rooms_event(string(hello.EventID)); stored == nil || stored.Redacted() || clients_redaction(stored) != nil {
		t.Errorf("THE POINT: a redaction in another room taken as the event's: %v", stored)
	}
	redaction, err := a.RedactEvent(ctx, room, hello.EventID, mautrix.ReqRedact{})
	if err != nil {
		t.Fatal(err)
	}
	if stored := rooms_event(string(hello.EventID)); stored == nil || clients_redaction(stored) == nil || clients_redaction(stored).EventID() != string(redaction.EventID) {
		t.Errorf("CONTROL: the event's own redaction is not found")
	}
	if found, _ := related(""); slices.Contains(found, string(redaction.EventID)) {
		t.Errorf("THE POINT: the event's redaction is among what relates to it: %v", found)
	}
}

// TestClientsThreadsPaged: a room's threads are listed a page at a time, the
// one with the latest reply first, each once, a page going on from where the
// last stopped.
func TestClientsThreadsPaged(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	var roots []id.EventID
	for _, body := range []string{"one", "two", "three"} {
		sent, err := a.SendText(ctx, room, body)
		if err != nil {
			t.Fatal(err)
		}
		roots = append(roots, sent.EventID)
	}
	// Replies to one, two, one, three, two: two has the latest, then three,
	// then one.
	for _, i := range []int{0, 1, 0, 2, 1} {
		if _, err := o.SendMessageEvent(ctx, room, event.EventMessage, map[string]any{"msgtype": "m.text", "body": "reply", "m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": roots[i]}}); err != nil {
			t.Fatal(err)
		}
	}
	threads := func(query string) ([]string, string) {
		t.Helper()
		status, body := clients_request(t, a, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/threads"+query, nil)
		if status != 200 {
			t.Fatalf("threads = %d %v", status, body)
		}
		var ids []string
		for _, e := range body["chunk"].([]any) {
			ids = append(ids, e.(map[string]any)["event_id"].(string))
		}
		next, _ := body["next_batch"].(string)
		return ids, next
	}
	want := []string{string(roots[1]), string(roots[2]), string(roots[0])}
	if found, next := threads(""); !slices.Equal(found, want) || next != "" {
		t.Errorf("THE POINT: the threads on one page = %v %q, want %v", found, next, want)
	}
	var paged []string
	next := ""
	for range 6 {
		query := "?limit=1"
		if next != "" {
			query += "&from=" + url.QueryEscape(next)
		}
		found, more := threads(query)
		paged = append(paged, found...)
		if next = more; next == "" {
			break
		}
	}
	if !slices.Equal(paged, want) {
		t.Errorf("THE POINT: the threads paged one at a time = %v, want %v", paged, want)
	}
}

// TestClientsNearestByTime: the event nearest a time is found by the time
// each event is kept with, a page at a time past those the user may not
// read; where several share a time, the earlier in the room's order going
// forward and the later going back.
func TestClientsNearestByTime(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat", InitialState: []*event.Event{{Type: event.StateHistoryVisibility, StateKey: new(string), Content: event.Content{Raw: map[string]any{"history_visibility": "joined"}}}}})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	var said []id.EventID
	for i := range 110 {
		sent, err := a.SendText(ctx, room, fmt.Sprintf("said %d", i))
		if err != nil {
			t.Fatal(err)
		}
		said = append(said, sent.EventID)
	}
	joined, err := o.JoinRoomByID(ctx, room)
	if err != nil {
		t.Fatal(err)
	}
	nearest := func(cli *mautrix.Client, when int64, direction string) (int, string) {
		t.Helper()
		status, body := clients_request(t, cli, "GET", "/_matrix/client/v1/rooms/"+url.PathEscape(string(room))+"/timestamp_to_event?ts="+strconv.FormatInt(when, 10)+"&dir="+direction, nil)
		found, _ := body["event_id"].(string)
		return status, found
	}
	first := int64(rooms_event(string(said[0])).OriginServerTS())
	// Root may read nothing said before they joined: going forward from its
	// start, the first they may read is their own joining, past more events
	// than a page reads.
	var join string
	if state := rooms_current_view(string(room)); state != nil {
		join = state[rooms_key(spec.MRoomMember, "@root:example.com")]
	}
	if join == "" || joined == nil {
		t.Fatal("CONTROL: root's join is not held")
	}
	if status, found := nearest(o, first, "f"); status != 200 || found != join {
		t.Errorf("THE POINT: the first event root may read after a time = %d %s, want their join %s", status, found, join)
	}
	if status, found := nearest(a, first, "f"); status != 200 || rooms_event(found) == nil || int64(rooms_event(found).OriginServerTS()) < first {
		t.Errorf("the first event alice may read after a time = %d %s", status, found)
	}
	// Three sharing a time later than any other.
	when := time.Now().UnixMilli() + 3600_000
	for _, id := range said[10:13] {
		networks_database().exec("update events set ts=? where id=?", when, string(id))
	}
	if status, found := nearest(a, when, "f"); status != 200 || found != string(said[10]) {
		t.Errorf("THE POINT: forward among events sharing a time = %d %s, want the earliest %s", status, found, said[10])
	}
	if status, found := nearest(a, when, "b"); status != 200 || found != string(said[12]) {
		t.Errorf("THE POINT: back among events sharing a time = %d %s, want the latest %s", status, found, said[12])
	}
}

// TestClientsBackfillBelowZero: history fetched from other servers is put
// below the timeline at positions under 0, which stands for an event not in
// it, however low the timeline begins.
func TestClientsBackfillBelowZero(t *testing.T) {
	create_clients_test_env(t)
	db := networks_database()
	db.exec("delete from stream")
	rooms_below("!r:example.org", []string{"$a", "$b"})
	db.exec("insert into stream (room, event) values ('!r:example.org', '$live')")
	rooms_below("!r:example.org", []string{"$c", "$d"})
	for _, event := range []string{"$a", "$b", "$c", "$d"} {
		if position := clients_position(event); position >= 0 {
			t.Errorf("THE POINT: %s fetched from the past is at position %d, which is not below the timeline or reads as not in it", event, position)
		}
	}
	if clients_position("$c") >= clients_position("$a") || clients_position("$a") >= clients_position("$b") {
		t.Errorf("the history's order: a %d, b %d, c %d", clients_position("$a"), clients_position("$b"), clients_position("$c"))
	}
}

// TestClientsSyncLeftFiltered: a left room's timeline is given as the
// filter's timeline settings say, as a joined room's is, and says it was cut
// where it was; a leave of a room this server keeps nothing of is filtered
// too.
func TestClientsSyncLeftFiltered(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	room := made.RoomID
	if _, err := o.JoinRoomByID(ctx, room); err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{"one", "two", "three"} {
		if _, err := a.SendText(ctx, room, body); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := o.LeaveRoom(ctx, room); err != nil {
		t.Fatal(err)
	}
	synced := func(filter map[string]any) map[string]any {
		t.Helper()
		status, body := clients_request(t, o, "GET", "/_matrix/client/v3/sync?filter="+url.QueryEscape(json_encode(filter)), nil)
		if status != 200 {
			t.Fatalf("sync = %d %v", status, body)
		}
		left, _ := body["rooms"].(map[string]any)["leave"].(map[string]any)
		return left
	}
	left := synced(map[string]any{"room": map[string]any{"include_leave": true, "timeline": map[string]any{"limit": 2, "not_types": []string{"m.room.message"}}}})
	entry, _ := left[string(room)].(map[string]any)
	if entry == nil {
		t.Fatalf("CONTROL: the left room is not in the sync: %v", left)
	}
	timeline := entry["timeline"].(map[string]any)
	var kinds []string
	for _, e := range timeline["events"].([]any) {
		kinds = append(kinds, e.(map[string]any)["type"].(string))
	}
	if slices.Contains(kinds, "m.room.message") || !slices.Contains(kinds, "m.room.member") {
		t.Errorf("THE POINT: the left room's timeline under a filter leaving out messages = %v", kinds)
	}
	if timeline["limited"] != true {
		t.Errorf("THE POINT: the left room's timeline cut at its limit says it was not: %v", timeline)
	}

	// A room this server keeps nothing of, left before it was ever held.
	gone := "!gone:example.org"
	clients_pending(gone, "@root:example.com", spec.Leave, "", json_encode([]any{map[string]any{"type": "m.room.member", "sender": "@root:example.com", "state_key": "@root:example.com", "event_id": "$left", "content": map[string]any{"membership": "leave"}}}))
	for _, c := range []struct {
		filter map[string]any
		count  int
	}{
		{map[string]any{"room": map[string]any{"include_leave": true}}, 1},
		{map[string]any{"room": map[string]any{"include_leave": true, "timeline": map[string]any{"types": []string{"m.room.message"}}}}, 0},
	} {
		entry, _ := synced(c.filter)[gone].(map[string]any)
		if entry == nil {
			t.Fatalf("CONTROL: the room left before it was held is not in the sync")
		}
		if events := entry["timeline"].(map[string]any)["events"].([]any); len(events) != c.count {
			t.Errorf("THE POINT: the leave of a room not held under %v = %v", c.filter, events)
		}
	}
}

// TestRulesWeighedOutsideTheHold: the events a room takes, built here or sent
// by another server, are weighed against its members' push rules once the
// room is let go, so no event of the room waits on the weighing, and the
// syncs they concern are woken after that, their counts holding the
// notification.
func TestRulesWeighedOutsideTheHold(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Invite: []id.UserID{"@root:example.com"}, IsDirect: true})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	if _, err := o.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	remote := r.room("Remote", "public")
	if _, err := o.JoinRoom(ctx, remote, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	// While watched, each time root's syncs are woken, what they would count
	// of the room watched, and whether it is held, are noted.
	var lock sync.Mutex
	watched := ""
	var counts []int64
	var held []bool
	clients_woken = func(user string) {
		lock.Lock()
		defer lock.Unlock()
		if user != "@root:example.com" || watched == "" {
			return
		}
		free := false
		if value, found := rooms_locks.Load(watched); found {
			if free = value.(*sync.Mutex).TryLock(); free {
				value.(*sync.Mutex).Unlock()
			}
		}
		count, _ := notifications_counts(user, watched)
		counts, held = append(counts, count), append(held, !free)
	}
	t.Cleanup(func() { clients_woken = nil })
	// Root's sync, synced up to now, waiting for what comes, the room watched
	// meanwhile; act brings it, and the sync's answer is handed back.
	since := ""
	waited := func(room string, act func()) *mautrix.RespSync {
		t.Helper()
		for range 2 {
			caught, err := o.SyncRequest(ctx, 0, since, "", false, "")
			if err != nil {
				t.Fatal(err)
			}
			since = caught.NextBatch
			presence_settle()
		}
		done := make(chan *mautrix.RespSync, 1)
		go func() {
			answer, _ := o.SyncRequest(ctx, 10000, since, "", false, "")
			done <- answer
		}()
		for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(5 * time.Millisecond) {
			clients_waking_lock.Lock()
			waiting := clients_waking["@root:example.com"] != nil
			clients_waking_lock.Unlock()
			if waiting {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("CONTROL: root's sync never waited")
			}
		}
		lock.Lock()
		watched, counts, held = room, nil, nil
		lock.Unlock()
		act()
		select {
		case answer := <-done:
			lock.Lock()
			watched = ""
			lock.Unlock()
			if answer != nil {
				since = answer.NextBatch
			}
			return answer
		case <-time.After(10 * time.Second):
			t.Fatal("root's sync was never woken")
		}
		return nil
	}
	unread := func(room string, answer *mautrix.RespSync) int64 {
		if answer == nil || answer.Rooms.Join[id.RoomID(room)] == nil || answer.Rooms.Join[id.RoomID(room)].UnreadNotifications == nil {
			return -1
		}
		return int64(answer.Rooms.Join[id.RoomID(room)].UnreadNotifications.NotificationCount)
	}

	before := notifications_unread(t, "@root:example.com", made.RoomID)
	answer := waited(room, func() {
		version := rooms_version(room)
		var out rooms_outbox
		rooms_hold(room, func() {
			message, failure := rooms_build(version, room, "@alice:example.com", "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "weigh me"})
			if failure == nil {
				failure = rooms_commit(version, message, &out)
			}
			err = failure
		})
		if err != nil {
			t.Fatal(err)
		}
		if notifications_unread(t, "@root:example.com", made.RoomID) != before {
			t.Error("THE POINT: the event was weighed for root before the room was let go")
		}
		out.flush()
	})
	if notifications_unread(t, "@root:example.com", made.RoomID) != before+1 {
		t.Errorf("THE POINT: the event was never weighed for root: %d unread", notifications_unread(t, "@root:example.com", made.RoomID))
	}
	lock.Lock()
	if unread(room, answer) != before+1 || len(counts) == 0 || counts[0] != before+1 || held[0] {
		t.Errorf("THE POINT: root's sync was woken by an event built here with %v unread, the room held %v, and answered %d; want %d, not held", counts, held, unread(room, answer), before+1)
	}
	lock.Unlock()

	before = notifications_unread(t, "@root:example.com", id.RoomID(remote))
	answer = waited(remote, func() {
		r.push(t, "weighed", r.event(remote, r.user("bob"), "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "from afar"}))
	})
	lock.Lock()
	if unread(remote, answer) != before+1 || len(counts) == 0 || counts[0] != before+1 || held[0] {
		t.Errorf("THE POINT: root's sync was woken by an event another server sent with %v unread, the room held %v, and answered %d; want %d, not held", counts, held, unread(remote, answer), before+1)
	}
	lock.Unlock()
}

// TestRulesBounded: a rule's pattern, its conditions and a user's own rules
// are bounded, and a pattern kept past the bound matches nothing; a plain
// pattern is matched as an expression would match it, without one, and one
// with wildcards compiled once; a display name is text, not a pattern; and
// the push rules' paths with no scope or kind are only read.
func TestRulesBounded(t *testing.T) {
	_, root := create_clients_test_env(t)
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	put := func(kind string, rule string, body map[string]any) int {
		t.Helper()
		status, _ := clients_request(t, o, "PUT", "/_matrix/client/v3/pushrules/global/"+kind+"/"+rule, body)
		return status
	}
	conditions := func(n int, pattern string) []any {
		var out []any
		for range n {
			out = append(out, map[string]any{"kind": "event_match", "key": "content.body", "pattern": pattern})
		}
		return out
	}
	for _, c := range []struct {
		name   string
		kind   string
		body   map[string]any
		status int
	}{
		{"pattern at the bound", "content", map[string]any{"actions": []any{}, "pattern": strings.Repeat("a", rules_pattern_maximum)}, 200},
		{"pattern past the bound", "content", map[string]any{"actions": []any{}, "pattern": strings.Repeat("a", rules_pattern_maximum+1)}, 400},
		{"conditions at the bound", "override", map[string]any{"actions": []any{}, "conditions": conditions(rules_conditions_maximum, "x")}, 200},
		{"conditions past the bound", "override", map[string]any{"actions": []any{}, "conditions": conditions(rules_conditions_maximum+1, "x")}, 400},
		{"a condition's pattern past the bound", "override", map[string]any{"actions": []any{}, "conditions": conditions(1, strings.Repeat("*a", rules_pattern_maximum))}, 400},
		{"wildcards at the bound", "content", map[string]any{"actions": []any{}, "pattern": strings.Repeat("a*", rules_wildcards_maximum)}, 200},
		{"wildcards past the bound", "content", map[string]any{"actions": []any{}, "pattern": strings.Repeat("a*", rules_wildcards_maximum+1)}, 400},
		{"a condition's wildcards past the bound", "override", map[string]any{"actions": []any{}, "conditions": conditions(1, strings.Repeat("a?", rules_wildcards_maximum+1))}, 400},
		{"actions within the size", "override", map[string]any{"actions": []any{strings.Repeat("a", rules_body_maximum/2)}, "conditions": conditions(1, "x")}, 200},
		{"actions past the size", "override", map[string]any{"actions": []any{strings.Repeat("a", rules_body_maximum)}, "conditions": conditions(1, "x")}, 400},
		{"a condition's value past the size", "override", map[string]any{"actions": []any{}, "conditions": []any{map[string]any{"kind": "event_property_is", "key": "content.body", "value": strings.Repeat("a", rules_body_maximum)}}}, 400},
	} {
		if status := put(c.kind, strings.ReplaceAll(c.name, " ", "-"), c.body); status != c.status {
			t.Errorf("THE POINT: a rule with %s = %d, want %d", c.name, status, c.status)
		}
	}
	// The patterns of the user's own rules are bounded together, a rule
	// replacing one of theirs counted in its place, a condition's pattern as
	// a rule's own.
	spent := 0
	for _, list := range rules_rules("@root:example.com") {
		for _, rule := range list {
			if !rule.Default {
				spent += rules_cost(rule.Pattern, rule.Conditions)
			}
		}
	}
	filled := func(i int) string {
		return fmt.Sprintf("%03d", i) + strings.Repeat("b", rules_pattern_maximum-3)
	}
	n := 0
	for ; spent+rules_pattern_maximum <= rules_budget; n++ {
		if status := put("content", fmt.Sprintf("budget-%d", n), map[string]any{"actions": []any{}, "pattern": filled(n)}); status != 200 {
			t.Fatalf("a rule within the budget = %d", status)
		}
		spent += rules_pattern_maximum
	}
	if status := put("content", "past-the-budget", map[string]any{"actions": []any{}, "pattern": filled(n)}); status != 400 {
		t.Errorf("THE POINT: a rule taking the patterns past the budget = %d", status)
	}
	if status := put("override", "past-the-budget", map[string]any{"actions": []any{}, "conditions": conditions(1, filled(n))}); status != 400 {
		t.Errorf("THE POINT: a rule whose condition takes the patterns past the budget = %d", status)
	}
	if status := put("content", "budget-0", map[string]any{"actions": []any{}, "pattern": filled(n)}); status != 200 {
		t.Errorf("THE POINT: a rule replacing one of the user's at the budget = %d", status)
	}
	db := db_user_brief(root, "networks")
	db.exec("delete from rules where user='@root:example.com' and id like 'budget-%'")
	// Rules kept past the budget before it was set are left out as read.
	for i := range rules_budget/rules_pattern_maximum + 2 {
		db.exec("insert into rules (user, kind, id, priority, body, enabled) values ('@root:example.com', 'content', ?, ?, ?, 1)", fmt.Sprintf("kept-%d", i), i, json_encode(map[string]any{"actions": []any{}, "pattern": filled(i)}))
	}
	spent = 0
	for _, list := range rules_rules("@root:example.com") {
		for _, rule := range list {
			if !rule.Default {
				spent += rules_cost(rule.Pattern, rule.Conditions)
			}
		}
	}
	if spent > rules_budget {
		t.Errorf("THE POINT: the rules read hold %d bytes of pattern, past the budget of %d", spent, rules_budget)
	}
	db.exec("delete from rules where user='@root:example.com' and id like 'kept-%'")
	// A pattern searched for in a value, or one with wildcards, is matched
	// against the value's window alone, a display name too.
	far := strings.Repeat("x ", rules_window) + "alice"
	near := "alice " + strings.Repeat("x ", rules_window)
	if rules_word("alice", far) || rules_word("ali*", far) || rules_glob("*alice", far) {
		t.Error("THE POINT: a pattern was matched past the value's window")
	}
	if !rules_word("alice", near) || !rules_word("ali*", near) || !rules_glob("alice*", near) || !rules_glob(strings.Repeat("x*", rules_wildcards_maximum/2), far) {
		t.Error("a pattern within the value's window was not matched")
	}
	if rules_glob(strings.Repeat("x*", rules_wildcards_maximum+1), far) || rules_word(strings.Repeat("x*", rules_wildcards_maximum+1), far) {
		t.Error("THE POINT: a pattern with more wildcards than a rule may hold was matched")
	}
	shown := &rules_context{fields: map[string]any{"content.body": far}, name: "alice"}
	if shown.condition(map[string]any{"kind": "contains_display_name"}) {
		t.Error("THE POINT: a display name was found past the value's window")
	}
	if cut := rules_windowed(strings.Repeat("a", rules_window-1) + "é"); len(cut) != rules_window-1 {
		t.Errorf("the window cut a character: %d bytes", len(cut))
	}

	// A rule's actions, a default rule's too, are bounded the same way.
	for _, rule := range []string{"override/.m.rule.master", "override/actions-within-the-size"} {
		path := "/_matrix/client/v3/pushrules/global/" + rule + "/actions"
		if status, body := clients_request(t, o, "PUT", path, map[string]any{"actions": []any{strings.Repeat("a", rules_body_maximum)}}); status != 400 {
			t.Errorf("THE POINT: the actions of %s past the size = %d %v", rule, status, body)
		}
		if status, body := clients_request(t, o, "PUT", path, map[string]any{"actions": []any{"notify"}}); status != 200 {
			t.Errorf("the actions of %s within the size = %d %v", rule, status, body)
		}
	}
	// A rule kept past the size before rules were sized is left out, a
	// default rule's change with it, and one kept as null is read as none.
	large := json_encode(map[string]any{"actions": []any{strings.Repeat("a", rules_body_maximum)}, "conditions": []any{}})
	db.exec("insert into rules (user, kind, id, priority, body, enabled) values ('@root:example.com', 'override', 'kept-large', 0, ?, 1)", large)
	db.exec("update rules set body=? where user='@root:example.com' and kind='override' and id='.m.rule.master'", large)
	db.exec("insert into rules (user, kind, id, priority, body, enabled) values ('@root:example.com', 'override', '.m.rule.suppress_notices', 0, 'null', 0)")
	for _, rule := range rules_rules("@root:example.com")["override"] {
		switch rule.ID {
		case "kept-large":
			t.Errorf("THE POINT: a rule kept past the size was read")
		case ".m.rule.master":
			if len(rule.Actions) != 0 {
				t.Errorf("THE POINT: a default rule's change kept past the size was read: %d actions", len(rule.Actions))
			}
		case ".m.rule.suppress_notices":
			if rule.Enabled || len(rule.Actions) != 0 {
				t.Errorf("a default rule's change kept as null = %+v", rule)
			}
		}
	}
	if status, body := clients_request(t, o, "PUT", "/_matrix/client/v3/pushrules/global/override/.m.rule.suppress_notices/actions", map[string]any{"actions": []any{"notify"}}); status != 200 {
		t.Errorf("THE POINT: the actions of a rule kept as null = %d %v", status, body)
	}
	db.exec("delete from rules where user='@root:example.com' and id in ('kept-large', '.m.rule.master', '.m.rule.suppress_notices')")
	for i := db.integer("select count(*) from rules where user='@root:example.com' and id not like '.%'"); i < rules_maximum; i++ {
		db.exec("insert into rules (user, kind, id, priority, body, enabled) values ('@root:example.com', 'room', ?, 0, '{}', 1)", fmt.Sprintf("!filler%d:example.com", i))
	}
	if status := put("content", "one-more", map[string]any{"actions": []any{}, "pattern": "more"}); status != 400 {
		t.Errorf("THE POINT: a rule past the user's %d = %d", rules_maximum, status)
	}
	if status := put("content", "pattern-at-the-bound", map[string]any{"actions": []any{}, "pattern": "again"}); status != 200 {
		t.Errorf("THE POINT: a rule of the user's changed at their bound = %d", status)
	}
	for _, path := range []string{"/pushrules", "/pushrules/", "/pushrules/global", "/pushrules/global/"} {
		for _, method := range []string{"PUT", "POST", "DELETE"} {
			if status, body := clients_request(t, o, method, "/_matrix/client/v3"+path, map[string]any{}); status != http.StatusMethodNotAllowed || body["errcode"] != "M_UNRECOGNIZED" {
				t.Errorf("THE POINT: %s %s = %d %v", method, path, status, body)
			}
		}
	}

	// As the expressions they were matched by before.
	glob := func(pattern string, value string) bool {
		matched, _ := regexp.MatchString("(?is)^"+strings.NewReplacer(`\*`, ".*", `\?`, ".").Replace(regexp.QuoteMeta(pattern))+"$", value)
		return matched
	}
	word := func(pattern string, value string) bool {
		matched, _ := regexp.MatchString(`(?is)(^|\W)`+strings.NewReplacer(`\*`, `\S*`, `\?`, `\S`).Replace(regexp.QuoteMeta(pattern))+`(\W|$)`, value)
		return matched
	}
	values := []string{"", "alice", "Alice", "ALICE!", "hi alice", "hi alice.", "hi alices", "malice", "alice_x", "x_alice", "über alice", "aliceé", "éalice", "Kelvin", "kelvin", "ſ", "s", "straße", "STRASSE", "a.b", "a.b.c", "hello  world", "line\nalice", "naïve", "NAÏVE text", "1alice", "alice1", "alice-1", "alice\u212a", "\u017falice", "hi alice\u017f", "\u212a alice"}
	patterns := []string{"alice", "ALICE", "kelvin", "KELVIN", "s", "ſ", "straße", "a.b", "naïve", "hello", "world", "1", "-", "é", "über"}
	for _, pattern := range patterns {
		for _, value := range values {
			if got, want := rules_glob(pattern, value), glob(pattern, value); got != want {
				t.Errorf("THE POINT: the glob %q on %q = %v, the expression %v", pattern, value, got, want)
			}
			if got, want := rules_word(pattern, value), word(pattern, value); got != want {
				t.Errorf("THE POINT: the word %q in %q = %v, the expression %v", pattern, value, got, want)
			}
		}
	}
	long := strings.Repeat("a", rules_pattern_maximum+1)
	if rules_glob(long, long) || rules_word(long, long) || rules_glob(long+"*", long) || rules_word(long+"*", long) {
		t.Error("THE POINT: a pattern kept past the bound matched")
	}
	wildcard := "ali*?"
	expressions := rules_expressions.length()
	for range 3 {
		if !rules_glob(wildcard, "alice") || !rules_word(wildcard, "hi alice") {
			t.Errorf("the pattern %q matched nothing", wildcard)
		}
	}
	if added := rules_expressions.length() - expressions; added != 2 {
		t.Errorf("THE POINT: a pattern's expressions matched three times were compiled %d times, want once each", added)
	}
	rc := &rules_context{fields: map[string]any{"content.body": "abc"}, name: "a*"}
	if rc.condition(map[string]any{"kind": "contains_display_name"}) {
		t.Error("THE POINT: a display name was matched as a pattern")
	}
	rc.fields["content.body"] = "say a* now"
	if !rc.condition(map[string]any{"kind": "contains_display_name"}) {
		t.Error("THE POINT: a display name said was not found")
	}
}

// TestClientsNotificationsPaged: the notifications are paged from the last
// row read, shown or not, so a page whose events are all gone does not send
// the client back to the first; and a room forgotten takes its members'
// notifications with it.
func TestClientsNotificationsPaged(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Invite: []id.UserID{"@root:example.com"}, IsDirect: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := o.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	shown, err := a.SendText(ctx, made.RoomID, "shown")
	if err != nil {
		t.Fatal(err)
	}
	db := db_user_brief(root, "networks")
	db.exec("delete from notifications where event!=?", string(shown.EventID))
	for i := range 3 {
		db.exec("insert into notifications (user, room, event, position, actions, created) values ('@root:example.com', '!gone:example.org', ?, 1, '[\"notify\"]', 1)", fmt.Sprintf("$gone%d", i))
	}
	var seen []string
	from := ""
	for range 5 {
		path := "/_matrix/client/v3/notifications?limit=2"
		if from != "" {
			path += "&from=" + from
		}
		status, body := clients_request(t, o, "GET", path, nil)
		if status != 200 {
			t.Fatalf("notifications = %d %v", status, body)
		}
		for _, n := range body["notifications"].([]any) {
			seen = append(seen, n.(map[string]any)["event"].(map[string]any)["event_id"].(string))
		}
		next, _ := body["next_token"].(string)
		if next == "" || next == from || next == "0" {
			if next == "0" || (next != "" && next == from) {
				t.Errorf("THE POINT: a page of notifications whose events are gone goes on from %q", next)
			}
			break
		}
		from = next
	}
	if !slices.Equal(seen, []string{string(shown.EventID)}) {
		t.Errorf("THE POINT: the notifications paged = %v, want the one whose event is held", seen)
	}

	// Both leave and the room is forgotten: root's notification of it goes,
	// and what its events related to.
	if _, err := a.SendText(ctx, made.RoomID, "last"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendMessageEvent(ctx, made.RoomID, event.EventReaction, map[string]any{"m.relates_to": map[string]any{"rel_type": "m.annotation", "event_id": shown.EventID, "key": "+"}}); err != nil {
		t.Fatal(err)
	}
	if row, _ := db.row("select count(*) as n from notifications where room=?", string(made.RoomID)); row_int(row, "n") == 0 {
		t.Fatal("CONTROL: root has no notification of the room")
	}
	if row, _ := networks_database().row("select count(*) as n from relations where room=?", string(made.RoomID)); row_int(row, "n") == 0 {
		t.Fatal("CONTROL: the room's reaction relates to nothing")
	}
	for _, cli := range []*mautrix.Client{o, a} {
		if _, err := cli.LeaveRoom(ctx, made.RoomID); err != nil {
			t.Fatal(err)
		}
	}
	if row, _ := networks_database().row("select state from rooms where id=?", string(made.RoomID)); row_int(row, "state") != -1 {
		t.Fatalf("CONTROL: the room was not forgotten: %v", row)
	}
	if row, _ := db.row("select count(*) as n from notifications where room=?", string(made.RoomID)); row_int(row, "n") != 0 {
		t.Errorf("THE POINT: %d notifications of a forgotten room were kept", row_int(row, "n"))
	}
	if row, _ := networks_database().row("select count(*) as n from relations where room=?", string(made.RoomID)); row_int(row, "n") != 0 {
		t.Errorf("THE POINT: %d relations of a forgotten room were kept", row_int(row, "n"))
	}
}

// TestClientsUploadQuota: a file a client or an app sends through a hosted
// account is held to the user's storage quota as their other files are:
// charged once kept, and refused, kept nowhere, where it does not fit.
func TestClientsUploadQuota(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	saved := file_maximum_storage
	t.Cleanup(func() { file_maximum_storage = saved; storage_forget(alice.UID) })
	storage_forget(alice.UID)
	used, err := dir_size(user_storage_dir(alice))
	if err != nil {
		t.Fatal(err)
	}
	file_maximum_storage = used + 50
	upload := func(data string) (int, map[string]any) {
		t.Helper()
		request := httptest.NewRequest("POST", "http://example.com/_matrix/media/v3/upload?filename=a.txt", strings.NewReader(data))
		request.Header.Set("Authorization", "Bearer "+a.AccessToken)
		request.Header.Set("Content-Type", "text/plain")
		response, err := clients_transport{}.RoundTrip(request)
		if err != nil {
			t.Fatal(err)
		}
		var answer map[string]any
		body, _ := io.ReadAll(response.Body)
		json.Unmarshal(body, &answer)
		return response.StatusCode, answer
	}
	// The first, with nothing yet measured, is held to what the storage
	// holds.
	if status, answer := upload(strings.Repeat("w", 60)); status != http.StatusForbidden || answer["errcode"] != "M_RESOURCE_LIMIT_EXCEEDED" {
		t.Errorf("THE POINT: a first upload past the quota = %d %v", status, answer)
	}
	file_maximum_storage = used + 100
	if status, answer := upload(strings.Repeat("x", 60)); status != 200 || answer["content_uri"] == nil {
		t.Fatalf("CONTROL: an upload that fits = %d %v", status, answer)
	}
	if remaining, _ := storage_remaining(nil, alice); remaining > 40 {
		t.Errorf("THE POINT: the upload kept was not charged: %d left", remaining)
	}
	files := func() int {
		entries, _ := os.ReadDir(filepath.Dir(media_path(alice, "x")))
		return len(entries)
	}
	kept := files()
	if status, answer := upload(strings.Repeat("y", 60)); status != http.StatusForbidden || answer["errcode"] != "M_RESOURCE_LIMIT_EXCEEDED" {
		t.Errorf("THE POINT: an upload past the quota = %d %v", status, answer)
	}
	if files() != kept {
		t.Errorf("THE POINT: an upload refused left a file: %d, was %d", files(), kept)
	}
	// The same for what an app sends through a hosted account.
	if _, err := content_store(alice, "example.com", []byte(strings.Repeat("z", 60)), "text/plain", "b.txt"); !errors.Is(err, storage_exceeded) {
		t.Errorf("THE POINT: content_store past the quota: %v", err)
	}
	if _, err := xmpp_upload_store(alice, "", "example.com", []byte(strings.Repeat("z", 60)), "text/plain", "c.txt"); !errors.Is(err, storage_exceeded) {
		t.Errorf("THE POINT: xmpp_upload_store past the quota: %v", err)
	}
	if files() != kept {
		t.Errorf("THE POINT: the uploads refused left files: %d, was %d", files(), kept)
	}
}

// TestClientsPasswordLimited: a password tried on the Matrix client
// interface, to sign in or for an action that asks for it, counts against the
// sign-in limit per address and domain when it is wrong. A right one gives
// back its own try and forgives none of the wrong ones: a password of the
// caller's own account must not buy more guesses at someone else's.
func TestClientsPasswordLimited(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	db_open("db/users.db").exec("insert or ignore into handles (domain, name, user, kind, created) values ('example.com', 'alice', 'u-alice', 'handle', 1)")
	saved := rate_limit_login
	rate_limit_login = &rate_limiter{entries: make(map[string]*rate_limit_entry), limit: 2, window: 300}
	t.Cleanup(func() { rate_limit_login = saved })
	key := rate_limit_password_key("192.0.2.1", "example.com")
	password := password_mint(alice, "m1", "matrix", "Laptop")
	login := func(given string) (int, map[string]any) {
		return clients_request(t, nil, "POST", "/_matrix/client/v3/login", map[string]any{"type": "m.login.password", "identifier": map[string]any{"type": "m.id.user", "user": "alice"}, "password": given})
	}
	for range 2 {
		if status, _ := login("mochi-wrong"); status != http.StatusForbidden {
			t.Fatalf("CONTROL: a wrong password = %d", status)
		}
	}
	if status, body := login(password); status != http.StatusTooManyRequests || body["errcode"] != "M_LIMIT_EXCEEDED" || body["retry_after_ms"] == nil {
		t.Errorf("THE POINT: a password past the limit = %d %v", status, body)
	}
	rate_limit_login.reset(key)
	if status, body := login("mochi-wrong"); status != http.StatusForbidden {
		t.Fatalf("CONTROL: a wrong password after the wait = %d %v", status, body)
	}
	if status, body := login(password); status != 200 {
		t.Fatalf("CONTROL: the right password = %d %v", status, body)
	}
	if status, _ := login("mochi-wrong"); status != http.StatusForbidden {
		t.Errorf("THE POINT: a right password was charged as a wrong one: %d", status)
	}
	if status, body := login("mochi-wrong"); status != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a right password forgave the wrong one before it: %d %v", status, body)
	}

	// An action asking for the password counts against the same limit.
	rate_limit_login.reset(key)
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	clients_client(t, alice, "m1", "@alice:example.com", "PHONE")
	remove := func(given string) (int, map[string]any) {
		return clients_request(t, a, "DELETE", "/_matrix/client/v3/devices/PHONE", map[string]any{"auth": map[string]any{"type": "m.login.password", "password": given}})
	}
	for range 2 {
		if status, _ := remove("mochi-wrong"); status != http.StatusUnauthorized {
			t.Fatalf("CONTROL: a wrong password for an action = %d", status)
		}
	}
	if status, body := remove(password); status != http.StatusTooManyRequests || body["errcode"] != "M_LIMIT_EXCEEDED" {
		t.Errorf("THE POINT: a password for an action past the limit = %d %v", status, body)
	}
	rate_limit_login.reset(key)
	remove("mochi-wrong")
	if status, body := remove(password); status != 200 {
		t.Fatalf("CONTROL: the right password for an action = %d %v", status, body)
	}
	if !rate_limit_login.allow(key) {
		t.Error("THE POINT: a right password for an action was charged as a wrong one")
	}
	if rate_limit_login.allow(key) {
		t.Error("THE POINT: a right password for an action forgave the wrong one before it")
	}
}

// TestClientsMainReceipt: a client's receipt of the main timeline is kept as
// one, apart from its receipt of the whole room, as the specification holds
// them and as another server's are kept.
func TestClientsMainReceipt(t *testing.T) {
	alice, root := create_clients_test_env(t)
	ctx := t.Context()
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	o := clients_client(t, root, "m2", "@root:example.com", "ROOT")
	made, err := a.CreateRoom(ctx, &mautrix.ReqCreateRoom{Preset: "public_chat"})
	if err != nil {
		t.Fatal(err)
	}
	room := string(made.RoomID)
	if _, err := o.JoinRoomByID(ctx, made.RoomID); err != nil {
		t.Fatal(err)
	}
	first, err := a.SendText(ctx, made.RoomID, "first")
	if err != nil {
		t.Fatal(err)
	}
	second, err := a.SendText(ctx, made.RoomID, "second")
	if err != nil {
		t.Fatal(err)
	}
	start, err := o.SyncRequest(ctx, 0, "", "", false, "")
	if err != nil {
		t.Fatal(err)
	}
	receipt := func(event id.EventID, body map[string]any) {
		t.Helper()
		if status, answer := clients_request(t, o, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/receipt/m.read/"+url.PathEscape(string(event)), body); status != 200 {
			t.Fatalf("receipt = %d %v", status, answer)
		}
	}
	receipt(second.EventID, map[string]any{"thread_id": "main"})
	receipt(first.EventID, nil)
	rows, _ := networks_database().rows("select thread, event from receipts where room=? and user='@root:example.com' and type='m.read' order by thread", room)
	var kept []string
	for _, row := range rows {
		kept = append(kept, row_string(row, "thread")+"="+row_string(row, "event"))
	}
	if want := []string{"=" + string(first.EventID), "main=" + string(second.EventID)}; !slices.Equal(kept, want) {
		t.Errorf("THE POINT: root's receipts kept = %v, want %v", kept, want)
	}
	status, body := clients_request(t, o, "GET", "/_matrix/client/v3/sync?since="+url.QueryEscape(start.NextBatch), nil)
	if status != 200 {
		t.Fatalf("sync = %d %v", status, body)
	}
	threads := map[string]any{}
	joined, _ := body["rooms"].(map[string]any)["join"].(map[string]any)
	ephemeral, _ := joined[room].(map[string]any)["ephemeral"].(map[string]any)
	for _, e := range ephemeral["events"].([]any) {
		if e.(map[string]any)["type"] != "m.receipt" {
			continue
		}
		for event, kinds := range e.(map[string]any)["content"].(map[string]any) {
			if receipt, _ := kinds.(map[string]any)["m.read"].(map[string]any)["@root:example.com"].(map[string]any); receipt != nil {
				threads[event] = receipt["thread_id"]
			}
		}
	}
	if threads[string(second.EventID)] != "main" || threads[string(first.EventID)] != nil {
		t.Errorf("THE POINT: root's receipts as a sync gives them = %v", threads)
	}
}

// TestMatrixMainReceiptSent: a client's receipt of a room's main timeline is
// sent to the room's servers as one, apart from a receipt of the whole room,
// and its receipt of a thread with the thread's root.
func TestMatrixMainReceiptSent(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	ctx := t.Context()
	r := create_matrix_remote(t, gomatrixserverlib.RoomVersionV10)
	room := r.room("Read", "public")
	bob := r.user("bob")
	said := r.event(room, bob, "m.room.message", nil, map[string]any{"msgtype": "m.text", "body": "read me"})
	a := clients_client(t, alice, "m1", "@alice:example.com", "ALICE")
	if _, err := a.JoinRoom(ctx, room, &mautrix.ReqJoinRoom{Via: []string{string(r.name)}}); err != nil {
		t.Fatal(err)
	}
	if rooms_event(said.EventID()) == nil {
		t.Fatal("CONTROL: the message did not come with the join")
	}
	receipt := func(body map[string]any) {
		t.Helper()
		if status, answer := clients_request(t, a, "POST", "/_matrix/client/v3/rooms/"+url.PathEscape(room)+"/receipt/m.read/"+url.PathEscape(said.EventID()), body); status != 200 {
			t.Fatalf("receipt = %d %v", status, answer)
		}
	}
	receipt(map[string]any{"thread_id": "main"})
	wait(t, "the main timeline's receipt", func() bool { return len(r.edus_of("m.receipt")) >= 1 })
	receipt(nil)
	wait(t, "the whole room's receipt", func() bool { return len(r.edus_of("m.receipt")) >= 2 })
	receipt(map[string]any{"thread_id": said.EventID()})
	wait(t, "the thread's receipt", func() bool { return len(r.edus_of("m.receipt")) >= 3 })
	threads := []any{}
	for _, edu := range r.edus_of("m.receipt") {
		var content map[string]map[string]map[string]struct {
			Data map[string]any `json:"data"`
		}
		json.Unmarshal(edu.Content, &content)
		threads = append(threads, content[room]["m.read"]["@alice:example.com"].Data["thread_id"])
	}
	if len(threads) != 3 || threads[0] != "main" || threads[1] != nil || threads[2] != said.EventID() {
		t.Errorf("THE POINT: the receipts sent name the threads %v, want main, none and the thread's root", threads)
	}
}

// clients_minting_overlap runs first until it is about to mint its tokens
// (signin_minting), then second, until it ends or waits for the hold on a
// device (signin_device_hold), and lets first mint; it answers once both
// have ended. second must be a closure of the test, whose name
// signin_hold_waiting finds it by.
func clients_minting_overlap(t *testing.T, what string, first func(), second func()) {
	t.Helper()
	saved := signin_minting
	defer func() { signin_minting = saved }()
	reached, proceed := make(chan struct{}), make(chan struct{})
	var once sync.Once
	signin_minting = func() {
		arrived := false
		once.Do(func() { arrived = true })
		if arrived {
			close(reached)
			<-proceed
		}
	}
	done, ended := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		first()
	}()
	select {
	case <-reached:
	case <-done:
		t.Fatalf("CONTROL: %s: the first ended before its minting", what)
	case <-time.After(10 * time.Second):
		t.Fatalf("CONTROL: %s: the first did not reach its minting", what)
	}
	go func() {
		defer close(ended)
		second()
	}()
	// A second the hold does not stop ends here, before the first's tokens
	// are minted; one it stops is seen waiting for it.
	for limit := time.Now().Add(10 * time.Second); signin_hold_waiting(t) == 0; {
		finished := false
		select {
		case <-ended:
			finished = true
		case <-time.After(10 * time.Millisecond):
		}
		if finished {
			break
		}
		if time.Now().After(limit) {
			close(proceed)
			t.Fatalf("CONTROL: %s: the second neither ended nor waited for the hold", what)
		}
	}
	close(proceed)
	for _, waiting := range []chan struct{}{done, ended} {
		select {
		case <-waiting:
		case <-time.After(10 * time.Second):
			t.Fatalf("CONTROL: %s: a sign-in did not end", what)
		}
	}
}

// TestClientsDeviceDeleteDuringRefresh: a device signed out while a refresh
// of its sign-in has ended the old tokens and not yet minted the new ones
// waits for the refresh, and the new tokens end too, so no token of the
// device is left to bring it back on its next use. So for a client's refresh
// token and for a password sign-in's.
func TestClientsDeviceDeleteDuringRefresh(t *testing.T) {
	alice := create_signin_test_env(t)
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("e", 43)
	scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:PHONE"
	w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=e&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "m1", "")
	_, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
	refresh, _ := token["refresh_token"].(string)
	if refresh == "" || token["device_id"] != "PHONE" {
		t.Fatalf("CONTROL: the sign-in: %v", token)
	}
	password, err := signin_mint(alice, "", "Laptop", "matrix", "m1", clients_api_scopes[0], "", "LAPTOP", true, "")
	if err != nil || password == nil {
		t.Fatalf("CONTROL: a password sign-in: %v", err)
	}
	signed := func(device string) int {
		return db_open("db/users.db").integer("select count(*) from tokens where user=? and account='m1' and kind=? and device=?", alice.UID, token_signin, device)
	}

	var renewed map[string]any
	clients_minting_overlap(t, "a client's refresh", func() {
		_, renewed = signin_call("POST", "/oauth/token", "grant_type=refresh_token&refresh_token="+refresh+"&client_id="+element, nil)
	}, func() { clients_revoke(alice.UID, "m1", "PHONE") })
	access, _ := renewed["access_token"].(string)
	if access == "" {
		t.Fatalf("CONTROL: the refresh: %v", renewed)
	}
	if n := signed("PHONE"); n != 0 {
		t.Errorf("THE POINT: %d tokens of a device outlived its signing out during a client's refresh", n)
	}
	if held, _ := validate(access, "Bearer", ""); held != nil {
		t.Error("THE POINT: the access token a client's refresh minted outlived the device's signing out")
	}

	var status int
	var answer map[string]any
	clients_minting_overlap(t, "a password sign-in's refresh", func() {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/refresh", strings.NewReader(json_encode(map[string]any{"refresh_token": password.refresh})))
		clients_refresh(c)
		status = w.Code
		json.Unmarshal(w.Body.Bytes(), &answer)
	}, func() { clients_revoke(alice.UID, "m1", "LAPTOP") })
	access, _ = answer["access_token"].(string)
	if status != 200 || access == "" {
		t.Fatalf("CONTROL: the password sign-in's refresh: %d %v", status, answer)
	}
	if n := signed("LAPTOP"); n != 0 {
		t.Errorf("THE POINT: %d tokens of a device outlived its signing out during a password sign-in's refresh", n)
	}
	if token_lookup(access) != nil {
		t.Error("THE POINT: the access token a password sign-in's refresh minted outlived the device's signing out")
	}
}

// TestClientsSignOutReadFailed: signing a device out whose tokens, or the
// account's own device, cannot be read fails, leaving the device signed in
// with its keys for the client to ask again, rather than answering it signed
// out while its tokens still work or signing Mochi's own device out; so does
// signing every device out where they cannot be listed. A revocation whose
// token, where its account is reached, its user or its account cannot be
// read asks the client to come back, keeping the token, rather than end the
// token alone and leave the device's other tokens working.
func TestClientsSignOutReadFailed(t *testing.T) {
	alice := create_signin_test_env(t)
	users, networks, encryption := db_open("db/users.db"), networks_database(), encryption_database(alice)
	address := "@alice:example.com"
	password, err := signin_mint(alice, "", "Phone", "matrix", "m1", clients_api_scopes[0], "", "PHONE", true, "")
	if err != nil || password == nil {
		t.Fatalf("CONTROL: a password sign-in: %v", err)
	}
	encryption.exec("insert into devices (account, device, created) values ('m1', 'MOCHI', 1)")
	networks.exec("insert or ignore into devices (user, device, name, created) values (?, 'MOCHI', 'Mochi', 1)", address)
	for _, device := range []string{"PHONE", "MOCHI"} {
		networks.exec("update devices set keys=? where user=? and device=?", `{"device_id":"`+device+`"}`, address, device)
	}
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("s", 43)
	scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:TABLET"
	w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=s&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
	code, _ := approve(t, alice, consent_id(t, w), "m1", "")
	_, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
	access, _ := token["access_token"].(string)
	if access == "" {
		t.Fatalf("CONTROL: the client's sign-in: %v", token)
	}
	signed := func(device string) int {
		return users.integer("select count(*) from tokens where user=? and account='m1' and kind=? and device=?", alice.UID, token_signin, device)
	}
	keyed := func(device string) bool {
		held, _ := networks.exists("select 1 from devices where user=? and device=? and keys!=''", address, device)
		return held
	}
	// failed says whether a sign-out failed, as a request whose read fails
	// does, rather than answering.
	failed := func(out func()) (failure bool) {
		defer func() {
			if recover() != nil {
				failure = true
			}
		}()
		out()
		return false
	}
	h := matrix_hosted_of(alice, account_hosted_get(alice, "m1"))
	if h == nil {
		t.Fatal("CONTROL: alice's Matrix account")
	}
	session := &clients_session{user: alice, h: h, device: "PHONE"}

	for _, failing := range []struct {
		what   string
		db     *DB
		table  string
		device string
		out    func()
	}{
		{"its tokens", users, "tokens", "PHONE", func() { clients_device_delete(session, "PHONE") }},
		{"the account's own device", encryption, "devices", "MOCHI", func() { clients_device_delete(&clients_session{user: alice, h: h, device: "MOCHI"}, "MOCHI") }},
		{"the devices signed in", users, "tokens", "PHONE", func() {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			clients_logout(c, session, true)
		}},
	} {
		failing.db.exec("alter table " + failing.table + " rename to " + failing.table + "_held")
		refused := failed(failing.out)
		failing.db.exec("alter table " + failing.table + "_held rename to " + failing.table)
		if !refused {
			t.Errorf("THE POINT: a sign-out whose read of %s failed answered", failing.what)
		}
		if !keyed(failing.device) {
			t.Errorf("THE POINT: the device %s lost its keys to a sign-out whose read of %s failed", failing.device, failing.what)
		}
	}
	if signed("PHONE") != 1 {
		t.Errorf("THE POINT: the device's sign-in is %d tokens after sign-outs whose reads failed, want 1", signed("PHONE"))
	}

	own := db_user(alice, "user")
	defer own.close()
	for _, failing := range []struct {
		what  string
		db    *DB
		table string
	}{
		{"the token", users, "tokens"},
		{"where its account is reached", networks, "actors"},
		{"its user", users, "users"},
		{"its account", own, "accounts"},
		{"its account's handle", users, "handles"},
		{"its account's own device", encryption, "devices"},
	} {
		restore := signin_test_failing(failing.db, failing.table)
		w, answer := signin_call("POST", "/oauth/revoke", "token="+access+"&client_id="+element, nil)
		restore()
		if w.Code != 503 || answer["error"] != "temporarily_unavailable" || w.Header().Get("Retry-After") == "" {
			t.Errorf("THE POINT: a revocation whose read of %s failed answered %d %v, Retry-After %q, want asked to come back", failing.what, w.Code, answer, w.Header().Get("Retry-After"))
		}
		if held, _ := validate(access, "Bearer", ""); held == nil {
			t.Errorf("THE POINT: a revocation whose read of %s failed ended the token alone", failing.what)
		}
	}

	if ended, err := clients_revoke(alice.UID, "m1", "PHONE"); !ended || err != nil || signed("PHONE") != 0 || keyed("PHONE") {
		t.Errorf("CONTROL: signing out once the database answers again left %d tokens, keyed %v", signed("PHONE"), keyed("PHONE"))
	}
	if w, _ := signin_call("POST", "/oauth/revoke", "token="+access+"&client_id="+element, nil); w.Code != 200 {
		t.Errorf("CONTROL: a revocation once the database answers again answered %d", w.Code)
	}
	if held, _ := validate(access, "Bearer", ""); held != nil {
		t.Error("CONTROL: the client's sign-in outlived its revocation once the database answers again")
	}
	if !keyed("MOCHI") {
		t.Error("CONTROL: Mochi's own device lost its keys")
	}
}

// TestClientsAuthenticateSignedOut: a request whose device is signed out
// between the reading of its token and the recording of its device is
// refused, and neither makes the device again nor keeps a record of its
// token's use; where another sign-in names the device by then, the device's
// row is kept for it.
func TestClientsAuthenticateSignedOut(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	address := "@alice:example.com"
	networks, sessions := networks_database(), db_open("db/sessions.db")
	listed := func(device string) bool {
		found, _ := networks.exists("select 1 from devices where user=? and device=?", address, device)
		return found
	}
	used := func(cli *mautrix.Client) bool {
		found, _ := sessions.exists("select 1 from accesses where hash=?", token_hash(cli.AccessToken))
		return found
	}
	saved := clients_authenticating
	t.Cleanup(func() { clients_authenticating = saved })
	// between runs a request whose device is signed out, and then out runs,
	// as it is between the reading of its token and the recording of its
	// device; answers the request's status and body.
	between := func(cli *mautrix.Client, out func()) (int, map[string]any) {
		t.Helper()
		var once sync.Once
		clients_authenticating = func() {
			once.Do(func() {
				clients_revoke(alice.UID, "m1", string(cli.DeviceID))
				out()
			})
		}
		defer func() { clients_authenticating = saved }()
		return clients_request(t, cli, "GET", "/_matrix/client/v3/account/whoami", nil)
	}

	phone := clients_client(t, alice, "m1", address, "PHONE")
	if !listed("PHONE") {
		t.Fatal("CONTROL: the device is not listed once signed in")
	}
	status, answer := between(phone, func() {})
	if status != 401 || answer["errcode"] != "M_UNKNOWN_TOKEN" {
		t.Errorf("THE POINT: a request whose device was signed out as it was read answered %d %v", status, answer)
	}
	if listed("PHONE") {
		t.Error("THE POINT: a request whose device was signed out as it was read made the device again")
	}
	if used(phone) {
		t.Error("THE POINT: a request whose device was signed out as it was read kept a record of its token's use")
	}

	// Another sign-in names the device by then, its row not yet made.
	laptop := clients_client(t, alice, "m1", address, "LAPTOP")
	status, _ = between(laptop, func() {
		db_open("db/users.db").exec("insert into tokens (hash, user, app, created, kind, account, network, device) values (?, ?, '', ?, ?, 'm1', 'matrix', 'LAPTOP')", token_hash("another"), alice.UID, now(), token_signin)
	})
	if status != 401 {
		t.Errorf("THE POINT: a request whose device was signed out as it was read answered %d", status)
	}
	if !listed("LAPTOP") {
		t.Error("THE POINT: the row of a device another sign-in names was taken out")
	}

	// A sign-in naming the device holds it as it lands
	// (signin_device_hold): the look and the delete wait for it, and keep
	// the row it names.
	tablet := clients_client(t, alice, "m1", address, "TABLET")
	landed := make(chan struct{})
	status, _ = between(tablet, func() {
		release := signin_device_hold(alice.UID, "m1", "TABLET")
		go func() {
			defer close(landed)
			time.Sleep(200 * time.Millisecond)
			db_open("db/users.db").exec("insert into tokens (hash, user, app, created, kind, account, network, device) values (?, ?, '', ?, ?, 'm1', 'matrix', 'TABLET')", token_hash("landed"), alice.UID, now(), token_signin)
			release()
		}()
	})
	<-landed
	if status != 401 {
		t.Errorf("CONTROL: a request whose device was signed out as it was read answered %d", status)
	}
	if !listed("TABLET") {
		t.Error("THE POINT: the row of a device a sign-in named as it landed, holding the device, was taken out")
	}
}

// TestClientsSignOutHoldsNoDeviceAcrossClosure: a sign-out waiting on its
// user's closure holds none of the device holds other devices share, so a
// sign-in or refresh of another user's device on the same stripe goes on.
func TestClientsSignOutHoldsNoDeviceAcrossClosure(t *testing.T) {
	alice := create_signin_test_env(t)
	if _, err := signin_mint(alice, "", "Phone", "matrix", "m1", clients_api_scopes[0], "", "PHONE", true, ""); err != nil {
		t.Fatalf("CONTROL: the sign-in: %v", err)
	}
	stripe := func(user, account, device string) uint32 {
		digest := fnv.New32a()
		digest.Write([]byte(user + "\x00" + account + "\x00" + device))
		return digest.Sum32() % uint32(len(signin_devices))
	}
	other := ""
	for i := 0; other == ""; i++ {
		if name := fmt.Sprintf("BOB%d", i); stripe("u-bob", "m9", name) == stripe(alice.UID, "m1", "PHONE") {
			other = name
		}
	}
	unlock := closure_holding(alice.UID)
	out := make(chan struct{})
	go func() {
		defer close(out)
		clients_revoke(alice.UID, "m1", "PHONE")
	}()
	time.Sleep(300 * time.Millisecond)
	select {
	case <-out:
		unlock()
		t.Fatal("CONTROL: the sign-out did not wait for its user's closure")
	default:
	}
	held := make(chan struct{})
	go func() {
		release := signin_device_hold("u-bob", "m9", other)
		release()
		close(held)
	}()
	select {
	case <-held:
	case <-time.After(2 * time.Second):
		t.Error("THE POINT: a hold of another user's device on the sign-out's stripe waited on the sign-out's closure")
	}
	unlock()
	select {
	case <-out:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the sign-out did not end once the closure was let go")
	}
	if found, _ := db_open("db/users.db").exists("select 1 from tokens where user=? and device='PHONE'", alice.UID); found {
		t.Error("CONTROL: the device's sign-in outlived its sign-out")
	}
	<-held
}

// TestClientsLoginDeviceHeld: a password sign-in names a device only where no
// client's sign-in holds it: one a client holds is refused, minting nothing
// and leaving the client's sign-in as it was, and one a password sign-in
// holds is signed in to again. Of a client's exchange and a password sign-in
// naming one new device at once, whichever comes first mints and the other
// is refused.
// TestClientsDepartureReclaimedByClient: a client's sign-in (the OAuth
// exchange) naming a device whose record of being signed out while its user
// was suspended outlived the activation meant to take its keys takes them
// before its tokens are minted, as a password sign-in does, so the new
// session can put up its own.
func TestClientsDepartureReclaimedByClient(t *testing.T) {
	alice := create_signin_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	networks.exec("insert or ignore into devices (user, device, name, created) values (?, 'TABLET', 'Tablet', 100)", address)
	networks.exec("update devices set keys=?, created=100 where user=? and device='TABLET'", `{"device_id":"TABLET"}`, address)
	db_user_brief(alice, "user").exec("replace into settings (key, text, number) values (?, ?, ?)", "logout/m1/TABLET", json_encode(map[string]any{"account": "m1", "address": address, "device": "TABLET", "created": 100}), now())
	keyed := func() bool {
		held, _ := networks.exists("select 1 from devices where user=? and device='TABLET' and keys!=''", address)
		return held
	}
	waiting := func() int {
		return db_user_brief(alice, "user").integer("select count(*) from settings where key like 'logout/%'")
	}
	if !keyed() || waiting() != 1 {
		t.Fatalf("CONTROL: TABLET keyed %v, %d records", keyed(), waiting())
	}
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("r", 43)
	scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:TABLET"
	coded := func() string {
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=r&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
		code, _ := approve(t, alice, consent_id(t, w), "m1", "")
		return code
	}

	// The record cannot be read: the client is asked to come back, given no
	// session whose keys could never go up beside the old ones.
	code := coded()
	allow := signin_test_failing(db_user_brief(alice, "user"), "settings")
	w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
	allow()
	if w.Code != http.StatusServiceUnavailable || token["access_token"] != nil {
		t.Errorf("THE POINT: the client's sign-in as TABLET while its record could not be read = %d %v, want 503 with no token", w.Code, token)
	}
	if !keyed() || waiting() != 1 {
		t.Fatalf("CONTROL: the refused sign-in left TABLET keyed %v, %d records", keyed(), waiting())
	}

	code = coded()
	if w, token := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil); w.Code != 200 || token["access_token"] == nil {
		t.Fatalf("CONTROL: the client's sign-in as TABLET = %d %v", w.Code, token)
	}
	if keyed() || waiting() != 0 {
		t.Errorf("THE POINT: a client's sign-in as TABLET left the keys of its session signed out (%v), %d records", keyed(), waiting())
	}
}

func TestClientsLoginDeviceHeld(t *testing.T) {
	alice := create_signin_test_env(t)
	_, registered := signin_call("POST", "/oauth/register", `{"client_name":"element","redirect_uris":["https://element.example/cb"],"token_endpoint_auth_method":"none","grant_types":["authorization_code","refresh_token"],"response_types":["code"]}`, nil)
	element := registered["client_id"].(string)
	verifier := strings.Repeat("h", 43)
	// A code for the client naming a device, and its exchange.
	coded := func(device string) string {
		scope := "urn:matrix:org.matrix.msc2967.client:api:* urn:matrix:org.matrix.msc2967.client:device:" + device
		w, _ := signin_call("GET", "/oauth/authorize?client_id="+element+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&response_type=code&state=h&scope="+url.QueryEscape(scope)+"&code_challenge="+oauth_challenge(verifier)+"&code_challenge_method=S256", "", nil)
		code, _ := approve(t, alice, consent_id(t, w), "m1", "")
		return code
	}
	exchange := func(code string) (int, map[string]any) {
		w, answer := signin_call("POST", "/oauth/token", "grant_type=authorization_code&code="+code+"&redirect_uri="+url.QueryEscape("https://element.example/cb")+"&client_id="+element+"&code_verifier="+verifier, nil)
		return w.Code, answer
	}
	password := password_mint(alice, "m1", "matrix", "Laptop")
	login := func(device string) (int, map[string]any) {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "http://example.com/_matrix/client/v3/login", strings.NewReader(json_encode(map[string]any{"type": "m.login.password", "identifier": map[string]any{"type": "m.id.user", "user": "alice"}, "password": password, "device_id": device, "refresh_token": true})))
		clients_login(c, "example.com")
		var answer map[string]any
		json.Unmarshal(w.Body.Bytes(), &answer)
		return w.Code, answer
	}
	minted := func(client string, device string) int {
		return db_open("db/users.db").integer("select count(*) from tokens where user=? and account='m1' and kind=? and client=? and device=?", alice.UID, token_signin, client, device)
	}
	holders := func(device string) int {
		return db_open("db/users.db").integer("select count(distinct client) from tokens where user=? and account='m1' and kind=? and device=?", alice.UID, token_signin, device)
	}

	code, token := exchange(coded("PHONE"))
	if code != 200 || token["device_id"] != "PHONE" {
		t.Fatalf("CONTROL: the client's sign-in: %d %v", code, token)
	}
	if code, answer := login("PHONE"); code != 403 || answer["errcode"] != "M_FORBIDDEN" {
		t.Errorf("THE POINT: a password sign-in as the device a client holds answered %d %v", code, answer)
	}
	if n := minted("", "PHONE"); n != 0 {
		t.Errorf("THE POINT: the refused password sign-in minted %d tokens", n)
	}
	if held, _ := validate(token["access_token"].(string), "Bearer", ""); held == nil || held.Device != "PHONE" {
		t.Error("THE POINT: the client's sign-in ended as a password sign-in was refused its device")
	}

	code, earlier := login("LAPTOP")
	if code != 200 || earlier["device_id"] != "LAPTOP" {
		t.Fatalf("CONTROL: a password sign-in as a new device: %d %v", code, earlier)
	}
	code, again := login("LAPTOP")
	if code != 200 || again["device_id"] != "LAPTOP" {
		t.Errorf("THE POINT: a password sign-in again as a password sign-in's device answered %d %v", code, again)
	}
	// The sign-in again ends the device's earlier tokens, as the
	// specification asks, and keeps its own.
	if held, _ := validate(earlier["access_token"].(string), "Bearer", ""); held != nil {
		t.Error("THE POINT: the device's earlier token still opens after a sign-in naming it")
	}
	if n := minted("", "LAPTOP"); n != 1 {
		t.Errorf("THE POINT: the device holds %d tokens after a sign-in naming it, want 1", n)
	}
	if held, _ := validate(again["access_token"].(string), "Bearer", ""); held == nil || held.Device != "LAPTOP" {
		t.Error("CONTROL: the sign-in naming the device does not open")
	}

	// The client's exchange first, about to mint, and a password sign-in
	// naming its device.
	first := coded("TABLET")
	var status int
	var answer map[string]any
	clients_minting_overlap(t, "an exchange, then a password sign-in", func() { exchange(first) }, func() { status, answer = login("TABLET") })
	if minted(element, "TABLET") == 0 {
		t.Fatal("CONTROL: the client's exchange minted nothing")
	}
	if status != 403 || answer["errcode"] != "M_FORBIDDEN" {
		t.Errorf("THE POINT: a password sign-in overlapping a client's exchange for its device answered %d %v", status, answer)
	}
	if n := holders("TABLET"); n != 1 {
		t.Errorf("THE POINT: %d clients hold the device after a password sign-in overlapped a client's exchange, want 1", n)
	}

	// A password sign-in first, about to mint, and the client's exchange
	// naming its device.
	second := coded("DESKTOP")
	clients_minting_overlap(t, "a password sign-in, then an exchange", func() { status, answer = login("DESKTOP") }, func() { code, token = exchange(second) })
	if status != 200 || answer["device_id"] != "DESKTOP" {
		t.Fatalf("CONTROL: the password sign-in: %d %v", status, answer)
	}
	if code != 400 || token["error"] != "invalid_scope" {
		t.Errorf("THE POINT: a client's exchange overlapping a password sign-in for its device answered %d %v", code, token)
	}
	if n := holders("DESKTOP"); n != 1 {
		t.Errorf("THE POINT: %d clients hold the device after a client's exchange overlapped a password sign-in, want 1", n)
	}
}

// TestClientsDepartureSweepKeepsLaterRecord: a sign-in's sweep settles the
// account's records with no hold of their devices, so a device may sign in
// again, its user be suspended and the device sign out once more, writing a
// later record under the same key, while the sweep is part way through. The
// sweep drops only the record as it settled it: the later one stays, and the
// activation that follows takes the keys of the session it records.
func TestClientsDepartureSweepKeepsLaterRecord(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	networks := networks_database()
	address := "@alice:example.com"
	departed, keyed, waiting := clients_departure_records(alice)
	password := password_mint(alice, "m1", "matrix", "Desk")
	if status, _ := clients_departure_login(t, password, "WARM"); status != 200 {
		t.Fatalf("CONTROL: a first sign-in = %d", status)
	}
	// BEFORE comes first whichever order the sweep reads the records in, by
	// when they were written or by name, so its settling wakes the syncs
	// while DESK's record waits.
	departed("BEFORE", 100)
	departed("DESK", 100)
	// DESK's keys went and its record stayed, as a drop that failed leaves it.
	networks.exec("delete from devices where user=? and device='DESK'", address)
	if !keyed("BEFORE") || keyed("DESK") || waiting() != 2 {
		t.Fatalf("CONTROL: BEFORE keyed %v, DESK keyed %v, %d records", keyed("BEFORE"), keyed("DESK"), waiting())
	}
	_, release := clients_waiter(address)
	defer release()
	fired, later := false, -1
	clients_woken = func(user string) {
		if fired || user != address {
			return
		}
		fired = true
		if db_user_brief(alice, "user").integer(`select count(*) from settings where key='logout/m1/DESK' and text like '%"created":100%'`) != 1 {
			t.Error("CONTROL: DESK's record was settled before BEFORE's woke the syncs")
		}
		status, desk := clients_departure_login(t, password, "DESK")
		if status != 200 {
			t.Errorf("CONTROL: DESK signing in during the sweep = %d", status)
			return
		}
		networks.exec("update devices set keys=? where user=? and device='DESK'", `{"device_id":"DESK","later":true}`, address)
		db_open("db/users.db").exec("update users set suspended=1 where uid=?", alice.UID)
		if status, _ := clients_request(t, desk, "POST", "/_matrix/client/v3/logout", nil); status != 200 {
			t.Errorf("CONTROL: DESK signing out while suspended = %d", status)
		}
		later = db_user_brief(alice, "user").integer("select count(*) from settings where key='logout/m1/DESK'")
	}
	t.Cleanup(func() { clients_woken = nil })
	status, _ := clients_departure_login(t, password, "")
	clients_woken = nil
	if !fired || later != 1 {
		t.Fatalf("CONTROL: the sweeping sign-in = %d, the sign-out during it fired %v, wrote %d records", status, fired, later)
	}
	if waiting() != 1 {
		t.Errorf("THE POINT: the sweep dropped the later record of DESK signed out while suspended (%d records)", waiting())
	}
	user_activate(alice.UID)
	if keyed("DESK") {
		t.Error("THE POINT: the activation left the keys of the DESK session signed out while suspended")
	}
}

// TestClientsDepartureRestoreHoldsClosure: a restore's settling takes the
// devices signed out while its user was suspended only with the user's
// closure held across its reading of the suspension, as an activation does,
// so a suspension cannot land in between and have keys deleted, and told
// of, while it holds: one made as the settling is about to read it waits
// until the settling is done.
func TestClientsDepartureRestoreHoldsClosure(t *testing.T) {
	alice, _ := create_clients_test_env(t)
	departed, keyed, _ := clients_departure_records(alice)
	departed("OLD", 100)
	saved := restore_reading
	t.Cleanup(func() { restore_reading = saved })
	suspending := make(chan struct{})
	during := false
	restore_reading = func() {
		select {
		case <-suspending:
			return
		default:
		}
		go func() {
			defer close(suspending)
			user_suspend(alice.UID)
		}()
		// Long enough for a suspension with no closure to wait on to land.
		deadline := time.Now().Add(300 * time.Millisecond)
		for time.Now().Before(deadline) && !user_suspended(alice.UID) {
			time.Sleep(10 * time.Millisecond)
		}
		during = user_suspended(alice.UID)
	}
	user := user_by_uid(alice.UID)
	if user == nil {
		t.Fatal("CONTROL: alice not loaded")
	}
	restore_complete(user)
	restore_reading = saved
	select {
	case <-suspending:
	case <-time.After(5 * time.Second):
		t.Fatal("CONTROL: the suspension never landed")
	}
	if during {
		t.Error("THE POINT: a suspension landed between the restore's settling reading it and taking a device's keys")
	}
	if keyed("OLD") || !user_suspended(alice.UID) {
		t.Errorf("CONTROL: OLD keyed %v, suspended %v after the settling and the suspension", keyed("OLD"), user_suspended(alice.UID))
	}
}
