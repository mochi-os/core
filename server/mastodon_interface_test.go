// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"bytes"
	"context"
	"crypto/ecdh"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"nhooyr.io/websocket"
)

// mastodon_starlark_app registers an app whose functions are Starlark, run as
// an installed app's are, with the services and functions given, for the
// test's length.
func mastodon_starlark_app(t *testing.T, id string, services []string, source string, functions map[string]AppFunction) *App {
	t.Helper()
	if starlark_semaphore == nil {
		starlark_semaphore = make(chan struct{}, 32)
	}
	original := starlark_default_timeout
	starlark_default_timeout = 30 * time.Second
	t.Cleanup(func() { starlark_default_timeout = original })
	star := filepath.Join(t.TempDir(), id+".star")
	if err := os.WriteFile(star, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	av := &AppVersion{Version: "1.0", Execute: []string{star}, Services: services, Functions: functions}
	av.Architecture.Engine = "starlark"
	av.Architecture.Version = 4
	av.Database.File = id + ".db"
	av.Database.Schema = 1
	av.Database.Create.Function = "database_create"
	a := &App{id: id, internal: av}
	av.app = a
	apps_lock.Lock()
	apps[id] = a
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, id)
		apps_lock.Unlock()
		resolution_invalidate()
	})
	return a
}

// mastodon_changes holds the updates of hosted accounts queued for other
// networks for the test's length, answering whether alice's f1 has one
// queued, and a function that lets the queued go unsent.
func mastodon_changes(t *testing.T, alice *User) (func() bool, func()) {
	delay := account_change_delay
	account_change_delay = time.Hour
	settle := func() {
		account_changing_lock.Lock()
		for key, timer := range account_changing {
			timer.Stop()
			delete(account_changing, key)
		}
		account_changing_lock.Unlock()
	}
	t.Cleanup(func() {
		settle()
		account_change_delay = delay
	})
	changing := func() bool {
		account_changing_lock.Lock()
		defer account_changing_lock.Unlock()
		_, found := account_changing[alice.UID+" f1"]
		return found
	}
	return changing, settle
}

// mastodon_png is a picture's bytes, padded to size.
func mastodon_png(size int) []byte {
	return append([]byte("\x89PNG\r\n\x1a\n"), bytes.Repeat([]byte{0}, max(size-8, 0))...)
}

// mastodon_media_send uploads a file as a Mastodon app does.
func mastodon_media_send(t *testing.T, token string, data []byte) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	part, _ := writer.CreateFormFile("file", "cat.png")
	part.Write(data)
	writer.Close()
	w, answer := mastodon_request(t, token, "POST", "/api/v2/media", &form, "Content-Type", writer.FormDataContentType())
	return w, mastodon_map(answer)
}

// mastodon_uploads are the uploads kept for alice, by id.
func mastodon_uploads(alice *User) []string {
	rows, _ := db_user(alice, "networks").rows("select key from snapshots where kind='upload'")
	var out []string
	for _, row := range rows {
		out = append(out, row_string(row, "key"))
	}
	return out
}

// TestMastodonCredentials: a client changes the account's name and whether it
// is a bot, and other networks are to be told; one sending the rest as it
// stands, as clients send a whole form, is answered; one changing what is set
// in Mochi - the bio, the links, the pictures, follow approval, being listed -
// is refused, and nothing it asks is changed.
func TestMastodonCredentials(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	changing, settle := mastodon_changes(t, alice)
	label := func() string { return row_string(account_hosted_get(alice, "f1"), "label") }
	path := "/api/v1/accounts/update_credentials"

	w, changed := mastodon_request(t, token, "PATCH", path, url.Values{"display_name": {"Alice Two"}})
	if w.Code != http.StatusOK || mastodon_map(changed)["display_name"] != "Alice Two" {
		t.Fatalf("CONTROL: the name = %d %v", w.Code, changed)
	}
	if !changing() {
		t.Error("THE POINT: a new name is not sent to other networks")
	}
	settle()
	mastodon_request(t, token, "PATCH", path, url.Values{"display_name": {"Alice Two"}})
	if changing() {
		t.Error("the name unchanged was sent to other networks")
	}

	_, me := mastodon_request(t, token, "GET", "/api/v1/accounts/verify_credentials", nil)
	account := mastodon_map(me)
	source := mastodon_map(account["source"])
	whole := map[string]any{"display_name": "Alice Two", "note": source["note"], "locked": false, "discoverable": account["discoverable"], "fields_attributes": map[string]any{"0": map[string]any{"name": "", "value": ""}}}
	if w, answer := mastodon_request(t, token, "PATCH", path, whole); w.Code != http.StatusOK {
		t.Errorf("THE POINT: the account sent as it stands = %d %v", w.Code, answer)
	}

	listed := "true"
	if account["discoverable"] == true {
		listed = "false"
	}
	for what, body := range map[string]any{
		"the bio":         url.Values{"display_name": {"Alice Three"}, "note": {"A new bio"}},
		"a link":          url.Values{"display_name": {"Alice Three"}, "fields_attributes[0][name]": {"Site"}, "fields_attributes[0][value]": {"https://example.org"}},
		"a link by JSON":  map[string]any{"display_name": "Alice Three", "fields_attributes": []any{map[string]any{"name": "Site", "value": "https://example.org"}}},
		"follow approval": url.Values{"display_name": {"Alice Three"}, "locked": {"true"}},
		"being listed":    url.Values{"display_name": {"Alice Three"}, "discoverable": {listed}},
	} {
		if w, answer := mastodon_request(t, token, "PATCH", path, body); w.Code != http.StatusUnprocessableEntity || !strings.Contains(fmt.Sprint(mastodon_map(answer)["error"]), "Mochi") {
			t.Errorf("THE POINT: a change to %s = %d %v", what, w.Code, answer)
		}
		if label() != "Alice Two" || changing() {
			t.Errorf("THE POINT: a refused change to %s changed the name to %q", what, label())
		}
	}
	var form bytes.Buffer
	writer := multipart.NewWriter(&form)
	writer.WriteField("display_name", "Alice Three")
	part, _ := writer.CreateFormFile("avatar", "me.png")
	part.Write(mastodon_png(64))
	writer.Close()
	if w, answer := mastodon_request(t, token, "PATCH", path, &form, "Content-Type", writer.FormDataContentType()); w.Code != http.StatusUnprocessableEntity || label() != "Alice Two" {
		t.Errorf("THE POINT: a new avatar = %d %v, the name %q", w.Code, answer, label())
	}

	if _, bot := mastodon_request(t, token, "PATCH", path, url.Values{"bot": {"true"}}); mastodon_map(bot)["bot"] != true || account_data(account_hosted_get(alice, "f1"))["automated"] != true {
		t.Errorf("THE POINT: marked a bot = %v, data %v", bot, account_data(account_hosted_get(alice, "f1")))
	}
	if !changing() {
		t.Error("THE POINT: being marked a bot is not sent to other networks")
	}
	settle()
	if _, person := mastodon_request(t, token, "PATCH", path, url.Values{"bot": {"false"}}); mastodon_map(person)["bot"] != false || account_data(account_hosted_get(alice, "f1"))["automated"] != nil {
		t.Errorf("unmarked a bot = %v", person)
	}
}

// TestMastodonFieldsSame: the fields a client sends back are the account's
// when each name matches and each value is the one shown or its plain text.
func TestMastodonFieldsSame(t *testing.T) {
	shown := `<a href="https://example.org" rel="me nofollow noopener noreferrer" target="_blank" translate="no"><span class="invisible">https://</span><span class="">example.org</span><span class="invisible"></span></a>`
	current := []any{map[string]any{"name": "Site", "value": shown}}
	for _, c := range []struct {
		given [][2]string
		same  bool
	}{
		{[][2]string{{"Site", "https://example.org"}}, true},
		{[][2]string{{"Site", shown}}, true},
		{[][2]string{{"Site", "https://example.net"}}, false},
		{[][2]string{{"Blog", "https://example.org"}}, false},
		{nil, false},
	} {
		if got := mastodon_fields_same(c.given, current); got != c.same {
			t.Errorf("THE POINT: %v against the account's = %v, want %v", c.given, got, c.same)
		}
	}
}

// TestLemmySettings: a Lemmy app changes the account's display name and
// whether it is a bot, which other networks are to be told; a bio, avatar or
// banner, set in Mochi, is refused, and nothing asked is changed.
func TestLemmySettings(t *testing.T) {
	alice, _, _, password := create_lemmy_test_env(t)
	jwt := lemmy_client_login(t, password)
	changing, settle := mastodon_changes(t, alice)
	label := func() string { return row_string(account_hosted_get(alice, "f1"), "label") }
	if w, answer := lemmy_client_request(t, jwt, "PUT", "/api/v3/user/save_user_settings", map[string]any{"display_name": "Alice L", "bio": "", "avatar": nil, "show_nsfw": true}); w.Code != http.StatusOK || answer["success"] != true {
		t.Fatalf("CONTROL: the settings = %d %v", w.Code, answer)
	}
	if label() != "Alice L" || !changing() {
		t.Errorf("THE POINT: the display name = %q, sent to other networks %v", label(), changing())
	}
	settle()
	for _, field := range []string{"bio", "avatar", "banner"} {
		if w, answer := lemmy_client_request(t, jwt, "PUT", "/api/v3/user/save_user_settings", map[string]any{"display_name": "Alice M", field: "https://example.org/x"}); w.Code != http.StatusBadRequest || answer["error"] != "not_available" {
			t.Errorf("THE POINT: a new %s = %d %v", field, w.Code, answer)
		}
		if label() != "Alice L" || changing() {
			t.Errorf("THE POINT: a refused %s changed the name to %q", field, label())
		}
	}
	lemmy_client_request(t, jwt, "PUT", "/api/v3/user/save_user_settings", map[string]any{"bot_account": true})
	_, site := lemmy_client_request(t, jwt, "GET", "/api/v3/site", nil)
	person := mastodon_map(mastodon_map(mastodon_map(site["my_user"])["local_user_view"])["person"])
	if person["bot_account"] != true || account_data(account_hosted_get(alice, "f1"))["automated"] != true {
		t.Errorf("THE POINT: marked a bot = %v", person)
	}
}

// TestMastodonUploadQuota: a file a Mastodon app uploads is held to the
// user's storage quota and charged as it lands; it waits where no address
// serves it, and its bytes come back when a status takes it.
func TestMastodonUploadQuota(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	saved := file_maximum_storage
	t.Cleanup(func() { file_maximum_storage = saved; storage_forget(alice.UID) })
	storage_forget(alice.UID)
	used, err := dir_size(user_storage_dir(alice))
	if err != nil {
		t.Fatal(err)
	}
	file_maximum_storage = used + 50
	if w, answer := mastodon_media_send(t, token, mastodon_png(4000)); w.Code != http.StatusUnprocessableEntity || !strings.Contains(fmt.Sprint(answer["error"]), "storage") {
		t.Errorf("THE POINT: an upload past the quota = %d %v", w.Code, answer)
	}
	if kept := mastodon_uploads(alice); len(kept) != 0 {
		t.Errorf("THE POINT: the refused upload was kept: %v", kept)
	}

	file_maximum_storage = used + 1<<30
	before, _ := storage_remaining(nil, alice)
	w, uploaded := mastodon_media_send(t, token, mastodon_png(4000))
	if w.Code != http.StatusOK {
		t.Fatalf("CONTROL: an upload that fits = %d %v", w.Code, uploaded)
	}
	after, _ := storage_remaining(nil, alice)
	if before-after < 4000 {
		t.Errorf("THE POINT: the upload was not charged: %d before, %d after", before, after)
	}
	kept := mastodon_uploads(alice)
	if len(kept) != 1 {
		t.Fatalf("uploads kept = %v", kept)
	}
	if _, err := os.Stat(mastodon_upload_path(alice, kept[0])); err != nil {
		t.Errorf("the upload is not where it waits: %v", err)
	}
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest("GET", "http://example.com/~f1/media/"+kept[0], nil)
	media_serve(c, alice, "f1", kept[0])
	if recorder.Code == http.StatusOK {
		t.Error("THE POINT: a waiting upload is served as the account's media")
	}

	if w, posted := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "a cat", "media_ids": []string{fmt.Sprint(uploaded["id"])}}); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: the status = %d %v", w.Code, posted)
	}
	if _, err := os.Stat(mastodon_upload_path(alice, kept[0])); !os.IsNotExist(err) {
		t.Errorf("the upload a status took is still there: %v", err)
	}
	if returned, _ := storage_remaining(nil, alice); returned-after < 4000 {
		t.Errorf("THE POINT: the upload a status took was not credited: %d after the upload, %d after the status", after, returned)
	}

	// The account's own media, kept beside the uploads, is not let go by
	// an upload's number.
	if err := media_keep(alice, "a0000000000000000000000000000001", mastodon_png(64)); err != nil {
		t.Fatal(err)
	}
	mastodon_upload_remove(alice, "a0000000000000000000000000000001")
	if _, err := os.Stat(media_path(alice, "a0000000000000000000000000000001")); err != nil {
		t.Errorf("THE POINT: an account's media went as an upload: %v", err)
	}
}

// mastodon_stream_server is the interface on a test server, as streaming
// clients reach it.
func mastodon_stream_server(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Host = "example.com"
		c, _ := gin.CreateTestContext(w)
		c.Request = r
		mastodon_route(c)
	}))
	t.Cleanup(server.Close)
	return server
}

// mastodon_stream_dial opens a streaming websocket with a token.
func mastodon_stream_dial(t *testing.T, ctx context.Context, server *httptest.Server, token string, query string) *websocket.Conn {
	t.Helper()
	ws, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/api/v1/streaming?access_token="+url.QueryEscape(token)+query, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ws.CloseNow() })
	return ws
}

// mastodon_stream_following waits for as many of a user's connections as
// asked to follow a stream, and answers them.
func mastodon_stream_following(t *testing.T, uid string, name string, count int) []*mastodon_stream {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		var found []*mastodon_stream
		for _, st := range mastodon_streams_of(uid) {
			st.lock.Lock()
			if st.streams[name] {
				found = append(found, st)
			}
			st.lock.Unlock()
		}
		if len(found) >= count {
			return found
		}
	}
	t.Fatalf("THE POINT: no %d connections follow %s", count, name)
	return nil
}

// mastodon_stream_ended says whether the server ended a connection within a
// few seconds.
func mastodon_stream_ended(ctx context.Context, ws *websocket.Conn) bool {
	read, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	for {
		if _, _, err := ws.Read(read); err != nil {
			return read.Err() == nil
		}
	}
}

// TestMastodonStreamTokenEnded: a stream ends when its token is deleted, and
// the token's push subscription goes; a stream whose token has expired ends
// at the next heartbeat.
func TestMastodonStreamTokenEnded(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	server := mastodon_stream_server(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	token := mastodon_token(t, alice, "read write push")
	ws := mastodon_stream_dial(t, ctx, server, token, "")
	ws.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"user"}`))
	mastodon_stream_following(t, alice.UID, "user", 1)
	db_user(alice, "networks").exec("insert into subscriptions (token, account, endpoint, auth, key, alerts, policy, standard, created) values (?, 'f1', 'https://push.example/send/x', 'a', 'k', '{}', 'all', 0, ?)", token_hash(token), now())
	token_delete(token_hash(token))
	if !mastodon_stream_ended(ctx, ws) {
		t.Error("THE POINT: the stream outlived its token's deletion")
	}
	if found, _ := db_user(alice, "networks").exists("select 1 from subscriptions where token=?", token_hash(token)); found {
		t.Error("THE POINT: the deleted token's push subscription stayed")
	}

	heartbeat := mastodon_heartbeat
	mastodon_heartbeat = 100 * time.Millisecond
	t.Cleanup(func() { mastodon_heartbeat = heartbeat })
	expiring := mastodon_token(t, alice, "read write")
	ws = mastodon_stream_dial(t, ctx, server, expiring, "")
	ws.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"user"}`))
	mastodon_stream_following(t, alice.UID, "user", 1)
	time.Sleep(4 * mastodon_heartbeat)
	mastodon_streams_lock.Lock()
	held := len(mastodon_streams_token[token_hash(expiring)])
	mastodon_streams_lock.Unlock()
	if held != 1 {
		t.Fatalf("CONTROL: the stream with a valid token ended at a heartbeat: %d held", held)
	}
	db_open("db/users.db").exec("update tokens set expires=? where hash=?", now()-1, token_hash(expiring))
	if !mastodon_stream_ended(ctx, ws) {
		t.Error("THE POINT: the stream outlived its token's expiry")
	}
}

// TestMastodonStreamFediverseOff: a stream open when the owner switches the
// fediverse off ends at the next heartbeat, as one could not be opened then.
func TestMastodonStreamFediverseOff(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	server := mastodon_stream_server(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	heartbeat := mastodon_heartbeat
	mastodon_heartbeat = 100 * time.Millisecond
	t.Cleanup(func() {
		mastodon_heartbeat = heartbeat
		setting_set("fediverse", "true")
	})

	token := mastodon_token(t, alice, "read write")
	ws := mastodon_stream_dial(t, ctx, server, token, "")
	ws.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"user"}`))
	mastodon_stream_following(t, alice.UID, "user", 1)
	time.Sleep(4 * mastodon_heartbeat)
	mastodon_streams_lock.Lock()
	held := len(mastodon_streams_token[token_hash(token)])
	mastodon_streams_lock.Unlock()
	if held != 1 {
		t.Fatalf("CONTROL: the stream ended at a heartbeat with the fediverse on: %d held", held)
	}
	setting_set("fediverse", "false")
	if !mastodon_stream_ended(ctx, ws) {
		t.Error("THE POINT: the stream outlived the fediverse being switched off")
	}
}

// TestMastodonStreamsBounded: one token holds at most
// mastodon_token_connections_maximum streaming connections and one user
// mastodon_user_connections_maximum across their tokens; past either a
// websocket or an event stream is refused with 429 before it is accepted, and
// a connection that ends gives its place back.
func TestMastodonStreamsBounded(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	server := mastodon_stream_server(t)
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	dial := func(token string) (*websocket.Conn, int) {
		t.Helper()
		ws, response, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/api/v1/streaming?access_token="+url.QueryEscape(token), nil)
		if err != nil {
			if response == nil {
				t.Fatalf("dialling: %v", err)
			}
			return nil, response.StatusCode
		}
		t.Cleanup(func() { ws.CloseNow() })
		return ws, http.StatusSwitchingProtocols
	}
	held := func() int {
		return len(mastodon_streams_of(alice.UID))
	}

	var first []*websocket.Conn
	for i := range mastodon_user_connections_maximum / mastodon_token_connections_maximum {
		token := mastodon_token(t, alice, "read write")
		for range mastodon_token_connections_maximum {
			ws, status := dial(token)
			if status != http.StatusSwitchingProtocols {
				t.Fatalf("CONTROL: a connection under the bounds was refused: %d", status)
			}
			if i == 0 {
				first = append(first, ws)
			}
		}
		if i == 0 {
			if _, status := dial(token); status != http.StatusTooManyRequests {
				t.Errorf("THE POINT: a token's connection past its bound = %d, want 429", status)
			}
			events, err := http.Get(server.URL + "/api/v1/streaming/user?access_token=" + url.QueryEscape(token))
			if err != nil {
				t.Fatal(err)
			}
			events.Body.Close()
			if events.StatusCode != http.StatusTooManyRequests {
				t.Errorf("THE POINT: a token's event stream past its bound = %d, want 429", events.StatusCode)
			}
		}
	}
	if n := held(); n != mastodon_user_connections_maximum {
		t.Fatalf("CONTROL: %d connections held, want %d", n, mastodon_user_connections_maximum)
	}
	another := mastodon_token(t, alice, "read write")
	if _, status := dial(another); status != http.StatusTooManyRequests {
		t.Errorf("THE POINT: a user's connection past their bound, on a token holding none = %d, want 429", status)
	}

	first[0].CloseNow()
	for deadline := time.Now().Add(5 * time.Second); held() >= mastodon_user_connections_maximum && time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
	}
	if _, status := dial(another); status != http.StatusSwitchingProtocols {
		t.Errorf("THE POINT: a connection after one ended was refused: %d", status)
	}
}

// TestMastodonStreamScopes: notifications reach a stream only where its token
// reads them, as their route needs; the notifications stream is refused to a
// token without, and the timelines to one reading notifications alone.
func TestMastodonStreamScopes(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	server := mastodon_stream_server(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	notify := func(row string) {
		mastodon_notification_rows = func(s *mastodon_session) []map[string]any {
			return []map[string]any{{"id": row, "app": "feeds1", "topic": "account", "object": "f1", "created": now(), "event": "feeds1:account:follow:https://remote.example/users/carol" + row}}
		}
		mastodon_heard_notification(alice, row)
	}

	only := mastodon_token(t, alice, "read:notifications")
	dialing, dialed := context.WithTimeout(ctx, 5*time.Second)
	if ws, response, err := websocket.Dial(dialing, "ws"+strings.TrimPrefix(server.URL, "http")+"/api/v1/streaming?stream=user&access_token="+url.QueryEscape(only), nil); err == nil || response == nil || response.StatusCode != http.StatusForbidden {
		t.Errorf("THE POINT: the user stream to a token reading notifications alone = %v %v", response, err)
		if ws != nil {
			ws.CloseNow()
		}
	}
	dialed()
	notifications := mastodon_stream_dial(t, ctx, server, only, "&stream=user:notification")
	mastodon_stream_following(t, alice.UID, "user:notification", 1)
	notifications.CloseNow()

	statuses := mastodon_stream_dial(t, ctx, server, mastodon_token(t, alice, "read:statuses"), "")
	statuses.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"user"}`))
	mastodon_stream_following(t, alice.UID, "user", 1)
	both := mastodon_stream_dial(t, ctx, server, mastodon_token(t, alice, "read:statuses read:notifications"), "")
	both.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"user"}`))
	mastodon_stream_following(t, alice.UID, "user", 2)
	statuses.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"user:notification"}`))
	refused, done := context.WithTimeout(ctx, 5*time.Second)
	_, refusal, err := statuses.Read(refused)
	done()
	if err != nil || !strings.Contains(string(refusal), `"status":403`) {
		t.Fatalf("THE POINT: the notifications stream to a token without read:notifications = %s %v", refusal, err)
	}
	notify("n1")
	if _, message, err := both.Read(ctx); err != nil || !strings.Contains(string(message), `"event":"notification"`) {
		t.Errorf("CONTROL: a token reading notifications was not told: %s %v", message, err)
	}
	// A read that times out closes the socket: this one is read last.
	quiet, stop := context.WithTimeout(ctx, 500*time.Millisecond)
	_, told, err := statuses.Read(quiet)
	stop()
	if err == nil {
		t.Errorf("THE POINT: a token without read:notifications was told a notification: %s", told)
	}

}

// TestMastodonStreamNames: every way a client names a stream comes to the
// name events are sent to - a list by its feed, a tag in lowercase - and what
// names nothing the interface sends is refused: an unknown stream, a list the
// account has not, a tag longer than any; and a connection follows a bounded
// number of streams.
func TestMastodonStreamNames(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	_, made := mastodon_request(t, token, "POST", "/api/v1/lists", map[string]any{"title": "Friends"})
	list := fmt.Sprint(mastodon_map(made)["id"])
	s := &mastodon_session{token: token_lookup(token), user: alice, account: "f1"}
	for _, c := range []struct {
		stream, tag, list string
		name              string
		status            int
	}{
		{"list", "", list, "list:list1", 0},
		{"list", "", "999", "", http.StatusNotFound},
		{"hashtag", "Cats", "", "hashtag:cats", 0},
		{"hashtag:local", "#Cats", "", "hashtag:cats", 0},
		{"hashtag", "", "", "", http.StatusBadRequest},
		{"hashtag", strings.Repeat("a", mastodon_tag_maximum+1), "", "", http.StatusBadRequest},
		{"public:local:media", "", "", "public", 0},
		{"user", "", "", "user", 0},
		{"anything", "", "", "", http.StatusBadRequest},
	} {
		name, refused := mastodon_stream_name(s, c.stream, c.tag, c.list)
		status := 0
		if refused != nil {
			status = refused.status
		}
		if name != c.name || status != c.status {
			t.Errorf("THE POINT: %s %q %q = %q %d, want %q %d", c.stream, c.tag, c.list, name, status, c.name, c.status)
		}
	}

	// The path form, as server-sent events, follows the list's feed.
	server := mastodon_stream_server(t)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	events, stop := context.WithCancel(ctx)
	request, _ := http.NewRequestWithContext(events, "GET", server.URL+"/api/v1/streaming/list?list="+list, nil)
	request.Header.Set("Authorization", "Bearer "+token)
	response, err := http.DefaultClient.Do(request)
	if err != nil || response.StatusCode != http.StatusOK {
		t.Fatalf("CONTROL: the list's event stream = %v %v", response, err)
	}
	mastodon_stream_following(t, alice.UID, "list:list1", 1)
	stop()
	response.Body.Close()

	ws := mastodon_stream_dial(t, ctx, server, token, "")
	for i := range mastodon_stream_maximum + 8 {
		ws.Write(ctx, websocket.MessageText, []byte(fmt.Sprintf(`{"type":"subscribe","stream":"hashtag","tag":"tag%d"}`, i)))
	}
	ws.Write(ctx, websocket.MessageText, []byte(`{"type":"subscribe","stream":"nonsense"}`))
	refusals := 0
	for refusals < 9 {
		read, done := context.WithTimeout(ctx, 5*time.Second)
		_, message, err := ws.Read(read)
		done()
		if err != nil {
			break
		}
		if strings.Contains(string(message), `"error"`) {
			refusals++
		}
	}
	held := 0
	for _, st := range mastodon_streams_of(alice.UID) {
		st.lock.Lock()
		held = max(held, len(st.streams))
		st.lock.Unlock()
	}
	if held != mastodon_stream_maximum || refusals != 9 {
		t.Errorf("THE POINT: a connection holds %d streams, %d refused, after %d asked", held, refusals, mastodon_stream_maximum+9)
	}
}

// TestMastodonTimelineFilteredPage: a page whose every post a filter hides
// is empty and still leads on to the next.
func TestMastodonTimelineFilteredPage(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	_, oldest := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "kept"})
	_, older := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "spoilers one"})
	mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "spoilers two"})
	mastodon_request(t, token, "POST", "/api/v2/filters", map[string]any{"title": "No spoilers", "context": []string{"home"}, "filter_action": "hide", "keywords_attributes": []any{map[string]any{"keyword": "spoilers"}}})
	w, page := mastodon_request(t, token, "GET", "/api/v1/timelines/home?limit=2", nil)
	if len(mastodon_items(page)) != 0 {
		t.Fatalf("CONTROL: the hidden page = %v", page)
	}
	if !strings.Contains(w.Header().Get("Link"), "max_id="+fmt.Sprint(mastodon_map(older)["id"])) {
		t.Fatalf("THE POINT: a page all hidden leads nowhere: %q", w.Header().Get("Link"))
	}
	if _, next := mastodon_request(t, token, "GET", "/api/v1/timelines/home?limit=2&max_id="+fmt.Sprint(mastodon_map(older)["id"]), nil); len(mastodon_items(next)) != 1 || mastodon_items(next)[0]["id"] != mastodon_map(oldest)["id"] {
		t.Errorf("the page after = %v", next)
	}
}

// TestMastodonFilterContexts: a filter hides a status only where it is shown
// in one of the filter's contexts - home, public, a thread - and never among
// the favourites; the status carries what it matched wherever it is shown;
// a stream following home and public is told on the one the filter leaves.
func TestMastodonFilterContexts(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	_, posted := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "spoilers ahead"})
	post := fmt.Sprint(mastodon_map(posted)["id"])
	mastodon_request(t, token, "POST", "/api/v1/statuses/"+post+"/favourite", nil)
	mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "spoilers in reply", "in_reply_to_id": post})
	_, made := mastodon_request(t, token, "POST", "/api/v2/filters", map[string]any{"title": "No spoilers", "context": []string{"notifications"}, "filter_action": "hide", "keywords_attributes": []any{map[string]any{"keyword": "spoilers"}}})
	filter := fmt.Sprint(mastodon_map(made)["id"])
	shown := func(path string) []map[string]any {
		_, answer := mastodon_request(t, token, "GET", path, nil)
		return mastodon_items(answer)
	}
	descendants := func() int {
		_, answer := mastodon_request(t, token, "GET", "/api/v1/statuses/"+post+"/context", nil)
		return len(mastodon_items(mastodon_map(answer)["descendants"]))
	}
	contexts := func(names ...string) {
		mastodon_request(t, token, "PUT", "/api/v2/filters/"+filter, map[string]any{"context": names})
	}

	if items := shown("/api/v1/timelines/home"); len(items) != 1 || len(items[0]["filtered"].([]any)) != 1 {
		t.Errorf("THE POINT: a filter for the notifications hid the status at home, or left it unmarked: %v", items)
	}
	contexts("public")
	if items := shown("/api/v1/timelines/home"); len(items) != 1 {
		t.Errorf("THE POINT: a filter for public timelines hid the status at home: %v", items)
	}
	if items := shown("/api/v1/timelines/public"); len(items) != 0 {
		t.Errorf("THE POINT: a filter for public timelines left the status there: %v", items)
	}
	if descendants() != 1 {
		t.Errorf("THE POINT: a filter for public timelines hid a reply in the thread")
	}

	// A stream on both is told on the one the filter leaves.
	st := &mastodon_stream{session: mastodon_session_for(alice, account_hosted_get(alice, "f1")), streams: map[string]bool{"user": true, "public": true}, events: make(chan []byte, 4), ended: make(chan struct{})}
	mastodon_heard_post([]*mastodon_stream{st}, "post/create", "p1")
	select {
	case message := <-st.events:
		var event struct {
			Stream []string `json:"stream"`
		}
		json.Unmarshal(message, &event)
		if strings.Join(event.Stream, " ") != "user" {
			t.Errorf("THE POINT: the stream was told on %v", event.Stream)
		}
	default:
		t.Error("THE POINT: the stream was told nothing")
	}

	contexts("thread", "home")
	if descendants() != 0 {
		t.Errorf("THE POINT: a filter for threads left the reply in the thread")
	}
	if items := shown("/api/v1/timelines/home"); len(items) != 0 {
		t.Errorf("CONTROL: a filter for home left the status there: %v", items)
	}
	if items := shown("/api/v1/favourites"); len(items) != 1 {
		t.Errorf("THE POINT: a filter hid a favourite: %v", items)
	}
	_, me := mastodon_request(t, token, "GET", "/api/v1/accounts/verify_credentials", nil)
	own := "/api/v1/accounts/" + fmt.Sprint(mastodon_map(me)["id"]) + "/statuses"
	if items := shown(own); len(items) != 1 {
		t.Errorf("THE POINT: a filter for home and threads hid the status on the account's page: %v", items)
	}
	contexts("account")
	if items := shown(own); len(items) != 0 {
		t.Errorf("THE POINT: a filter for accounts left the status on the account's page: %v", items)
	}
}

// TestMastodonFilterNotifications: a filter for the notifications hides a
// notification whose status it matches; one for home leaves it.
func TestMastodonFilterNotifications(t *testing.T) {
	alice, fake := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	_, posted := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "mine"})
	mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "spoilers in reply", "in_reply_to_id": mastodon_map(posted)["id"]})
	mastodon_notification_rows = func(s *mastodon_session) []map[string]any {
		return []map[string]any{{"id": "n1", "app": "feeds1", "topic": "comment/mine", "object": "feed1", "created": now(), "event": "feeds1:comment/mine:" + fake.comments[0]["id"].(string)}}
	}
	_, made := mastodon_request(t, token, "POST", "/api/v2/filters", map[string]any{"title": "No spoilers", "context": []string{"home"}, "filter_action": "hide", "keywords_attributes": []any{map[string]any{"keyword": "spoilers"}}})
	if _, listed := mastodon_request(t, token, "GET", "/api/v1/notifications", nil); len(mastodon_items(listed)) != 1 {
		t.Fatalf("CONTROL: a filter for home hid the notification: %v", listed)
	}
	mastodon_request(t, token, "PUT", "/api/v2/filters/"+fmt.Sprint(mastodon_map(made)["id"]), map[string]any{"context": []string{"notifications"}})
	if _, listed := mastodon_request(t, token, "GET", "/api/v1/notifications", nil); len(mastodon_items(listed)) != 0 {
		t.Errorf("THE POINT: a filter for the notifications left the notification: %v", listed)
	}
}

// mastodon_notifications_source is a notifications app as Starlark: rows
// built from their ids, and each call of get and list recorded.
const mastodon_notifications_source = `
def database_create():
    mochi.db.execute("create table calls (name text not null)")

def row(id):
    return {"id": id, "app": "feeds1", "topic": "account", "object": "f1", "created": mochi.time.now(), "event": "feeds1:account:follow:https://remote.example/users/" + id, "read": 0}

def function_get(context, id=""):
    mochi.db.execute("insert into calls (name) values ('get')")
    if id in ("n1", "n2"):
        return row(id)
    return None

def function_list(context):
    mochi.db.execute("insert into calls (name) values ('list')")
    return [row("n1"), row("n2")]
`

// TestMastodonNotificationGet: a new notification is read once by its id,
// for every hosted account the user has, from a notifications app with get;
// from an older app without, it is found among its rows.
func TestMastodonNotificationGet(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('f2', 'fediverse', '', 'other@example.com', ?, 1, 1, 1)", json_encode(map[string]any{"hosted": true, "handle": "other", "domain": "example.com"}))
	if err := actor_register(alice, "f2", "fediverse", "example.com", "other"); err != nil {
		t.Fatal(err)
	}
	functions := map[string]AppFunction{"get": {Function: "function_get"}, "list": {Function: "function_list"}}
	a := mastodon_starlark_app(t, "notes1", []string{"notifications"}, mastodon_notifications_source, functions)
	calls := func(a *App) []string {
		rows, _ := db_app(alice, a).rows("select name from calls")
		var out []string
		for _, row := range rows {
			out = append(out, row_string(row, "name"))
		}
		return out
	}
	recorded := func(row string) int {
		return db_user(alice, "networks").integer("select count(*) from alerts where row=?", row)
	}
	mastodon_heard_notification(alice, "n1")
	if got := calls(a); strings.Join(got, " ") != "get" {
		t.Errorf("THE POINT: the notifications app was asked %v, want get once", got)
	}
	if recorded("n1") != 2 {
		t.Errorf("CONTROL: the notification was kept for %d accounts, want 2", recorded("n1"))
	}

	older := mastodon_starlark_app(t, "notes2", []string{"notifications"}, mastodon_notifications_source, map[string]AppFunction{"list": {Function: "function_list"}})
	apps_lock.Lock()
	delete(apps, "notes1")
	apps_lock.Unlock()
	resolution_invalidate()
	mastodon_heard_notification(alice, "n2")
	if got := calls(older); strings.Join(got, " ") != "list" {
		t.Errorf("THE POINT: an app without get was asked %v, want list once", got)
	}
	if recorded("n2") != 2 {
		t.Errorf("THE POINT: from an app without get the notification was kept for %d accounts, want 2", recorded("n2"))
	}
}

// TestMastodonSnapshotsPrune: a post, a boost and a message are not kept as
// shown, a comment only for who wrote it; the prune lets go of Notes,
// comments, people and conversations unshown for the period, and of statuses
// kept before by other keys at once, but keeps the people the user's accounts
// follow, are followed by, block or mute, and what else the interface keeps.
// A conversation's mark taking it off the list goes once the conversation was
// shown newer than the mark, even where that conversation goes too, and never
// while it still hides the conversation, however old.
func TestMastodonSnapshotsPrune(t *testing.T) {
	alice, fake := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	_, posted := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "a post"})
	mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "a reply", "in_reply_to_id": mastodon_map(posted)["id"]})
	mastodon_request(t, token, "GET", "/api/v1/timelines/home", nil)
	s := mastodon_session_for(alice, account_hosted_get(alice, "f1"))
	mastodon_direct_status(nil, s, map[string]any{"id": "m9", "chat": "chat1", "mine": true, "body": "hi", "created": now()})
	networks := db_user(alice, "networks")
	count := func(kind string, key string) int {
		return networks.integer("select count(*) from snapshots where kind=? and key=?", kind, key)
	}
	if count("status", "post:p1") != 0 || count("status", "message:m9") != 0 {
		t.Errorf("THE POINT: a post or a message was kept as shown")
	}
	comment := "comment:" + fake.comments[0]["id"].(string)
	if held := mastodon_snapshot_get(alice, "status", comment); held == nil || mastodon_map(held["account"])["id"] == nil || held["content"] != nil {
		t.Errorf("THE POINT: the comment kept = %v, want only who wrote it", held)
	}

	old := now() - mastodon_snapshot_age - 60
	keep := func(kind string, key string, updated int64) {
		networks.exec("insert into snapshots (kind, key, document, created, updated) values (?, ?, '{}', ?, ?) on conflict(kind, key) do update set updated=excluded.updated", kind, key, updated, updated)
	}
	keep("status", "note:https://remote.example/notes/old", old)
	keep("status", "note:https://remote.example/notes/fresh", now())
	keep("status", "comment:old", old)
	keep("status", "post:legacy", now())
	keep("status", "boost:legacy", now())
	keep("account", "https://remote.example/users/gone", old)
	keep("account", "https://remote.example/users/follower", old)
	keep("account", "https://remote.example/users/followed", old)
	keep("account", "https://remote.example/users/blocked", old)
	keep("account", "https://remote.example/users/fresh", now())
	keep("upload", "u1", old)
	keep("lemmy", "replies/f1", old)
	// A conversation as last shown, by when it was updated, and a mark
	// taking one off the list, by when it was taken.
	hold := func(kind string, key string, document map[string]any, updated int64) {
		networks.exec("insert into snapshots (kind, key, document, created, updated) values (?, ?, ?, ?, ?)", kind, key, json_encode(document), updated, updated)
	}
	marked := now() - 2*mastodon_snapshot_age
	hold("conversation", "chat-old", map[string]any{"updated": marked}, old)
	hold("conversation", "chat-fresh", map[string]any{"updated": marked}, now())
	hold("hidden", "chat-live", map[string]any{"at": marked}, marked)
	hold("conversation", "chat-live", map[string]any{"updated": marked - 60}, old)
	hold("hidden", "chat-unshown", map[string]any{"at": marked}, marked)
	hold("hidden", "chat-moved", map[string]any{"at": marked}, marked)
	hold("conversation", "chat-moved", map[string]any{"updated": marked + 60}, now())
	hold("hidden", "chat-moved-long", map[string]any{"at": marked}, marked)
	hold("conversation", "chat-moved-long", map[string]any{"updated": marked + 60}, old)
	user := db_user(alice, "user")
	user.exec("insert into followers (account, actor, inbox, created) values ('f1', 'https://remote.example/users/follower', 'https://remote.example/inbox', 1)")
	user.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', 'https://remote.example/users/followed', 'https://remote.example/inbox', 'x', 1, 1)")
	user.exec("insert into blocked (actor, created) values ('https://remote.example/users/blocked', 1)")

	mastodon_snapshots_prune(alice)
	for _, c := range []struct {
		kind, key string
		kept      bool
	}{
		{"status", "note:https://remote.example/notes/old", false},
		{"status", "note:https://remote.example/notes/fresh", true},
		{"status", "comment:old", false},
		{"status", comment, true},
		{"status", "post:legacy", false},
		{"status", "boost:legacy", false},
		{"account", "https://remote.example/users/gone", false},
		{"account", "https://remote.example/users/follower", true},
		{"account", "https://remote.example/users/followed", true},
		{"account", "https://remote.example/users/blocked", true},
		{"account", "https://remote.example/users/fresh", true},
		{"upload", "u1", true},
		{"lemmy", "replies/f1", true},
		{"conversation", "chat-old", false},
		{"conversation", "chat-fresh", true},
		{"hidden", "chat-live", true},
		{"conversation", "chat-live", false},
		{"hidden", "chat-unshown", true},
		{"hidden", "chat-moved", false},
		{"conversation", "chat-moved", true},
		{"hidden", "chat-moved-long", false},
		{"conversation", "chat-moved-long", false},
	} {
		if kept := count(c.kind, c.key) == 1; kept != c.kept {
			t.Errorf("THE POINT: the %s %s kept %v, want %v", c.kind, c.key, kept, c.kept)
		}
	}

	// A person blocked as they are unfollowed, or muted as they stop
	// following, keeps what the lists show them from; one no list shows any
	// more does not.
	blocking := "https://remote.example/users/blocking"
	muting := "https://remote.example/users/muting"
	leaving := "https://remote.example/users/leaving"
	for _, person := range []string{blocking, muting, leaving} {
		keep("account", person, now())
		user.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, 'https://remote.example/inbox', 'x', 1, 1)", person)
	}
	blocked_add(alice, blocking)
	user.exec("insert into muted (actor, created) values (?, 1)", muting)
	for _, person := range []string{muting, leaving} {
		user.exec("delete from following where actor=?", person)
		mastodon_forget(alice, person)
	}
	for person, kept := range map[string]bool{blocking: true, muting: true, leaving: false} {
		if (count("account", person) == 1) != kept {
			t.Errorf("THE POINT: the account of %s kept %v, want %v", person, !kept, kept)
		}
	}
}

// TestMastodonPushPolicy: a push subscription asking for notifications only
// from those the account follows, or only from its followers, is pushed only
// those; a notification from someone in Mochi, in no follow list, is pushed
// either way; one asking for none is pushed nothing. Each push is signed with
// the server's contact (webpush_subject), as every other Web Push it sends.
func TestMastodonPushPolicy(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write push")
	webpush_ensure()
	previous := webpush_subject
	t.Cleanup(func() { webpush_subject = previous })
	webpush_subject = "operator@mochi.example"
	pushed := make(chan struct{}, 8)
	var authorization string // set before each push is signalled
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		authorization = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusCreated)
		pushed <- struct{}{}
	}))
	t.Cleanup(endpoint.Close)
	private, _ := ecdh.P256().GenerateKey(rand.Reader)
	key := base64.RawURLEncoding.EncodeToString(private.PublicKey().Bytes())
	secret := make([]byte, 16)
	rand.Read(secret)
	if w, made := mastodon_request(t, token, "POST", "/api/v1/push/subscription", map[string]any{"subscription": map[string]any{"endpoint": "https://push.example/send/abc", "keys": map[string]any{"p256dh": key, "auth": base64.RawURLEncoding.EncodeToString(secret)}}, "data": map[string]any{"alerts": map[string]any{"mention": true}, "policy": "followed"}}); w.Code != http.StatusOK || mastodon_map(made)["policy"] != "followed" {
		t.Fatalf("CONTROL: the subscription = %d %v", w.Code, made)
	}
	db_user(alice, "networks").exec("update subscriptions set endpoint=?", endpoint.URL+"/send/abc")
	s := mastodon_session_for(alice, account_hosted_get(alice, "f1"))
	push := func(from string) bool {
		mastodon_push(s, map[string]any{"id": "1", "type": "mention", "account": map[string]any{"uri": from, "display_name": "Someone"}})
		select {
		case <-pushed:
			return true
		case <-time.After(300 * time.Millisecond):
			return false
		}
	}
	policy := func(name string) {
		mastodon_request(t, token, "PUT", "/api/v1/push/subscription", map[string]any{"data": map[string]any{"policy": name}})
	}
	bob, carol := "https://remote.example/users/bob", "https://remote.example/users/carol"
	if push(bob) {
		t.Error("THE POINT: followed pushed someone the account does not follow")
	}
	user := db_user(alice, "user")
	user.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, 'https://remote.example/inbox', 'x', 1, 1)", bob)
	user.exec("insert into following (account, actor, inbox, activity, accepted, created) values ('f1', ?, 'https://remote.example/inbox', 'y', 0, 1)", carol)
	if !push(bob) {
		t.Error("THE POINT: followed did not push someone the account follows")
	}
	// webpush-go writes "mailto:" before a contact that is not an https
	// address: the contact given as "mailto:webpush@<domain>" went out as
	// "mailto:mailto:webpush@<domain>".
	parts := strings.Split(strings.TrimPrefix(strings.SplitN(authorization, ",", 2)[0], "vapid t="), ".")
	if len(parts) != 3 {
		t.Fatalf("no VAPID token in %q", authorization)
	}
	if claims, _ := base64.RawURLEncoding.DecodeString(parts[1]); !strings.Contains(string(claims), `"sub":"mailto:operator@mochi.example"`) {
		t.Errorf("THE POINT: the push was signed with the claims %s, not the server's contact", claims)
	}
	if push(carol) {
		t.Error("THE POINT: followed pushed someone whose follow is not accepted")
	}
	if !push("identity:someone") {
		t.Error("THE POINT: followed did not push someone in Mochi")
	}
	policy("follower")
	if push(bob) {
		t.Error("THE POINT: follower pushed someone who does not follow the account")
	}
	user.exec("insert into followers (account, actor, inbox, created) values ('f1', ?, 'https://remote.example/inbox', 1)", bob)
	if !push(bob) {
		t.Error("THE POINT: follower did not push a follower")
	}
	policy("none")
	if push("identity:someone") {
		t.Error("THE POINT: none pushed")
	}
}

// mastodon_chat_older is a chat app older than files in direct messages: its
// send takes no media.
const mastodon_chat_older = `
def database_create():
    mochi.db.execute("create table sent (body text not null)")

def function_direct_send(context, account, body, people=None, chat="", kind=""):
    mochi.db.execute("insert into sent (body) values (?)", body)
    return {"id": "m1", "chat": "chat1", "member": "e-alice", "name": "Alice", "body": body, "created": mochi.time.now(), "mine": True}
`

// TestMastodonDirectMedia: a direct status's files go to the conversations
// app with its text, and the uploads go once it is sent; a chat app older
// than files in direct messages has the status refused, saying so, and the
// uploads stay for another try.
func TestMastodonDirectMedia(t *testing.T) {
	alice, fake := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	resolve_lock.Lock()
	resolve_cache["@bob@remote.example"] = resolve_entry{value: &resolved{Network: "fediverse", Type: "person", ID: "https://remote.example/users/bob", Username: "bob", Host: "remote.example", Name: "Bob", URL: "https://remote.example/@bob"}, expires: time.Now().Add(time.Hour)}
	resolve_lock.Unlock()
	picture := mastodon_png(64)
	_, uploaded := mastodon_media_send(t, token, picture)
	if w, sent := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "@bob@remote.example Look", "visibility": "direct", "media_ids": []string{fmt.Sprint(uploaded["id"])}}); w.Code != http.StatusOK || mastodon_map(sent)["visibility"] != "direct" {
		t.Fatalf("CONTROL: the direct status = %d %v", w.Code, sent)
	}
	media, _ := fake.sent("direct/send")["media"].([]any)
	if len(media) != 1 || !bytes.Equal(mastodon_map(media[0])["data"].([]byte), picture) {
		t.Errorf("THE POINT: the conversations app was sent the files %v", media)
	}
	if kept := mastodon_uploads(alice); len(kept) != 0 {
		t.Errorf("THE POINT: the uploads a direct status took stayed: %v", kept)
	}

	apps_lock.Lock()
	delete(apps, "chat1")
	apps_lock.Unlock()
	mastodon_starlark_app(t, "chat2", []string{"chat"}, mastodon_chat_older, map[string]AppFunction{"direct/send": {Function: "function_direct_send"}})
	mastodon_caller = func(s *mastodon_session, a *App, function string, args Map) (any, error) {
		if strings.HasPrefix(function, "direct/") {
			return app_call_as_server(s.user, a, function, args)
		}
		return fake.call(s, a, function, args)
	}
	_, uploaded = mastodon_media_send(t, token, picture)
	if w, refused := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "@bob@remote.example Look", "visibility": "direct", "media_ids": []string{fmt.Sprint(uploaded["id"])}}); w.Code != http.StatusUnprocessableEntity || !strings.Contains(fmt.Sprint(mastodon_map(refused)["error"]), "cannot carry files") {
		t.Errorf("THE POINT: a direct status with files to an older chat = %d %v", w.Code, refused)
	}
	if kept := mastodon_uploads(alice); len(kept) != 1 {
		t.Errorf("THE POINT: the uploads of a refused direct status went: %v", kept)
	}
	if w, sent := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "@bob@remote.example Words alone", "visibility": "direct"}); w.Code != http.StatusOK {
		t.Errorf("CONTROL: a direct status without files to an older chat = %d %v", w.Code, sent)
	}
}

// TestMastodonDomainBlocks: a domain block is the user's block of the domain,
// checked as every block is: a bare top-level name, or anything that is no
// host, is refused.
func TestMastodonDomainBlocks(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write follow")
	for _, domain := range []string{"com", "social", "spam.example:8080", "", "a b.example"} {
		if w, _ := mastodon_request(t, token, "POST", "/api/v1/domain_blocks", url.Values{"domain": {domain}}); w.Code != http.StatusUnprocessableEntity {
			t.Errorf("THE POINT: blocking %q = %d", domain, w.Code)
		}
	}
	if w, _ := mastodon_request(t, token, "POST", "/api/v1/domain_blocks", url.Values{"domain": {" Spam.Example "}}); w.Code != http.StatusOK {
		t.Errorf("CONTROL: blocking a domain = %d", w.Code)
	}
	if _, domains := mastodon_request(t, token, "GET", "/api/v1/domain_blocks", nil); fmt.Sprint(domains) != "[spam.example]" {
		t.Errorf("THE POINT: the blocks = %v", domains)
	}
	mastodon_request(t, token, "DELETE", "/api/v1/domain_blocks?domain=spam.example", nil)
	if _, domains := mastodon_request(t, token, "GET", "/api/v1/domain_blocks", nil); fmt.Sprint(domains) != "[]" {
		t.Errorf("the blocks after the unblock = %v", domains)
	}
}

// TestLemmySessionWrites: a Lemmy app's request moves its sign-in's expiry
// in the credentials only when it would move by more than a day, and records
// its use each time.
func TestLemmySessionWrites(t *testing.T) {
	_, _, _, password := create_lemmy_test_env(t)
	jwt := lemmy_client_login(t, password)
	hash := token_hash(jwt)
	users := db_open("db/users.db")
	expires := func() int64 { return users.integer64("select expires from tokens where hash=?", hash) }
	recent := now() + lemmy_lifetime - 3600
	users.exec("update tokens set expires=? where hash=?", recent, hash)
	db_open("db/sessions.db").exec("update accesses set used=0 where hash=?", hash)
	if w, _ := lemmy_client_request(t, jwt, "GET", "/api/v3/user/validate_auth", nil); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: the request = %d", w.Code)
	}
	if expires() != recent {
		t.Errorf("THE POINT: the expiry was written within the day: %d, was %d", expires(), recent)
	}
	if used := db_open("db/sessions.db").integer64("select used from accesses where hash=?", hash); used < now()-60 {
		t.Errorf("THE POINT: the use was not recorded: %d", used)
	}
	stale := now() + lemmy_lifetime - 2*86400
	users.exec("update tokens set expires=? where hash=?", stale, hash)
	lemmy_client_request(t, jwt, "GET", "/api/v3/user/validate_auth", nil)
	if expires() < now()+lemmy_lifetime-60 {
		t.Errorf("THE POINT: an expiry two days behind was not moved: %d", expires())
	}
}

// TestLemmyReadMarks: the read marks keep the order they were made in, the
// oldest going first past the maximum, one unread leaving the rest in place;
// marks made at once are all kept.
func TestLemmyReadMarks(t *testing.T) {
	alice, _, _, _ := create_lemmy_test_env(t)
	s := &lemmy_session{user: alice, account: "f1"}
	ids := make([]string, lemmy_read_maximum)
	for i := range ids {
		ids[i] = fmt.Sprintf("c%05d", i)
	}
	lemmy_read_mark(s, "replies", ids, true)
	lemmy_read_mark(s, "replies", []string{"newest"}, true)
	lemmy_read_mark(s, "replies", []string{"c00002"}, false)
	list := mastodon_list_strings(mastodon_snapshot_get(alice, "lemmy", "replies/f1")["read"])
	if len(list) != lemmy_read_maximum-1 || list[0] != "c00001" || list[1] != "c00003" || list[len(list)-1] != "newest" {
		t.Errorf("THE POINT: the marks = %d, from %v to %v", len(list), list[:min(3, len(list))], list[max(len(list)-1, 0):])
	}

	var wait sync.WaitGroup
	start := make(chan struct{})
	for i := range 40 {
		wait.Add(1)
		go func() {
			defer wait.Done()
			<-start
			for j := range 5 {
				lemmy_read_mark(s, "mentions", []string{fmt.Sprintf("m%d-%d", i, j)}, true)
			}
		}()
	}
	close(start)
	wait.Wait()
	if marks := mastodon_list_strings(mastodon_snapshot_get(alice, "lemmy", "mentions/f1")["read"]); len(marks) != 200 {
		t.Errorf("THE POINT: of 200 marks made at once %d were kept", len(marks))
	}
}

// TestLemmyProfileOwned: a Lemmy server may name only a person of its own as
// the one linking.
func TestLemmyProfileOwned(t *testing.T) {
	alice := create_linked_test_env(t)
	actor := ""
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"my_user": map[string]any{"local_user_view": map[string]any{"person": map[string]any{"id": 7, "name": "alice", "display_name": "Alice", "actor_id": actor}}}})
	}))
	t.Cleanup(server.Close)
	host := fake_host(server)
	l := &linked{user: alice, kind: "lemmy", data: map[string]any{"server": host, "token": "tok1"}}
	actor = "https://lemmy.world/u/someone"
	if profile, err := lemmy_profile(t.Context(), l); err == nil || !strings.Contains(err.Error(), "another server") {
		t.Errorf("THE POINT: a person on another server = %v %v", profile, err)
	}
	actor = server.URL + "/u/alice"
	if profile, err := lemmy_profile(t.Context(), l); err != nil || profile.ID != actor {
		t.Errorf("CONTROL: the server's own person = %v %v", profile, err)
	}
}

// mastodon_media_request sends a Mastodon app's upload with a body read
// through the reader given, as a server reads it, answering the recorder.
func mastodon_media_request(t *testing.T, token string, body io.Reader, length int64, kind string, limit int64) *httptest.ResponseRecorder {
	t.Helper()
	request := httptest.NewRequest("POST", "http://example.com/api/v2/media", body)
	request.ContentLength = length
	request.Header.Set("Content-Type", kind)
	request.Header.Set("Authorization", "Bearer "+token)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = request
	if limit > 0 {
		// As web_body_limit caps the body at the engine's maximum.
		c.Request.Body = http.MaxBytesReader(w, c.Request.Body, limit)
	}
	mastodon_route(c)
	return w
}

// TestMastodonUploadSpooled: a file a Mastodon app uploads is parsed as an
// app action's upload is: a part past web_multipart_memory is written to a
// temporary file as it is read rather than held in memory, and the file is
// gone once the request is answered; a body past the cap on it is answered
// as too large.
func TestMastodonUploadSpooled(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	spool := t.TempDir()
	t.Setenv("TMPDIR", spool)
	content := mastodon_png(web_multipart_memory + 48<<10)
	form := func() (*bytes.Buffer, string) {
		var body bytes.Buffer
		writer := multipart.NewWriter(&body)
		part, _ := writer.CreateFormFile("file", "cat.png")
		part.Write(content)
		writer.Close()
		return &body, writer.FormDataContentType()
	}

	body, kind := form()
	length := int64(body.Len())
	probe := &spool_probe{reader: body, dir: spool}
	if w := mastodon_media_request(t, token, probe, length, kind, 0); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: the upload = %d %.200s", w.Code, w.Body.String())
	}
	if probe.spooled == 0 {
		t.Errorf("THE POINT: a %d-byte upload was held in memory through the parse; want it written to a temporary file", len(content))
	}
	if left, _ := filepath.Glob(filepath.Join(spool, "multipart-*")); len(left) != 0 {
		t.Errorf("THE POINT: the upload's temporary files stayed once it was answered: %v", left)
	}
	kept := mastodon_uploads(alice)
	if len(kept) != 1 {
		t.Fatalf("uploads kept = %v", kept)
	}
	if data, err := os.ReadFile(mastodon_upload_path(alice, kept[0])); err != nil || !bytes.Equal(data, content) {
		t.Errorf("CONTROL: the upload kept %d of %d bytes: %v", len(data), len(content), err)
	}

	body, kind = form()
	if w := mastodon_media_request(t, token, body, int64(body.Len()), kind, web_multipart_memory); w.Code != http.StatusRequestEntityTooLarge || !strings.Contains(w.Body.String(), "too large") {
		t.Errorf("THE POINT: an upload past the cap = %d %s", w.Code, w.Body.String())
	}
	if kept := mastodon_uploads(alice); len(kept) != 1 {
		t.Errorf("the upload past the cap was kept: %v", kept)
	}
}

// TestMastodonCredentialsSource: a client sending a default visibility,
// sensitivity or language for posts, or hiding the account's lists of
// people, none of which Mochi keeps, has the change refused by form or by
// JSON, and nothing it asks is changed; one sending them as the account
// answers them, as clients send a whole form, is answered.
func TestMastodonCredentialsSource(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	changing, settle := mastodon_changes(t, alice)
	label := func() string { return row_string(account_hosted_get(alice, "f1"), "label") }
	path := "/api/v1/accounts/update_credentials"
	if w, answer := mastodon_request(t, token, "PATCH", path, url.Values{"display_name": {"Alice Two"}}); w.Code != http.StatusOK {
		t.Fatalf("CONTROL: the name = %d %v", w.Code, answer)
	}
	settle()

	for what, body := range map[string]any{
		"the form as it stands": url.Values{"display_name": {"Alice Two"}, "source[privacy]": {"public"}, "source[sensitive]": {"false"}, "source[language]": {""}, "hide_collections": {"false"}},
		"the JSON as it stands": map[string]any{"display_name": "Alice Two", "source": map[string]any{"privacy": "public", "sensitive": false, "language": ""}, "hide_collections": false},
	} {
		if w, answer := mastodon_request(t, token, "PATCH", path, body); w.Code != http.StatusOK {
			t.Errorf("THE POINT: %s = %d %v", what, w.Code, answer)
		}
	}

	for _, c := range []struct {
		what string
		body any
		says string
	}{
		{"a default visibility", url.Values{"display_name": {"Alice Three"}, "source[privacy]": {"private"}}, "visibility"},
		{"a default visibility by JSON", map[string]any{"display_name": "Alice Three", "source": map[string]any{"privacy": "unlisted"}}, "visibility"},
		{"posts sensitive by default", url.Values{"display_name": {"Alice Three"}, "source[sensitive]": {"true"}}, "sensitive"},
		{"posts sensitive by default by JSON", map[string]any{"display_name": "Alice Three", "source": map[string]any{"sensitive": true}}, "sensitive"},
		{"a default language", url.Values{"display_name": {"Alice Three"}, "source[language]": {"de"}}, "language"},
		{"a default language by JSON", map[string]any{"display_name": "Alice Three", "source": map[string]any{"language": "fr"}}, "language"},
		{"hidden lists of people", url.Values{"display_name": {"Alice Three"}, "hide_collections": {"true"}}, "follows"},
		{"hidden lists of people by JSON", map[string]any{"display_name": "Alice Three", "hide_collections": true}, "follows"},
	} {
		w, answer := mastodon_request(t, token, "PATCH", path, c.body)
		if failure := fmt.Sprint(mastodon_map(answer)["error"]); w.Code != http.StatusUnprocessableEntity || !strings.Contains(failure, c.says) || !strings.Contains(failure, "Mochi") {
			t.Errorf("THE POINT: a change to %s = %d %v", c.what, w.Code, answer)
		}
		if label() != "Alice Two" || changing() {
			t.Errorf("THE POINT: a refused change to %s changed the name to %q", c.what, label())
			// The name put back, so the next change starts as this one did.
			mastodon_request(t, token, "PATCH", path, url.Values{"display_name": {"Alice Two"}})
			settle()
		}
	}
}

// TestMastodonUploadPrevious: an upload made before uploads were held to the
// quota, attached by a status after, is read from where it waited then, and
// goes from there once the status takes it.
func TestMastodonUploadPrevious(t *testing.T) {
	alice, fake := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	id := "a0000000000000000000000000000002"
	picture := mastodon_png(64)
	previous := filepath.Join(user_storage_dir(alice), "uploads", id)
	if err := os.MkdirAll(filepath.Dir(previous), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(previous, picture, 0o600); err != nil {
		t.Fatal(err)
	}
	mastodon_snapshot(alice, "upload", id, map[string]any{"id": id, "name": "cat.png", "type": "image/png", "size": len(picture), "description": ""})
	number := mastodon_number(alice, "media", id, now())
	if w, posted := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "an older cat", "media_ids": []string{number}}); w.Code != http.StatusOK {
		t.Fatalf("THE POINT: a status with an upload where uploads waited before = %d %v", w.Code, posted)
	}
	media, _ := fake.sent("mastodon/create")["media"].([]any)
	if len(media) != 1 || !bytes.Equal(mastodon_map(media[0])["data"].([]byte), picture) {
		t.Errorf("THE POINT: the feeds app was sent the files %v", media)
	}
	if _, err := os.Stat(previous); !os.IsNotExist(err) {
		t.Errorf("the upload the status took is still where it waited: %v", err)
	}
}

// mastodon_comment_add puts a comment on a post into the fake, by the person
// given, answering the comment given; it answers when it was made.
func mastodon_comment_add(fake *mastodon_feeds, id string, post string, parent string, person string, name string) int64 {
	fake.lock.Lock()
	defer fake.lock.Unlock()
	created := now() + 100 + int64(len(fake.comments))
	fake.comments = append(fake.comments, map[string]any{"id": id, "post": post, "parent": parent, "subscriber": person, "name": name, "body": "Words of " + name, "format": "text", "created": created, "edited": int64(0), "remote": "", "mine": false, "reaction": "", "likes": int64(0), "replies": int64(0)})
	return created
}

// TestMastodonThreadRepliesName: a reply in a thread names who wrote what it
// answers the first time it is shown, with nothing kept from before: each
// ancestor of a comment, the comments answering the comment asked for, and a
// reply just posted to a comment never shown; and a chain of comments that
// comes back on itself is answered, not followed for ever.
func TestMastodonThreadRepliesName(t *testing.T) {
	alice, fake := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	_, posted := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "a post"})
	post := fake.posts[0]["id"].(string)
	bob, carol := "https://remote.example/users/bob", "https://remote.example/users/carol"
	// Named apart from the fake's own comments, c and its count.
	mastodon_comment_add(fake, "x1", post, "", bob, "Bob")
	mastodon_comment_add(fake, "x2", post, "x1", carol, "Carol")
	mastodon_comment_add(fake, "x3", post, "x2", bob, "Bob")
	forget := func() { db_user(alice, "networks").exec("delete from snapshots where kind='status'") }
	number := func(id string) string { return mastodon_number(alice, "status", "comment:"+id, 0) }
	thread := func(id string) map[string]any {
		t.Helper()
		w, answer := mastodon_request(t, token, "GET", "/api/v1/statuses/"+number(id)+"/context", nil)
		if w.Code != http.StatusOK {
			t.Fatalf("CONTROL: the thread of %s = %d %v", id, w.Code, answer)
		}
		return mastodon_map(answer)
	}
	writer := func(status map[string]any) any { return mastodon_map(status["account"])["id"] }

	forget()
	ancestors := mastodon_items(thread("x3")["ancestors"])
	if len(ancestors) != 3 || ancestors[0]["id"] != mastodon_map(posted)["id"] || ancestors[1]["id"] != number("x1") || ancestors[2]["id"] != number("x2") {
		t.Fatalf("CONTROL: the ancestors of x3 = %v", ancestors)
	}
	if ancestors[1]["in_reply_to_account_id"] != writer(ancestors[0]) || ancestors[2]["in_reply_to_account_id"] != writer(ancestors[1]) || writer(ancestors[1]) == nil {
		t.Errorf("THE POINT: the ancestors answer %v and %v, want %v and %v", ancestors[1]["in_reply_to_account_id"], ancestors[2]["in_reply_to_account_id"], writer(ancestors[0]), writer(ancestors[1]))
	}
	bobs := writer(ancestors[1])

	forget()
	descendants := mastodon_items(thread("x1")["descendants"])
	if len(descendants) != 2 || descendants[0]["id"] != number("x2") || descendants[1]["id"] != number("x3") {
		t.Fatalf("CONTROL: the descendants of x1 = %v", descendants)
	}
	if descendants[0]["in_reply_to_account_id"] != bobs || descendants[1]["in_reply_to_account_id"] != writer(descendants[0]) {
		t.Errorf("THE POINT: the descendants of x1 answer %v and %v, want %v and %v", descendants[0]["in_reply_to_account_id"], descendants[1]["in_reply_to_account_id"], bobs, writer(descendants[0]))
	}

	forget()
	if w, reply := mastodon_request(t, token, "POST", "/api/v1/statuses", map[string]any{"status": "an answer", "in_reply_to_id": number("x3")}); w.Code != http.StatusOK || mastodon_map(reply)["in_reply_to_id"] != number("x3") || mastodon_map(reply)["in_reply_to_account_id"] != bobs {
		t.Errorf("THE POINT: a reply to a comment never shown = %d %v, want it to answer %v", w.Code, reply, bobs)
	}

	// A reply the app lists before what it answers, as one dated by another
	// server's clock may be.
	mastodon_comment_add(fake, "x0", post, "x3", carol, "Carol")
	fake.lock.Lock()
	last := len(fake.comments) - 1
	fake.comments = append([]map[string]any{fake.comments[last]}, fake.comments[:last]...)
	fake.lock.Unlock()
	forget()
	found := false
	for _, status := range mastodon_items(thread("x1")["descendants"]) {
		if status["id"] == number("x0") {
			found = true
			if status["in_reply_to_account_id"] != bobs {
				t.Errorf("THE POINT: a reply listed before what it answers answers %v, want %v", status["in_reply_to_account_id"], bobs)
			}
		}
	}
	if !found {
		t.Error("THE POINT: a reply listed before what it answers is left out of the descendants")
	}

	mastodon_comment_add(fake, "x8", post, "x9", bob, "Bob")
	mastodon_comment_add(fake, "x9", post, "x8", carol, "Carol")
	answered := make(chan map[string]any, 1)
	go func() {
		_, answer := mastodon_request(t, token, "GET", "/api/v1/statuses/"+number("x8")+"/context", nil)
		answered <- mastodon_map(answer)
	}()
	select {
	case answer := <-answered:
		if ancestors := mastodon_items(answer["ancestors"]); len(ancestors) != 2 || ancestors[1]["id"] != number("x9") {
			t.Errorf("CONTROL: the ancestors of a comment in a loop = %v", ancestors)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("THE POINT: the thread of a comment in a loop of comments was not answered")
	}
}

// TestMastodonStreamDelete: a deleted post is told only on the timelines'
// streams a connection follows, never on its notifications' or its
// conversations', and not at all to a token that does not read statuses.
func TestMastodonStreamDelete(t *testing.T) {
	alice, _ := create_mastodon_test_env(t)
	number := mastodon_number(alice, "status", "post:p9", now())
	connection := func(scope string, names ...string) *mastodon_stream {
		st := &mastodon_stream{session: &mastodon_session{token: token_lookup(mastodon_token(t, alice, scope)), user: alice, account: "f1"}, streams: map[string]bool{}, events: make(chan []byte, 8), ended: make(chan struct{})}
		for _, name := range names {
			st.streams[name] = true
		}
		return st
	}
	told := func(st *mastodon_stream) []map[string]any {
		var out []map[string]any
		for {
			select {
			case message := <-st.events:
				var event map[string]any
				json.Unmarshal(message, &event)
				out = append(out, event)
			default:
				return out
			}
		}
	}
	statuses := connection("read:statuses read:notifications", "user", "public", "list:feed1", "hashtag:cats", "direct", "user:notification")
	notifications := connection("read:notifications", "user:notification")
	// A timeline's stream held by a token that does not read statuses, which
	// following it refuses.
	unread := connection("read:notifications", "user")
	mastodon_heard_post([]*mastodon_stream{statuses, notifications, unread}, "post/delete", "p9")

	events := told(statuses)
	if len(events) != 1 || events[0]["event"] != "delete" || events[0]["payload"] != number {
		t.Fatalf("CONTROL: the timelines were told %v", events)
	}
	streams := map[string]bool{}
	for _, name := range events[0]["stream"].([]any) {
		streams[name.(string)] = true
	}
	if len(streams) != 4 || !streams["user"] || !streams["public"] || !streams["list:feed1"] || !streams["hashtag:cats"] {
		t.Errorf("THE POINT: the delete went on %v, want the timelines' streams alone", events[0]["stream"])
	}
	if events := told(notifications); len(events) != 0 {
		t.Errorf("THE POINT: the notifications' stream was told %v", events)
	}
	if events := told(unread); len(events) != 0 {
		t.Errorf("THE POINT: a token not reading statuses was told %v", events)
	}
}

// TestMastodonDirectFiles: a direct status lists its message's files where
// the account serves them, which a client loads with no token, by the type
// and description the account keeps of each; an address the account serves
// no file at, or one elsewhere, is left out, and a message whose app names
// no files, as an older chat or a conversation in Mochi alone, has none.
func TestMastodonDirectFiles(t *testing.T) {
	alice, fake := create_mastodon_test_env(t)
	token := mastodon_token(t, alice, "read write")
	s := mastodon_session_for(alice, account_hosted_get(alice, "f1"))
	stored, err := media_store(alice, account_hosted_get(alice, "f1"), mastodon_png(64), "image/png", "cat.png", "A cat")
	if err != nil {
		t.Fatal(err)
	}
	address, _ := stored["url"].(string)
	if address != s.actor+"/media/"+stored["id"].(string) {
		t.Fatalf("CONTROL: the file is served at %q", address)
	}
	fake.lock.Lock()
	fake.chats = map[string][]any{"chat1": {map[string]any{"id": "https://remote.example/users/bob", "name": "Bob"}}}
	fake.read = map[string]int64{}
	created := now() - 100
	fake.messages = append(fake.messages,
		map[string]any{"id": "m5", "chat": "chat1", "member": "e-alice", "name": "Alice", "body": "Look", "created": created, "edited": int64(0), "remote": s.actor + "/n5", "mine": true, "files": []any{
			map[string]any{"url": address},
			map[string]any{"url": "https://elsewhere.example/~f1/media/" + stored["id"].(string)},
			map[string]any{"url": s.actor + "/media/a0000000000000000000000000000009"},
		}},
		map[string]any{"id": "m6", "chat": "chat1", "member": "e-alice", "name": "Alice", "body": "Words", "created": created + 1, "edited": int64(0), "remote": "", "mine": true})
	fake.lock.Unlock()
	shown := func(id string, created int64) []map[string]any {
		t.Helper()
		w, status := mastodon_request(t, token, "GET", "/api/v1/statuses/"+mastodon_number(alice, "status", "message:"+id, created), nil)
		if w.Code != http.StatusOK || mastodon_map(status)["visibility"] != "direct" {
			t.Fatalf("CONTROL: the direct status %s = %d %v", id, w.Code, status)
		}
		return mastodon_items(mastodon_map(status)["media_attachments"])
	}

	media := shown("m5", created)
	if len(media) != 1 {
		t.Fatalf("THE POINT: the message's files are listed as %v, want the one the account serves", media)
	}
	if media[0]["url"] != address || media[0]["preview_url"] != address || media[0]["type"] != "image" || media[0]["description"] != "A cat" {
		t.Errorf("THE POINT: the file is listed as %v", media[0])
	}
	if media := shown("m6", created+1); len(media) != 0 {
		t.Errorf("CONTROL: a message with no files named lists %v", media)
	}
}
