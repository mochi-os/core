// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
	"mellium.im/xmpp"
	"nhooyr.io/websocket"
)

// saved_inbound_dispatch is linked_inbound as core has it, before a test
// replaces it.
var saved_inbound_dispatch = linked_inbound

// xml_attribute reads an attribute of a stanza's first element.
func xml_attribute(text string, name string) string {
	head := text
	if i := strings.IndexByte(text, '>'); i >= 0 {
		head = text[:i]
	}
	match := regexp.MustCompile(`\b` + name + `="([^"]*)"`).FindStringSubmatch(head)
	if match == nil {
		return ""
	}
	return match[1]
}

// push sends a stanza from the fake server on the session the client uses:
// the latest still open that has sent the fake anything. Not simply the
// latest: a link signs in once to check the password, and under load that
// session can finish its negotiation after the account's own, and so come
// after it, though it has already gone. The fake keeps a session once its
// side of the negotiation returns, which can be after the client has said it
// is connected, so one is waited for.
func (f *xmpp_fake) push(t *testing.T, text string) {
	t.Helper()
	var session *xmpp.Session
	n := 0
	wait(t, "a session to send on", func() bool {
		f.lock.Lock()
		defer f.lock.Unlock()
		n = len(f.sessions)
		if n == 0 {
			return false
		}
		for i := len(f.sessions) - 1; i >= 0; i-- {
			if f.spoke[i] && !f.ended[i] {
				n = i + 1
				break
			}
		}
		session = f.sessions[n-1]
		return true
	})
	xmpp_fake_log("session %d sends %s", n, xmpp_fake_summary(text))
	// A context never cancelled: mellium watches the one a send is given,
	// and seeing it cancelled just after the send returns, puts the
	// connection's write deadline in the past for a moment, failing a write
	// under way.
	if err := session.Send(context.Background(), xml.NewDecoder(strings.NewReader(text))); err != nil {
		t.Fatalf("push to session %d: %v", n, err)
	}
}

// waits answers when the fake has heard a stanza with every part given.
func (f *xmpp_fake) await(t *testing.T, what string, parts ...string) string {
	t.Helper()
	var found string
	wait(t, what, func() bool {
		heard := f.heard(parts...)
		if len(heard) > 0 {
			found = heard[len(heard)-1]
			return true
		}
		return false
	})
	xmpp_fake_log("awaited %s: %s", what, xmpp_fake_summary(found))
	return found
}

// events answers the events logged that match a condition.
func (log *inbound_log) matching(condition func(map[string]any) bool) []map[string]any {
	log.lock.Lock()
	defer log.lock.Unlock()
	var out []map[string]any
	for _, event := range log.events {
		if condition(event) {
			out = append(out, event)
		}
	}
	return out
}

// TestXMPPConversations: a linked XMPP account's session reads the archive on
// its first connection (refusing a result from anyone but the account), joins
// its bookmarked rooms, and hands each kind of message, receipt, marker, typing,
// correction, retraction, encrypted message, file, carbon (refusing a forged
// one), invitation and presence on as conversation events, answering a
// receipt asked for and a ping. The functions send messages, a room's echo of
// which is only the room's id, corrections, retractions, typing with its
// pause, a read marker only for the message marked as wanting it and only when
// shared, the user's presence as extended away once hidden, and leave a room.
func TestXMPPConversations(t *testing.T) {
	alice := create_linked_test_env(t)
	saved := xmpp_pause
	xmpp_pause = 150 * time.Millisecond
	defer func() { xmpp_pause = saved }()
	room := "room@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:mam:2"):
			query := regexp.MustCompile(`queryid="([^"]+)"`).FindStringSubmatch(text)[1]
			return []string{
				`<message xmlns="jabber:client" from="alice@example.org"><result xmlns="urn:xmpp:mam:2" queryid="` + query + `" id="a1"><forwarded xmlns="urn:xmpp:forward:0"><delay xmlns="urn:xmpp:delay" stamp="2026-01-02T03:04:05Z"/><message xmlns="jabber:client" from="bob@example.org/phone" to="alice@example.org" type="chat" id="old1"><body>earlier</body></message></forwarded></result></message>`,
				`<message xmlns="jabber:client" from="mallory@evil.org"><result xmlns="urn:xmpp:mam:2" queryid="` + query + `" id="evil"><forwarded xmlns="urn:xmpp:forward:0"><message xmlns="jabber:client" from="bob@example.org/phone" to="alice@example.org" type="chat" id="old9"><body>forged archive</body></message></forwarded></result></message>`,
				`<message xmlns="jabber:client" from="alice@example.org"><result xmlns="urn:xmpp:mam:2" queryid="` + query + `" id="a2"><forwarded xmlns="urn:xmpp:forward:0"><delay xmlns="urn:xmpp:delay" stamp="2026-01-02T03:05:00Z"/><message xmlns="jabber:client" from="alice@example.org/laptop" to="bob@example.org" type="chat" id="old2"><body>my reply</body></message></forwarded></result></message>`,
				`<iq xmlns="jabber:client" type="result" id="` + id + `"><fin xmlns="urn:xmpp:mam:2" complete="true"><set xmlns="http://jabber.org/protocol/rsm"><last>a2</last></set></fin></iq>`,
			}
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"><item id="` + room + `"><conference xmlns="urn:xmpp:bookmarks:1" name="The room" autojoin="true"><nick>alice</nick></conference></item></items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, room+"/alice") && !strings.Contains(text, "unavailable"):
			return []string{`<presence xmlns="jabber:client" from="` + room + `/alice"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)

	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	log.find(t, "session", nil)

	// The archive on the first connection: what came, what the account sent
	// from elsewhere, and nothing from anyone but the account.
	earlier := log.find(t, "message", func(e map[string]any) bool { return e["body"] == "earlier" })
	stamp, _ := time.Parse(time.RFC3339, "2026-01-02T03:04:05Z")
	if earlier["conversation"] != "xmpp:bob@example.org" || earlier["from"] != "xmpp:bob@example.org" || earlier["archive"] != "a1" || earlier["created"] != stamp.Unix() || earlier["own"] != false {
		t.Errorf("archived message = %v", earlier)
	}
	reply := log.find(t, "message", func(e map[string]any) bool { return e["body"] == "my reply" })
	if reply["own"] != true || reply["conversation"] != "xmpp:bob@example.org" || reply["from"] != "xmpp:alice@example.org" {
		t.Errorf("archived own message = %v", reply)
	}
	wait(t, "the archive position", func() bool { return linked_get(alice, id).get("archive") == "a2" })
	if forged := log.matching(func(e map[string]any) bool { return e["body"] == "forged archive" }); len(forged) > 0 {
		t.Errorf("a forged archive result was taken: %v", forged)
	}

	// The bookmarked room is joined and named.
	joined := log.find(t, "room", nil)
	if joined["conversation"] != "xmpp:"+room || joined["room"] != true || joined["name"] != "The room" {
		t.Errorf("room = %v", joined)
	}

	fake.push(t, `<message xmlns="jabber:client" type="chat" id="m1" from="bob@example.org/phone" to="alice@example.org/fake"><body>hello</body><markable xmlns="urn:xmpp:chat-markers:0"/><request xmlns="urn:xmpp:receipts"/></message>`)
	fake.push(t, `<message xmlns="jabber:client" type="chat" from="bob@example.org/phone"><composing xmlns="http://jabber.org/protocol/chatstates"/></message>`)
	fake.push(t, `<message xmlns="jabber:client" type="chat" id="m1b" from="bob@example.org/phone"><body>hello again</body><replace xmlns="urn:xmpp:message-correct:0" id="m1"/></message>`)
	fake.push(t, `<message xmlns="jabber:client" type="chat" id="r1" from="bob@example.org/phone"><retract xmlns="urn:xmpp:message-retract:1" id="m1"/></message>`)
	fake.push(t, `<message xmlns="jabber:client" type="chat" id="d1" from="bob@example.org/phone"><displayed xmlns="urn:xmpp:chat-markers:0" id="x1"/></message>`)
	fake.push(t, `<message xmlns="jabber:client" type="chat" id="m2" from="bob@example.org/phone"><body>I sent you an OMEMO encrypted message</body><encrypted xmlns="eu.siacs.conversations.axolotl"><payload>abc</payload></encrypted></message>`)
	fake.push(t, `<message xmlns="jabber:client" type="chat" id="m3" from="bob@example.org/phone"><body>https://files.example.org/a/photo%20one.jpg</body><x xmlns="jabber:x:oob"><url>https://files.example.org/a/photo%20one.jpg</url></x></message>`)
	fake.push(t, `<message xmlns="jabber:client" from="alice@example.org" to="alice@example.org/fake"><sent xmlns="urn:xmpp:carbons:2"><forwarded xmlns="urn:xmpp:forward:0"><message xmlns="jabber:client" from="alice@example.org/phone" to="bob@example.org" type="chat" id="c1"><body>from my phone</body></message></forwarded></sent></message>`)
	fake.push(t, `<message xmlns="jabber:client" from="mallory@evil.org" to="alice@example.org/fake"><sent xmlns="urn:xmpp:carbons:2"><forwarded xmlns="urn:xmpp:forward:0"><message xmlns="jabber:client" from="alice@example.org/phone" to="bob@example.org" type="chat" id="f1"><body>forged carbon</body></message></forwarded></sent></message>`)
	fake.push(t, `<message xmlns="jabber:client" id="i1" from="carol@example.org/pc"><x xmlns="jabber:x:conference" jid="club@rooms.example.org"/></message>`)
	fake.push(t, `<message xmlns="jabber:client" type="groupchat" id="g1" from="`+room+`/dave"><body>hi all</body><stanza-id xmlns="urn:xmpp:sid:0" by="`+room+`" id="rs1"/></message>`)
	fake.push(t, `<presence xmlns="jabber:client" from="bob@example.org/phone"><show>dnd</show><status>In a meeting</status></presence>`)
	fake.push(t, `<iq xmlns="jabber:client" type="get" id="ping1" from="example.org"><ping xmlns="urn:xmpp:ping"/></iq>`)

	message := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "m1" })
	if message["body"] != "hello" || message["from"] != "xmpp:bob@example.org" || message["name"] != "bob" || message["room"] != false {
		t.Errorf("message = %v", message)
	}
	fake.await(t, "the receipt asked for", "urn:xmpp:receipts", "received", `id="m1"`, "bob@example.org/phone")
	if typing := log.find(t, "typing", nil); typing["typing"] != true || typing["from"] != "xmpp:bob@example.org" {
		t.Errorf("typing = %v", typing)
	}
	if edit := log.find(t, "edit", nil); edit["id"] != "m1" || edit["body"] != "hello again" {
		t.Errorf("edit = %v", edit)
	}
	if deleted := log.find(t, "delete", nil); deleted["id"] != "m1" || deleted["from"] != "xmpp:bob@example.org" {
		t.Errorf("delete = %v", deleted)
	}
	if receipt := log.find(t, "receipt", nil); receipt["id"] != "x1" || receipt["displayed"] != true {
		t.Errorf("receipt = %v", receipt)
	}
	if encrypted := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "m2" }); encrypted["encrypted"] != true || encrypted["body"] != "" {
		t.Errorf("encrypted message = %v", encrypted)
	}
	file := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "m3" })
	files, _ := file["files"].([]any)
	if file["body"] != "" || len(files) != 1 || files[0].(map[string]any)["name"] != "photo one.jpg" {
		t.Errorf("file message = %v", file)
	}
	if carbon := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "c1" }); carbon["own"] != true || carbon["conversation"] != "xmpp:bob@example.org" || carbon["body"] != "from my phone" {
		t.Errorf("carbon = %v", carbon)
	}
	if invite := log.find(t, "invite", nil); invite["conversation"] != "xmpp:club@rooms.example.org" || invite["from"] != "xmpp:carol@example.org" {
		t.Errorf("invite = %v", invite)
	}
	if group := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "g1" }); group["room"] != true || group["conversation"] != "xmpp:"+room || group["from"] != "xmpp:"+room+"/dave" || group["archive"] != "rs1" {
		t.Errorf("room message = %v", group)
	}
	if presence := log.find(t, "presence", nil); presence["status"] != "busy" || presence["message"] != "In a meeting" {
		t.Errorf("presence = %v", presence)
	}
	fake.await(t, "the ping answered", `id="ping1"`, `type="result"`)
	if forged := log.matching(func(e map[string]any) bool { return e["body"] == "forged carbon" }); len(forged) > 0 {
		t.Errorf("a forged carbon was taken: %v", forged)
	}

	// Sending.
	conversation := "xmpp:bob@example.org"
	object := sl.NewDict(2)
	object.SetKey(sl.String("conversation"), sl.String(conversation))
	object.SetKey(sl.String("content"), sl.String("hi bob"))
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String(id), object}, []sl.Tuple{{sl.String("key"), sl.String("k1")}}); err != nil {
		t.Fatal(err)
	}
	sent := fake.await(t, "the message", "hi bob")
	for _, part := range []string{`to="bob@example.org"`, `type="chat"`, `id="k1"`, "markable", "urn:xmpp:receipts", "origin-id"} {
		if !strings.Contains(sent, part) {
			t.Errorf("sent message lacks %s: %s", part, sent)
		}
	}
	grouped := sl.NewDict(2)
	grouped.SetKey(sl.String("conversation"), sl.String("xmpp:"+room))
	grouped.SetKey(sl.String("content"), sl.String("hi room"))
	if _, err := api_account_object_create(thread, fn, sl.Tuple{sl.String(id), grouped}, []sl.Tuple{{sl.String("key"), sl.String("k2")}}); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "the room message", "hi room", `type="groupchat"`, `id="k2"`)
	fake.push(t, `<message xmlns="jabber:client" type="groupchat" id="k2" from="`+room+`/alice"><body>hi room</body><stanza-id xmlns="urn:xmpp:sid:0" by="`+room+`" id="rs2"/></message>`)
	if echo := log.find(t, "sent", nil); echo["id"] != "k2" || echo["archive"] != "rs2" || echo["conversation"] != "xmpp:"+room {
		t.Errorf("room echo = %v", echo)
	}
	if again := log.matching(func(e map[string]any) bool { return e["kind"] == "message" && e["id"] == "k2" }); len(again) > 0 {
		t.Errorf("the room's echo came back as a message: %v", again)
	}
	edited := sl.NewDict(2)
	edited.SetKey(sl.String("conversation"), sl.String(conversation))
	edited.SetKey(sl.String("content"), sl.String("hi again"))
	if _, err := api_account_object_update(thread, fn, sl.Tuple{sl.String(id), sl.String("k1"), edited}, nil); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "the correction", "hi again", "message-correct", `id="k1"`)
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String(id), sl.String("k1")}, []sl.Tuple{{sl.String("conversation"), sl.String(conversation)}}); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "the retraction", "message-retract:1", `id="k1"`)

	if _, err := api_account_typing(thread, fn, sl.Tuple{sl.String(id), sl.String(conversation)}, nil); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "composing", "composing", `to="bob@example.org"`)
	fake.await(t, "the pause after typing", "paused", `to="bob@example.org"`)

	if _, err := api_account_read(thread, fn, sl.Tuple{sl.String(id), sl.String(conversation), sl.String("m3")}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := api_account_read(thread, fn, sl.Tuple{sl.String(id), sl.String(conversation), sl.String("m1")}, []sl.Tuple{{sl.String("shared"), sl.False}}); err != nil {
		t.Fatal(err)
	}
	if _, err := api_account_read(thread, fn, sl.Tuple{sl.String(id), sl.String(conversation), sl.String("m1")}, nil); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "the read marker", "chat-markers", "displayed", `id="m1"`)
	if markers := fake.heard("displayed"); len(markers) != 1 {
		t.Errorf("%d read markers, want 1: only for the marked message, only when shared: %v", len(markers), markers)
	}

	if _, err := api_account_presence(thread, fn, sl.Tuple{sl.String(id), sl.False}, nil); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "extended away", "<presence", "<show", ">xa<")

	if _, err := api_account_room_leave(thread, fn, sl.Tuple{sl.String(id), sl.String("xmpp:" + room)}, nil); err != nil {
		t.Fatal(err)
	}
	fake.await(t, "leaving the room", "<presence", `type="unavailable"`, room+"/alice")
	fake.await(t, "the bookmark withdrawn", "retract", "urn:xmpp:bookmarks:1", room)
}

// A matrix_room_fake is a Matrix home server with one rich sync, recording
// every request after it.
type matrix_room_fake struct {
	server   *httptest.Server
	lock     sync.Mutex
	syncs    []string
	requests []string
	bodies   map[string]map[string]any
	media    []string
	count    int
	// encryption is what the server answers for a room's encryption state,
	// by room, where a test sets it.
	encryption map[string]matrix_answer
}

// A matrix_answer is an answer a fake server gives: its status and body.
type matrix_answer struct {
	status int
	body   string
}

func create_matrix_room_fake(t *testing.T) *matrix_room_fake {
	t.Helper()
	f := &matrix_room_fake{bodies: map[string]map[string]any{}, encryption: map[string]matrix_answer{}}
	mux := http.NewServeMux()
	// A room's encryption: the encrypted room's algorithm, and for any other
	// that it has no such state; or what the test set.
	mux.HandleFunc("GET /_matrix/client/v3/rooms/{room}/state/m.room.encryption/", func(w http.ResponseWriter, r *http.Request) {
		room := r.PathValue("room")
		f.lock.Lock()
		f.requests = append(f.requests, "GET "+r.URL.Path)
		set, found := f.encryption[room]
		f.lock.Unlock()
		switch {
		case found:
			w.WriteHeader(set.status)
			w.Write([]byte(set.body))
		case strings.HasPrefix(room, "!secret:"):
			answer(w, 200, map[string]any{"algorithm": "m.megolm.v1.aes-sha2"})
		default:
			answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND", "error": "Event not found"})
		}
	})
	record := func(r *http.Request) map[string]any {
		body := json_body(r)
		f.lock.Lock()
		key := r.Method + " " + r.URL.Path
		f.requests = append(f.requests, key)
		f.bodies[key] = body
		f.count++
		f.lock.Unlock()
		return body
	}
	mux.HandleFunc("GET /_matrix/client/v3/sync", func(w http.ResponseWriter, r *http.Request) {
		host := fake_host(f.server)
		f.lock.Lock()
		f.syncs = append(f.syncs, r.URL.RawQuery)
		first := len(f.syncs) == 1
		f.lock.Unlock()
		if !first {
			time.Sleep(50 * time.Millisecond)
			answer(w, 200, map[string]any{"next_batch": "s2"})
			return
		}
		state := func(kind string, key string, sender string, content map[string]any) map[string]any {
			return map[string]any{"type": kind, "state_key": key, "sender": sender, "event_id": "$st" + kind + key, "origin_server_ts": int64(1700000000000), "content": content}
		}
		event := func(id string, sender string, content map[string]any) map[string]any {
			return map[string]any{"type": "m.room.message", "event_id": id, "sender": sender, "origin_server_ts": int64(1700000001000), "content": content}
		}
		bob, me := "@bob:"+host, "@alice:"+host
		answer(w, 200, map[string]any{
			"next_batch":   "s1",
			"account_data": map[string]any{"events": []any{map[string]any{"type": "m.direct", "content": map[string]any{bob: []any{"!dm:" + host}}}}},
			"presence":     map[string]any{"events": []any{map[string]any{"type": "m.presence", "sender": bob, "content": map[string]any{"presence": "unavailable", "status_msg": "Lunch"}}}},
			"rooms": map[string]any{
				"join": map[string]any{
					"!dm:" + host: map[string]any{
						"summary": map[string]any{"m.heroes": []any{bob}, "m.joined_member_count": 2},
						"state":   map[string]any{"events": []any{state("m.room.member", bob, bob, map[string]any{"membership": "join", "displayname": "Bob"})}},
						"timeline": map[string]any{"events": []any{
							event("$m1", bob, map[string]any{"msgtype": "m.text", "body": "hello"}),
							event("$m2", bob, map[string]any{"msgtype": "m.text", "body": "> <@alice> hello\n\nquoted reply", "m.relates_to": map[string]any{"m.in_reply_to": map[string]any{"event_id": "$m1"}}}),
							event("$m3", bob, map[string]any{"msgtype": "m.text", "body": "* hello there", "m.new_content": map[string]any{"msgtype": "m.text", "body": "hello there"}, "m.relates_to": map[string]any{"rel_type": "m.replace", "event_id": "$m1"}}),
							event("$m4", bob, map[string]any{"msgtype": "m.image", "body": "cat.png", "url": "mxc://" + host + "/cat", "info": map[string]any{"mimetype": "image/png", "size": 1234}}),
							map[string]any{"type": "m.room.redaction", "event_id": "$r1", "sender": bob, "redacts": "$m2", "origin_server_ts": int64(1700000002000), "content": map[string]any{}},
							map[string]any{"type": "m.room.message", "event_id": "$m5", "sender": me, "origin_server_ts": int64(1700000003000), "content": map[string]any{"msgtype": "m.text", "body": "from my phone"}},
							map[string]any{"type": "m.room.message", "event_id": "$m6", "sender": me, "origin_server_ts": int64(1700000003000), "unsigned": map[string]any{"transaction_id": "mochichat-x"}, "content": map[string]any{"msgtype": "m.text", "body": "sent from here"}},
							event("$m7", bob, map[string]any{"msgtype": "m.text", "body": "in a thread", "m.relates_to": map[string]any{"rel_type": "m.thread", "event_id": "$m1"}}),
						}},
						"ephemeral": map[string]any{"events": []any{
							map[string]any{"type": "m.typing", "content": map[string]any{"user_ids": []any{bob}}},
							map[string]any{"type": "m.receipt", "content": map[string]any{"$m5": map[string]any{"m.read": map[string]any{bob: map[string]any{"ts": int64(1700000004000)}}}}},
						}},
					},
					"!secret:" + host: map[string]any{
						"state":    map[string]any{"events": []any{state("m.room.name", "", bob, map[string]any{"name": "Secrets"}), state("m.room.encryption", "", bob, map[string]any{"algorithm": "m.megolm.v1.aes-sha2"})}},
						"timeline": map[string]any{"events": []any{map[string]any{"type": "m.room.encrypted", "event_id": "$e1", "sender": bob, "origin_server_ts": int64(1700000005000), "content": map[string]any{"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "x"}}}},
					},
				},
				"invite": map[string]any{"!club:" + host: map[string]any{"invite_state": map[string]any{"events": []any{
					state("m.room.name", "", bob, map[string]any{"name": "The club"}),
					state("m.room.member", me, bob, map[string]any{"membership": "invite"}),
				}}}},
				"leave": map[string]any{"!old:" + host: map[string]any{}},
			},
		})
	})
	mux.HandleFunc("PUT /_matrix/client/v3/rooms/{room}/send/{kind}/{txn}", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		f.lock.Lock()
		n := f.count
		f.lock.Unlock()
		answer(w, 200, map[string]any{"event_id": "$sent" + strconv.Itoa(n)})
	})
	for _, route := range []string{"PUT /_matrix/client/v3/rooms/{room}/redact/{event}/{txn}", "PUT /_matrix/client/v3/rooms/{room}/typing/{user}", "POST /_matrix/client/v3/rooms/{room}/receipt/{kind}/{event}", "PUT /_matrix/client/v3/presence/{user}/status", "POST /_matrix/client/v3/rooms/{room}/leave", "PUT /_matrix/client/v3/user/{user}/account_data/m.direct"} {
		mux.HandleFunc(route, func(w http.ResponseWriter, r *http.Request) {
			record(r)
			answer(w, 200, map[string]any{})
		})
	}
	mux.HandleFunc("GET /_matrix/client/v3/user/{user}/account_data/m.direct", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
	})
	mux.HandleFunc("POST /_matrix/client/v3/createRoom", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		answer(w, 200, map[string]any{"room_id": "!new:" + fake_host(f.server)})
	})
	mux.HandleFunc("POST /_matrix/client/v3/join/{room}", func(w http.ResponseWriter, r *http.Request) {
		record(r)
		answer(w, 200, map[string]any{"room_id": "!joined:" + fake_host(f.server)})
	})
	mux.HandleFunc("GET /_matrix/client/v3/profile/{user}", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.PathValue("user"), "@nobody") {
			answer(w, 404, map[string]any{"errcode": "M_NOT_FOUND"})
			return
		}
		answer(w, 200, map[string]any{"displayname": "Carol"})
	})
	mux.HandleFunc("POST /_matrix/media/v3/upload", func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		f.requests = append(f.requests, "POST /_matrix/media/v3/upload?"+r.URL.RawQuery+" "+r.Header.Get("Content-Type"))
		f.lock.Unlock()
		answer(w, 200, map[string]any{"content_uri": "mxc://" + fake_host(f.server) + "/up1"})
	})
	mux.HandleFunc("GET /_matrix/client/v1/media/download/{server}/{media}", func(w http.ResponseWriter, r *http.Request) {
		f.lock.Lock()
		f.media = append(f.media, r.Header.Get("Authorization"))
		f.lock.Unlock()
		w.Write([]byte("png"))
	})
	f.server = httptest.NewServer(mux)
	t.Cleanup(f.server.Close)
	return f
}

// sent answers the body of the last request to a path, and whether one came.
func (f *matrix_room_fake) sent(method string, path string) (map[string]any, bool) {
	f.lock.Lock()
	defer f.lock.Unlock()
	body, found := f.bodies[method+" "+path]
	return body, found
}

// TestXMPPLinkedRejoinNickTaken: a linked account's bookmarked room, where
// someone already goes by the bookmark's nickname, is joined under it with a
// number after it, not passed over.
func TestXMPPLinkedRejoinNickTaken(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "taken@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"><item id="` + room + `"><conference xmlns="urn:xmpp:bookmarks:1" name="Taken" autojoin="true"><nick>alice</nick></conference></item></items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, room+`/alice"`):
			return []string{`<presence xmlns="jabber:client" from="` + room + `/alice" type="error"><error type="cancel"><conflict xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, room+`/alice2"`):
			return []string{`<presence xmlns="jabber:client" from="` + room + `/alice2"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	account := decoded(t)(api_account_link(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == "xmpp:"+room })
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	c.lock.Lock()
	nick := c.rooms[room]
	c.lock.Unlock()
	if nick != "alice2" {
		t.Errorf("THE POINT: the bookmarked room joined under: %q", nick)
	}
}

// TestXMPPLinkedRejoinNickReturns: a linked account's room joined again at
// sign-in asks first for the nick it went by there, and where someone has
// taken that meanwhile, goes back to the name it was taken from - the
// account's own, or its bookmark's - rather than putting a number after the
// number.
func TestXMPPLinkedRejoinNickReturns(t *testing.T) {
	alice := create_linked_test_env(t)
	kept, marked := "kept@rooms.example.org", "marked@rooms.example.org"
	taken := map[string]bool{kept + "/alice2": true, marked + "/alicia2": true}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"><item id="` + marked + `"><conference xmlns="urn:xmpp:bookmarks:1" name="Marked" autojoin="true"><nick>alicia</nick></conference></item></items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`) && taken[to]:
			return []string{`<presence xmlns="jabber:client" from="` + to + `" type="error"><error type="cancel"><conflict xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{`<presence xmlns="jabber:client" from="` + to + `"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
		}
		return nil
	}
	rooms := map[string]any{kept: map[string]any{"nick": "alice2", "name": "Kept"}, marked: map[string]any{"nick": "alicia2", "name": "Marked"}}
	db_user(alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('x1', 'xmpp', 'alice', 'alice@example.org', ?, 1, 1, 1)", json_encode(map[string]any{"id": "xmpp:alice@example.org", "address": "alice@example.org", "server": "example.org", "password": "secret", "rooms": rooms}))
	log := &inbound_log{}
	log.install(t)
	linked_start(linked_get(alice, "x1"))
	defer linked_halted(t, alice.UID, "x1")
	for _, room := range []string{kept, marked} {
		log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == "xmpp:"+room })
	}
	c, err := linked_client(&linked{user: alice, id: "x1"})
	if err != nil {
		t.Fatal(err)
	}
	c.lock.Lock()
	nicks := map[string]string{kept: c.rooms[kept], marked: c.rooms[marked]}
	c.lock.Unlock()
	if nicks[kept] != "alice" || nicks[marked] != "alicia" {
		t.Errorf("THE POINT: the rooms joined again under %v, want alice in %s and alicia in %s", nicks, kept, marked)
	}
	for _, full := range []string{kept + "/alice2", marked + "/alicia2"} {
		if n := len(fake.heard("<presence", `to="`+full+`"`, `xmlns="http://jabber.org/protocol/muc"`)); n != 1 {
			t.Errorf("THE POINT: the nick last gone by, %s, asked %d times, want once", full, n)
		}
	}
}

// TestXMPPLinkedRejoinPassing: a linked account's room not joined at sign-in
// for a reason that passes - its server not yet reached, as for a room on a
// Mochi server that has just started - is tried again until it is joined;
// one that refuses the account is not tried again.
func TestXMPPLinkedRejoinPassing(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{50 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	busy, closed := "busy@rooms.example.org", "closed@rooms.example.org"
	var lock sync.Mutex
	asked := map[string]int{}
	count := func(room string) int {
		lock.Lock()
		defer lock.Unlock()
		return asked[room]
	}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			items := ""
			for _, room := range []string{busy, closed} {
				items += `<item id="` + room + `"><conference xmlns="urn:xmpp:bookmarks:1" autojoin="true"><nick>alice</nick></conference></item>`
			}
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1">` + items + `</items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, busy+`/alice"`):
			lock.Lock()
			asked[busy]++
			n := asked[busy]
			lock.Unlock()
			if n == 1 {
				return []string{`<presence xmlns="jabber:client" from="` + busy + `/alice" type="error"><error type="wait"><remote-server-timeout xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
			}
			return []string{`<presence xmlns="jabber:client" from="` + busy + `/alice"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, closed+`/alice"`):
			lock.Lock()
			asked[closed]++
			lock.Unlock()
			return []string{`<presence xmlns="jabber:client" from="` + closed + `/alice" type="error"><error type="auth"><forbidden xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	account := decoded(t)(api_account_link(thread, sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == "xmpp:"+busy })
	if n := count(busy); n != 2 {
		t.Errorf("THE POINT: the room the way to which failed was asked %d times before it was joined, want 2", n)
	}
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	c.lock.Lock()
	nick := c.rooms[busy]
	c.lock.Unlock()
	if nick != "alice" {
		t.Errorf("THE POINT: the room the way to which failed joined as %q", nick)
	}
	time.Sleep(300 * time.Millisecond)
	if n := count(closed); n != 1 {
		t.Errorf("THE POINT: the room that refused the account was asked %d times, want once", n)
	}
}

// TestXMPPLinkedRejoinJoinedMeanwhile: a room waiting to be tried again that
// the user joins meanwhile is not joined a second time when its turn comes.
func TestXMPPLinkedRejoinJoinedMeanwhile(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{400 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	busy := "busy@rooms.example.org"
	var lock sync.Mutex
	asked := 0
	count := func() int {
		lock.Lock()
		defer lock.Unlock()
		return asked
	}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"><item id="` + busy + `"><conference xmlns="urn:xmpp:bookmarks:1" autojoin="true"><nick>alice</nick></conference></item></items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "disco#info") && strings.Contains(text, busy):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `" from="` + busy + `"><query xmlns="http://jabber.org/protocol/disco#info"><identity category="conference" type="text" name="Busy"/><feature var="http://jabber.org/protocol/muc"/></query></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, busy+`/alice"`) && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			lock.Lock()
			asked++
			n := asked
			lock.Unlock()
			if n == 1 {
				return []string{`<presence xmlns="jabber:client" from="` + busy + `/alice" type="error"><error type="wait"><remote-server-timeout xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
			}
			return []string{`<presence xmlns="jabber:client" from="` + busy + `/alice"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
		}
		return nil
	}
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the room asked at sign-in", func() bool { return count() == 1 })
	decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(busy)}, nil))
	if n := count(); n != 2 {
		t.Fatalf("the user's join asked the room %d times in all, want 2", n)
	}
	time.Sleep(800 * time.Millisecond)
	if n := count(); n != 2 {
		t.Errorf("THE POINT: the room the user joined meanwhile was joined again when its turn came: asked %d times, want 2", n)
	}
}

// xmpp_rejoin_test_fake is a fake server whose bookmarks keep each room
// given, to be joined as alice, each of them a room; each join of a room is
// answered as answer has it, given the room and how many times it has been
// asked: "refused" for a passing refusal, "joined", or "" for no answer. It
// answers how many times a room has been asked.
func xmpp_rejoin_test_fake(t *testing.T, answer func(room string, n int) string, rooms ...string) (*xmpp_fake, func(string) int) {
	t.Helper()
	var lock sync.Mutex
	asked := map[string]int{}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			items := ""
			for _, room := range rooms {
				items += `<item id="` + room + `"><conference xmlns="urn:xmpp:bookmarks:1" autojoin="true"><nick>alice</nick></conference></item>`
			}
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1">` + items + `</items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "disco#info") && slices.Contains(rooms, to):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `" from="` + to + `"><query xmlns="http://jabber.org/protocol/disco#info"><identity category="conference" type="text" name="Room"/><feature var="http://jabber.org/protocol/muc"/></query></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			room, _, _ := strings.Cut(to, "/")
			if !slices.Contains(rooms, room) {
				return nil
			}
			lock.Lock()
			asked[room]++
			n := asked[room]
			lock.Unlock()
			switch answer(room, n) {
			case "refused":
				return []string{`<presence xmlns="jabber:client" from="` + to + `" type="error"><error type="wait"><remote-server-timeout xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
			case "joined":
				return []string{`<presence xmlns="jabber:client" from="` + to + `"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
			}
		}
		return nil
	}
	return fake, func(room string) int {
		lock.Lock()
		defer lock.Unlock()
		return asked[room]
	}
}

// xmpp_rejoin_test_hold is a hold for a session's work: hold blocks the
// first time it is called until release, which the test's end calls too.
type xmpp_rejoin_test_hold struct {
	reached chan struct{}
	gate    chan struct{}
	first   atomic.Bool
	once    sync.Once
}

func xmpp_rejoin_test_held(t *testing.T) *xmpp_rejoin_test_hold {
	h := &xmpp_rejoin_test_hold{reached: make(chan struct{}), gate: make(chan struct{})}
	t.Cleanup(h.release)
	return h
}

func (h *xmpp_rejoin_test_hold) hold() {
	if h.first.CompareAndSwap(false, true) {
		close(h.reached)
		<-h.gate
	}
}

func (h *xmpp_rejoin_test_hold) release() { h.once.Do(func() { close(h.gate) }) }

// xmpp_rejoin_test_ended ends an account's session as the test ends, before
// the hooks the test set are put back, which the session's joins read: a
// cleanup registered after theirs runs before them. The holds the session
// may be waiting at are released first.
func xmpp_rejoin_test_ended(t *testing.T, user *User, id string, holds ...*xmpp_rejoin_test_hold) {
	t.Cleanup(func() {
		for _, h := range holds {
			h.release()
		}
		if !linked_halt(user.UID, id) {
			t.Errorf("the session of account %s did not end", id)
		}
	})
}

func (h *xmpp_rejoin_test_hold) wait(t *testing.T, what string) {
	t.Helper()
	select {
	case <-h.reached:
	case <-time.After(10 * time.Second):
		t.Fatalf("CONTROL: %s never came", what)
	}
}

// TestXMPPLinkedRejoinRefusedThenJoined: a room that refused a linked
// account's join at sign-in for a passing reason, which the user then joins
// while the refused join is still returning, stays joined: the refusal took
// the room from the session as it came, so it takes nothing of the user's
// join, and the room is not joined again when its turn to be tried comes.
func TestXMPPLinkedRejoinRefusedThenJoined(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{50 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	busy, late := "busy@rooms.example.org", "late@rooms.example.org"
	_, count := xmpp_rejoin_test_fake(t, func(room string, n int) string {
		if room == late || n == 1 {
			return "refused"
		}
		return "joined"
	}, busy, late)
	// The refused join is held as it returns, its refusal come.
	held := xmpp_rejoin_test_held(t)
	answered := xmpp_join_answered
	t.Cleanup(func() { xmpp_join_answered = answered })
	xmpp_join_answered = func(room string, err error) {
		if room == busy && err != nil {
			held.hold()
		}
	}
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	xmpp_rejoin_test_ended(t, alice, id, held)
	held.wait(t, "the room's refusal at sign-in")
	decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(busy)}, nil))
	if n := count(busy); n != 2 {
		t.Fatalf("CONTROL: the user's join asked the room %d times in all, want 2", n)
	}
	held.release()
	// Each try of the rooms waits for the one before it, so the late room
	// asked a third time is past the try after the user's join.
	wait(t, "CONTROL: the rooms tried again twice", func() bool { return count(late) >= 3 })
	if n := count(busy); n != 2 {
		t.Errorf("THE POINT: the room the user joined as the refused join returned was joined again when its turn came: asked %d times, want 2", n)
	}
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	c.lock.Lock()
	nick := c.rooms[busy]
	c.lock.Unlock()
	if nick != "alice" {
		t.Errorf("CONTROL: the room the user joined held by the session as %q, want alice", nick)
	}
}

// TestXMPPLinkedRejoinJoinedAtItsTurn: a room whose turn to be tried again
// has come, which the user joins as it does, is joined once: whether the
// session is in the room is judged as the join begins, under the hold the
// user's join takes, never before.
func TestXMPPLinkedRejoinJoinedAtItsTurn(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{50 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	busy, late := "busy@rooms.example.org", "late@rooms.example.org"
	_, count := xmpp_rejoin_test_fake(t, func(room string, n int) string {
		if room == late || n == 1 {
			return "refused"
		}
		return "joined"
	}, busy, late)
	// The try after sign-in is held as it comes to the room.
	held := xmpp_rejoin_test_held(t)
	entering := xmpp_entering
	t.Cleanup(func() { xmpp_entering = entering })
	var entered atomic.Int32
	xmpp_entering = func(room string) {
		if room == busy && entered.Add(1) == 2 {
			held.hold()
		}
	}
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	xmpp_rejoin_test_ended(t, alice, id, held)
	held.wait(t, "the room's turn to be tried again")
	if n := count(busy); n != 1 {
		t.Fatalf("CONTROL: the room asked %d times before its turn, want once", n)
	}
	decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(busy)}, nil))
	if n := count(busy); n != 2 {
		t.Fatalf("CONTROL: the user's join asked the room %d times in all, want 2", n)
	}
	held.release()
	wait(t, "CONTROL: the rooms tried again twice", func() bool { return count(late) >= 3 })
	if n := count(busy); n != 2 {
		t.Errorf("THE POINT: the room the user joined as its turn came was joined again: asked %d times, want 2", n)
	}
}

// TestXMPPLinkedRejoinJoinedWhileTried: a room the user joins while the
// session's try of it waits for the room's answer is asked once: the user's
// join waits for that answer, which is its own, rather than ask again and
// leave the try waiting in vain.
func TestXMPPLinkedRejoinJoinedWhileTried(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{50 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	busy := "busy@rooms.example.org"
	// Refused at sign-in, the try after waits for an answer the test gives.
	fake, count := xmpp_rejoin_test_fake(t, func(room string, n int) string {
		switch n {
		case 1:
			return "refused"
		case 2:
			return ""
		}
		return "joined"
	}, busy)
	waiting := xmpp_join_waiting
	t.Cleanup(func() { xmpp_join_waiting = waiting })
	var waited atomic.Bool
	xmpp_join_waiting = func(room string) {
		if room == busy {
			waited.Store(true)
		}
	}
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	xmpp_rejoin_test_ended(t, alice, id)
	wait(t, "CONTROL: the room tried again", func() bool { return count(busy) == 2 })
	joined := make(chan map[string]any, 1)
	go func() {
		result, err := api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(busy)}, nil)
		if err != nil {
			joined <- map[string]any{"error": err.Error()}
			return
		}
		answer, _ := sl_decode(result).(map[string]any)
		joined <- answer
	}()
	wait(t, "CONTROL: the user's join under way", func() bool { return waited.Load() || count(busy) >= 3 })
	fake.push(t, `<presence xmlns="jabber:client" from="`+busy+`/alice"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`)
	var result map[string]any
	select {
	case result = <-joined:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the user's join did not return")
	}
	if result["conversation"] != "xmpp:"+busy {
		t.Errorf("CONTROL: the user's join of the room being tried: %v", result)
	}
	if n := count(busy); n != 2 {
		t.Errorf("THE POINT: the user's join asked the room again while the session's try of it waited: asked %d times, want 2", n)
	}
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	c.lock.Lock()
	nick := c.rooms[busy]
	c.lock.Unlock()
	if nick != "alice" {
		t.Errorf("CONTROL: the room joined held by the session as %q, want alice", nick)
	}
}

// TestXMPPLinkedRejoinUserJoinRefused: a bookmarked room the user is joining
// as the session's pass over its rooms at sign-in comes to it is answered
// for the pass as the user's join is: refused for a passing reason, it is
// tried again, not passed over for the rest of the session.
func TestXMPPLinkedRejoinUserJoinRefused(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{50 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	busy := "busy@rooms.example.org"
	// The room answers no join; the test answers the user's.
	fake, count := xmpp_rejoin_test_fake(t, func(room string, n int) string { return "" }, busy)
	held := xmpp_rejoin_test_held(t)
	entering := xmpp_entering
	t.Cleanup(func() { xmpp_entering = entering })
	xmpp_entering = func(room string) {
		if room == busy {
			held.hold()
		}
	}
	waiting := xmpp_join_waiting
	t.Cleanup(func() { xmpp_join_waiting = waiting })
	var waited atomic.Bool
	xmpp_join_waiting = func(room string) {
		if room == busy {
			waited.Store(true)
		}
	}
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	xmpp_rejoin_test_ended(t, alice, id, held)
	held.wait(t, "the sign-in pass coming to the room")
	joined := make(chan error, 1)
	go func() {
		_, err := api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(busy)}, nil)
		joined <- err
	}()
	wait(t, "CONTROL: the user's join asked", func() bool { return count(busy) == 1 })
	held.release()
	wait(t, "THE POINT: the sign-in pass waiting for the user's join", waited.Load)
	fake.push(t, `<presence xmlns="jabber:client" from="`+busy+`/alice" type="error"><error type="wait"><remote-server-timeout xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`)
	select {
	case <-joined:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the user's join did not return")
	}
	wait(t, "THE POINT: the room refused for a passing reason tried again", func() bool { return count(busy) >= 2 })
}

// TestXMPPLinkedJoinWaitsOutAnotherCaller: a join of a room that waits for
// another join of it, whose caller then goes, asks the room itself rather
// than answer with that caller's going, its own caller still there.
func TestXMPPLinkedJoinWaitsOutAnotherCaller(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	var lock sync.Mutex
	asked := 0
	count := func() int {
		lock.Lock()
		defer lock.Unlock()
		return asked
	}
	fake := create_xmpp_fake(t, "secret")
	// The room answers the second join alone.
	fake.answer = func(text string) []string {
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `to="`+room+`/alice"`):
			lock.Lock()
			asked++
			n := asked
			lock.Unlock()
			if n == 2 {
				return []string{`<presence xmlns="jabber:client" from="` + room + `/alice"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
			}
		}
		return nil
	}
	waiting := xmpp_join_waiting
	t.Cleanup(func() { xmpp_join_waiting = waiting })
	waited := make(chan struct{}, 1)
	xmpp_join_waiting = func(r string) {
		if r == room {
			select {
			case waited <- struct{}{}:
			default:
			}
		}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	xmpp_rejoin_test_ended(t, alice, id)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	gone, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan error, 1)
	go func() {
		_, err := c.join(gone, room, "alice", 0, false)
		first <- err
	}()
	wait(t, "CONTROL: the first join asked", func() bool { return count() == 1 })
	second := make(chan error, 1)
	go func() {
		_, err := c.join(context.Background(), room, "alice", 0, false)
		second <- err
	}()
	select {
	case <-waited:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the second join did not wait for the first")
	}
	cancel()
	var err2 error
	select {
	case err2 = <-second:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the second join did not return")
	}
	if err1 := <-first; !errors.Is(err1, context.Canceled) {
		t.Errorf("CONTROL: the first join, its caller gone, answered %v", err1)
	}
	if err2 != nil || count() != 2 {
		t.Errorf("THE POINT: the join whose caller is there answered %v, the room asked %d times, want joined by a second asking", err2, count())
	}
}

// TestXMPPLinkedLeaveBeforeJoinSent: a leave of a room whose join has begun
// but not yet sent its presence gives the join up, and the join sends
// nothing after the leave's unavailable, so the server does not put the
// account back in a room the session has let go of.
func TestXMPPLinkedLeaveBeforeJoinSent(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	var lock sync.Mutex
	var told []string
	sent := func() []string {
		lock.Lock()
		defer lock.Unlock()
		return slices.Clone(told)
	}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `to="`+room+`/alice"`):
			lock.Lock()
			if strings.Contains(text, `type="unavailable"`) {
				told = append(told, "leave")
			} else {
				told = append(told, "join")
			}
			lock.Unlock()
		}
		return nil
	}
	sending := xmpp_join_sending
	t.Cleanup(func() { xmpp_join_sending = sending })
	hold := xmpp_rejoin_test_held(t)
	xmpp_join_sending = func(r string) {
		if r == room {
			hold.hold()
		}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	xmpp_rejoin_test_ended(t, alice, id, hold)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	joined := make(chan error, 1)
	go func() {
		_, err := c.join(context.Background(), room, "alice", 0, false)
		joined <- err
	}()
	hold.wait(t, "the join about to send its presence")
	c.room_leave(context.Background(), room)
	hold.release()
	select {
	case err := <-joined:
		if err == nil {
			t.Error("THE POINT: the join given up by the leave answered joined")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the join did not return")
	}
	wait(t, "CONTROL: the leave's unavailable", func() bool { return slices.Contains(sent(), "leave") })
	time.Sleep(200 * time.Millisecond)
	if told := sent(); told[len(told)-1] != "leave" || slices.Contains(told, "join") {
		t.Errorf("THE POINT: the room was told %v, want the leave and no join after it", told)
	}

	// A leave waits for a join sending its presence, as one holding order
	// does (join), so its unavailable comes after that presence.
	c.lock.Lock()
	c.rooms[room] = "alice"
	c.lock.Unlock()
	c.order.Lock()
	before := len(sent())
	left := make(chan struct{})
	go func() {
		c.room_leave(context.Background(), room)
		close(left)
	}()
	time.Sleep(200 * time.Millisecond)
	waited := len(sent()) == before
	c.order.Unlock()
	select {
	case <-left:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the leave did not return")
	}
	if !waited {
		t.Error("THE POINT: a leave sent its unavailable while a join was sending its presence")
	}
}

// xmpp_departure_test_link links alice's XMPP account on the fake, ends its
// session as the test ends (xmpp_rejoin_test_ended), and answers the
// account's id and its session's client once it is connected.
func xmpp_departure_test_link(t *testing.T, alice *User, holds ...*xmpp_rejoin_test_hold) (string, *xmpp_client) {
	t.Helper()
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	xmpp_rejoin_test_ended(t, alice, id, holds...)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	return id, c
}

// xmpp_departure_test_flushed waits until what the session heard before a
// contact's presence the fake sends now has reached the app: the session
// hands events on in the order it heard them.
func xmpp_departure_test_flushed(t *testing.T, fake *xmpp_fake, log *inbound_log, contact string) {
	t.Helper()
	fake.push(t, `<presence xmlns="jabber:client" from="`+contact+`/phone"/>`)
	log.find(t, "presence", func(e map[string]any) bool { return e["from"] == "xmpp:"+contact })
}

// xmpp_departure_test_passed waits until the session's passes over the rooms
// the account keeps are done (rejoin).
func xmpp_departure_test_passed(t *testing.T, c *xmpp_client) {
	t.Helper()
	wait(t, "the sign-in passes done", func() bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		return c.dropped == nil
	})
}

// TestXMPPLinkedLeaveOneToOne: a leave of a linked XMPP account's one-to-one
// conversation - an app may ask one of any conversation - departs no room, so
// the contact's presence is told as ever, not set aside as a room's word.
func TestXMPPLinkedLeaveOneToOne(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if strings.HasPrefix(text, "<iq") {
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	id, _ := xmpp_departure_test_link(t, alice)
	if _, err := api_account_room_leave(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id), sl.String("xmpp:bob@example.org")}, nil); err != nil {
		t.Fatal(err)
	}
	fake.push(t, `<presence xmlns="jabber:client" from="bob@example.org/phone"><show>away</show></presence>`)
	xmpp_departure_test_flushed(t, fake, log, "carol@example.org")
	if told := log.matching(func(e map[string]any) bool { return e["kind"] == "presence" && e["from"] == "xmpp:bob@example.org" }); len(told) != 1 {
		t.Errorf("THE POINT: after a leave of the one-to-one conversation with bob, bob's presence was told %d times, want once", len(told))
	}
}

// TestXMPPLinkedOrderFreedOnPanic: a panic while a leave holds the session's
// order, recovered by the guard its caller runs under, leaves the order free:
// the session's next leave does not wait for ever.
func TestXMPPLinkedOrderFreedOnPanic(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if strings.HasPrefix(text, "<iq") {
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		return nil
	}
	sent := xmpp_leave_sent
	t.Cleanup(func() { xmpp_leave_sent = sent })
	panicked := false
	xmpp_leave_sent = func(r string) {
		if r == room && !panicked {
			panicked = true
			panic("a send failed")
		}
	}
	_, c := xmpp_departure_test_link(t, alice)
	guard("test leave", nil, func() { c.room_leave(context.Background(), room) })
	if !panicked {
		t.Fatal("CONTROL: the leave did not panic")
	}
	left := make(chan struct{})
	go func() {
		c.room_leave(context.Background(), room)
		close(left)
	}()
	select {
	case <-left:
	case <-time.After(10 * time.Second):
		// Free the leave waiting, so the session can end.
		c.order.Unlock()
		<-left
		t.Error("THE POINT: a panic while a leave held the session's order left it held")
	}
}

// TestXMPPLinkedLeaveWordNotJoined: a leave of a room whose join waits for the
// room's answer forgets the room before its unavailable goes, so the room's
// word on the leave - the account's own presence, gone - is not taken for
// the answer the join waits for: the join answers that it was given up, not
// that the room put the account out.
func TestXMPPLinkedLeaveWordNotJoined(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	// The room answers the leave at once, and the join never.
	fake.answer = func(text string) []string {
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `to="`+room+`/alice"`) && strings.Contains(text, `type="unavailable"`):
			return []string{`<presence xmlns="jabber:client" from="` + room + `/alice" type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="none"/><status code="110"/></x></presence>`}
		}
		return nil
	}
	sent := xmpp_leave_sent
	t.Cleanup(func() { xmpp_leave_sent = sent })
	hold := xmpp_rejoin_test_held(t)
	xmpp_leave_sent = func(r string) {
		if r == room {
			hold.hold()
		}
	}
	_, c := xmpp_departure_test_link(t, alice, hold)
	joined := make(chan error, 1)
	go func() {
		_, err := c.join(context.Background(), room, "alice", 0, false)
		joined <- err
	}()
	fake.await(t, "CONTROL: the join's presence", `to="`+room+`/alice"`, `xmlns="http://jabber.org/protocol/muc"`)
	left := make(chan struct{})
	go func() {
		c.room_leave(context.Background(), room)
		close(left)
	}()
	// The room's word on the leave comes while the leave is held after its
	// unavailable.
	hold.wait(t, "the leave's unavailable sent")
	var err error
	select {
	case err = <-joined:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the join did not return")
	}
	hold.release()
	select {
	case <-left:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the leave did not return")
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("THE POINT: the room's word on the leave was taken for the answer to the join it gave up: the join answered %v, want it given up", err)
	}
}

// TestXMPPLinkedJoinPutOut: a room that puts the account out as it joins - a
// kick, a ban, the room destroyed - refuses the join for good: the user's join
// answers the refusal, keeping and bookmarking nothing, and none of the
// refusals is a passing one, to be tried again.
func TestXMPPLinkedJoinPutOut(t *testing.T) {
	alice := create_linked_test_env(t)
	kicked, banned, gone := "kicked@rooms.example.org", "banned@rooms.example.org", "gone@rooms.example.org"
	// What each room's word on the account's going says beside its own
	// presence.
	words := map[string]string{
		kicked: `<status code="307"/>`,
		banned: `<status code="301"/>`,
		gone:   `<destroy jid="elsewhere@rooms.example.org"/>`,
	}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		to := xml_attribute(text, "to")
		room, _, _ := strings.Cut(to, "/")
		word, known := words[room]
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "disco#info") && known:
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `" from="` + to + `"><query xmlns="http://jabber.org/protocol/disco#info"><identity category="conference" type="text" name="Room"/><feature var="http://jabber.org/protocol/muc"/></query></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && known && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{`<presence xmlns="jabber:client" from="` + to + `" type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="none"/>` + word + `<status code="110"/></x></presence>`}
		}
		return nil
	}
	id, c := xmpp_departure_test_link(t, alice)
	result := decoded(t)(api_account_room_join(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id), sl.String(kicked)}, nil))
	if refused, _ := result["refused"].(string); !strings.Contains(refused, "not-allowed") {
		t.Errorf("THE POINT: the user's join of a room that kicked the account as it came answered %v, want it refused", result)
	}
	if _, kept := xmpp_rooms(c.l)[kicked]; kept {
		t.Error("THE POINT: a room that kicked the account as it came was kept")
	}
	if published := fake.heard("<publish", kicked); len(published) > 0 {
		t.Error("THE POINT: a room that kicked the account as it came was bookmarked")
	}
	c.lock.Lock()
	_, held := c.rooms[kicked]
	c.lock.Unlock()
	if held {
		t.Error("THE POINT: the session holds a room that kicked the account as it came")
	}
	for room, condition := range map[string]string{kicked: "not-allowed", banned: "forbidden", gone: "item-not-found"} {
		_, err := c.join(context.Background(), room, "alice", 0, false)
		var refused xmpp_denial
		if !errors.As(err, &refused) || refused.condition != condition || xmpp_passing(err) {
			t.Errorf("THE POINT: a join of %s, which put the account out as it came, answered %v, want refused for good as %s", room, err, condition)
		}
	}
}

// TestXMPPLinkedJoinGivenUpAnsweredLate: a room that answers a join given up -
// its caller gone - that the account is in it after all is told the account
// goes, so the server does not keep the account there, telling the session
// of the room's people as a contact once the room's words stop being set
// aside. The room's word on that is not answered again, and the going is
// told with order held and never after a join of the room begun meanwhile.
func TestXMPPLinkedJoinGivenUpAnsweredLate(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if strings.HasPrefix(text, "<iq") {
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	// The second late answer is watched as it comes to wait for order, set
	// before the session starts so it is put back once the session ends.
	vacating := xmpp_vacating
	t.Cleanup(func() { xmpp_vacating = vacating })
	var armed atomic.Bool
	reached := make(chan struct{}, 1)
	xmpp_vacating = func(r string) {
		if r == room && armed.Load() {
			select {
			case reached <- struct{}{}:
			default:
			}
		}
	}
	_, c := xmpp_departure_test_link(t, alice)
	gone, cancel := context.WithCancel(context.Background())
	defer cancel()
	joined := make(chan error, 1)
	go func() {
		_, err := c.join(gone, room, "alice", 0, false)
		joined <- err
	}()
	fake.await(t, "CONTROL: the join's presence", `to="`+room+`/alice"`, `xmlns="http://jabber.org/protocol/muc"`)
	cancel()
	select {
	case err := <-joined:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("CONTROL: the join whose caller went answered %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the join did not return")
	}
	fake.push(t, `<presence xmlns="jabber:client" from="`+room+`/alice"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="participant"/><status code="110"/></x></presence>`)
	fake.await(t, "THE POINT: the room the account is in after all told the account goes", `to="`+room+`/alice"`, `type="unavailable"`)
	fake.push(t, `<presence xmlns="jabber:client" from="`+room+`/alice" type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="none"/><status code="110"/></x></presence>`)
	xmpp_departure_test_flushed(t, fake, log, "bob@example.org")
	time.Sleep(200 * time.Millisecond)
	if n := len(fake.heard(`to="`+room+`/alice"`, `type="unavailable"`)); n != 1 {
		t.Errorf("CONTROL: the room was told the account goes %d times, want once: its word on that was answered", n)
	}

	// The account's going is told with order held, and not where a join of
	// the room has begun meanwhile, whose presence it would undo.
	armed.Store(true)
	c.order.Lock()
	fake.push(t, `<presence xmlns="jabber:client" from="`+room+`/alice"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="participant"/><status code="110"/></x></presence>`)
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		c.order.Unlock()
		t.Fatal("CONTROL: the room's second late answer never came to be answered")
	}
	early := len(fake.heard(`to="`+room+`/alice"`, `type="unavailable"`)) - 1
	again, stop := context.WithCancel(context.Background())
	defer stop()
	rejoined := make(chan error, 1)
	go func() {
		_, err := c.join(again, room, "alice", 0, false)
		rejoined <- err
	}()
	wait(t, "CONTROL: the join begun", func() bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		return c.joins[room] != nil
	})
	c.order.Unlock()
	if early > 0 {
		t.Error("THE POINT: the account's going was told while a join or a leave held order")
	}
	wait(t, "CONTROL: the join's presence", func() bool {
		return len(fake.heard(`to="`+room+`/alice"`, `xmlns="http://jabber.org/protocol/muc"`)) == 2
	})
	xmpp_departure_test_flushed(t, fake, log, "carol@example.org")
	time.Sleep(200 * time.Millisecond)
	if n := len(fake.heard(`to="`+room+`/alice"`, `type="unavailable"`)); n != 1 {
		t.Errorf("THE POINT: the room was told the account goes %d times, want once: the going followed a join begun meanwhile", n)
	}
	stop()
	select {
	case <-rejoined:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the join did not return")
	}
}

// TestXMPPLinkedAnnounceAfterLeave: the user's presence going to the rooms
// joined goes to none the user has left since they were read, so no presence
// follows a leave's unavailable for the room to take for a join; and each
// goes with order held, as a join's presence and a leave's unavailable do.
func TestXMPPLinkedAnnounceAfterLeave(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	var lock sync.Mutex
	var told []string
	sent := func() []string {
		lock.Lock()
		defer lock.Unlock()
		return slices.Clone(told)
	}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `to="`+room+`/alice"`):
			lock.Lock()
			if strings.Contains(text, `type="unavailable"`) {
				told = append(told, "leave")
			} else {
				told = append(told, "presence")
			}
			lock.Unlock()
		}
		return nil
	}
	announcing := xmpp_announcing
	t.Cleanup(func() { xmpp_announcing = announcing })
	hold := xmpp_rejoin_test_held(t)
	xmpp_announcing = func(r string) {
		if r == room {
			hold.hold()
		}
	}
	_, c := xmpp_departure_test_link(t, alice, hold)
	c.lock.Lock()
	c.rooms[room] = "alice"
	c.lock.Unlock()
	announced := make(chan struct{})
	go func() {
		c.announce(context.Background(), true)
		close(announced)
	}()
	hold.wait(t, "the presence about to go to the room")
	c.room_leave(context.Background(), room)
	hold.release()
	select {
	case <-announced:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the presence did not go")
	}
	wait(t, "CONTROL: the leave's unavailable", func() bool { return slices.Contains(sent(), "leave") })
	time.Sleep(200 * time.Millisecond)
	if told := sent(); told[len(told)-1] != "leave" {
		t.Errorf("THE POINT: the room was told %v, want nothing after the leave", told)
	}

	// A presence waits for a join sending its presence, or a leave its
	// unavailable, as one holding order does.
	c.lock.Lock()
	c.rooms[room] = "alice"
	c.lock.Unlock()
	c.order.Lock()
	before := len(sent())
	done := make(chan struct{})
	go func() {
		c.announce(context.Background(), true)
		close(done)
	}()
	time.Sleep(200 * time.Millisecond)
	waited := len(sent()) == before
	c.order.Unlock()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the presence did not go")
	}
	if !waited {
		t.Error("THE POINT: a presence went to a room while a join or a leave held order")
	}
	wait(t, "CONTROL: the presence to the room joined again", func() bool { return len(sent()) > before })
}

// TestXMPPLinkedAnnounceBeforeJoinSent: the user's presence going to the
// rooms joined goes to none whose join has not sent its own yet, which the
// room would take for the join, asking no history; the join's shows the
// user's presence as it is when it goes.
func TestXMPPLinkedAnnounceBeforeJoinSent(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	var lock sync.Mutex
	var told []string
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `to="`+room+`/alice"`):
			lock.Lock()
			told = append(told, text)
			lock.Unlock()
			if strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`) {
				return []string{`<presence xmlns="jabber:client" from="` + room + `/alice"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
			}
		}
		return nil
	}
	sending := xmpp_join_sending
	t.Cleanup(func() { xmpp_join_sending = sending })
	hold := xmpp_rejoin_test_held(t)
	xmpp_join_sending = func(r string) {
		if r == room {
			hold.hold()
		}
	}
	// The user is online in Mochi.
	presence_connect(alice.UID, "present", "", "web", "")
	t.Cleanup(func() {
		presence_lock.Lock()
		delete(presence_connections, alice.UID)
		presence_lock.Unlock()
	})
	_, c := xmpp_departure_test_link(t, alice, hold)
	joined := make(chan error, 1)
	go func() {
		_, err := c.join(context.Background(), room, "alice", 0, false)
		joined <- err
	}()
	hold.wait(t, "the join about to send its presence")
	// The user hides their presence meanwhile, which goes to the rooms.
	if err := c.l.store("hidden", true); err != nil {
		t.Fatal(err)
	}
	c.announce(context.Background(), true)
	hold.release()
	select {
	case err := <-joined:
		if err != nil {
			t.Fatalf("CONTROL: the join answered %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the join did not return")
	}
	lock.Lock()
	presences := slices.Clone(told)
	lock.Unlock()
	if len(presences) != 1 || !strings.Contains(presences[0], `xmlns="http://jabber.org/protocol/muc"`) {
		t.Errorf("THE POINT: the room was told %d presences before the join was answered, want the join's alone: %v", len(presences), presences)
	}
	if last := presences[len(presences)-1]; !strings.Contains(last, ">xa</show>") {
		t.Errorf("THE POINT: the join's presence showed the user as they were before they hid: %s", last)
	}
}

// TestXMPPLinkedRejoinLeftBeforeItsTurn: a room the user leaves before the
// sign-in pass, which read the rooms kept and bookmarked as it began, comes
// to it is not joined from that list, kept again or told to the app again:
// the leave stands.
func TestXMPPLinkedRejoinLeftBeforeItsTurn(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	var lock sync.Mutex
	marked := map[string]bool{room: true}
	var told []string
	fake := create_xmpp_fake(t, "secret")
	// The bookmarks drop the room once retracted, so a join after the leave
	// can come only from the list the pass read.
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			lock.Lock()
			items := ""
			for r := range marked {
				items += `<item id="` + r + `"><conference xmlns="urn:xmpp:bookmarks:1" autojoin="true"><nick>alice</nick></conference></item>`
			}
			lock.Unlock()
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1">` + items + `</items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "<retract"):
			lock.Lock()
			delete(marked, room)
			lock.Unlock()
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.HasPrefix(to, room+"/"):
			lock.Lock()
			told = append(told, to)
			lock.Unlock()
			if strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`) {
				return []string{`<presence xmlns="jabber:client" from="` + to + `"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
			}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	held := xmpp_rejoin_test_held(t)
	entering := xmpp_entering
	t.Cleanup(func() { xmpp_entering = entering })
	xmpp_entering = func(r string) {
		if r == room {
			held.hold()
		}
	}
	_, c := xmpp_departure_test_link(t, alice, held)
	held.wait(t, "the sign-in pass coming to the room")
	c.room_leave(context.Background(), room)
	lock.Lock()
	still := marked[room]
	lock.Unlock()
	if still {
		t.Fatal("CONTROL: the leave did not retract the bookmark")
	}
	held.release()
	xmpp_departure_test_passed(t, c)
	xmpp_departure_test_flushed(t, fake, log, "bob@example.org")
	lock.Lock()
	asked := len(told)
	lock.Unlock()
	if asked > 0 {
		t.Errorf("THE POINT: the room the user left before the sign-in pass came to it was asked %d times", asked)
	}
	if _, kept := xmpp_rooms(c.l)[room]; kept {
		t.Error("THE POINT: the room the user left before the sign-in pass came to it was kept again")
	}
	if events := log.matching(func(e map[string]any) bool { return e["kind"] == "room" && e["conversation"] == "xmpp:"+room }); len(events) > 0 {
		t.Errorf("THE POINT: the room the user left before the sign-in pass came to it was told to the app %d times", len(events))
	}
}

// TestXMPPLinkedRejoinLeftWhileTried: a room the user leaves while the
// sign-in pass's join of it waits for the room's answer is not tried again:
// the leave gave the join up, which is no passing refusal.
func TestXMPPLinkedRejoinLeftWhileTried(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{50 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	club, late := "club@rooms.example.org", "late@rooms.example.org"
	// The club answers no join; the late room refuses each for a passing
	// reason, so the passes go on.
	_, count := xmpp_rejoin_test_fake(t, func(room string, n int) string {
		if room == late {
			return "refused"
		}
		return ""
	}, club, late)
	entering := xmpp_entering
	t.Cleanup(func() { xmpp_entering = entering })
	var entered atomic.Int32
	xmpp_entering = func(room string) {
		if room == club {
			entered.Add(1)
		}
	}
	_, c := xmpp_departure_test_link(t, alice)
	wait(t, "CONTROL: the sign-in pass asking the club", func() bool { return count(club) == 1 })
	c.room_leave(context.Background(), club)
	before := count(late)
	wait(t, "CONTROL: the late room tried twice after the leave", func() bool { return count(late) >= before+2 })
	if n := entered.Load(); n != 1 {
		t.Errorf("THE POINT: the room the user left as the sign-in pass's join of it waited came to be tried %d times, want once", n)
	}
	if n := count(club); n != 1 {
		t.Errorf("THE POINT: the room the user left as the sign-in pass's join of it waited was asked %d times, want once", n)
	}
}

// TestXMPPLinkedRejoinLeftAsAnswered: a room the user leaves as the room's
// answer to the sign-in pass's join comes is neither kept again nor told to
// the app: the pass keeps a room with order held, as a leave goes.
func TestXMPPLinkedRejoinLeftAsAnswered(t *testing.T) {
	alice := create_linked_test_env(t)
	club := "club@rooms.example.org"
	fake, _ := xmpp_rejoin_test_fake(t, func(room string, n int) string { return "joined" }, club)
	log := &inbound_log{}
	log.install(t)
	held := xmpp_rejoin_test_held(t)
	answered := xmpp_join_answered
	t.Cleanup(func() { xmpp_join_answered = answered })
	xmpp_join_answered = func(room string, err error) {
		if room == club && err == nil {
			held.hold()
		}
	}
	_, c := xmpp_departure_test_link(t, alice, held)
	held.wait(t, "the room's answer to the sign-in pass's join")
	c.room_leave(context.Background(), club)
	fake.await(t, "CONTROL: the leave's unavailable", `to="`+club+`/alice"`, `type="unavailable"`)
	held.release()
	xmpp_departure_test_passed(t, c)
	xmpp_departure_test_flushed(t, fake, log, "bob@example.org")
	if _, kept := xmpp_rooms(c.l)[club]; kept {
		t.Error("THE POINT: the room the user left as the sign-in pass's join was answered was kept again")
	}
	if events := log.matching(func(e map[string]any) bool { return e["kind"] == "room" && e["conversation"] == "xmpp:"+club }); len(events) > 0 {
		t.Errorf("THE POINT: the room the user left as the sign-in pass's join was answered was told to the app %d times", len(events))
	}
}

// TestXMPPLinkedRejoinKeepHoldsOrder: the sign-in pass keeps a room it joined
// with order held, as a leave forgets one, so the leave's forgetting comes
// either before the keeping, which then keeps nothing, or after it, when the
// leave stops keeping the room itself.
func TestXMPPLinkedRejoinKeepHoldsOrder(t *testing.T) {
	alice := create_linked_test_env(t)
	club := "club@rooms.example.org"
	xmpp_rejoin_test_fake(t, func(room string, n int) string { return "joined" }, club)
	held := xmpp_rejoin_test_held(t)
	answered := xmpp_join_answered
	t.Cleanup(func() { xmpp_join_answered = answered })
	xmpp_join_answered = func(room string, err error) {
		if room == club && err == nil {
			held.hold()
		}
	}
	_, c := xmpp_departure_test_link(t, alice, held)
	held.wait(t, "the room's answer to the sign-in pass's join")
	c.order.Lock()
	held.release()
	time.Sleep(200 * time.Millisecond)
	_, early := xmpp_rooms(c.l)[club]
	// The leave's forgetting, which goes with order held (room_leave).
	c.forget(club)
	c.order.Unlock()
	xmpp_departure_test_passed(t, c)
	if early {
		t.Error("THE POINT: the sign-in pass kept a room while a leave held order")
	}
	if _, kept := xmpp_rooms(c.l)[club]; kept {
		t.Error("THE POINT: the sign-in pass kept a room a leave forgot as the keeping waited for it")
	}
}

// TestXMPPLinkedRoomToldThenLeft: the word that a room is the account's,
// queued as the sign-in pass joins it, does not reach the app once the user
// has left the room meanwhile, since the app would take it for the room
// joined again; another room's still does.
func TestXMPPLinkedRoomToldThenLeft(t *testing.T) {
	alice := create_linked_test_env(t)
	club, den := "club@rooms.example.org", "den@rooms.example.org"
	fake, _ := xmpp_rejoin_test_fake(t, func(room string, n int) string { return "joined" }, club, den)
	log := &inbound_log{}
	log.install(t)
	held := xmpp_rejoin_test_held(t)
	delivering := xmpp_delivering
	t.Cleanup(func() { xmpp_delivering = delivering })
	xmpp_delivering = func(events []map[string]any) {
		for _, event := range events {
			if event["kind"] == "room" && event["conversation"] == "xmpp:"+club {
				held.hold()
			}
		}
	}
	_, c := xmpp_departure_test_link(t, alice, held)
	held.wait(t, "the room's word on its way to the app")
	c.room_leave(context.Background(), club)
	held.release()
	xmpp_departure_test_passed(t, c)
	xmpp_departure_test_flushed(t, fake, log, "bob@example.org")
	told := func(room string) int {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "room" && e["conversation"] == "xmpp:"+room }))
	}
	if n := told(club); n != 0 {
		t.Errorf("THE POINT: the room the user left as its word was on its way was told to the app %d times", n)
	}
	if n := told(den); n != 1 {
		t.Errorf("CONTROL: the room joined and kept was told to the app %d times, want once", n)
	}
}

// TestXMPPLinkedRoomToldThenRejoinRefused: the word that a room is the
// account's, queued as the sign-in pass joins it, does not reach the app once
// the user has left the room and joined it again only to be refused, since
// the app would take it for the room joined; another room's still does.
func TestXMPPLinkedRoomToldThenRejoinRefused(t *testing.T) {
	alice := create_linked_test_env(t)
	club, den := "club@rooms.example.org", "den@rooms.example.org"
	// The club takes the sign-in pass's join and refuses the user's.
	fake, _ := xmpp_rejoin_test_fake(t, func(room string, n int) string {
		if room == club && n > 1 {
			return "refused"
		}
		return "joined"
	}, club, den)
	log := &inbound_log{}
	log.install(t)
	held := xmpp_rejoin_test_held(t)
	delivering := xmpp_delivering
	t.Cleanup(func() { xmpp_delivering = delivering })
	xmpp_delivering = func(events []map[string]any) {
		for _, event := range events {
			if event["kind"] == "room" && event["conversation"] == "xmpp:"+club {
				held.hold()
			}
		}
	}
	_, c := xmpp_departure_test_link(t, alice, held)
	held.wait(t, "the room's word on its way to the app")
	c.room_leave(context.Background(), club)
	if _, err := c.join(context.Background(), club, "alice", 0, false); err == nil {
		t.Fatal("CONTROL: the user's join after the leave answered joined")
	}
	held.release()
	xmpp_departure_test_passed(t, c)
	xmpp_departure_test_flushed(t, fake, log, "bob@example.org")
	told := func(room string) int {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "room" && e["conversation"] == "xmpp:"+room }))
	}
	if n := told(club); n != 0 {
		t.Errorf("THE POINT: the room the user left and was refused joining again was told to the app %d times", n)
	}
	if n := told(den); n != 1 {
		t.Errorf("CONTROL: the room joined and kept was told to the app %d times, want once", n)
	}
}

// xmpp_ejection_test_self is a room's presence from an occupant of alice's,
// the account's own (110), with the words given beside it: available where
// kind is "", else of the kind given.
func xmpp_ejection_test_self(occupant string, kind string, words string) string {
	typed := ""
	if kind != "" {
		typed = ` type="` + kind + `"`
	}
	role := "participant"
	if kind == "unavailable" {
		role = "none"
	}
	return `<presence xmlns="jabber:client" from="` + occupant + `"` + typed + `><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="` + role + `"/>` + words + `<status code="110"/></x></presence>`
}

// xmpp_ejection_test_disco answers a question of what a room is, for the
// rooms given, or "" for any other stanza.
func xmpp_ejection_test_disco(text string, rooms ...string) string {
	to := xml_attribute(text, "to")
	if strings.HasPrefix(text, "<iq") && strings.Contains(text, "disco#info") && slices.Contains(rooms, to) {
		return `<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `" from="` + to + `"><query xmlns="http://jabber.org/protocol/disco#info"><identity category="conference" type="text" name="Room"/><feature var="http://jabber.org/protocol/muc"/></query></iq>`
	}
	return ""
}

// TestXMPPLinkedJoinNickChanged: a join of a room the session is in under
// another nick changes its nick there (XEP-0045 7.6): the room's word that
// the old nick is gone, with 303, refuses nothing, and its word on the new
// nick answers the join, so the room stays the session's, under the new
// nick, its people told as its people and the user's messages sent to it as
// a room's.
func TestXMPPLinkedJoinNickChanged(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if disco := xmpp_ejection_test_disco(text, room); disco != "" {
			return []string{disco}
		}
		to := xml_attribute(text, "to")
		joining := strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`)
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case joining && to == room+"/alice2":
			return []string{xmpp_ejection_test_self(room+"/alice2", "", "")}
		case joining && to == room+"/alice":
			// In the room as alice2, asking for alice changes the nick.
			return []string{
				`<presence xmlns="jabber:client" from="` + room + `/alice2" type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="participant" nick="alice"/><status code="303"/><status code="110"/></x></presence>`,
				xmpp_ejection_test_self(room+"/alice", "", ""),
			}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	id, c := xmpp_departure_test_link(t, alice)
	if _, err := c.join(context.Background(), room, "alice2", 0, false); err != nil {
		t.Fatalf("CONTROL: the join as alice2 answered %v", err)
	}
	result := decoded(t)(api_account_room_join(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String(id), sl.String(room)}, nil))
	if result["conversation"] != "xmpp:"+room {
		t.Errorf("THE POINT: the join that changed the session's nick in the room answered %v, want joined", result)
	}
	c.lock.Lock()
	nick, present := c.rooms[room]
	c.lock.Unlock()
	if !present || nick != "alice" {
		t.Errorf("THE POINT: the session holds the room under %q (held %v), want alice", nick, present)
	}
	fake.push(t, `<presence xmlns="jabber:client" from="`+room+`/bob"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/></x></presence>`)
	log.find(t, "member", func(e map[string]any) bool { return e["id"] == "xmpp:"+room+"/bob" })
	if told := log.matching(func(e map[string]any) bool { return e["kind"] == "presence" && e["from"] == "xmpp:"+room }); len(told) > 0 {
		t.Errorf("THE POINT: someone in the room was told as a contact's presence: %v", told)
	}
	if to, _ := xmpp_target("xmpp:" + room); c.kind(to) != "groupchat" {
		t.Error("THE POINT: the user's messages go to the room as a person's")
	}
}

// TestXMPPLinkedRejoinVacatedAnsweredLate: a room whose join by the sign-in
// pass timed out, which then answers that the account is in it and is told
// the account goes (vacate), and answers that only as the pass's next try of
// it waits, is joined by that try: the answer is no refusal of it, which
// waits on for its own.
func TestXMPPLinkedRejoinVacatedAnsweredLate(t *testing.T) {
	saved_timeout, saved_retries := xmpp_query_timeout, xmpp_retries
	xmpp_query_timeout, xmpp_retries = time.Second, []time.Duration{50 * time.Millisecond}
	t.Cleanup(func() { xmpp_query_timeout, xmpp_retries = saved_timeout, saved_retries })
	alice := create_linked_test_env(t)
	room := "slow@rooms.example.org"
	var lock sync.Mutex
	joins := 0
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1"><item id="` + room + `"><conference xmlns="urn:xmpp:bookmarks:1" autojoin="true"><nick>alice</nick></conference></item></items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && xml_attribute(text, "to") == room+"/alice" && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			lock.Lock()
			joins++
			n := joins
			lock.Unlock()
			if n == 1 {
				return nil
			}
			// The room answers the session's unavailable only now, as it
			// answers the next try.
			return []string{xmpp_ejection_test_self(room+"/alice", "unavailable", ""), xmpp_ejection_test_self(room+"/alice", "", "")}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	held := xmpp_rejoin_test_held(t)
	entering := xmpp_entering
	t.Cleanup(func() { xmpp_entering = entering })
	var entered atomic.Int32
	xmpp_entering = func(r string) {
		if r == room && entered.Add(1) == 2 {
			held.hold()
		}
	}
	_, c := xmpp_departure_test_link(t, alice, held)
	held.wait(t, "the sign-in pass's next try of the room whose join timed out")
	fake.push(t, xmpp_ejection_test_self(room+"/alice", "", ""))
	fake.await(t, "CONTROL: the room answering late told the account goes", `to="`+room+`/alice"`, `type="unavailable"`)
	held.release()
	wait(t, "THE POINT: the room joined by the next try told to the app", func() bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "room" && e["conversation"] == "xmpp:"+room })) > 0
	})
	c.lock.Lock()
	nick := c.rooms[room]
	c.lock.Unlock()
	if nick != "alice" {
		t.Errorf("THE POINT: the room joined by the next try held by the session as %q, want alice", nick)
	}
}

// TestXMPPLinkedRejoinBeforeLeaveAnswered: a room joined again after a leave
// it has not yet answered is joined: its answer to the leave, the account's
// own presence gone, reaches the join as it waits, and refuses nothing.
func TestXMPPLinkedRejoinBeforeLeaveAnswered(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	var lock sync.Mutex
	joins := 0
	fake := create_xmpp_fake(t, "secret")
	// The room answers the leave only as it answers the join after it.
	fake.answer = func(text string) []string {
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && xml_attribute(text, "to") == room+"/alice" && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			lock.Lock()
			joins++
			n := joins
			lock.Unlock()
			if n == 1 {
				return []string{xmpp_ejection_test_self(room+"/alice", "", "")}
			}
			return []string{xmpp_ejection_test_self(room+"/alice", "unavailable", ""), xmpp_ejection_test_self(room+"/alice", "", "")}
		}
		return nil
	}
	_, c := xmpp_departure_test_link(t, alice)
	if _, err := c.join(context.Background(), room, "alice", 0, false); err != nil {
		t.Fatalf("CONTROL: the first join answered %v", err)
	}
	c.room_leave(context.Background(), room)
	if _, err := c.join(context.Background(), room, "alice", 0, false); err != nil {
		t.Errorf("THE POINT: the join after a leave the room had not answered answered %v, want joined", err)
	}
	c.lock.Lock()
	nick, present := c.rooms[room]
	c.lock.Unlock()
	if !present || nick != "alice" {
		t.Errorf("THE POINT: the session holds the room joined again under %q (held %v), want alice", nick, present)
	}
}

// TestXMPPLinkedJoinServiceDown: a room whose service puts the account out as
// it joins - shutting down (332) or failing (333) - refuses the join for now,
// to be tried again, rather than for good.
func TestXMPPLinkedJoinServiceDown(t *testing.T) {
	saved := xmpp_query_timeout
	xmpp_query_timeout = 2 * time.Second
	t.Cleanup(func() { xmpp_query_timeout = saved })
	alice := create_linked_test_env(t)
	words := map[string]string{"shut@rooms.example.org": `<status code="332"/>`, "faulty@rooms.example.org": `<status code="333"/>`}
	conditions := map[string]string{"shut@rooms.example.org": "service-unavailable", "faulty@rooms.example.org": "internal-server-error"}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		to := xml_attribute(text, "to")
		room, _, _ := strings.Cut(to, "/")
		word, known := words[room]
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && known && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{xmpp_ejection_test_self(to, "unavailable", word)}
		}
		return nil
	}
	_, c := xmpp_departure_test_link(t, alice)
	for room, condition := range conditions {
		_, err := c.join(context.Background(), room, "alice", 0, false)
		var refused xmpp_denial
		if !errors.As(err, &refused) || refused.condition != condition || !xmpp_passing(err) {
			t.Errorf("THE POINT: a join of %s, whose service put the account out as it came, answered %v, want refused for now as %s", room, err, condition)
		}
	}
}

// TestXMPPLinkedJoinedPutOut: a room joined that puts the account out - a
// kick, a ban, its membership taken, the room become for members, the room
// destroyed - is taken from the session: the app is told the account left
// it, it is no longer kept nor bookmarked, and the user's presence goes to
// it no more, which the room would take for a join. Someone else put out
// leaves the room the session's.
func TestXMPPLinkedJoinedPutOut(t *testing.T) {
	alice := create_linked_test_env(t)
	kept := "kept@rooms.example.org"
	words := map[string]string{
		"kicked@rooms.example.org":  `<status code="307"/>`,
		"banned@rooms.example.org":  `<status code="301"/>`,
		"removed@rooms.example.org": `<status code="321"/>`,
		"closed@rooms.example.org":  `<status code="322"/>`,
		"gone@rooms.example.org":    `<destroy jid="elsewhere@rooms.example.org"/>`,
	}
	rooms := []string{kept}
	for room := range words {
		rooms = append(rooms, room)
	}
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if disco := xmpp_ejection_test_disco(text, rooms...); disco != "" {
			return []string{disco}
		}
		to := xml_attribute(text, "to")
		room, _, _ := strings.Cut(to, "/")
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && slices.Contains(rooms, room) && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{xmpp_ejection_test_self(to, "", "")}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	id, c := xmpp_departure_test_link(t, alice)
	thread, fn := linked_thread(alice), sl.NewBuiltin("test", nil)
	for _, room := range rooms {
		if result := decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(room)}, nil)); result["conversation"] != "xmpp:"+room {
			t.Fatalf("CONTROL: the join of %s answered %v", room, result)
		}
	}
	fake.push(t, `<presence xmlns="jabber:client" from="`+kept+`/bob" type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="none"/><status code="307"/></x></presence>`)
	for room, word := range words {
		fake.push(t, xmpp_ejection_test_self(room+"/alice", "unavailable", word))
	}
	for room := range words {
		wait(t, "THE POINT: the app told the account left "+room, func() bool {
			return len(log.matching(func(e map[string]any) bool {
				return e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true
			})) > 0
		})
		fake.await(t, "THE POINT: the bookmark of "+room+" withdrawn", "<retract", `id="`+room+`"`)
	}
	log.find(t, "member", func(e map[string]any) bool { return e["id"] == "xmpp:"+kept+"/bob" && e["left"] == true })
	held := xmpp_rooms(c.l)
	for room := range words {
		c.lock.Lock()
		_, present := c.rooms[room]
		c.lock.Unlock()
		if present {
			t.Errorf("THE POINT: the session holds %s, which put the account out", room)
		}
		if _, found := held[room]; found {
			t.Errorf("THE POINT: %s, which put the account out, is kept", room)
		}
	}
	if _, found := held[kept]; !found {
		t.Error("CONTROL: the room someone else was put out of is no longer kept")
	}
	if left := log.matching(func(e map[string]any) bool {
		return e["kind"] == "room" && e["conversation"] == "xmpp:"+kept && e["left"] == true
	}); len(left) > 0 {
		t.Errorf("CONTROL: the app was told the account left the room someone else was put out of: %v", left)
	}
	// The user's presence goes to the rooms joined; what the session sent
	// before the answer to a request after has reached the fake.
	c.announce(context.Background(), true)
	if err := c.query(context.Background(), `<iq xmlns="jabber:client" type="get"><ping xmlns="urn:xmpp:ping"/></iq>`, &xmpp_head{}); err != nil {
		t.Fatal(err)
	}
	shown := func(room string) []string {
		return slices.DeleteFunc(fake.heard("<presence", `to="`+room+`/alice"`), func(text string) bool {
			return strings.Contains(text, `type="unavailable"`) || strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`)
		})
	}
	if len(shown(kept)) != 1 {
		t.Error("CONTROL: the user's presence did not go to the room joined")
	}
	for room := range words {
		if heard := shown(room); len(heard) > 0 {
			t.Errorf("THE POINT: the user's presence went to %s, which put the account out: %v", room, heard)
		}
	}
}

// xmpp_rename_test_link links alice's XMPP account on a fake whose room
// takes her as alice2 and answers her asking for alice as answer has it,
// and answers the fake and her session's client once it is in the room as
// alice2, the room kept.
func xmpp_rename_test_link(t *testing.T, alice *User, room string, answer func() []string) (*xmpp_fake, *xmpp_client) {
	t.Helper()
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		to := xml_attribute(text, "to")
		joining := strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`)
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case joining && to == room+"/alice2":
			return []string{xmpp_ejection_test_self(room+"/alice2", "", "")}
		case joining && to == room+"/alice":
			return answer()
		}
		return nil
	}
	_, c := xmpp_departure_test_link(t, alice)
	// The sign-in pass, done before the room is kept, joins nothing of it.
	xmpp_departure_test_passed(t, c)
	if _, err := c.join(context.Background(), room, "alice2", 0, false); err != nil {
		t.Fatalf("CONTROL: the join as alice2 answered %v", err)
	}
	c.order.Lock()
	kept := c.keep(room, "alice2", "Club")
	c.order.Unlock()
	if !kept {
		t.Fatal("CONTROL: the room joined as alice2 not kept")
	}
	return fake, c
}

// xmpp_rename_test_in checks that the session is in a room under a nick, its
// people told as its people, not set aside as a room departed's word. The
// presence of someone there goes after what the fake sent before, which the
// session has taken once that presence is told.
func xmpp_rename_test_in(t *testing.T, fake *xmpp_fake, c *xmpp_client, log *inbound_log, room string, nick string, who string) {
	t.Helper()
	fake.push(t, `<presence xmlns="jabber:client" from="`+room+`/`+who+`"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="member" role="participant"/></x></presence>`)
	wait(t, "THE POINT: "+who+" in the room told as one of its people", func() bool {
		return len(log.matching(func(e map[string]any) bool { return e["kind"] == "member" && e["id"] == "xmpp:"+room+"/"+who })) > 0
	})
	c.lock.Lock()
	held, present := c.rooms[room]
	c.lock.Unlock()
	if !present || held != nick {
		t.Errorf("THE POINT: the session holds the room under %q (held %v), want %s", held, present, nick)
	}
}

// TestXMPPLinkedNickChangeRefused: a room the session is in that refuses the
// session's change of its nick there - an error, such as not-acceptable -
// keeps it under its prior nick, as the room does: the room stays the
// session's, not departed.
func TestXMPPLinkedNickChangeRefused(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	log := &inbound_log{}
	log.install(t)
	fake, c := xmpp_rename_test_link(t, alice, room, func() []string {
		return []string{`<presence xmlns="jabber:client" from="` + room + `/alice" type="error"><error type="cancel"><not-acceptable xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
	})
	_, err := c.join(context.Background(), room, "alice", 0, false)
	var refused xmpp_denial
	if !errors.As(err, &refused) || refused.condition != "not-acceptable" {
		t.Fatalf("CONTROL: the change of nick answered %v, want refused as not-acceptable", err)
	}
	xmpp_rename_test_in(t, fake, c, log, room, "alice2", "bob")
}

// TestXMPPLinkedNickChangeTimedOut: a change of the session's nick in a room
// it is in that the room does not answer in time is taken not to have
// happened, the room most likely having the prior nick still: the room stays
// the session's under it, not departed. The room's late answer, the old nick
// gone (303) and the new one in, is followed as a nick changed: the new nick
// held and kept, and the room not told the account goes.
func TestXMPPLinkedNickChangeTimedOut(t *testing.T) {
	saved := xmpp_query_timeout
	xmpp_query_timeout = time.Second
	t.Cleanup(func() { xmpp_query_timeout = saved })
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	log := &inbound_log{}
	log.install(t)
	fake, c := xmpp_rename_test_link(t, alice, room, func() []string { return nil })
	if _, err := c.join(context.Background(), room, "alice", 0, false); err == nil {
		t.Fatal("CONTROL: the change of nick the room did not answer answered changed")
	}
	xmpp_rename_test_in(t, fake, c, log, room, "alice2", "bob")
	fake.push(t, `<presence xmlns="jabber:client" from="`+room+`/alice2" type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="participant" nick="alice"/><status code="303"/><status code="110"/></x></presence>`)
	fake.push(t, xmpp_ejection_test_self(room+"/alice", "", ""))
	xmpp_rename_test_in(t, fake, c, log, room, "alice", "carol")
	if nick := xmpp_rooms(c.l)[room]["nick"]; nick != "alice" {
		t.Errorf("THE POINT: the room kept under %v after the late change of nick, want alice", nick)
	}
	if told := fake.heard(`to="`+room+`/`, `type="unavailable"`); len(told) > 0 {
		t.Errorf("THE POINT: the room was told the account goes after its late answer: %v", told)
	}
}

// TestXMPPLinkedNickChangePutOut: a room the session is in that puts the
// account out as it asks to change its nick there refuses the change, and is
// taken from the session as a room joined that puts the account out is
// (TestXMPPLinkedJoinedPutOut): no longer kept, and the app told the account
// left it.
func TestXMPPLinkedNickChangePutOut(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	log := &inbound_log{}
	log.install(t)
	_, c := xmpp_rename_test_link(t, alice, room, func() []string {
		return []string{xmpp_ejection_test_self(room+"/alice2", "unavailable", `<status code="307"/>`)}
	})
	_, err := c.join(context.Background(), room, "alice", 0, false)
	var refused xmpp_denial
	if !errors.As(err, &refused) || refused.condition != "not-allowed" {
		t.Errorf("CONTROL: the change of nick of a room that put the account out answered %v, want refused as not-allowed", err)
	}
	wait(t, "THE POINT: the app told the account left the room", func() bool {
		return len(log.matching(func(e map[string]any) bool {
			return e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true
		})) > 0
	})
	c.lock.Lock()
	_, present := c.rooms[room]
	c.lock.Unlock()
	if present {
		t.Error("THE POINT: the session holds the room that put the account out")
	}
	if xmpp_kept_test_kept(c, room) {
		t.Error("THE POINT: the room that put the account out is kept")
	}
}

// TestXMPPLinkedJoinedServiceDown: a room joined whose service goes down or
// fails (332, 333) is taken from the session, so the user's presence does
// not rejoin it bare, but kept and bookmarked, and tried again as a room the
// sign-in pass could not join for a passing reason is, until it is joined.
// One the user leaves meanwhile is not.
func TestXMPPLinkedJoinedServiceDown(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{500 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	club, den := "club@rooms.example.org", "den@rooms.example.org"
	// The bookmarks keep both rooms whatever is withdrawn, so a leave stands
	// only as the session's passes heed it (dropped).
	fake, count := xmpp_rejoin_test_fake(t, func(room string, n int) string { return "joined" }, club, den)
	log := &inbound_log{}
	log.install(t)
	entering := xmpp_entering
	t.Cleanup(func() { xmpp_entering = entering })
	var entered atomic.Int32
	xmpp_entering = func(room string) {
		if room == den {
			entered.Add(1)
		}
	}
	_, c := xmpp_departure_test_link(t, alice)
	xmpp_departure_test_passed(t, c)
	present := func(room string) bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.rooms[room]
		return in
	}
	if !present(club) || !present(den) {
		t.Fatal("CONTROL: the rooms not joined at sign-in")
	}
	fake.push(t, xmpp_ejection_test_self(club+"/alice", "unavailable", `<status code="332"/>`))
	fake.push(t, xmpp_ejection_test_self(den+"/alice", "unavailable", `<status code="333"/>`))
	wait(t, "THE POINT: the rooms whose service went down taken from the session", func() bool { return !present(club) && !present(den) })
	c.room_leave(context.Background(), den)
	if !xmpp_kept_test_kept(c, club) {
		t.Error("THE POINT: the room whose service went down is no longer kept")
	}
	wait(t, "THE POINT: the room whose service went down joined again", func() bool { return count(club) == 2 && present(club) })
	if told := fake.heard("<retract", `id="`+club+`"`); len(told) > 0 {
		t.Errorf("THE POINT: the bookmark of the room whose service went down withdrawn: %v", told)
	}
	if left := log.matching(func(e map[string]any) bool {
		return e["kind"] == "room" && e["conversation"] == "xmpp:"+club && e["left"] == true
	}); len(left) > 0 {
		t.Errorf("THE POINT: the app told the account left the room whose service went down: %v", left)
	}
	wait(t, "CONTROL: the room left meanwhile come to be tried again", func() bool { return entered.Load() >= 2 })
	time.Sleep(300 * time.Millisecond)
	if n := count(den); n != 1 {
		t.Errorf("THE POINT: the room the user left after its service went down was joined again: asked %d times, want once", n)
	}
}

// xmpp_oust_test_session is the running session of alice's account, by
// which a test watches it end.
func xmpp_oust_test_session(t *testing.T, alice *User, id string) *linked_session {
	t.Helper()
	linked_lock.Lock()
	s := linked_sessions[linked_session_key(alice.UID, id)]
	linked_lock.Unlock()
	if s == nil {
		t.Fatal("CONTROL: no session")
	}
	return s
}

// TestXMPPLinkedOustAfterEndEnds: a session whose context has ended reads on
// until its stream closes, and the rooms that put the account out meanwhile -
// more than its work waits for at once - do not hold its reader up, so the
// session ends.
func TestXMPPLinkedOustAfterEndEnds(t *testing.T) {
	alice := create_linked_test_env(t)
	var rooms []string
	for i := range 18 {
		rooms = append(rooms, fmt.Sprintf("r%d@rooms.example.org", i))
	}
	fake, _ := xmpp_rejoin_test_fake(t, func(room string, n int) string { return "joined" }, rooms...)
	log := &inbound_log{}
	log.install(t)
	// The reader is held at the first room's message, so the rooms' words
	// putting the account out are read after the session's context ends.
	var armed atomic.Bool
	hold := xmpp_rejoin_test_held(t)
	writing := xmpp_rooms_writing
	t.Cleanup(func() { xmpp_rooms_writing = writing })
	xmpp_rooms_writing = func(room string) {
		if armed.Load() && room == rooms[0] {
			hold.hold()
		}
	}
	id, c := xmpp_departure_test_link(t, alice, hold)
	xmpp_departure_test_passed(t, c)
	c.lock.Lock()
	joined := len(c.rooms)
	c.lock.Unlock()
	if joined != len(rooms) {
		t.Fatalf("CONTROL: %d rooms joined, want %d", joined, len(rooms))
	}
	s := xmpp_oust_test_session(t, alice, id)
	armed.Store(true)
	fake.push(t, `<message xmlns="jabber:client" from="`+rooms[0]+`/bob" to="alice@example.org/fake" type="groupchat" id="m1"><body>hi</body></message>`)
	hold.wait(t, "the reader at the room's message")
	for _, room := range rooms[1:] {
		fake.push(t, xmpp_ejection_test_self(room+"/alice", "unavailable", `<status code="307"/>`))
	}
	ended := func() int {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		n := 0
		for _, gone := range fake.ended {
			if gone {
				n++
			}
		}
		return n
	}
	before := ended()
	halted := make(chan bool, 1)
	go func() { halted <- linked_halt(alice.UID, id) }()
	wait(t, "CONTROL: the session's context ended, its stream closing", func() bool { return ended() > before })
	armed.Store(false)
	hold.release()
	select {
	case <-s.ended:
	case <-time.After(15 * time.Second):
		t.Errorf("THE POINT: the session never ended after its context did, its work holding %d of %d", len(c.work), cap(c.work))
		// What is stuck is let go, so the test can end.
		go func() {
			for {
				select {
				case <-c.work:
				case <-time.After(3 * time.Second):
					return
				}
			}
		}()
	}
	select {
	case <-halted:
	case <-time.After(15 * time.Second):
		t.Error("CONTROL: the halt never answered")
	}
}

// TestXMPPLinkedPutOutWithdrawnLater: the bookmark of a room that put the
// account out for good, whose withdrawal the account's server has not
// answered by the time the session ends, is held to be withdrawn: the next
// sign-in withdraws it before joining anything, joining none of the rooms
// held so meanwhile, and once the withdrawal is answered holds it no more.
func TestXMPPLinkedPutOutWithdrawnLater(t *testing.T) {
	alice := create_linked_test_env(t)
	club := "club@rooms.example.org"
	var lock sync.Mutex
	marked := map[string]bool{club: true}
	refuse := true
	joins := 0
	fake := create_xmpp_fake(t, "secret")
	// The bookmarks keep the club until a withdrawal of it is taken; while
	// refusing, the server answers each withdrawal with an error.
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		to := xml_attribute(text, "to")
		lock.Lock()
		defer lock.Unlock()
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			items := ""
			for room := range marked {
				items += `<item id="` + room + `"><conference xmlns="urn:xmpp:bookmarks:1" autojoin="true"><nick>alice</nick></conference></item>`
			}
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1">` + items + `</items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "<retract"):
			if refuse {
				return []string{`<iq xmlns="jabber:client" type="error" id="` + id + `"><error type="wait"><resource-constraint xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></iq>`}
			}
			delete(marked, club)
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && to == club+"/alice" && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			joins++
			return []string{xmpp_ejection_test_self(to, "", "")}
		}
		return nil
	}
	counted := func() (int, bool) {
		lock.Lock()
		defer lock.Unlock()
		return joins, marked[club]
	}
	log := &inbound_log{}
	log.install(t)
	id, c := xmpp_departure_test_link(t, alice)
	xmpp_departure_test_passed(t, c)
	if n, _ := counted(); n != 1 {
		t.Fatalf("CONTROL: the bookmarked room joined %d times at sign-in, want once", n)
	}
	retracts := func() int { return len(fake.heard("<retract", `id="`+club+`"`)) }
	fake.push(t, xmpp_ejection_test_self(club+"/alice", "unavailable", `<status code="301"/>`))
	wait(t, "CONTROL: the app told the account left the room", func() bool {
		return len(log.matching(func(e map[string]any) bool {
			return e["kind"] == "room" && e["conversation"] == "xmpp:"+club && e["left"] == true
		})) > 0
	})
	if !xmpp_withdrawals(c.l)[club] {
		t.Error("THE POINT: the withdrawal of the bookmark of the room that put the account out is not held to be done")
	}
	wait(t, "CONTROL: the withdrawal asked", func() bool { return retracts() == 1 })
	if !xmpp_withdrawals(c.l)[club] {
		t.Error("THE POINT: the withdrawal the server refused is not held to be done")
	}
	restart := func() *xmpp_client {
		t.Helper()
		if !linked_halt(alice.UID, id) {
			t.Fatal("CONTROL: the session did not end")
		}
		linked_start(linked_get(alice, id))
		wait(t, "CONTROL: the account connected again", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
		next, err := linked_client(&linked{user: alice, id: id})
		if err != nil {
			t.Fatal(err)
		}
		xmpp_departure_test_passed(t, next)
		return next
	}

	// Signed in again while the server still refuses: the withdrawal is
	// asked again, the room not joined, the withdrawal held still.
	c = restart()
	if n := retracts(); n != 2 {
		t.Errorf("THE POINT: the sign-in asked the withdrawal held %d times in all, want twice", n)
	}
	if n, _ := counted(); n != 1 {
		t.Errorf("THE POINT: the room whose bookmark is held to be withdrawn was joined at sign-in: %d joins", n)
	}
	if !xmpp_withdrawals(c.l)[club] {
		t.Error("THE POINT: the withdrawal refused again is not held to be done")
	}

	// Signed in again once the server takes it: withdrawn, held no more.
	lock.Lock()
	refuse = false
	lock.Unlock()
	c = restart()
	if n, still := counted(); n != 1 || still {
		t.Errorf("THE POINT: after the sign-in the room was joined %d times in all and still bookmarked %v, want once and not", n, still)
	}
	if held := xmpp_withdrawals(c.l); len(held) > 0 {
		t.Errorf("THE POINT: the withdrawal answered is still held: %v", held)
	}
}

// TestXMPPLinkedPutOutJoinedAgain: a room that put the account out for good,
// which the user joins again as the withdrawal of its bookmark is about to
// go, is no longer held to be withdrawn, and is bookmarked again once the
// withdrawal has gone after the user's bookmark.
func TestXMPPLinkedPutOutJoinedAgain(t *testing.T) {
	alice := create_linked_test_env(t)
	club := "club@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if disco := xmpp_ejection_test_disco(text, club); disco != "" {
			return []string{disco}
		}
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && to == club+"/alice" && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{xmpp_ejection_test_self(to, "", "")}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	hold := xmpp_rejoin_test_held(t)
	withdrawing := xmpp_withdrawing
	t.Cleanup(func() { xmpp_withdrawing = withdrawing })
	xmpp_withdrawing = func(room string) {
		if room == club {
			hold.hold()
		}
	}
	id, c := xmpp_departure_test_link(t, alice, hold)
	thread, fn := linked_thread(alice), sl.NewBuiltin("test", nil)
	if result := decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(club)}, nil)); result["conversation"] != "xmpp:"+club {
		t.Fatalf("CONTROL: the join answered %v", result)
	}
	fake.push(t, xmpp_ejection_test_self(club+"/alice", "unavailable", `<status code="307"/>`))
	hold.wait(t, "the withdrawal of the bookmark about to be asked")
	if result := decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(club)}, nil)); result["conversation"] != "xmpp:"+club {
		t.Fatalf("CONTROL: the join again answered %v", result)
	}
	if held := xmpp_withdrawals(c.l); held[club] {
		t.Error("THE POINT: the room joined again is still held to have its bookmark withdrawn")
	}
	hold.release()
	last := func() string {
		op := ""
		for _, text := range fake.heard("urn:xmpp:bookmarks:1", `id="`+club+`"`) {
			switch {
			case strings.Contains(text, "<publish"):
				op = "bookmark"
			case strings.Contains(text, "<retract"):
				op = "withdrawal"
			}
		}
		return op
	}
	wait(t, "CONTROL: the withdrawal asked", func() bool { return len(fake.heard("<retract", `id="`+club+`"`)) > 0 })
	wait(t, "THE POINT: the room joined again bookmarked again after the withdrawal", func() bool { return last() == "bookmark" })
	if !xmpp_kept_test_kept(c, club) {
		t.Error("CONTROL: the room joined again is not kept")
	}
}

// TestXMPPLinkedServiceDownDuringBookmark: a room the user joins whose service
// goes down (332) as its bookmark is about to go stays bookmarked: put out
// for now, it is kept still, and joined again by the retry.
func TestXMPPLinkedServiceDownDuringBookmark(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{300 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	var joins atomic.Int32
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if disco := xmpp_ejection_test_disco(text, room); disco != "" {
			return []string{disco}
		}
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && to == room+"/alice" && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			joins.Add(1)
			return []string{xmpp_ejection_test_self(to, "", "")}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	var armed atomic.Bool
	hold := xmpp_rejoin_test_held(t)
	bookmarking := xmpp_bookmarking
	t.Cleanup(func() { xmpp_bookmarking = bookmarking })
	xmpp_bookmarking = func(r string) {
		if armed.Load() && r == room {
			hold.hold()
		}
	}
	_, c := xmpp_departure_test_link(t, alice, hold)
	xmpp_departure_test_passed(t, c)
	armed.Store(true)
	joined := make(chan error, 1)
	go func() {
		_, _, err := c.room_join(context.Background(), room)
		joined <- err
	}()
	hold.wait(t, "the room joined about to be bookmarked")
	present := func() bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		_, in := c.rooms[room]
		return in
	}
	fake.push(t, xmpp_ejection_test_self(room+"/alice", "unavailable", `<status code="332"/>`))
	wait(t, "CONTROL: the room taken from the session", func() bool { return !present() })
	armed.Store(false)
	hold.release()
	select {
	case err := <-joined:
		if err != nil {
			t.Errorf("CONTROL: the join answered %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the join did not return")
	}
	if told := fake.heard("<retract", `id="`+room+`"`); len(told) > 0 {
		t.Errorf("THE POINT: the bookmark of the room put out for now, kept still, was withdrawn: %v", told)
	}
	if len(fake.heard("<publish", `id="`+room+`"`)) != 1 {
		t.Error("CONTROL: the room joined was not bookmarked")
	}
	if !xmpp_kept_test_kept(c, room) {
		t.Error("CONTROL: the room put out for now is no longer kept")
	}
	wait(t, "CONTROL: the room tried again and joined", func() bool { return present() && joins.Load() >= 2 })
}

// TestXMPPLinkedBanBeforeNickChange: a ban read as no join of the room
// waits, whose taking effect waits for order while a join changing the
// session's nick there begins, takes the room from the session and refuses
// that join, rather than passing over it: the room is neither held nor kept
// under the prior nick, and the app is told the account left it.
func TestXMPPLinkedBanBeforeNickChange(t *testing.T) {
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	log := &inbound_log{}
	log.install(t)
	ousting := xmpp_ousting
	t.Cleanup(func() { xmpp_ousting = ousting })
	reached := make(chan struct{}, 1)
	xmpp_ousting = func(r string) {
		if r == room {
			select {
			case reached <- struct{}{}:
			default:
			}
		}
	}
	fake, c := xmpp_rename_test_link(t, alice, room, func() []string {
		return []string{`<presence xmlns="jabber:client" from="` + room + `/alice" type="error"><error type="auth"><forbidden xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
	})
	c.order.Lock()
	fake.push(t, xmpp_ejection_test_self(room+"/alice2", "unavailable", `<status code="301"/>`))
	select {
	case <-reached:
	case <-time.After(10 * time.Second):
		c.order.Unlock()
		t.Fatal("CONTROL: the ban never came to take effect")
	}
	result := make(chan error, 1)
	go func() {
		_, err := c.join(context.Background(), room, "alice", 0, false)
		result <- err
	}()
	wait(t, "CONTROL: the change of nick begun", func() bool {
		c.lock.Lock()
		defer c.lock.Unlock()
		return c.joins[room] != nil
	})
	c.order.Unlock()
	var err error
	select {
	case err = <-result:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the change of nick never answered")
	}
	var refused xmpp_denial
	if !errors.As(err, &refused) || refused.condition != "forbidden" {
		t.Errorf("CONTROL: the change of nick answered %v, want refused as forbidden", err)
	}
	wait(t, "THE POINT: the app told the account left the room it was banned from", func() bool {
		return len(log.matching(func(e map[string]any) bool {
			return e["kind"] == "room" && e["conversation"] == "xmpp:"+room && e["left"] == true
		})) > 0
	})
	c.lock.Lock()
	nick, present := c.rooms[room]
	c.lock.Unlock()
	if present {
		t.Errorf("THE POINT: the session holds the room it was banned from, under %q", nick)
	}
	if xmpp_kept_test_kept(c, room) {
		t.Error("THE POINT: the room the account was banned from is kept")
	}
}

// TestXMPPLinkedServiceDownBacksOff: a room that takes the session in and puts
// it out for now (332) again and again is tried again less and less often:
// each time from a step of the waits further on, rather than from the first,
// and at the longest wait once that is reached, rather than from the first
// again.
func TestXMPPLinkedServiceDownBacksOff(t *testing.T) {
	saved := xmpp_retries
	xmpp_retries = []time.Duration{100 * time.Millisecond, 400 * time.Millisecond, 800 * time.Millisecond}
	t.Cleanup(func() { xmpp_retries = saved })
	alice := create_linked_test_env(t)
	room := "flap@rooms.example.org"
	var lock sync.Mutex
	var times []time.Time
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "urn:xmpp:bookmarks:1") && strings.Contains(text, `type="get"`):
			items := `<item id="` + room + `"><conference xmlns="urn:xmpp:bookmarks:1" autojoin="true"><nick>alice</nick></conference></item>`
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><pubsub xmlns="http://jabber.org/protocol/pubsub"><items node="urn:xmpp:bookmarks:1">` + items + `</items></pubsub></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.HasPrefix(to, room+"/") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			lock.Lock()
			times = append(times, time.Now())
			lock.Unlock()
			return []string{xmpp_ejection_test_self(to, "", ""), xmpp_ejection_test_self(to, "unavailable", `<status code="332"/>`)}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	xmpp_departure_test_link(t, alice)
	asked := func() []time.Time {
		lock.Lock()
		defer lock.Unlock()
		return slices.Clone(times)
	}
	for deadline := time.Now().Add(15 * time.Second); len(asked()) < 6 && time.Now().Before(deadline); {
		time.Sleep(20 * time.Millisecond)
	}
	joins := asked()
	if len(joins) < 6 {
		t.Fatalf("CONTROL: the room was asked %d times, want 6", len(joins))
	}
	var gaps []time.Duration
	for i := 1; i < 6; i++ {
		gaps = append(gaps, joins[i].Sub(joins[i-1]))
	}
	if gaps[1] < 300*time.Millisecond || gaps[2] < 600*time.Millisecond {
		t.Errorf("THE POINT: the room putting the session out again and again was asked again after %v, want the waits growing (100ms, 400ms, 800ms)", gaps)
	}
	if gaps[3] < 600*time.Millisecond || gaps[4] < 600*time.Millisecond {
		t.Errorf("THE POINT: the room putting the session out again and again was asked again after %v, want the longest wait (800ms) once reached", gaps)
	}
}

// TestXMPPLinkedNickChangeToldMoved: a change of the session's nick in a room
// it is in that the room answers with its word that the prior nick moved to
// the new one (303) is made, though the room's word on the new nick has not
// come: the session holds the room under the new nick, and that word, coming
// late, changes nothing.
func TestXMPPLinkedNickChangeToldMoved(t *testing.T) {
	saved := xmpp_query_timeout
	xmpp_query_timeout = time.Second
	t.Cleanup(func() { xmpp_query_timeout = saved })
	alice := create_linked_test_env(t)
	room := "club@rooms.example.org"
	log := &inbound_log{}
	log.install(t)
	fake, c := xmpp_rename_test_link(t, alice, room, func() []string {
		return []string{`<presence xmlns="jabber:client" from="` + room + `/alice2" type="unavailable"><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="participant" nick="alice"/><status code="303"/><status code="110"/></x></presence>`}
	})
	if _, err := c.join(context.Background(), room, "alice", 0, false); err != nil {
		t.Errorf("THE POINT: the change of nick the room said it made answered %v", err)
	}
	fake.push(t, xmpp_ejection_test_self(room+"/alice", "", ""))
	xmpp_rename_test_in(t, fake, c, log, room, "alice", "bob")
}

// An xmpp_kept_test_holds holds the session's work at a hook, by room: a room
// given a hold holds there the first time the hook comes to it, as does any
// room of a service given one as "@service". It notes the room it held.
type xmpp_kept_test_holds struct {
	lock  sync.Mutex
	holds map[string]*xmpp_rejoin_test_hold
	room  string
}

func xmpp_kept_test_holding() *xmpp_kept_test_holds {
	return &xmpp_kept_test_holds{holds: map[string]*xmpp_rejoin_test_hold{}}
}

// arm gives a room, or a service's rooms, a hold.
func (h *xmpp_kept_test_holds) arm(t *testing.T, room string) *xmpp_rejoin_test_hold {
	hold := xmpp_rejoin_test_held(t)
	h.lock.Lock()
	h.holds[room] = hold
	h.lock.Unlock()
	return hold
}

// at holds the work where its room has a hold.
func (h *xmpp_kept_test_holds) at(room string) {
	h.lock.Lock()
	hold := h.holds[room]
	if _, service, found := strings.Cut(room, "@"); hold == nil && found {
		hold = h.holds["@"+service]
	}
	if hold != nil {
		h.room = room
	}
	h.lock.Unlock()
	if hold != nil {
		hold.hold()
	}
}

// held is the room the hold last came to.
func (h *xmpp_kept_test_holds) held() string {
	h.lock.Lock()
	defer h.lock.Unlock()
	return h.room
}

// xmpp_kept_test_kept reports whether the account keeps a room.
func xmpp_kept_test_kept(c *xmpp_client, room string) bool {
	_, found := xmpp_rooms(c.l)[room]
	return found
}

// xmpp_kept_test_beside runs a leave beside a change to the rooms kept held
// as it is about to write: the leave waits for the change where the change
// holds order, else is done while it is held, which is waited for, a moment
// at most, before the change is let go (done). It answers once both are.
func xmpp_kept_test_beside(t *testing.T, c *xmpp_client, room string, hold *xmpp_rejoin_test_hold, done func() bool) {
	t.Helper()
	left := make(chan struct{})
	go func() {
		c.room_leave(context.Background(), room)
		close(left)
	}()
	for deadline := time.Now().Add(500 * time.Millisecond); time.Now().Before(deadline) && !done(); {
		time.Sleep(10 * time.Millisecond)
	}
	hold.release()
	select {
	case <-left:
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the leave did not return")
	}
}

// TestXMPPLinkedSeenBesideLeave: the time a room's latest message came is
// kept with order held, as a leave lets a room go, so a leave beside it - of
// another room or of the same - is not undone by its writing back the rooms
// it read before the leave; and the leave lets the room go with order held.
func TestXMPPLinkedSeenBesideLeave(t *testing.T) {
	alice := create_linked_test_env(t)
	club, den, hall := "club@rooms.example.org", "den@rooms.example.org", "hall@rooms.example.org"
	fake, _ := xmpp_rejoin_test_fake(t, func(room string, n int) string { return "joined" }, club, den, hall)
	writing := xmpp_rooms_writing
	t.Cleanup(func() { xmpp_rooms_writing = writing })
	holds := xmpp_kept_test_holding()
	xmpp_rooms_writing = holds.at
	// Whether the leave of the den let it go before its unavailable went,
	// with order held still.
	sent := xmpp_leave_sent
	t.Cleanup(func() { xmpp_leave_sent = sent })
	var session atomic.Pointer[xmpp_client]
	var unkept atomic.Bool
	xmpp_leave_sent = func(r string) {
		if c := session.Load(); c != nil && r == den {
			unkept.Store(!xmpp_kept_test_kept(c, r))
		}
	}
	_, c := xmpp_departure_test_link(t, alice)
	session.Store(c)
	xmpp_departure_test_passed(t, c)
	wait(t, "CONTROL: the rooms kept", func() bool {
		return xmpp_kept_test_kept(c, club) && xmpp_kept_test_kept(c, den) && xmpp_kept_test_kept(c, hall)
	})

	// Another room left beside the club's message.
	hold := holds.arm(t, club)
	fake.push(t, `<message xmlns="jabber:client" type="groupchat" id="g1" from="`+club+`/bob"><body>hi</body></message>`)
	hold.wait(t, "the club's message's time about to be kept")
	xmpp_kept_test_beside(t, c, den, hold, func() bool { return !xmpp_kept_test_kept(c, den) })
	if xmpp_kept_test_kept(c, den) {
		t.Error("THE POINT: the room left beside a room's message's time being kept is kept again")
	}
	if entry := xmpp_rooms(c.l)[club]; entry == nil || as_int64(entry["seen"]) == 0 {
		t.Errorf("CONTROL: the club's message's time not kept: %v", entry)
	}
	if !unkept.Load() {
		t.Error("THE POINT: the leave let the room go after it let order go")
	}

	// The same room left beside its message.
	hold = holds.arm(t, hall)
	fake.push(t, `<message xmlns="jabber:client" type="groupchat" id="g2" from="`+hall+`/bob"><body>hi</body></message>`)
	hold.wait(t, "the hall's message's time about to be kept")
	xmpp_kept_test_beside(t, c, hall, hold, func() bool { return !xmpp_kept_test_kept(c, hall) })
	if xmpp_kept_test_kept(c, hall) {
		t.Error("THE POINT: the room left beside its message's time being kept is kept again")
	}
}

// TestXMPPLinkedJoinKeptBesideLeave: a room the user joins is kept only while
// the session is in it, with order held: a leave once the room answered the
// join gives the join up, keeping and bookmarking nothing, and a leave as the
// room is being kept waits for the keeping, and then lets it go.
func TestXMPPLinkedJoinKeptBesideLeave(t *testing.T) {
	alice := create_linked_test_env(t)
	club, den := "club@rooms.example.org", "den@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if disco := xmpp_ejection_test_disco(text, club, den); disco != "" {
			return []string{disco}
		}
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{xmpp_ejection_test_self(to, "", "")}
		}
		return nil
	}
	answered := xmpp_join_answered
	t.Cleanup(func() { xmpp_join_answered = answered })
	answers := xmpp_kept_test_holding()
	xmpp_join_answered = func(room string, err error) {
		if err == nil {
			answers.at(room)
		}
	}
	writing := xmpp_rooms_writing
	t.Cleanup(func() { xmpp_rooms_writing = writing })
	writes := xmpp_kept_test_holding()
	xmpp_rooms_writing = writes.at
	_, c := xmpp_departure_test_link(t, alice)
	join := func(room string) chan error {
		joined := make(chan error, 1)
		go func() {
			_, _, err := c.room_join(context.Background(), room)
			joined <- err
		}()
		return joined
	}
	answer := func(joined chan error) error {
		t.Helper()
		select {
		case err := <-joined:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("CONTROL: the join did not return")
		}
		return nil
	}

	// Left once the room answered the join.
	hold := answers.arm(t, club)
	joined := join(club)
	hold.wait(t, "the room's answer to the join")
	c.room_leave(context.Background(), club)
	hold.release()
	if err := answer(joined); err == nil {
		t.Error("THE POINT: the join a leave gave up once the room answered it answered joined")
	}
	if xmpp_kept_test_kept(c, club) {
		t.Error("THE POINT: the room left once it answered the join was kept")
	}
	if published := fake.heard("<publish", `id="`+club+`"`); len(published) > 0 {
		t.Error("THE POINT: the room left once it answered the join was bookmarked")
	}

	// Left as it is kept.
	hold = writes.arm(t, den)
	joined = join(den)
	hold.wait(t, "the room about to be kept")
	xmpp_kept_test_beside(t, c, den, hold, func() bool {
		return len(fake.heard("<retract", `id="`+den+`"`)) > 0
	})
	answer(joined)
	if xmpp_kept_test_kept(c, den) {
		t.Error("THE POINT: the room left as it was being kept is kept")
	}
}

// TestXMPPLinkedBookmarkBesideLeave: a room the user joins, kept, and left
// before its bookmark goes, is not left bookmarked by it: the leave's
// withdrawal, gone first, is sent again after the bookmark.
func TestXMPPLinkedBookmarkBesideLeave(t *testing.T) {
	alice := create_linked_test_env(t)
	club := "club@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if disco := xmpp_ejection_test_disco(text, club); disco != "" {
			return []string{disco}
		}
		switch {
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{xmpp_ejection_test_self(xml_attribute(text, "to"), "", "")}
		}
		return nil
	}
	bookmarking := xmpp_bookmarking
	t.Cleanup(func() { xmpp_bookmarking = bookmarking })
	holds := xmpp_kept_test_holding()
	xmpp_bookmarking = holds.at
	_, c := xmpp_departure_test_link(t, alice)
	hold := holds.arm(t, club)
	joined := make(chan error, 1)
	go func() {
		_, _, err := c.room_join(context.Background(), club)
		joined <- err
	}()
	hold.wait(t, "the room joined and kept about to be bookmarked")
	c.room_leave(context.Background(), club)
	hold.release()
	select {
	case err := <-joined:
		if err != nil {
			t.Fatalf("CONTROL: the join kept before the leave answered %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("CONTROL: the join did not return")
	}
	var marks []string
	for _, text := range fake.heard("urn:xmpp:bookmarks:1", `id="`+club+`"`) {
		switch {
		case strings.Contains(text, "<publish"):
			marks = append(marks, "bookmark")
		case strings.Contains(text, "<retract"):
			marks = append(marks, "withdrawal")
		}
	}
	if len(marks) == 0 || marks[len(marks)-1] != "withdrawal" {
		t.Errorf("THE POINT: the room left before its bookmark went was told %v, want a withdrawal last", marks)
	}
}

// TestXMPPLinkedCreateKeptBesideLeave: a room the user makes is kept only
// while the session is in it, with order held, as one joined is
// (TestXMPPLinkedJoinKeptBesideLeave).
func TestXMPPLinkedCreateKeptBesideLeave(t *testing.T) {
	alice := create_linked_test_env(t)
	service := "rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		to := xml_attribute(text, "to")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "disco#items") && to == "example.org":
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `" from="example.org"><query xmlns="http://jabber.org/protocol/disco#items"><item jid="` + service + `"/></query></iq>`}
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "disco#info") && to == service:
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `" from="` + service + `"><query xmlns="http://jabber.org/protocol/disco#info"><identity category="conference" type="text" name="Rooms"/><feature var="http://jabber.org/protocol/muc"/></query></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, `xmlns="http://jabber.org/protocol/muc"`):
			return []string{xmpp_ejection_test_self(to, "", "")}
		}
		return nil
	}
	answered := xmpp_join_answered
	t.Cleanup(func() { xmpp_join_answered = answered })
	answers := xmpp_kept_test_holding()
	xmpp_join_answered = func(room string, err error) {
		if err == nil {
			answers.at(room)
		}
	}
	writing := xmpp_rooms_writing
	t.Cleanup(func() { xmpp_rooms_writing = writing })
	writes := xmpp_kept_test_holding()
	xmpp_rooms_writing = writes.at
	_, c := xmpp_departure_test_link(t, alice)
	create := func() chan error {
		made := make(chan error, 1)
		go func() {
			_, err := c.room_create(context.Background(), []string{"bob@example.org"}, "Club")
			made <- err
		}()
		return made
	}
	answer := func(made chan error) error {
		t.Helper()
		select {
		case err := <-made:
			return err
		case <-time.After(10 * time.Second):
			t.Fatal("CONTROL: the making did not return")
		}
		return nil
	}

	// Left once the room answered the join that makes it.
	hold := answers.arm(t, "@"+service)
	made := create()
	hold.wait(t, "the room's answer to the join that makes it")
	room := answers.held()
	c.room_leave(context.Background(), room)
	hold.release()
	if err := answer(made); err == nil {
		t.Error("THE POINT: the making a leave gave up once the room answered its join answered made")
	}
	if xmpp_kept_test_kept(c, room) {
		t.Error("THE POINT: the room left once it answered the join that makes it was kept")
	}
	if published := fake.heard("<publish", `id="`+room+`"`); len(published) > 0 {
		t.Error("THE POINT: the room left once it answered the join that makes it was bookmarked")
	}

	// Left as it is kept.
	hold = writes.arm(t, "@"+service)
	made = create()
	hold.wait(t, "the room made about to be kept")
	room = writes.held()
	xmpp_kept_test_beside(t, c, room, hold, func() bool {
		return len(fake.heard("<retract", `id="`+room+`"`)) > 0
	})
	answer(made)
	if xmpp_kept_test_kept(c, room) {
		t.Error("THE POINT: the room left as it was being kept is kept")
	}
}

// TestXMPPLinkedRoomNickTaken: a linked account joins a room where someone
// already goes by its name under its name with a number after it, and a room
// that will not have it answers chat {refused}, asking no other name.
func TestXMPPLinkedRoomNickTaken(t *testing.T) {
	alice := create_linked_test_env(t)
	taken := "taken@rooms.example.org"
	closed := "closed@rooms.example.org"
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		id := xml_attribute(text, "id")
		switch {
		case strings.HasPrefix(text, "<iq") && strings.Contains(text, "disco#info") && (strings.Contains(text, taken) || strings.Contains(text, closed)):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"><query xmlns="http://jabber.org/protocol/disco#info"><identity category="conference" type="text" name="Taken"/><feature var="http://jabber.org/protocol/muc"/></query></iq>`}
		case strings.HasPrefix(text, "<iq"):
			return []string{`<iq xmlns="jabber:client" type="result" id="` + id + `"/>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, taken+`/alice"`):
			return []string{`<presence xmlns="jabber:client" from="` + taken + `/alice" type="error"><error type="cancel"><conflict xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, taken+`/alice2"`):
			return []string{`<presence xmlns="jabber:client" from="` + taken + `/alice2"><x xmlns="http://jabber.org/protocol/muc#user"><status code="110"/></x></presence>`}
		case strings.HasPrefix(text, "<presence") && strings.Contains(text, closed+"/") && !strings.Contains(text, "unavailable"):
			return []string{`<presence xmlns="jabber:client" from="` + closed + `/alice" type="error"><error type="auth"><registration-required xmlns="urn:ietf:params:xml:ns:xmpp-stanzas"/></error></presence>`}
		}
		return nil
	}
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	account := decoded(t)(api_account_link(thread, fn, sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })

	joined := decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(taken)}, nil))
	if joined["conversation"] != "xmpp:"+taken || joined["name"] != "Taken" {
		t.Errorf("THE POINT: the join where the account's name is someone's there: %v", joined)
	}
	c, err := linked_client(&linked{user: alice, id: id})
	if err != nil {
		t.Fatal(err)
	}
	c.lock.Lock()
	nick := c.rooms[taken]
	c.lock.Unlock()
	if nick != "alice2" {
		t.Errorf("THE POINT: the name the account went by: %q", nick)
	}

	refused := decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String(id), sl.String(closed)}, nil))
	if refused["refused"] == nil || refused["conversation"] != nil {
		t.Errorf("THE POINT: a room that will not have the account: %v", refused)
	}
	fake.lock.Lock()
	asked := 0
	for _, stanza := range fake.received {
		if strings.HasPrefix(stanza, "<presence") && strings.Contains(stanza, closed+"/") && !strings.Contains(stanza, "unavailable") {
			asked++
		}
	}
	fake.lock.Unlock()
	if asked != 1 {
		t.Errorf("a room that refused for another reason asked under %d names, want 1", asked)
	}
}

// TestMatrixConversations: a linked Matrix account's sync is read as
// conversation events - rooms with their names, encryption and one-to-one
// marking, members, messages with replies (their quoted fallback taken off),
// edits, files, redactions, threads, encrypted messages, messages from the
// account's other clients (but not what this device sent), typing, read
// receipts, invitations, rooms left and presence - with the user's presence
// asked for on every sync. The functions send messages and files, edits,
// redactions, typing, read receipts shared or private, the user's presence
// hidden, start one-to-one and group rooms, join and leave; and a file is
// fetched with the account's credential only from the account's own server.
func TestMatrixConversations(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_matrix_room_fake(t)
	host := fake_host(fake.server)
	linked_test_set(t, &matrix_sync_timeout, 200*time.Millisecond)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": fake.server.URL, "token": "mt1"}))
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	linked_start(linked_get(alice, "m1"))
	log.find(t, "session", nil)

	dm, secret := "!dm:"+host, "!secret:"+host
	bob := "@bob:" + host
	if room := log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == dm }); room["direct"] != true || room["room"] != false || room["count"] != 2 {
		t.Errorf("one-to-one room = %v", room)
	} else if heroes, _ := room["heroes"].([]any); len(heroes) != 1 || heroes[0].(map[string]any)["name"] != "Bob" {
		t.Errorf("one-to-one room's heroes = %v", room["heroes"])
	}
	if room := log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == secret }); room["name"] != "Secrets" || room["encrypted"] != true || room["room"] != true {
		t.Errorf("encrypted room = %v", room)
	}
	if member := log.find(t, "member", nil); member["id"] != bob || member["name"] != "Bob" || member["left"] != false {
		t.Errorf("member = %v", member)
	}
	if hello := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "$m1" }); hello["body"] != "hello" || hello["from"] != bob || hello["name"] != "Bob" || hello["created"] != int64(1700000001) || hello["own"] != false {
		t.Errorf("message = %v", hello)
	}
	if reply := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "$m2" }); reply["body"] != "quoted reply" || reply["reply"] != "$m1" {
		t.Errorf("reply = %v", reply)
	}
	if edit := log.find(t, "edit", nil); edit["id"] != "$m1" || edit["body"] != "hello there" {
		t.Errorf("edit = %v", edit)
	}
	image := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "$m4" })
	files, _ := image["files"].([]any)
	if image["body"] != "" || len(files) != 1 || files[0].(map[string]any)["url"] != fake.server.URL+"/_matrix/client/v1/media/download/"+host+"/cat" || files[0].(map[string]any)["type"] != "image/png" {
		t.Errorf("file = %v", image)
	}
	if redaction := log.find(t, "delete", nil); redaction["id"] != "$m2" || redaction["from"] != bob {
		t.Errorf("redaction = %v", redaction)
	}
	if own := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "$m5" }); own["own"] != true {
		t.Errorf("message from another client = %v", own)
	}
	if echo := log.matching(func(e map[string]any) bool { return e["id"] == "$m6" }); len(echo) > 0 {
		t.Errorf("what this device sent came back: %v", echo)
	}
	if threaded := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "$m7" }); threaded["thread"] != "$m1" {
		t.Errorf("thread = %v", threaded)
	}
	if encrypted := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "$e1" }); encrypted["encrypted"] != true || encrypted["body"] != "" {
		t.Errorf("encrypted = %v", encrypted)
	}
	if typing := log.find(t, "typing", nil); typing["from"] != bob || typing["typing"] != true || typing["conversation"] != dm {
		t.Errorf("typing = %v", typing)
	}
	if receipt := log.find(t, "receipt", nil); receipt["from"] != bob || receipt["id"] != "$m5" || receipt["displayed"] != true {
		t.Errorf("receipt = %v", receipt)
	}
	if invite := log.find(t, "invite", nil); invite["conversation"] != "!club:"+host || invite["from"] != bob || invite["name"] != "The club" {
		t.Errorf("invite = %v", invite)
	}
	if left := log.find(t, "room", func(e map[string]any) bool { return e["conversation"] == "!old:"+host }); left["left"] != true {
		t.Errorf("left = %v", left)
	}
	if presence := log.find(t, "presence", nil); presence["from"] != bob || presence["status"] != "away" || presence["message"] != "Lunch" {
		t.Errorf("presence = %v", presence)
	}
	fake.lock.Lock()
	first := fake.syncs[0]
	fake.lock.Unlock()
	if !strings.Contains(first, "set_presence=offline") || !strings.Contains(first, "lazy_load_members") {
		t.Errorf("sync = %s, want the user's presence (offline, not connected) and the filter", first)
	}

	// Sending.
	message := sl.NewDict(3)
	message.SetKey(sl.String("conversation"), sl.String(dm))
	message.SetKey(sl.String("content"), sl.String("hi bob"))
	message.SetKey(sl.String("reply"), sl.String("$m1"))
	created := decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), message}, []sl.Tuple{{sl.String("key"), sl.String("chat|abc")}}))
	if !strings.HasPrefix(created["id"].(string), "$sent") {
		t.Errorf("create = %v", created)
	}
	body, found := fake.sent("PUT", "/_matrix/client/v3/rooms/"+dm+"/send/m.room.message/mochichat-abc")
	relates, _ := body["m.relates_to"].(map[string]any)
	if !found || body["body"] != "hi bob" || body["msgtype"] != "m.text" || relates["m.in_reply_to"] == nil {
		t.Errorf("sent = %v (found %v)", body, found)
	}
	upload := decoded(t)(api_account_upload(thread, fn, sl.Tuple{sl.String("m1"), sl.Bytes("png"), sl.String("image/png")}, []sl.Tuple{{sl.String("name"), sl.String("cat.png")}}))
	if upload["url"] != "mxc://"+host+"/up1" {
		t.Errorf("upload = %v", upload)
	}
	withfile := sl.NewDict(2)
	withfile.SetKey(sl.String("conversation"), sl.String(dm))
	withfile.SetKey(sl.String("file"), sl_encode(upload))
	decoded(t)(api_account_object_create(thread, fn, sl.Tuple{sl.String("m1"), withfile}, []sl.Tuple{{sl.String("key"), sl.String("chat|file")}}))
	if body, _ := fake.sent("PUT", "/_matrix/client/v3/rooms/"+dm+"/send/m.room.message/mochichat-file"); body["msgtype"] != "m.image" || body["url"] != "mxc://"+host+"/up1" || body["filename"] != "cat.png" {
		t.Errorf("file sent = %v", body)
	}
	edit := sl.NewDict(2)
	edit.SetKey(sl.String("conversation"), sl.String(dm))
	edit.SetKey(sl.String("content"), sl.String("hi again"))
	if _, err := api_account_object_update(thread, fn, sl.Tuple{sl.String("m1"), sl.String("$sent1"), edit}, nil); err != nil {
		t.Fatal(err)
	}
	fake.lock.Lock()
	var editing map[string]any
	for key, b := range fake.bodies {
		if strings.Contains(key, "/send/m.room.message/mochi") && !strings.Contains(key, "mochichat") {
			editing = b
		}
	}
	fake.lock.Unlock()
	if relation, _ := editing["m.relates_to"].(map[string]any); relation["rel_type"] != "m.replace" || relation["event_id"] != "$sent1" || editing["m.new_content"].(map[string]any)["body"] != "hi again" {
		t.Errorf("edit = %v", editing)
	}
	if _, err := api_account_object_delete(thread, fn, sl.Tuple{sl.String("m1"), sl.String("$sent1")}, []sl.Tuple{{sl.String("conversation"), sl.String(dm)}}); err != nil {
		t.Fatal(err)
	}
	fake.lock.Lock()
	redacted := false
	for _, request := range fake.requests {
		redacted = redacted || strings.HasPrefix(request, "PUT /_matrix/client/v3/rooms/"+dm+"/redact/$sent1/")
	}
	fake.lock.Unlock()
	if !redacted {
		t.Error("no redaction")
	}
	if _, err := api_account_typing(thread, fn, sl.Tuple{sl.String("m1"), sl.String(dm)}, nil); err != nil {
		t.Fatal(err)
	}
	if body, _ := fake.sent("PUT", "/_matrix/client/v3/rooms/"+dm+"/typing/@alice:"+host); body["typing"] != true || body["timeout"] != float64(matrix_typing_timeout) {
		t.Errorf("typing = %v", body)
	}
	if _, err := api_account_read(thread, fn, sl.Tuple{sl.String("m1"), sl.String(dm), sl.String("$m1")}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := api_account_read(thread, fn, sl.Tuple{sl.String("m1"), sl.String(dm), sl.String("$m4")}, []sl.Tuple{{sl.String("shared"), sl.False}}); err != nil {
		t.Fatal(err)
	}
	if _, found := fake.sent("POST", "/_matrix/client/v3/rooms/"+dm+"/receipt/m.read/$m1"); !found {
		t.Error("no shared read receipt")
	}
	if _, found := fake.sent("POST", "/_matrix/client/v3/rooms/"+dm+"/receipt/m.read.private/$m4"); !found {
		t.Error("no private read receipt")
	}

	db_open("db/sessions.db").exec("create table if not exists seen (user text not null primary key, time integer not null)")
	presence_connect(alice.UID, "w1", "", "web", "")
	wait(t, "the user's presence sent online", func() bool {
		body, _ := fake.sent("PUT", "/_matrix/client/v3/presence/@alice:"+host+"/status")
		return body["presence"] == "online"
	})
	if _, err := api_account_presence(thread, fn, sl.Tuple{sl.String("m1"), sl.False}, nil); err != nil {
		t.Fatal(err)
	}
	wait(t, "the user's presence hidden", func() bool {
		body, _ := fake.sent("PUT", "/_matrix/client/v3/presence/@alice:"+host+"/status")
		return body["presence"] == "offline"
	})
	// A choice the database refuses to keep is answered as a failure, not as
	// done.
	allow := encryption_refusing(t, db_user(alice, "user"), "accounts")
	if _, err := api_account_presence(thread, fn, sl.Tuple{sl.String("m1"), sl.True}, nil); err == nil {
		t.Error("THE POINT: a presence choice that was not kept answered as done")
	}
	allow()
	presence_disconnect(alice.UID, "w1")

	people := sl.NewList([]sl.Value{sl.String("@carol:" + host)})
	room := decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), people}, nil))
	if room["conversation"] != "!new:"+host || room["room"] != false {
		t.Errorf("room = %v", room)
	}
	if body, _ := fake.sent("POST", "/_matrix/client/v3/createRoom"); body["is_direct"] != true || body["preset"] != "trusted_private_chat" {
		t.Errorf("createRoom = %v", body)
	}
	if body, _ := fake.sent("PUT", "/_matrix/client/v3/user/@alice:"+host+"/account_data/m.direct"); body["@carol:"+host] == nil {
		t.Errorf("m.direct = %v", body)
	}
	if value, err := api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), sl.NewList([]sl.Value{sl.String("@nobody:" + host)})}, nil); err != nil || value != sl.None {
		t.Errorf("room with no one: %v, %v", value, err)
	}
	group := decoded(t)(api_account_room_create(thread, fn, sl.Tuple{sl.String("m1"), sl.NewList([]sl.Value{sl.String("@carol:" + host), sl.String("@dave:" + host)})}, []sl.Tuple{{sl.String("name"), sl.String("Friends")}}))
	if group["room"] != true {
		t.Errorf("group = %v", group)
	}
	if body, _ := fake.sent("POST", "/_matrix/client/v3/createRoom"); body["name"] != "Friends" || body["is_direct"] != nil || len(body["invite"].([]any)) != 2 {
		t.Errorf("group createRoom = %v", body)
	}
	if joined := decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String("m1"), sl.String("#club:" + host)}, nil)); joined["conversation"] != "!joined:"+host {
		t.Errorf("join = %v", joined)
	}
	if body, _ := fake.sent("PUT", "/_matrix/client/v3/user/@alice:"+host+"/account_data/m.direct"); body[bob] != nil {
		t.Errorf("m.direct = %v, want no mark for a room joined with no person", body)
	}
	decoded(t)(api_account_room_join(thread, fn, sl.Tuple{sl.String("m1"), sl.String("!joined:" + host)}, []sl.Tuple{{sl.String("person"), sl.String(bob)}}))
	if body, _ := fake.sent("PUT", "/_matrix/client/v3/user/@alice:"+host+"/account_data/m.direct"); body[bob] == nil {
		t.Errorf("m.direct = %v, want the accepted one-to-one room marked with bob", body)
	}
	if _, err := api_account_room_leave(thread, fn, sl.Tuple{sl.String("m1"), sl.String("!club:" + host)}, nil); err != nil {
		t.Fatal(err)
	}
	if _, found := fake.sent("POST", "/_matrix/client/v3/rooms/!club:"+host+"/leave"); !found {
		t.Error("no leave")
	}

	// A file is fetched with the credential from the account's server, and
	// without it from anywhere else.
	decoded(t)(api_account_media(thread, fn, sl.Tuple{sl.String("m1"), sl.String(fake.server.URL + "/_matrix/client/v1/media/download/" + host + "/cat")}, nil))
	elsewhere := create_matrix_room_fake(t)
	decoded(t)(api_account_media(thread, fn, sl.Tuple{sl.String("m1"), sl.String(strings.Replace(elsewhere.server.URL, "127.0.0.1", "localhost", 1) + "/_matrix/client/v1/media/download/" + host + "/cat")}, nil))
	fake.lock.Lock()
	home := fake.media
	fake.lock.Unlock()
	elsewhere.lock.Lock()
	away := elsewhere.media
	elsewhere.lock.Unlock()
	if len(home) != 1 || home[0] != "Bearer mt1" {
		t.Errorf("home fetch carried %v", home)
	}
	if len(away) != 1 || away[0] != "" {
		t.Errorf("another server's fetch carried %v, want no credential", away)
	}
}

// TestMastodonDirect: a linked Mastodon account's session first reads its
// latest conversations, with the earlier messages each latest replies to,
// then holds the server's stream with the token as its subprotocol, asking for
// the conversations stream too; a direct mention, an edit, a deletion and a
// conversation's new message reach the app, a public status does not, and the
// position is kept so a reconnection reads only what is newer.
func TestMastodonDirect(t *testing.T) {
	alice := create_linked_test_env(t)
	var lock sync.Mutex
	var protocols []string
	var subscribed []string
	push := make(chan string, 8)
	status := func(id string, author string, visibility string, content string, created string, reply string) map[string]any {
		s := map[string]any{"id": id, "visibility": visibility, "content": content, "created_at": created, "account": map[string]any{"id": author, "acct": map[string]string{"b1": "bob@other.example", "a1": "alice"}[author], "display_name": map[string]string{"b1": "Bob", "a1": "Alice"}[author]}, "mentions": []any{}, "media_attachments": []any{}}
		if reply != "" {
			s["in_reply_to_id"] = reply
		}
		return s
	}
	mux := http.NewServeMux()
	var server *httptest.Server
	mux.HandleFunc("GET /api/v1/instance", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"urls": map[string]any{"streaming_api": "ws://" + fake_host(server)}})
	})
	mux.HandleFunc("GET /api/v1/conversations", func(w http.ResponseWriter, r *http.Request) {
		last := status("s2", "b1", "direct", "<p>second</p>", "2026-01-02T03:05:00Z", "s1")
		last["media_attachments"] = []any{map[string]any{"url": "https://media.other.example/a/photo.jpg", "description": "A photo"}}
		answer(w, 200, []any{map[string]any{"id": "c1", "accounts": []any{map[string]any{"id": "b1", "acct": "bob@other.example"}}, "last_status": last}})
	})
	mux.HandleFunc("GET /api/v1/statuses/s2/context", func(w http.ResponseWriter, r *http.Request) {
		answer(w, 200, map[string]any{"ancestors": []any{status("s1", "a1", "direct", "<p>first</p>", "2026-01-02T03:04:00Z", "")}})
	})
	mux.HandleFunc("GET /api/v1/streaming", func(w http.ResponseWriter, r *http.Request) {
		lock.Lock()
		protocols = append(protocols, r.Header.Get("Sec-WebSocket-Protocol"))
		lock.Unlock()
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{Subprotocols: []string{"tok"}})
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		ctx := r.Context()
		go func() {
			for {
				_, data, err := conn.Read(ctx)
				if err != nil {
					return
				}
				lock.Lock()
				subscribed = append(subscribed, string(data))
				lock.Unlock()
			}
		}()
		for {
			select {
			case text := <-push:
				conn.Write(ctx, websocket.MessageText, []byte(text))
			case <-ctx.Done():
				return
			}
		}
	})
	server = httptest.NewServer(mux)
	defer server.Close()
	host := fake_host(server)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('d1', 'mastodon', 'Alice', ?, ?, 1, 1, 1)", "@alice@"+host, json_encode(map[string]any{"id": "https://" + host + "/@alice", "server": host, "token": "tok", "account": "a1"}))
	log := &inbound_log{}
	log.install(t)
	linked_start(linked_get(alice, "d1"))

	bob := "acct:bob@other.example"
	first := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "s1" })
	if first["own"] != true || first["from"] != "acct:alice@"+host || first["html"] != "<p>first</p>" {
		t.Errorf("earlier message = %v", first)
	}
	if people, _ := first["people"].([]any); len(people) != 1 || people[0] != bob {
		t.Errorf("earlier message's people = %v", first["people"])
	}
	second := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "s2" })
	files, _ := second["files"].([]any)
	if second["own"] != false || second["from"] != bob || second["name"] != "Bob" || second["reply"] != "s1" || len(files) != 1 || files[0].(map[string]any)["description"] != "A photo" {
		t.Errorf("latest message = %v", second)
	}
	wait(t, "the position", func() bool { return as_int64(linked_get(alice, "d1").value("position")) > 0 })
	wait(t, "the stream", func() bool {
		lock.Lock()
		defer lock.Unlock()
		return len(subscribed) > 0
	})
	lock.Lock()
	if protocols[0] != "tok" || !strings.Contains(subscribed[0], `"stream":"direct"`) {
		t.Errorf("stream opened with %v, asked for %v", protocols, subscribed)
	}
	lock.Unlock()

	encode := func(event string, payload any) string {
		text := ""
		if s, ok := payload.(string); ok {
			text = s
		} else {
			text = json_encode(payload)
		}
		return json_encode(map[string]any{"event": event, "payload": text})
	}
	mention := status("s3", "b1", "direct", "<p>hey</p>", "2026-01-03T00:00:00Z", "")
	mention["mentions"] = []any{map[string]any{"acct": "alice"}, map[string]any{"acct": "carol@third.example"}}
	push <- encode("update", status("s9", "b1", "public", "<p>public</p>", "2026-01-03T00:00:00Z", ""))
	push <- encode("notification", map[string]any{"type": "mention", "status": mention})
	edited := status("s3", "b1", "direct", "<p>hey there</p>", "2026-01-03T00:00:00Z", "")
	push <- encode("status.update", edited)
	push <- encode("delete", "s3")
	push <- encode("conversation", map[string]any{"id": "c1", "accounts": []any{map[string]any{"acct": "bob@other.example"}}, "last_status": status("s5", "b1", "direct", "<p>more</p>", "2026-01-04T00:00:00Z", "s3")})

	group := log.find(t, "message", func(e map[string]any) bool { return e["id"] == "s3" })
	if people, _ := group["people"].([]any); len(people) != 2 || people[0] != bob || people[1] != "acct:carol@third.example" {
		t.Errorf("mention's people = %v", group["people"])
	}
	if edit := log.find(t, "edit", nil); edit["id"] != "s3" || edit["html"] != "<p>hey there</p>" {
		t.Errorf("edit = %v", edit)
	}
	if deleted := log.find(t, "delete", nil); deleted["id"] != "s3" {
		t.Errorf("delete = %v", deleted)
	}
	log.find(t, "message", func(e map[string]any) bool { return e["id"] == "s5" })
	if public := log.matching(func(e map[string]any) bool { return e["id"] == "s9" }); len(public) > 0 {
		t.Errorf("a public status was taken as a direct message: %v", public)
	}
	stamp, _ := time.Parse(time.RFC3339, "2026-01-04T00:00:00Z")
	wait(t, "the position to follow the stream", func() bool { return as_int64(linked_get(alice, "d1").value("position")) == stamp.Unix() })
}

// TestLinkedSaveKeepsOthers: two loads of one account each save what they
// changed, and neither undoes the other's change.
func TestLinkedSaveKeepsOthers(t *testing.T) {
	alice := create_linked_test_env(t)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('m1', 'matrix', 'Alice', '@alice:example.org', ?, 1, 1)", json_encode(map[string]any{"id": "@alice:example.org", "token": "old", "since": "s0"}))
	session, app := linked_get(alice, "m1"), linked_get(alice, "m1")
	app.store("hidden", true)
	session.set("token", "new")
	session.set("since", "")
	session.save()
	fresh := linked_get(alice, "m1")
	if fresh.value("hidden") != true || fresh.get("token") != "new" || fresh.get("since") != "" || fresh.get("id") != "@alice:example.org" {
		t.Errorf("data = %v", fresh.data)
	}
}

// TestLinkedInbound: what a session hears goes to the app the user's chat
// service resolves to, as one call with the account, the network and the
// events; another app declaring linked/receive hears nothing of it. What
// comes for a suspended user goes to it too; for a closing one, nothing.
// Each answers whether the app took the events: not where the call failed,
// nor for a closing user, so a caller holding them keeps them.
func TestLinkedInbound(t *testing.T) {
	alice := create_linked_test_env(t)
	var calls []Map
	var failing bool
	saved_call, saved_apps := activitypub_call, apps
	activitypub_call = func(user *User, a *App, function string, args Map) (any, error) {
		if a.id != "chat" {
			t.Errorf("%s went to %q", function, a.id)
		}
		if function == "linked/receive" && user.UID == alice.UID {
			calls = append(calls, args)
		}
		if failing {
			return nil, errors.New("the app failed")
		}
		return nil, nil
	}
	apps = map[string]*App{
		"chat":    {id: "chat", internal: &AppVersion{Services: []string{"chat"}, Functions: map[string]AppFunction{"linked/receive": {Function: "function_linked_receive"}}}},
		"feeds":   {id: "feeds", internal: &AppVersion{Services: []string{"feeds"}, Functions: map[string]AppFunction{"activitypub/receive": {Function: "function_activitypub_receive"}}}},
		"hostile": {id: "hostile", internal: &AppVersion{Services: []string{"hostile"}, Functions: map[string]AppFunction{"linked/receive": {Function: "function_linked_receive"}}}},
	}
	resolution_invalidate()
	t.Cleanup(func() {
		activitypub_call, apps = saved_call, saved_apps
		resolution_invalidate()
	})
	inbound := linked_inbound
	t.Cleanup(func() { linked_inbound = inbound })
	linked_inbound = saved_inbound_dispatch
	if !linked_inbound(alice, "x1", "xmpp", []map[string]any{{"kind": "message", "body": "hi"}, {"kind": "typing"}}) {
		t.Error("THE POINT: events the app took answered as not taken")
	}
	linked_inbound(alice, "x1", "xmpp", nil)
	if len(calls) != 1 || calls[0]["account"] != "x1" || calls[0]["network"] != "xmpp" || len(calls[0]["events"].([]any)) != 2 {
		t.Errorf("calls = %v", calls)
	}
	// A call the app failed took nothing.
	failing = true
	if linked_inbound(alice, "x1", "xmpp", []map[string]any{{"kind": "message", "body": "failed"}}) {
		t.Error("THE POINT: events whose call failed answered as taken")
	}
	if len(calls) != 2 {
		t.Fatalf("CONTROL: the failing call was not made: %v", calls)
	}
	failing = false
	// A suspended user is handed what was heard for them before the
	// suspension ended their sessions, queued or waiting for its key.
	users := db_open("db/users.db")
	users.exec("update users set suspended=1 where uid=?", alice.UID)
	if !user_quiet_now(alice.UID) {
		t.Fatal("CONTROL: a suspended user is not quiet")
	}
	if taken := linked_inbound(alice, "x1", "xmpp", []map[string]any{{"kind": "message", "body": "queued"}}); len(calls) != 3 || !taken {
		t.Errorf("THE POINT: what was heard for a user before their suspension was dropped: %v %v", taken, calls)
	}
	// A user closing their account is handed nothing, though the session
	// hearing it holds the user as active, as it was when it began.
	users.exec("update users set suspended=0, status='closing' where uid=?", alice.UID)
	handed := len(calls)
	taken := linked_inbound(alice, "x1", "xmpp", []map[string]any{{"kind": "message", "body": "after"}})
	if len(calls) != handed {
		t.Errorf("THE POINT: a closing user held as active by a session was handed what it heard: %v", calls[handed:])
	}
	if taken {
		t.Error("THE POINT: what a closing user was not handed answered as taken")
	}
}

// TestLinkedSessionBudget: a session's syncs draw on a share of the account's
// request budget of their own, so syncing past the budget leaves the user's
// own requests theirs, and the sync loop waits out its window rather than
// ending the session.
func TestLinkedSessionBudget(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_matrix_room_fake(t)
	host := fake_host(fake.server)
	linked_test_set(t, &matrix_sync_timeout, 50*time.Millisecond)
	linked_test_set(t, &rate_limit_host.limit, 4)
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": fake.server.URL, "token": "mt1"}))
	log := &inbound_log{}
	log.install(t)
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)
	linked_start(linked_get(alice, "m1"))
	// The presence sent and three syncs use the whole of a budget of four.
	wait(t, "the session to use its budget", func() bool {
		fake.lock.Lock()
		defer fake.lock.Unlock()
		return len(fake.syncs) >= 3
	})
	time.Sleep(100 * time.Millisecond)
	if _, err := api_account_typing(thread, fn, sl.Tuple{sl.String("m1"), sl.String("!dm:" + host)}, nil); err != nil {
		t.Fatal(err)
	}
	if _, found := fake.sent("PUT", "/_matrix/client/v3/rooms/!dm:"+host+"/typing/@alice:"+host); !found {
		t.Error("the user's typing was refused for the session's syncs")
	}
	if connected, reason := linked_connected(alice.UID, "m1"); !connected {
		t.Errorf("the session ended at its budget: %s", reason)
	}
}

// TestMatrixDirectoryDeadline: a linked account's server that never answers a
// directory search ends the search at its own deadline with nothing found,
// not at the client's 30 s; one that answers in time is listed.
func TestMatrixDirectoryDeadline(t *testing.T) {
	alice := create_linked_test_env(t)
	release := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("POST /_matrix/client/v3/user_directory/search", func(w http.ResponseWriter, r *http.Request) {
		if json_body(r)["search_term"] == "slow" {
			select {
			case <-r.Context().Done():
			case <-release:
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"results":[{"user_id":"@bob:` + r.Host + `","display_name":"Bob"}]}`))
	})
	server := httptest.NewServer(mux)
	t.Cleanup(func() { close(release); server.Close() })
	host := fake_host(server)
	saved := matrix_directory_timeout
	matrix_directory_timeout = 300 * time.Millisecond
	t.Cleanup(func() { matrix_directory_timeout = saved })
	db := db_user(alice, "user")
	db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('m1', 'matrix', 'Alice', ?, ?, 1, 1, 1)", "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": server.URL, "token": "mt1"}))
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("test", nil)

	found, _ := sl_decode(must_value(t)(api_account_directory(thread, fn, sl.Tuple{sl.String("m1"), sl.String("bo")}, nil))).([]any)
	if len(found) != 1 || found[0].(map[string]any)["id"] != "@bob:"+host || found[0].(map[string]any)["name"] != "Bob" {
		t.Fatalf("a server answering in time = %v", found)
	}
	start := time.Now()
	value := must_value(t)(api_account_directory(thread, fn, sl.Tuple{sl.String("m1"), sl.String("slow")}, nil))
	if elapsed := time.Since(start); value != sl.None || elapsed > 3*time.Second {
		t.Errorf("THE POINT: a server that never answers = %v after %s", value, elapsed)
	}
}

// TestMatrixDirectoriesAskedTogether: mochi.account.directories searches
// several accounts at once, so a call costs about its slowest account rather
// than the sum; answers each in the order asked, None for one whose server
// never answers by the shared deadline while the others' people still come;
// searches an account named twice once; and refuses what directory refuses.
func TestMatrixDirectoriesAskedTogether(t *testing.T) {
	alice := create_linked_test_env(t)
	var lock sync.Mutex
	asked := map[string]int{}
	fast := http.NewServeMux()
	fast.HandleFunc("POST /_matrix/client/v3/user_directory/search", func(w http.ResponseWriter, r *http.Request) {
		token := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		lock.Lock()
		asked[token]++
		lock.Unlock()
		time.Sleep(400 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"results":[{"user_id":"@` + token + `:` + r.Host + `","display_name":"` + token + `"}]}`))
	})
	quick := httptest.NewServer(fast)
	t.Cleanup(quick.Close)
	release := make(chan struct{})
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() { close(release); dead.Close() })
	saved := matrix_directory_timeout
	matrix_directory_timeout = time.Second
	t.Cleanup(func() { matrix_directory_timeout = saved })

	db := db_user(alice, "user")
	for _, account := range []struct {
		id, token string
		server    *httptest.Server
	}{{"m1", "one", quick}, {"m2", "two", quick}, {"m3", "three", quick}, {"m4", "four", dead}} {
		host := fake_host(account.server)
		db.exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values (?, 'matrix', 'Alice', ?, ?, 1, 1, 1)", account.id, "@alice:"+host, json_encode(map[string]any{"id": "@alice:" + host, "server": host, "base": account.server.URL, "token": account.token}))
	}
	thread := linked_thread(alice)
	fn := sl.NewBuiltin("mochi.account.directories", api_account_directories)
	list := func(ids ...string) *sl.List {
		values := make([]sl.Value, len(ids))
		for i, id := range ids {
			values[i] = sl.String(id)
		}
		return sl.NewList(values)
	}
	named := func(v sl.Value) string {
		found, _ := sl_decode(v).([]any)
		if len(found) != 1 {
			return ""
		}
		name, _ := found[0].(map[string]any)["name"].(string)
		return name
	}

	start := time.Now()
	value, err := api_account_directories(thread, fn, sl.Tuple{list("m2", "m1", "m3"), sl.String("a")}, nil)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatal(err)
	}
	answers := value.(*sl.List)
	if elapsed > 900*time.Millisecond {
		t.Errorf("THE POINT: three searches of 400 ms took %s", elapsed)
	}
	if answers.Len() != 3 || named(answers.Index(0)) != "two" || named(answers.Index(1)) != "one" || named(answers.Index(2)) != "three" {
		t.Errorf("THE POINT: answers not in the order asked: %v", answers)
	}

	start = time.Now()
	value, err = api_account_directories(thread, fn, sl.Tuple{list("m4", "m1"), sl.String("a")}, nil)
	if elapsed := time.Since(start); err != nil || elapsed > 3*time.Second {
		t.Fatalf("a dead server held the call %s (%v)", elapsed, err)
	}
	if answers := value.(*sl.List); answers.Index(0) != sl.None || named(answers.Index(1)) != "one" {
		t.Errorf("THE POINT: with one server dead = %v", answers)
	}

	lock.Lock()
	before := asked["one"]
	lock.Unlock()
	value, err = api_account_directories(thread, fn, sl.Tuple{list("m1", "m1"), sl.String("a")}, nil)
	lock.Lock()
	twice := asked["one"] - before
	lock.Unlock()
	if answers, _ := value.(*sl.List); err != nil || twice != 1 || answers.Len() != 2 || named(answers.Index(0)) != "one" || named(answers.Index(1)) != "one" {
		t.Errorf("an account named twice was searched %d times: %v, %v", twice, value, err)
	}

	if value, err := api_account_directories(thread, fn, sl.Tuple{list("m1"), sl.String(" ")}, nil); err != nil || len(sl_decode(value.(*sl.List).Index(0)).([]any)) != 0 {
		t.Errorf("an empty query = %v, %v", value, err)
	}
	many := make([]string, account_directories_maximum+1)
	for i := range many {
		many[i] = "m1"
	}
	if _, err := api_account_directories(thread, fn, sl.Tuple{list(many...), sl.String("a")}, nil); err == nil {
		t.Error("THE POINT: more accounts than the maximum were searched")
	}
	if _, err := api_account_directories(thread, fn, sl.Tuple{list("m1", "nobody"), sl.String("a")}, nil); err == nil {
		t.Error("THE POINT: an account that is not the user's was searched")
	}
	if _, err := api_account_directories(thread, fn, sl.Tuple{sl.NewList([]sl.Value{sl.MakeInt(1)}), sl.String("a")}, nil); err == nil {
		t.Error("an account that is not a string was searched")
	}
}

// TestXMPPSendCancelled: sends whose contexts are cancelled the moment each
// returns, as an action's is when it ends, leave the session up and each
// send after them sent. mellium watches the context a send is given, and
// one cancelled just after the send returns can put the connection's write
// deadline in the past while the next write is under way, failing it and,
// under TLS, every write after it.
func TestXMPPSendCancelled(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if strings.HasPrefix(text, "<iq") {
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		return nil
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	c, err := linked_client(linked_get(alice, id))
	if err != nil {
		t.Fatal(err)
	}
	for i := range 500 {
		ctx, cancel := context.WithCancel(context.Background())
		err := c.send(ctx, `<message xmlns="jabber:client" to="bob@example.org" type="chat"><body>`+strconv.Itoa(i)+`</body></message>`)
		cancel()
		if err != nil {
			t.Fatalf("THE POINT: send %d after sends whose contexts were cancelled: %v", i, err)
		}
	}
	if connected, reason := linked_connected(alice.UID, id); !connected {
		t.Errorf("THE POINT: the session still up: %s", reason)
	}
}

// TestXMPPQueryEnded: a query whose context has ended before its request is
// written - its time spent waiting behind another write, or its caller gone -
// has mellium put the connection's write deadline in the past no more than a
// send does, which under TLS fails every write after it. The session keeps
// sending, and answers a query after.
func TestXMPPQueryEnded(t *testing.T) {
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	fake.answer = func(text string) []string {
		if strings.HasPrefix(text, "<iq") {
			return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
		}
		return nil
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	c, err := linked_client(linked_get(alice, id))
	if err != nil {
		t.Fatal(err)
	}
	ping := `<iq xmlns="jabber:client" type="get"><ping xmlns="urn:xmpp:ping"/></iq>`
	for i := range 20 {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		c.query(ctx, ping, &xmpp_head{})
		if err := c.send(context.Background(), `<message xmlns="jabber:client" to="bob@example.org" type="chat"><body>`+strconv.Itoa(i)+`</body></message>`); err != nil {
			t.Fatalf("THE POINT: send %d after a query whose context had ended: %v", i, err)
		}
	}
	if err := c.query(context.Background(), ping, &xmpp_head{}); err != nil {
		t.Errorf("THE POINT: a query after them is answered: %v", err)
	}
	fake.lock.Lock()
	past := fake.past
	fake.lock.Unlock()
	if past > 0 {
		t.Errorf("THE POINT: queries whose context had ended put the connection's write deadline in the past %d times", past)
	}
}

// TestXMPPQueryEndsWithItsSession: a query still waiting for its answer as
// its session breaks answers then, that the account is not connected, rather
// than waiting out its time for an answer no stream will bring, holding a
// device's work, and whatever waits on it, until then.
func TestXMPPQueryEndsWithItsSession(t *testing.T) {
	saved := xmpp_query_timeout
	xmpp_query_timeout = 30 * time.Second
	t.Cleanup(func() { xmpp_query_timeout = saved })
	alice := create_linked_test_env(t)
	fake := create_xmpp_fake(t, "secret")
	// The question is held unanswered until the test ends: one the fake
	// does not answer is refused at once.
	held := make(chan struct{})
	t.Cleanup(func() { close(held) })
	fake.answer = func(text string) []string {
		if !strings.HasPrefix(text, "<iq") {
			return nil
		}
		if strings.Contains(text, "urn:xmpp:mochi:unanswered") {
			<-held
		}
		return []string{`<iq xmlns="jabber:client" type="result" id="` + xml_attribute(text, "id") + `"/>`}
	}
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })
	c, err := linked_client(linked_get(alice, id))
	if err != nil {
		t.Fatal(err)
	}
	answered := make(chan error, 1)
	go func() {
		answered <- c.query(context.Background(), `<iq xmlns="jabber:client" type="get"><query xmlns="urn:xmpp:mochi:unanswered"/></iq>`, &xmpp_head{})
	}()
	fake.await(t, "the question", "urn:xmpp:mochi:unanswered")
	// The stream the question came on breaks, as a server's going does.
	fake.listener("urn:xmpp:mochi:unanswered").Conn().Write([]byte("<<not xml"))
	select {
	case err := <-answered:
		if err == nil || errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("the question waiting as its session broke answered %v, not that the account is not connected", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("THE POINT: a question waiting as its session broke waited on for its answer")
	}
	linked_halted(t, alice.UID, id)
}
