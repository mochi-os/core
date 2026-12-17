// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"slices"
	"strings"
	"testing"

	sl "go.starlark.net/starlark"
	"mellium.im/xmpp/jid"
)

// styling_object is a message to a conversation as chat sends it, perhaps
// marked as having no styling.
func styling_object(conversation string, text string, unstyled bool) *sl.Dict {
	d := xmpp_object("conversation", conversation, "content", text)
	if unstyled {
		d.SetKey(sl.String("unstyled"), sl.True)
	}
	return d
}

// TestXMPPStylingRead: Mochi says it knows message styling (XEP-0393), and a
// message or a correction whose sender says it has none is handed on so; one
// that does not say is not.
func TestXMPPStylingRead(t *testing.T) {
	if !slices.Contains(xmpp_features, "urn:xmpp:styling:0") {
		t.Errorf("THE POINT: message styling among the features: %v", xmpp_features)
	}
	for kind, extra := range map[string]string{"message": "", "edit": `<replace xmlns="urn:xmpp:message-correct:0" id="m0"/>`} {
		for _, unstyled := range []bool{true, false} {
			mark := ""
			if unstyled {
				mark = `<unstyled xmlns="urn:xmpp:styling:0"/>`
			}
			m := omemo_test_message(t, `<message from="bob@example.org/phone" type="chat" id="s1"><body>*x*</body>`+extra+mark+`</message>`)
			events := xmpp_events(m, nil, jid.MustParse("bob@example.org/phone"), "xmpp:bob@example.org", "xmpp:bob@example.org", "", "", false)
			if len(events) != 1 || events[0]["kind"] != kind || events[0]["body"] != "*x*" {
				t.Fatalf("the %s: %v", kind, events)
			}
			if marked := events[0]["unstyled"] == true; marked != unstyled {
				t.Errorf("THE POINT: %s handed on as unstyled %v, sent as %v", kind, marked, unstyled)
			}
		}
	}
}

// TestXMPPStylingHosted: a message and a correction chat sends from a hosted
// account as having no styling say so, in the clear and encrypted, and one
// with styling does not. OMEMO 2's envelope carries the word, and the copy
// beside it, which any server on the way can add, is not taken.
func TestXMPPStylingHosted(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.both()
	b := env.bob_online(t)
	create := func(key string, text string, unstyled bool) map[string]any {
		return sl_decode(xmpp_call(t, env.alice, api_account_object_create, sl.Tuple{sl.String("x1"), styling_object("xmpp:bob@example.com", text, unstyled)}, sl.Tuple{sl.String("key"), sl.String(key)})).(map[string]any)
	}
	update := func(text string) {
		xmpp_call(t, env.alice, api_account_object_update, sl.Tuple{sl.String("x1"), sl.String("chat|s1"), styling_object("xmpp:bob@example.com", text, true)})
	}
	heard := func(kind string, body string) map[string]any {
		return env.log.find(t, kind, func(e map[string]any) bool { return e["account"] == "x2" && e["body"] == body })
	}

	create("chat|s1", "*typed*", true)
	if stanza := b.expect(t, "the typed message", ">*typed*</body>"); !strings.Contains(stanza, `<unstyled xmlns="urn:xmpp:styling:0"`) {
		t.Errorf("THE POINT: a message with no styling says so: %s", stanza)
	}
	create("chat|s2", "*bold*", false)
	if stanza := b.expect(t, "the styled message", ">*bold*</body>"); strings.Contains(stanza, "urn:xmpp:styling:0") {
		t.Errorf("THE POINT: a message with styling marked as having none: %s", stanza)
	}
	update("*retyped*")
	if stanza := b.expect(t, "the correction", ">*retyped*</body>"); !strings.Contains(stanza, `<unstyled xmlns="urn:xmpp:styling:0"`) {
		t.Errorf("THE POINT: a correction with no styling says so: %s", stanza)
	}

	alice := omemo_published(t, env.alice, "x1")
	omemo_published(t, env.bob, "x2")
	create("chat|s3", "*sealed*", true)
	if e := heard("message", "*sealed*"); e["encrypted"] != true || e["unstyled"] != true {
		t.Errorf("THE POINT: an encrypted message with no styling read so: %v", e)
	}
	update("*resealed*")
	if e := heard("edit", "*resealed*"); e["encrypted"] != true || e["unstyled"] != true {
		t.Errorf("THE POINT: an encrypted correction with no styling read so: %v", e)
	}

	sealed, err := alice.seal(context.Background(), []jid.JID{jid.MustParse("bob@example.com")}, "", omemo_outgoing{body: "*bold*"})
	if err != nil {
		t.Fatal(err)
	}
	m := omemo_test_message(t, `<message from="alice@example.com/phone" to="bob@example.com" type="chat" id="s4"><body>fallback</body>`+sealed+`<unstyled xmlns="urn:xmpp:styling:0"/></message>`)
	omemo_read(env.bob, "x2", m, jid.MustParse("alice@example.com"), "", "")
	if m.opened == nil || *m.opened != "*bold*" {
		t.Fatalf("the encrypted message read: %+v", m)
	}
	if m.Unstyled != nil {
		t.Errorf("THE POINT: the word outside the envelope taken")
	}
}

// TestXMPPStylingLinked: a message and a correction chat sends through a
// linked account as having no styling say so.
func TestXMPPStylingLinked(t *testing.T) {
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
	account := decoded(t)(api_account_link(linked_thread(alice), sl.NewBuiltin("test", nil), sl.Tuple{sl.String("xmpp")}, linked_kwargs("address", "alice@example.org", "password", "secret")))
	id := account["id"].(string)
	wait(t, "the connection", func() bool { connected, _ := linked_connected(alice.UID, id); return connected })

	xmpp_call(t, alice, api_account_object_create, sl.Tuple{sl.String(id), styling_object("xmpp:bob@example.org", "*typed*", true)}, sl.Tuple{sl.String("key"), sl.String("k1")})
	if stanza := fake.await(t, "the message", "*typed*"); !strings.Contains(stanza, "urn:xmpp:styling:0") {
		t.Errorf("THE POINT: a message with no styling says so: %s", stanza)
	}
	xmpp_call(t, alice, api_account_object_update, sl.Tuple{sl.String(id), sl.String("k1"), styling_object("xmpp:bob@example.org", "*retyped*", true)})
	if stanza := fake.await(t, "the correction", "*retyped*", `id="k1"`); !strings.Contains(stanza, "urn:xmpp:styling:0") {
		t.Errorf("THE POINT: a correction with no styling says so: %s", stanza)
	}
}

// TestXMPPStylingRelayed: a Mochi member's message and correction in a
// relayed room say so where they have no styling, and a styled one does not.
func TestXMPPStylingRelayed(t *testing.T) {
	env := create_xmpp_server_env(t)
	permission_grant(env.alice, create_external_app("app1").id, "bridge/write")
	made, err := relay_create(env.alice, "chat-1", "Friends", []string{"bob@example.com"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	room := made["room"].(string)
	entity := sl.String(env.alice.Identity.ID)
	sent := sl_decode(xmpp_call(t, env.alice, api_bridge_send, sl.Tuple{sl.String(room), entity, styling_object("", "*typed*", true)})).(map[string]any)
	xmpp_call(t, env.alice, api_bridge_send, sl.Tuple{sl.String(room), entity, styling_object("", "*bold*", false)})
	xmpp_call(t, env.alice, api_bridge_update, sl.Tuple{sl.String(room), entity, sl.String(sent["id"].(string)), styling_object("", "*retyped*", true)})
	rows, err := networks_database().rows("select * from chatlog where room=?", strings.TrimPrefix(room, "xmpp:"))
	if err != nil || len(rows) != 3 {
		t.Fatalf("the room's messages: %v %v", rows, err)
	}
	for _, row := range rows {
		text := json_encode(row)
		if marked, want := strings.Contains(text, "urn:xmpp:styling:0"), !strings.Contains(text, "*bold*"); marked != want {
			t.Errorf("THE POINT: marked as having no styling %v, want %v: %s", marked, want, text)
		}
	}
}

// TestXMPPStylingArchive: the archive gives a message sent as having no
// styling as that, encrypted as well, and its files and any other message
// without the word.
func TestXMPPStylingArchive(t *testing.T) {
	a := &xmpp_account{id: "x1", address: jid.MustParse("alice@example.com")}
	entry := func(unstyled bool, payload string) []xmpp_entry {
		return xmpp_archive_items(a, map[string]any{"archive": "A1", "id": "m1", "person": "xmpp:bob@example.com", "own": true, "body": "*typed*", "unstyled": unstyled, "payload": payload, "created": int64(1700000000), "files": []any{
			map[string]any{"id": "f1", "url": "https://example.com/xmpp/upload/1/a.png"},
		}})
	}
	items := entry(true, "")
	if len(items) != 2 || !strings.Contains(items[0].text, "*typed*") || strings.Count(items[0].text, "urn:xmpp:styling:0") != 1 {
		t.Fatalf("THE POINT: a message with no styling given so: %v", items)
	}
	if strings.Contains(items[1].text, "urn:xmpp:styling:0") {
		t.Errorf("a file given as having no styling: %s", items[1].text)
	}
	if items := entry(false, ""); strings.Contains(items[0].text, "urn:xmpp:styling:0") {
		t.Errorf("THE POINT: a styled message given as having none: %s", items[0].text)
	}
	if items := entry(true, `<encrypted xmlns="eu.siacs.conversations.axolotl"><payload>UEFZ</payload></encrypted>`); len(items) != 1 || !strings.Contains(items[0].text, "UEFZ") || !strings.Contains(items[0].text, "urn:xmpp:styling:0") {
		t.Errorf("THE POINT: an encrypted message with no styling given so: %v", items)
	}
}
