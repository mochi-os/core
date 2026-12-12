// Copyright © 2026 Mochisoft OÜ
// SPDX-License-Identifier: AGPL-3.0-only
// This file is part of Mochi, licensed under the GNU AGPL v3 with the
// Mochi Application Interface Exception - see license.txt and license-exception.md.

package main

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	sl "go.starlark.net/starlark"
)

// An xmpp_remote is another XMPP server, for a domain of its own: it takes
// the links this server opens to it, checking this server's dialback key by
// asking it back, and opens its own to send, answering this server's checks
// of its key. It records the stanzas it was sent, and answers a ping over a
// link of its own back when answers is set.
type xmpp_remote struct {
	env      *xmpp_env
	domain   string
	secret   string
	lock     sync.Mutex
	received []string
	answers  bool
}

func (env *xmpp_env) remote(t *testing.T, domain string) *xmpp_remote {
	t.Helper()
	f := &xmpp_remote{env: env, domain: domain, secret: random_alphanumeric(20)}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	env.lock.Lock()
	env.addresses[domain] = listener.Addr().String()
	env.lock.Unlock()
	t.Cleanup(func() { listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go f.serve(conn)
		}
	}()
	return f
}

// key is the dialback key the remote gives a receiving domain on a stream.
func (f *xmpp_remote) key(receiving string, id string) string {
	m := hmac.New(sha256.New, []byte(f.secret))
	m.Write([]byte(receiving + " " + f.domain + " " + id))
	return hex.EncodeToString(m.Sum(nil))
}

// secured opens a stream to this server's server port, secured by TLS with
// the certificate checked, and answers it with the stream's id.
func (f *xmpp_remote) secured(to string) (*xmpp_conn, error) {
	conn, err := net.Dial("tcp", f.env.server)
	if err != nil {
		return nil, err
	}
	conn.SetDeadline(time.Now().Add(10 * time.Second))
	x := xmpp_conn_new(conn, 1<<20)
	x.open(xmpp_ns_server, f.domain, to, "")
	if _, err := x.header(); err != nil {
		return nil, err
	}
	x.next()
	x.write(`<starttls xmlns="` + xmpp_ns_tls + `"/>`)
	if _, err := x.next(); err != nil {
		return nil, err
	}
	secured := tls.Client(conn, &tls.Config{ServerName: to, RootCAs: f.env.roots})
	if err := secured.Handshake(); err != nil {
		return nil, err
	}
	x = xmpp_conn_new(secured, 1<<20)
	x.open(xmpp_ns_server, f.domain, to, "")
	attrs, err := x.header()
	if err != nil {
		return nil, err
	}
	x.id = attrs["id"]
	x.next()
	return x, nil
}

// serve takes a link this server opens to the remote.
func (f *xmpp_remote) serve(conn net.Conn) {
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(20 * time.Second))
	x := xmpp_conn_new(conn, 1<<20)
	attrs, err := x.header()
	if err != nil {
		return
	}
	x.open(xmpp_ns_server, f.domain, attrs["from"], "first-"+uid())
	x.write(`<stream:features><starttls xmlns="` + xmpp_ns_tls + `"><required/></starttls></stream:features>`)
	if s, err := x.next(); err != nil || s.name != "starttls" {
		return
	}
	x.write(`<proceed xmlns="` + xmpp_ns_tls + `"/>`)
	if err := x.secure(f.domain); err != nil {
		return
	}
	if attrs, err = x.header(); err != nil {
		return
	}
	x.id = "second-" + uid()
	x.open(xmpp_ns_server, f.domain, attrs["from"], x.id)
	x.write(`<stream:features><dialback xmlns="` + xmpp_ns_dialback_feature + `"/></stream:features>`)
	for {
		s, err := x.next()
		if err != nil {
			return
		}
		switch {
		case s.space == xmpp_ns_dialback && s.name == "result":
			answer := "invalid"
			if f.ask(s.get("from"), x.id, strings.TrimSpace(s.inner)) {
				answer = "valid"
			}
			x.write(`<db:result from="` + f.domain + `" to="` + s.get("from") + `" type="` + answer + `"/>`)
		case s.space == xmpp_ns_dialback && s.name == "verify":
			answer := "invalid"
			if strings.TrimSpace(s.inner) == f.key(s.get("from"), s.get("id")) {
				answer = "valid"
			}
			x.write(`<db:verify from="` + f.domain + `" to="` + s.get("from") + `" id="` + s.get("id") + `" type="` + answer + `"/>`)
		default:
			f.lock.Lock()
			f.received = append(f.received, s.text(s.space))
			answers := f.answers
			f.lock.Unlock()
			if answers && s.name == "iq" && s.get("type") == "get" && strings.Contains(s.inner, xmpp_ns_ping) {
				// The answer goes on the remote's own link, whose key this
				// server checks over the link this ping came on, so it waits
				// on nothing this loop reads.
				go f.pong(s)
			}
		}
	}
}

// pong answers a ping over a link of the remote's own to the domain it came
// from, as a server answers one.
func (f *xmpp_remote) pong(s *xmpp_stanza) {
	to := s.get("from")
	x, err := f.secured(to)
	if err != nil {
		return
	}
	defer x.conn.Close()
	x.write(`<db:result from="` + f.domain + `" to="` + to + `">` + f.key(to, x.id) + `</db:result>`)
	if answer, err := x.next(); err != nil || answer.get("type") != "valid" {
		return
	}
	x.write(`<iq xmlns="jabber:server" type="result" id="` + s.get("id") + `" from="` + f.domain + `" to="` + to + `"/>`)
	time.Sleep(200 * time.Millisecond)
}

// answering sets whether the remote answers pings.
func (f *xmpp_remote) answering(answers bool) {
	f.lock.Lock()
	f.answers = answers
	f.lock.Unlock()
}

// ask checks the key this server gave on a stream by asking it.
func (f *xmpp_remote) ask(origin string, id string, key string) bool {
	x, err := f.secured(origin)
	if err != nil {
		return false
	}
	defer x.conn.Close()
	x.write(`<db:verify from="` + f.domain + `" to="` + origin + `" id="` + id + `">` + key + `</db:verify>`)
	s, err := x.next()
	return err == nil && s.name == "verify" && s.get("type") == "valid"
}

// link opens the remote's own link to this server with a key, right or
// wrong, and answers the stream and what this server said of the key.
func (f *xmpp_remote) link(t *testing.T, wrong bool) (*xmpp_conn, string) {
	t.Helper()
	return f.link_to(t, "example.com", wrong)
}

// link_to opens the remote's own link to one of this server's domains,
// answering the key's check, or why the stream was refused.
func (f *xmpp_remote) link_to(t *testing.T, to string, wrong bool) (*xmpp_conn, string) {
	t.Helper()
	x, err := f.secured(to)
	if err != nil {
		return nil, "the stream refused: " + err.Error()
	}
	t.Cleanup(func() { x.conn.Close() })
	key := f.key(to, x.id)
	if wrong {
		key = f.key(to, "another")
	}
	x.write(`<db:result from="` + f.domain + `" to="` + to + `">` + key + `</db:result>`)
	s, err := x.next()
	if err != nil {
		t.Fatalf("no answer to the key: %v", err)
	}
	return x, s.get("type")
}

// heard answers the stanzas the remote received that contain every part.
func (f *xmpp_remote) heard(parts ...string) []string {
	f.lock.Lock()
	defer f.lock.Unlock()
	var out []string
	for _, text := range f.received {
		all := true
		for _, part := range parts {
			all = all && strings.Contains(text, part)
		}
		if all {
			out = append(out, text)
		}
	}
	return out
}

// TestXMPPServerLinks: a message to another server goes over a link this
// server authenticates by dialback, the other server checking the key with
// it; that server's own link is taken once its key checks out with it, and
// the stanzas on it reach the account; a wrong key is refused, as is a stanza
// from a domain the link was not authenticated for; a domain the owner blocks
// is not sent to, and a server that cannot be reached answers the sender
// with an error.
func TestXMPPServerLinks(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	remote := env.remote(t, "remote.test")
	a, err := env.connect(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "")
	if err != nil {
		t.Fatal(err)
	}
	a.online(t)

	a.send(t, `<message xmlns="jabber:client" to="carol@remote.test" type="chat" id="o1"><body>Over the link</body></message>`)
	wait(t, "THE POINT: the message at the other server", func() bool { return len(remote.heard("Over the link")) == 1 })
	if got := remote.heard("Over the link")[0]; !strings.Contains(got, `xmlns="jabber:server"`) || !strings.Contains(got, `from="`+a.full.String()+`"`) {
		t.Errorf("message = %s", got)
	}

	fake.allow(env.alice, "carol@remote.test")
	x, answer := remote.link(t, false)
	if answer != "valid" {
		t.Fatalf("THE POINT: the remote's own link was refused: %s", answer)
	}
	x.write(`<message xmlns="jabber:server" from="carol@remote.test/phone" to="alice@example.com" type="chat" id="i1"><body>Back again</body></message>`)
	a.expect(t, "THE POINT: the remote's message at alice's client", "Back again", `from="carol@remote.test/phone"`)
	env.log.find(t, "message", func(e map[string]any) bool {
		return e["account"] == "x1" && e["conversation"] == "xmpp:carol@remote.test" && e["body"] == "Back again"
	})
	x.write(`<presence xmlns="jabber:server" from="carol@remote.test/phone" to="alice@example.com"><show>dnd</show><status>Unasked</status></presence>`)
	a.silent(t, "THE POINT: presence from someone alice does not see reached her", "Unasked")
	env.log.lock.Lock()
	for _, e := range env.log.events {
		if e["kind"] == "presence" && e["from"] == "xmpp:carol@remote.test" {
			t.Errorf("THE POINT: presence from someone alice does not see reached chat: %v", e)
		}
	}
	env.log.lock.Unlock()
	x.write(`<message xmlns="jabber:server" from="mallory@other.test" to="alice@example.com" type="chat"><body>Forged</body></message>`)
	if s, err := x.next(); err != nil || s.name != "error" || !strings.Contains(s.inner, "not-authorized") {
		t.Errorf("THE POINT: a stanza from a domain the link is not for did not end it: %v %v", s, err)
	}
	a.silent(t, "THE POINT: a stanza from another domain was taken", "Forged")

	// Alice's presence goes over the link only to a contact who sees it.
	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(alice, &xmpp_item{address: "carol@remote.test", subscription: "to", listed: true})
	a.send(t, `<presence xmlns="jabber:client"><status>Not for carol</status></presence>`)
	time.Sleep(500 * time.Millisecond)
	if heard := remote.heard("Not for carol"); len(heard) != 0 {
		t.Errorf("THE POINT: alice's presence went to carol, who does not see it: %v", heard)
	}
	xmpp_roster_save(alice, &xmpp_item{address: "carol@remote.test", subscription: "both", listed: true})
	a.send(t, `<presence xmlns="jabber:client"><status>For carol</status></presence>`)
	wait(t, "alice's presence at carol, who sees it now", func() bool { return len(remote.heard("For carol")) == 1 })

	if _, answer := remote.link(t, true); answer != "invalid" {
		t.Errorf("THE POINT: a wrong key was taken: %s", answer)
	}
	if remote.ask("example.com", "some-stream", strings.Repeat("0", 64)) {
		t.Error("THE POINT: this server vouched for a key it did not make")
	}

	block_add(db_open("db/networks.db"), "remote.test")
	a.send(t, `<message xmlns="jabber:client" to="carol@remote.test" type="chat" id="o2"><body>Blocked domain</body></message>`)
	a.expect(t, "THE POINT: the owner's block refused", `id="o2"`, `type="error"`, "service-unavailable")
	block_remove(db_open("db/networks.db"), "remote.test")

	a.send(t, `<message xmlns="jabber:client" to="dave@nowhere.test" type="chat" id="o3"><body>Nowhere</body></message>`)
	a.expect(t, "THE POINT: an unreachable server answered", `id="o3"`, `type="error"`, "remote-server-not-found")
	a.send(t, `<message xmlns="jabber:client" to="dave@nowhere.test" type="chat" id="o4"><body>Nowhere again</body></message>`)
	a.expect(t, "the backoff answers at once", `id="o4"`, "remote-server-timeout")
}

// TestXMPPNotices: a notification goes to a linked XMPP account from
// notices@ on the server's domain, by name; what a linked session hears from
// the notices address is not handed to the apps; and no one can take the
// notices name as a handle.
func TestXMPPNotices(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	remote := env.remote(t, "remote.test")
	db_open("db/queue.db").exec("create table if not exists pushes (id text primary key, user text not null, account text not null, app text not null default '', category text not null default '', object text not null default '', title text not null default '', body text not null default '', link text not null default '', event text not null default '', attempts integer not null default 0, next_retry integer not null, created integer not null)")
	db_user(env.alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified, enabled) values ('l2', 'xmpp', '', 'carol@remote.test', '{}', 1, 1, 1)")
	thread := linked_thread(env.alice)
	app, _ := thread.Local("app").(*App)
	permission_grant(env.alice, app.id, "accounts/notify")
	kwargs := linked_kwargs("app", "chat", "category", "message", "object", "c1", "title", "New message", "body", "Hello", "link", "/chat/c1", "account", "l2")
	answer := decoded(t)(api_account_notify(thread, sl.NewBuiltin("test", nil), nil, kwargs))
	if answer["sent"] != int64(1) {
		t.Fatalf("notify = %v", answer)
	}
	wait(t, "THE POINT: the notice at the linked account", func() bool { return len(remote.heard("New message")) == 1 })
	got := remote.heard("New message")[0]
	if !strings.Contains(got, `from="notices@example.com"`) || !strings.Contains(got, `to="carol@remote.test"`) || !strings.Contains(got, "Mochi</nick>") || !strings.Contains(got, "https://example.com/chat/c1") {
		t.Errorf("notice = %s", got)
	}

	for event, want := range map[string]bool{"xmpp:notices@example.com": true, "xmpp:notices@example.com/mochi": true, "xmpp:carol@remote.test": false, "xmpp:notices@remote.test": false} {
		if notices_heard(env.alice, map[string]any{"kind": "message", "from": event}) != want {
			t.Errorf("THE POINT: notices_heard(%s) != %v", event, want)
		}
	}
	// In the notices room of one of the user's accounts, which their own
	// networks.db keeps; another user's is no notices of theirs.
	db_user_brief(env.alice, "networks").exec("insert into notices (account, room, created) values ('m1', '!notices:example.com', 1)")
	if !notices_heard(env.alice, map[string]any{"kind": "message", "from": "@someone:example.com", "conversation": "!notices:example.com"}) {
		t.Error("THE POINT: a message in the user's notices room was not taken for notices")
	}
	if notices_heard(env.alice, map[string]any{"kind": "message", "from": "@someone:example.com", "conversation": "!other:example.com"}) {
		t.Error("a message in another room was taken for notices")
	}
	if _, _, reason := handle_available(env.alice, "example.com", "notices", "handle"); reason != "blocked" {
		t.Errorf("THE POINT: the notices name was taken as a handle: %q", reason)
	}
}

// TestXMPPNoticesComeFromTheAccountThatKnowsThem: a user with hosted XMPP
// accounts on two domains is sent notices to an address from notices@ on
// the domain of the account whose roster holds the address with a
// subscription, newer though it is; with none holding it, or one holding it
// with no subscription either way, from the oldest's.
func TestXMPPNoticesComeFromTheAccountThatKnowsThem(t *testing.T) {
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.net', 1, 1, 1)")
	db_open("db/users.db").exec("insert into handles (domain, name, user, kind, created) values ('example.net', 'alice', 'u-alice', 'handle', 1)")
	db_user_brief(env.alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x3', 'xmpp', '', 'alice@example.net', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.net\"}', 2, 1)")
	actor_register(env.alice, "x3", "xmpp", "example.net", "alice")
	networks_database().exec("update actors set created=created+1 where id='x3'")
	roster := db_user_brief(env.alice, "networks")
	send := func(title string) string {
		t.Helper()
		if !notices_xmpp(env.alice, "carol@remote.test", title, "Hello", "") {
			t.Fatalf("%s: the notice did not go", title)
		}
		wait(t, title+" at the linked account", func() bool { return len(remote.heard(title)) == 1 })
		return remote.heard(title)[0]
	}
	if got := send("Known to no account"); !strings.Contains(got, `from="notices@example.com"`) {
		t.Errorf("CONTROL: a notice to an address no account knows = %s, want it from the oldest account's domain", got)
	}
	roster.exec("insert into roster (account, address, subscription, ask, created, updated) values ('x3', 'carol@remote.test', 'none', 1, 1, 1)")
	if got := send("Asked by the newer account"); !strings.Contains(got, `from="notices@example.com"`) {
		t.Errorf("THE POINT: a notice to an address the newer account has only asked for = %s, want it from the oldest account's domain", got)
	}
	roster.exec("update roster set subscription='both', ask=0 where account='x3' and address='carol@remote.test'")
	if got := send("Known to the newer account"); !strings.Contains(got, `from="notices@example.net"`) || !strings.Contains(got, `to="carol@remote.test"`) {
		t.Errorf("THE POINT: a notice to an address on the newer account's roster = %s, want it from notices@example.net", got)
	}
}

// TestXMPPNoticesFromServedDomains: once the domain of the user's oldest
// hosted XMPP account is deleted, notices come from notices@ on the domain of
// the next account, and once no domain of theirs is served, none go; deleting
// a domain ends none of the accounts on it.
func TestXMPPNoticesFromServedDomains(t *testing.T) {
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	db_open("db/domains.db").exec("insert into domains (domain, verified, created, updated) values ('example.net', 1, 1, 1)")
	db_open("db/users.db").exec("insert into handles (domain, name, user, kind, created) values ('example.net', 'alice', 'u-alice', 'handle', 1)")
	db_user_brief(env.alice, "user").exec("insert into accounts (id, type, label, identifier, data, created, verified) values ('x3', 'xmpp', '', 'alice@example.net', '{\"hosted\":true,\"handle\":\"alice\",\"domain\":\"example.net\"}', 2, 1)")
	actor_register(env.alice, "x3", "xmpp", "example.net", "alice")
	networks_database().exec("update actors set created=created+1 where id='x3'")
	to, err := xmpp_address("carol@remote.test")
	if err != nil {
		t.Fatal(err)
	}
	live := func(id string) bool {
		found, _ := networks_database().exists("select 1 from actors where id=? and deleted=0", id)
		return found
	}
	send := func(title string) string {
		t.Helper()
		if !notices_xmpp(env.alice, "carol@remote.test", title, "Hello", "") {
			t.Fatalf("THE POINT: %s: the notice did not go", title)
		}
		wait(t, title+" at the linked account", func() bool { return len(remote.heard(title)) == 1 })
		return remote.heard(title)[0]
	}

	if got := send("First"); !strings.Contains(got, `from="notices@example.com"`) {
		t.Fatalf("CONTROL: the first notice = %s, want it from notices@example.com", got)
	}

	if err := domain_delete("example.com"); err != nil {
		t.Fatal(err)
	}
	if !live("x1") {
		t.Error("THE POINT: deleting the domain ended the account on it")
	}
	if domain := notices_domain(env.alice, to); domain != "example.net" {
		t.Errorf("THE POINT: notices_domain once example.com is deleted = %q, want example.net", domain)
	}
	if got := send("Second"); !strings.Contains(got, `from="notices@example.net"`) || !strings.Contains(got, `to="carol@remote.test"`) {
		t.Errorf("THE POINT: the notice once example.com was deleted = %s, want it from notices@example.net", got)
	}

	if err := domain_delete("example.net"); err != nil {
		t.Fatal(err)
	}
	if !live("x1") || !live("x3") {
		t.Error("THE POINT: deleting the domains ended the accounts on them")
	}
	if domain := notices_domain(env.alice, to); domain != "" {
		t.Errorf("THE POINT: notices_domain with no domain served = %q, want none", domain)
	}
	if notices_xmpp(env.alice, "carol@remote.test", "Third", "Hello", "") {
		t.Error("THE POINT: a notice went with no domain of the user's served")
	}
}

// TestNoticesLinkWhereTheAppAnswers: a notice's link, a path here, is made
// absolute on the notice's domain where the app its first segment names
// answers there: as it stands with no route, at the domain's root under a
// route over the whole of it to the app, and left out, the notice going
// without it, under one to another app; a path no app's keeps its form
// where no route takes it, and a link that is no path is kept as it is.
func TestNoticesLinkWhereTheAppAnswers(t *testing.T) {
	alice, _ := create_handles_test_env(t)
	apps_lock.Lock()
	apps["chatapp"] = &App{id: "chatapp", internal: &AppVersion{Paths: []string{"chat"}}}
	apps["peopleapp"] = &App{id: "peopleapp", internal: &AppVersion{Paths: []string{"people"}}}
	apps_lock.Unlock()
	resolution_invalidate()
	t.Cleanup(func() {
		apps_lock.Lock()
		delete(apps, "chatapp")
		delete(apps, "peopleapp")
		apps_lock.Unlock()
		resolution_invalidate()
	})
	text := func(link string) string {
		return notices_text(alice, "New message", "Hello", link, "example.com")
	}
	if got := text("/chat/c1?seen=1"); got != "New message\nHello\nhttps://example.com/chat/c1?seen=1" {
		t.Errorf("with no route = %q", got)
	}
	if got := text("/fp-alice1/profile"); got != "New message\nHello\nhttps://example.com/fp-alice1/profile" {
		t.Errorf("a path no app's, with no route = %q", got)
	}
	if got := text("https://elsewhere.example/page"); got != "New message\nHello\nhttps://elsewhere.example/page" {
		t.Errorf("a link that is no path = %q", got)
	}
	if _, err := route_create("example.com", "/", "app", "chatapp", "", alice.UID, 0); err != nil {
		t.Fatal(err)
	}
	if got := text("/chat/c1?seen=1"); got != "New message\nHello\nhttps://example.com/c1?seen=1" {
		t.Errorf("THE POINT: under a route over the whole domain to chat = %q, want the link at the domain's root", got)
	}
	if got := text("/chat"); got != "New message\nHello\nhttps://example.com" {
		t.Errorf("the app's own root under the route = %q", got)
	}
	if got := text("/fp-alice1/profile"); got != "New message\nHello" {
		t.Errorf("a path no app's, under the route = %q, want no link", got)
	}
	if err := route_update("example.com", "/", map[string]any{"target": "peopleapp"}); err != nil {
		t.Fatal(err)
	}
	if got := text("/chat/c1?seen=1"); got != "New message\nHello" {
		t.Errorf("THE POINT: under a route over the whole domain to another app = %q, want the notice without its link", got)
	}
	if got := text("/people/fp-alice1"); got != "New message\nHello\nhttps://example.com/fp-alice1" {
		t.Errorf("CONTROL: the routed app's own link under the route = %q", got)
	}
}

// subscription_rows is the delivery queue's rows of subscription changes for
// a contact: each one's inbox (the side it changes), body and attempts.
func subscription_rows(t *testing.T, address string) []map[string]any {
	t.Helper()
	rows, err := db_open("db/networks.db").rows("select inbox, body, attempts from deliveries where network='xmpp' and address=? order by inbox", address)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// subscription_due makes a host's rows due again, as their backoff ending
// would.
func subscription_due(host string) {
	db := db_open("db/networks.db")
	db.exec("update deliveries set next=0, claimed=0 where host=?", host)
	db.exec("update hosts set next=0 where host=?", host)
}

// TestXMPPLinkOutlivesAQuietPeer: the other server says nothing on a link this
// server opens once it has accepted it. A deadline on reading it failed every
// link in use eleven minutes after it opened, and what was sent to that
// server in the backoff after was refused or lost.
func TestXMPPLinkOutlivesAQuietPeer(t *testing.T) {
	saved_idle, saved_grace := xmpp_link_idle, xmpp_link_grace
	xmpp_link_idle, xmpp_link_grace = time.Second, 300*time.Millisecond
	t.Cleanup(func() { xmpp_link_idle, xmpp_link_grace = saved_idle, saved_grace })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "quiet.test")

	alice, carol := mustjid("alice@example.com/phone"), mustjid("carol@quiet.test")
	for i := range 16 {
		xmpp_route(xmpp_make("message", "<body>Tick "+itoa(i)+"</body>", "type", "chat"), alice, carol)
		time.Sleep(150 * time.Millisecond)
	}
	wait(t, "the last message at the other server", func() bool { return len(remote.heard("Tick 15")) == 1 })
	l := xmpp_peer_of("example.com", "quiet.test")
	l.lock.Lock()
	failures := l.failures
	l.lock.Unlock()
	if failures != 0 {
		t.Errorf("THE POINT: the link in use failed %d times while the other server said nothing", failures)
	}
	for i := range 16 {
		if len(remote.heard("Tick "+itoa(i)+"<")) != 1 {
			t.Errorf("THE POINT: message %d did not reach the other server", i)
		}
	}
}

// TestXMPPSubscriptionKeptUntilAnswered: a change to a subscription with a
// contact on another server is kept in the delivery queue until that server
// answers the ping sent after it on the same link, and sent again until then.
// Routed once, it was lost whenever the link was down or dropped what was
// written to it, and the two servers went on disagreeing.
func TestXMPPSubscriptionKeptUntilAnswered(t *testing.T) {
	saved := xmpp_confirm_timeout
	xmpp_confirm_timeout = 2 * time.Second
	t.Cleanup(func() { xmpp_confirm_timeout = saved })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "far.test")

	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(alice, &xmpp_item{address: "carol@far.test", subscription: "both", listed: true})
	xmpp_roster_remove(alice, mustjid("carol@far.test"))
	if rows := subscription_rows(t, "carol@far.test"); len(rows) != 2 || row_string(rows[0], "inbox") != "xmpp:carol@far.test#from" || row_string(rows[1], "inbox") != "xmpp:carol@far.test#to" ||
		!strings.Contains(row_string(rows[0], "body"), `type="unsubscribed"`) || !strings.Contains(row_string(rows[1], "body"), `type="unsubscribe"`) {
		t.Fatalf("THE POINT: the removal's two changes are not kept in the queue: %v", rows)
	}

	// The other server takes the changes but does not answer: they are kept.
	delivery_host("xmpp:far.test")
	if len(remote.heard(`type="unsubscribe"`)) != 1 || len(remote.heard(`type="unsubscribed"`)) != 1 {
		t.Fatalf("the changes did not reach the other server: %v", remote.received)
	}
	if rows := subscription_rows(t, "carol@far.test"); len(rows) != 2 || row_int(rows[0], "attempts") != 1 || row_int(rows[1], "attempts") != 1 {
		t.Errorf("THE POINT: changes the other server never answered for were taken as delivered: %v", rows)
	}

	// It answers now: they are sent again, and given up as delivered.
	remote.answering(true)
	subscription_due("xmpp:far.test")
	delivery_host("xmpp:far.test")
	if rows := subscription_rows(t, "carol@far.test"); len(rows) != 0 {
		t.Errorf("THE POINT: changes the other server answered for are still kept: %v", rows)
	}
	if len(remote.heard(`type="unsubscribe"`)) != 2 {
		t.Errorf("the kept change was not sent again: %v", remote.heard(`type="unsubscribe"`))
	}
}

// TestXMPPChangesOutliveTheirDomain: changes to subscriptions queued while
// their account's domain was served go out after the account, the last on the
// domain, has gone: sent from the domain, checked by the other server with
// this one, and answered; once they have gone, the domain is not answered for.
func TestXMPPChangesOutliveTheirDomain(t *testing.T) {
	saved := xmpp_confirm_timeout
	xmpp_confirm_timeout = 3 * time.Second
	t.Cleanup(func() { xmpp_confirm_timeout = saved })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "far.test")
	remote.answering(true)
	actor_register(env.alice, "x9", "xmpp", "away.test", "dora")
	dora := &xmpp_account{user: env.alice, id: "x9", address: mustjid("dora@away.test")}
	carol := mustjid("carol@far.test")
	xmpp_subscription_send(dora, "unsubscribe", carol)
	xmpp_subscription_send(dora, "unsubscribed", carol)
	networks_database().exec("update actors set deleted=? where id='x9'", now())
	if xmpp_served("away.test") {
		t.Fatal("the domain is served with its last account gone")
	}
	delivery_host("xmpp:far.test")
	if len(remote.heard(`type="unsubscribe"`, `from="dora@away.test"`)) != 1 || len(remote.heard(`type="unsubscribed"`, `from="dora@away.test"`)) != 1 {
		t.Errorf("THE POINT: changes queued while the domain was served did not go out: %v", remote.received)
	}
	if rows := subscription_rows(t, "carol@far.test"); len(rows) != 0 {
		t.Errorf("THE POINT: changes the other server answered for are still kept: %v", rows)
	}
	if xmpp_sending("away.test") {
		t.Error("THE POINT: the domain still answered for once its changes went")
	}
}

// TestXMPPSubscriptionNotTakenFromAFailedLink: the error this server makes for
// a link it cannot open is no answer from the other server.
func TestXMPPSubscriptionNotTakenFromAFailedLink(t *testing.T) {
	saved := xmpp_confirm_timeout
	xmpp_confirm_timeout = 10 * time.Second
	t.Cleanup(func() { xmpp_confirm_timeout = saved })
	env := create_xmpp_server_env(t)

	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_subscription_send(alice, "subscribe", mustjid("dave@nowhere.test"))
	started := time.Now()
	delivery_host("xmpp:nowhere.test")
	if rows := subscription_rows(t, "dave@nowhere.test"); len(rows) != 1 || row_int(rows[0], "attempts") != 1 {
		t.Errorf("THE POINT: a change to a server that cannot be reached was taken as delivered: %v", rows)
	}
	if time.Since(started) > 8*time.Second {
		t.Errorf("the failed link was waited out (%v) rather than answered at once", time.Since(started))
	}
	// The failure is the domain's on XMPP: its fediverse deliveries are not
	// held up for it.
	db := db_open("db/networks.db")
	if found, _ := db.exists("select 1 from hosts where host='nowhere.test'"); found {
		t.Error("THE POINT: an XMPP failure was counted against the domain's fediverse deliveries")
	}
	if found, _ := db.exists("select 1 from hosts where host='xmpp:nowhere.test' and failures=1"); !found {
		t.Error("the XMPP failure was not counted against the domain on XMPP")
	}
}

// TestXMPPSubscriptionChangeReplacesTheWaitingOne: a later change to the same
// side of a subscription replaces one still waiting, so a change sent again
// after a later one cannot undo it; the other side's is kept.
func TestXMPPSubscriptionChangeReplacesTheWaitingOne(t *testing.T) {
	env := create_xmpp_server_env(t)
	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	carol := mustjid("carol@slow.test")
	xmpp_subscription_send(alice, "subscribe", carol)
	xmpp_subscription_send(alice, "subscribed", carol)
	xmpp_subscription_send(alice, "unsubscribe", carol)
	rows := subscription_rows(t, "carol@slow.test")
	if len(rows) != 2 || !strings.Contains(row_string(rows[0], "body"), `type="subscribed"`) || !strings.Contains(row_string(rows[1], "body"), `type="unsubscribe"`) {
		t.Errorf("THE POINT: the waiting changes are not the latest of each side: %v", rows)
	}

	// A contact here is told at once, with nothing kept.
	xmpp_subscription_send(alice, "subscribe", mustjid("bob@example.com"))
	if rows := subscription_rows(t, "bob@example.com"); len(rows) != 0 {
		t.Errorf("a change for a contact here was queued: %v", rows)
	}
	_ = env
}

// TestXMPPApprovalBeforePresence: an approval of a contact on another server
// reaches it before the account's presence (RFC 6121 3.1.5). Sent first, the
// presence is dropped there as from someone the contact does not see, and the
// contact sees the account offline until its presence next changes.
func TestXMPPApprovalBeforePresence(t *testing.T) {
	saved := xmpp_confirm_timeout
	xmpp_confirm_timeout = 5 * time.Second
	t.Cleanup(func() { xmpp_confirm_timeout = saved })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "far.test")
	remote.answering(true)
	c, err := env.connect(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "")
	if err != nil {
		t.Fatal(err)
	}
	c.online(t)

	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(alice, &xmpp_item{address: "carol@far.test", subscription: "none", pending: true})
	xmpp_subscription_out(alice, "subscribed", mustjid("carol@far.test"))
	delivery_host("xmpp:far.test")
	wait(t, "alice's presence at the other server", func() bool { return len(remote.heard("<presence", `from="`+c.full.String()+`"`)) > 0 })

	approval, presence := -1, -1
	remote.lock.Lock()
	for i, text := range remote.received {
		if approval < 0 && strings.Contains(text, `type="subscribed"`) {
			approval = i
		}
		if presence < 0 && strings.Contains(text, "<presence") && strings.Contains(text, `from="`+c.full.String()+`"`) && !strings.Contains(text, "type=") {
			presence = i
		}
	}
	remote.lock.Unlock()
	if approval < 0 || presence < approval {
		t.Errorf("THE POINT: the presence (at %d) reached the other server before the approval (at %d)", presence, approval)
	}
}

// TestXMPPConfirmationIsOneWrite: a change and the ping that confirms it are
// written to a link as one. Written apart, the change could go into a
// connection the other server had closed and the ping on the next, whose
// answer then confirmed a change that never arrived.
func TestXMPPConfirmationIsOneWrite(t *testing.T) {
	saved := xmpp_confirm_timeout
	xmpp_confirm_timeout = time.Second
	t.Cleanup(func() { xmpp_confirm_timeout = saved })
	env := create_xmpp_server_env(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var held []net.Conn
	var lock sync.Mutex
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			lock.Lock()
			held = append(held, conn)
			lock.Unlock()
		}
	}()
	t.Cleanup(func() {
		listener.Close()
		lock.Lock()
		for _, conn := range held {
			conn.Close()
		}
		lock.Unlock()
	})
	env.lock.Lock()
	env.addresses["hold.test"] = listener.Addr().String()
	env.lock.Unlock()

	done := make(chan bool, 1)
	go func() {
		done <- xmpp_confirmed(xmpp_make("presence", "", "type", "unsubscribed"), mustjid("alice@example.com"), mustjid("carol@hold.test"))
	}()
	l := xmpp_peer_of("example.com", "hold.test")
	var waiting []string
	wait(t, "the change waiting on the link", func() bool {
		l.lock.Lock()
		defer l.lock.Unlock()
		waiting = append([]string(nil), l.waiting...)
		return len(waiting) > 0
	})
	if len(waiting) != 1 || !strings.Contains(waiting[0], `type="unsubscribed"`) || !strings.Contains(waiting[0], xmpp_ns_ping) {
		t.Errorf("THE POINT: the change and its ping wait apart, to be written apart: %q", waiting)
	}
	if <-done {
		t.Error("a ping nobody answered confirmed the change")
	}
}

// TestXMPPStaleApprovalNotSent: a worker sends the rows it has claimed. An
// approval taken back after its row was claimed is replaced in the queue, and
// the claimed copy is not sent: it went out, and the account's presence after
// it, to the contact just refused.
func TestXMPPStaleApprovalNotSent(t *testing.T) {
	saved := xmpp_confirm_timeout
	xmpp_confirm_timeout = 5 * time.Second
	t.Cleanup(func() { xmpp_confirm_timeout = saved })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "far.test")
	remote.answering(true)

	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	carol := mustjid("carol@far.test")
	xmpp_subscription_send(alice, "subscribed", carol)
	rows, claimed := delivery_claim("xmpp:far.test")
	if !claimed || len(rows) != 1 {
		t.Fatalf("the approval was not claimed: %v", rows)
	}
	xmpp_subscription_send(alice, "unsubscribed", carol)
	if outcome := delivery_attempt(&rows[0]); outcome != delivery_dropped {
		t.Errorf("the replaced approval's outcome = %v, want dropped", outcome)
	}
	if heard := remote.heard(`type="subscribed"`); len(heard) != 0 {
		t.Errorf("THE POINT: the approval taken back was sent: %v", heard)
	}
}

// TestXMPPPresenceOnlyWhileAllowed: the presence after a confirmed approval
// goes only to a contact who may still see it.
func TestXMPPPresenceOnlyWhileAllowed(t *testing.T) {
	saved := xmpp_confirm_timeout
	xmpp_confirm_timeout = 5 * time.Second
	t.Cleanup(func() { xmpp_confirm_timeout = saved })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "far.test")
	remote.answering(true)
	c, err := env.connect(t, "alice@example.com", env.mint(t, env.alice, "x1", "Phone"), "")
	if err != nil {
		t.Fatal(err)
	}
	c.online(t)

	// The approval is on its way, and the roster no longer lets carol see
	// alice: taken back while it went.
	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(alice, &xmpp_item{address: "carol@far.test", subscription: "none", listed: true})
	xmpp_subscription_send(alice, "subscribed", mustjid("carol@far.test"))
	delivery_host("xmpp:far.test")
	if len(remote.heard(`type="subscribed"`)) != 1 {
		t.Fatalf("the approval did not reach the other server: %v", remote.received)
	}
	time.Sleep(300 * time.Millisecond)
	if heard := remote.heard("<presence", `from="`+c.full.String()+`"`); len(heard) != 0 {
		t.Errorf("THE POINT: the presence went to a contact the roster no longer lets see it: %v", heard)
	}
}

// TestXMPPSwitchedOffEndsStreams: switching XMPP off ends the streams already
// open, each told why at its next stanza: another server's link is shut down
// rather than left to queue what it carries, which reaches no one, and a
// client's stream is shut down and its resource ended, so it no longer reads
// as signed in.
func TestXMPPSwitchedOffEndsStreams(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	remote := env.remote(t, "remote.test")
	phone := env.mint(t, env.alice, "x1", "Phone")
	a, err := env.connect(t, "alice@example.com", phone, "")
	if err != nil {
		t.Fatal(err)
	}
	a.online(t)
	fake.allow(env.alice, "carol@remote.test")
	x, answer := remote.link(t, false)
	if answer != "valid" {
		t.Fatalf("the remote's link was refused: %s", answer)
	}
	desk := env.raw(t, "alice@example.com", phone, "desk")

	setting_set("xmpp", "false")
	t.Cleanup(func() { setting_set("xmpp", "true") })
	x.write(`<message xmlns="jabber:server" from="carol@remote.test/phone" to="alice@example.com" type="chat" id="i1"><body>Switched off</body></message>`)
	if s, err := x.next(); err != nil || s.name != "error" || !strings.Contains(s.inner, "system-shutdown") {
		t.Errorf("THE POINT: the link was not shut down when XMPP was switched off: %v %v", s, err)
	}
	a.silent(t, "THE POINT: a stanza on a link open before XMPP was switched off reached alice", "Switched off")
	env.log.lock.Lock()
	for _, e := range env.log.events {
		if e["body"] == "Switched off" {
			t.Errorf("THE POINT: a stanza on a link open before XMPP was switched off reached chat: %v", e)
		}
	}
	env.log.lock.Unlock()

	desk.send(`<presence xmlns="jabber:client"><status>Still here</status></presence>`)
	desk.expect(t, "THE POINT: the client's stream is shut down once XMPP is off", "system-shutdown")
	wait(t, "THE POINT: the client's resource to end", func() bool { return xmpp_resource_get("alice@example.com", "desk") == nil })
}

// desk is alice's client on the resource desk, online, written stanza by
// stanza.
func (env *xmpp_env) desk(t *testing.T) *xmpp_raw_client {
	t.Helper()
	c := env.raw(t, "alice@example.com", env.mint(t, env.alice, "x1", "Desk"), "desk")
	c.send(`<presence xmlns="jabber:client"/>`)
	xmpp_online(t, "alice@example.com", "desk")
	return c
}

// linked is the remote's own link to this server, authenticated.
func (f *xmpp_remote) linked(t *testing.T) *xmpp_conn {
	t.Helper()
	x, answer := f.link(t, false)
	if answer != "valid" {
		t.Fatalf("the remote's link was refused: %s", answer)
	}
	return x
}

// xmpp_ended_with reads what the other side sends next, answering the
// condition where it is a stream error.
func xmpp_ended_with(t *testing.T, x *xmpp_conn) string {
	t.Helper()
	s, err := x.next()
	if err != nil {
		return "read: " + err.Error()
	}
	if s.space != xmpp_ns_stream || s.name != "error" {
		return "not a stream error: " + s.text(s.space)
	}
	return s.inner
}

// TestXMPPServerStanzasChecked: a stanza from another server reaches the
// client from and to the addresses the link was checked for, written once and
// in normal form; one writing an attribute twice, or carrying a comment, ends
// the link and reaches no one; and one larger than a client may send is
// answered with an error.
func TestXMPPServerStanzasChecked(t *testing.T) {
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.allow(env.alice, "carol@remote.test")
	remote := env.remote(t, "remote.test")
	a := env.desk(t)
	x := remote.linked(t)
	x.write(`<message xmlns="jabber:server" from="Carol@REMOTE.test/phone" to="Alice@Example.com/desk" type="chat" id="n1"><body>Spelt</body></message>`)
	got := a.expect(t, "the message", "Spelt")
	if !strings.Contains(got, `from="carol@remote.test/phone"`) || !strings.Contains(got, `to="alice@example.com/desk"`) {
		t.Errorf("THE POINT: the addresses as the sender spelt them: %s", got)
	}

	x.write(`<message xmlns="jabber:server" from="carol@remote.test/phone" to="alice@example.com" type="chat" id="n2"><body>` + strings.Repeat("a", xmpp_stanza_client) + `</body></message>`)
	wait(t, "THE POINT: the stanza too large for a client refused", func() bool { return len(remote.heard(`id="n2"`, "policy-violation")) == 1 })
	a.silent(t, "THE POINT: a stanza too large for a client reached alice", `id="n2"`)

	x.write(`<message xmlns="jabber:server" from="mallory@remote.test" from="carol@remote.test" to="alice@example.com" type="chat"><body>Twice</body></message>`)
	if condition := xmpp_ended_with(t, x); !strings.Contains(condition, "not-well-formed") {
		t.Errorf("THE POINT: an attribute written twice: %s", condition)
	}
	a.silent(t, "THE POINT: a stanza writing its sender twice reached alice", "Twice")
	y := remote.linked(t)
	y.write(`<message xmlns="jabber:server" from="carol@remote.test/phone" to="alice@example.com" type="chat"><body>Noted</body><!-- c --></message>`)
	if condition := xmpp_ended_with(t, y); !strings.Contains(condition, "restricted-xml") {
		t.Errorf("THE POINT: a comment: %s", condition)
	}
	a.silent(t, "THE POINT: a stanza carrying a comment reached alice", "Noted")
}

// TestXMPPDialbackBounded: a link's claim to a domain is checked only for a
// domain of another server, by its name; a check that is not answered so
// leaves no link behind, and one that is keeps its link. A stream claiming
// more domains than it may, checking more often than it may, or sending more
// than a client's stanza before a domain is authenticated, is ended.
func TestXMPPDialbackBounded(t *testing.T) {
	saved_claims, saved_limit := xmpp_claims_maximum, rate_limit_dialback.limit
	xmpp_claims_maximum = 2
	t.Cleanup(func() { xmpp_claims_maximum, rate_limit_dialback.limit = saved_claims, saved_limit })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	kept := func(remote string) bool {
		xmpp_peers_lock.Lock()
		defer xmpp_peers_lock.Unlock()
		return xmpp_peers[xmpp_peer_key("example.com", remote)] != nil
	}
	var dialed []string
	var dialing sync.Mutex
	inner := xmpp_server_dial
	xmpp_server_dial = func(ctx context.Context, domain string) (net.Conn, error) {
		dialing.Lock()
		dialed = append(dialed, domain)
		dialing.Unlock()
		return inner(ctx, domain)
	}
	env.restore(func() { xmpp_server_dial = inner })
	x, err := remote.secured("example.com")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { x.conn.Close() })
	claim := func(from string) string {
		t.Helper()
		x.write(`<db:result from="` + from + `" to="example.com">` + remote.key("example.com", x.id) + `</db:result>`)
		s, err := x.next()
		if err != nil {
			return "read: " + err.Error()
		}
		if s.name == "error" {
			return s.inner
		}
		return s.get("type")
	}
	for _, from := range []string{"carol@remote.test", "remote.test/phone", "example.com", "rooms.example.com", strings.Repeat("a", 64) + ".test"} {
		if answer := claim(from); answer != "invalid" {
			t.Errorf("a claim to %s: %s", from, answer)
		}
	}
	dialing.Lock()
	if len(dialed) != 0 {
		t.Errorf("THE POINT: claims to what is not another server's domain were checked: %v", dialed)
	}
	dialing.Unlock()
	if answer := claim("nowhere.test"); answer != "invalid" {
		t.Errorf("a claim to a domain that does not answer: %s", answer)
	}
	time.Sleep(100 * time.Millisecond)
	if kept("nowhere.test") {
		t.Error("THE POINT: a check no server answered left its link")
	}
	if answer := claim("remote.test"); answer != "valid" {
		t.Fatalf("the remote's claim: %s", answer)
	}
	if !kept("remote.test") {
		t.Error("THE POINT: a check answered left no link")
	}
	if answer := claim("third.test"); !strings.Contains(answer, "policy-violation") {
		t.Errorf("THE POINT: a third domain claimed: %s", answer)
	}

	rate_limit_dialback.limit = 1
	y, err := remote.secured("example.com")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { y.conn.Close() })
	y.write(`<db:result from="nowhere.test" to="example.com">k</db:result>`)
	if condition := xmpp_ended_with(t, y); !strings.Contains(condition, "policy-violation") {
		t.Errorf("THE POINT: checks past the address's limit: %s", condition)
	}

	z, err := remote.secured("example.com")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { z.conn.Close() })
	z.write(`<db:verify from="remote.test" to="example.com" id="v1">` + strings.Repeat("0", xmpp_stanza_client) + `</db:verify>`)
	if condition := xmpp_ended_with(t, z); !strings.Contains(condition, "policy-violation") {
		t.Errorf("THE POINT: more than a client's stanza before a domain is authenticated: %s", condition)
	}
}

// TestXMPPUnprovenLinkHeld: a link no domain is authenticated on is closed
// once its time to claim one and have it checked has passed.
func TestXMPPUnprovenLinkHeld(t *testing.T) {
	saved := xmpp_negotiate_timeout
	xmpp_negotiate_timeout = time.Second
	t.Cleanup(func() { xmpp_negotiate_timeout = saved })
	env := create_xmpp_server_env(t)
	remote := env.remote(t, "remote.test")
	x, err := remote.secured("example.com")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { x.conn.Close() })
	started := time.Now()
	if _, err := x.next(); err == nil || time.Since(started) > 4*time.Second {
		t.Errorf("THE POINT: a link with no domain authenticated was held %v: %v", time.Since(started), err)
	}
}

// TestXMPPInvitationsMediated: a room's invitation passes the acceptance
// rule as its inviter's only where the room is on the inviter's domain or one
// under it; through a room elsewhere it is the room's own, asked of as the
// room and handed to the apps as from it, never as from a friend.
func TestXMPPInvitationsMediated(t *testing.T) {
	// The rooms, which do not answer when asked their names.
	saved := xmpp_query_timeout
	xmpp_query_timeout = 200 * time.Millisecond
	t.Cleanup(func() { xmpp_query_timeout = saved })
	env := create_xmpp_server_env(t)
	fake := env.apps(t)
	fake.friends["u-alice"] = []any{map[string]any{"name": "Friend", "addresses": []any{"xmpp:friend@trusted.test"}}}
	a := env.desk(t)
	invite := func(x *xmpp_conn, room string, reason string) {
		x.write(`<message xmlns="jabber:server" from="` + room + `" to="alice@example.com" id="` + reason + `"><x xmlns="http://jabber.org/protocol/muc#user"><invite from="friend@trusted.test"><reason>` + reason + `</reason></invite></x></message>`)
	}
	evil := env.remote(t, "evil.test").linked(t)
	invite(evil, "room@evil.test", "Elsewhere")
	a.silent(t, "THE POINT: an invitation through a room elsewhere passed as the friend's", "Elsewhere")

	trusted := env.remote(t, "conference.trusted.test").linked(t)
	invite(trusted, "room@conference.trusted.test", "Under")
	a.expect(t, "THE POINT: an invitation through a room under the inviter's domain", "Under")
	env.log.find(t, "invite", func(e map[string]any) bool {
		return e["conversation"] == "xmpp:room@conference.trusted.test" && e["from"] == "xmpp:friend@trusted.test" && e["friend"] == true
	})

	fake.allow(env.alice, "room@evil.test")
	invite(evil, "room@evil.test", "Taken")
	a.expect(t, "an invitation the rule takes from the room", "Taken")
	event := env.log.find(t, "invite", func(e map[string]any) bool { return e["conversation"] == "xmpp:room@evil.test" })
	if event["from"] != "xmpp:room@evil.test" || event["friend"] == true {
		t.Errorf("THE POINT: an invitation through a room elsewhere handed over as %v", event)
	}
}

// TestXMPPPresenceErrorsNamed: an error presence for the account's address
// reaches its clients only from a contact it has asked or sees, and one for
// a client's address reaches that client.
func TestXMPPPresenceErrorsNamed(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	remote := env.remote(t, "remote.test")
	a := env.desk(t)
	x := remote.linked(t)
	refusal := func(to string, id string) {
		x.write(`<presence xmlns="jabber:server" from="carol@remote.test" to="` + to + `" type="error" id="` + id + `"><error type="cancel"><item-not-found xmlns="` + xmpp_ns_stanzas + `"/></error></presence>`)
	}
	refusal("alice@example.com", "p1")
	a.silent(t, "THE POINT: a stranger's error presence reached the account's client", `id="p1"`)
	refusal("alice@example.com/desk", "p2")
	a.expect(t, "THE POINT: the error presence for the client", `id="p2"`)
	alice := &xmpp_account{user: env.alice, id: "x1", address: mustjid("alice@example.com")}
	xmpp_roster_save(alice, &xmpp_item{address: "carol@remote.test", subscription: "none", ask: true, listed: true})
	refusal("alice@example.com", "p3")
	a.expect(t, "THE POINT: the error answering the account's request", `id="p3"`)
}

// TestXMPPRoomsJoined: a client is in a room once it asked to join it and the
// room told it its own presence, and out once the room tells it it is gone;
// presence sent to a person's address makes no room of them. A room's message
// reaches a client only while it is in the room, without an id it claims the
// account's archive gave it.
func TestXMPPRoomsJoined(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	rooms := env.remote(t, "rooms.remote.test")
	x := rooms.linked(t)
	a := env.desk(t)
	room := "lounge@rooms.remote.test"
	joined := func() bool {
		r := xmpp_resource_get("alice@example.com", "desk")
		return r != nil && r.joined(mustjid(room))
	}
	groupchat := func(id string) {
		x.write(`<message xmlns="jabber:server" from="` + room + `/Bob" to="alice@example.com/desk" type="groupchat" id="` + id + `"><body>Said ` + id + `</body><stanza-id xmlns="urn:xmpp:sid:0" by="alice@example.com" id="forged"/><stanza-id xmlns="urn:xmpp:sid:0" by="` + room + `" id="real"/></message>`)
	}
	groupchat("g1")
	a.silent(t, "THE POINT: a room's message for a client not in it", "Said g1")

	a.send(`<presence xmlns="jabber:client" to="` + room + `/Bob"/>`)
	wait(t, "the presence at the room", func() bool { return len(rooms.heard(`to="`+room+`/Bob"`)) == 1 })
	if joined() {
		t.Error("THE POINT: presence to an address made a room of it")
	}
	x.write(`<message xmlns="jabber:server" from="` + room + `/Bob" to="alice@example.com/desk" type="chat" id="c1"><body>Private</body></message>`)
	a.silent(t, "THE POINT: a stranger's message past the rule, as from a room", "Private")

	a.send(`<presence xmlns="jabber:client" to="` + room + `/Alice"><x xmlns="http://jabber.org/protocol/muc"/></presence>`)
	wait(t, "the join at the room", func() bool { return len(rooms.heard(`to="`+room+`/Alice"`)) == 1 })
	if joined() {
		t.Error("THE POINT: a room joined before it took the client in")
	}
	self := func(kind string) {
		x.write(`<presence xmlns="jabber:server" from="` + room + `/Alice" to="alice@example.com/desk"` + kind + `><x xmlns="http://jabber.org/protocol/muc#user"><item affiliation="none" role="participant"/><status code="110"/></x></presence>`)
	}
	self("")
	wait(t, "THE POINT: in the room once it took the client in", joined)
	groupchat("g2")
	said := a.expect(t, "THE POINT: the room's message for a client in it", "Said g2")
	if strings.Contains(said, `id="forged"`) || !strings.Contains(said, `id="real"`) {
		t.Errorf("THE POINT: the ids the room's message carried: %s", said)
	}
	self(` type="unavailable"`)
	wait(t, "THE POINT: out of the room once it said so", func() bool { return !joined() })
	groupchat("g3")
	a.silent(t, "a room's message after the client left", "Said g3")
}

// TestXMPPForgedStanzaIds: an id a message claims the account's archive gave
// it is taken out of a message the archive does not keep, a correction.
func TestXMPPForgedStanzaIds(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t).allow(env.alice, "carol@remote.test")
	remote := env.remote(t, "remote.test")
	a := env.desk(t)
	x := remote.linked(t)
	x.write(`<message xmlns="jabber:server" from="carol@remote.test/phone" to="alice@example.com" type="chat" id="c1"><body>Fixed</body><replace xmlns="urn:xmpp:message-correct:0" id="m0"/><stanza-id xmlns="urn:xmpp:sid:0" by="alice@example.com" id="forged"/></message>`)
	if got := a.expect(t, "the correction", "Fixed"); strings.Contains(got, "forged") {
		t.Errorf("THE POINT: the id claimed of the account's archive: %s", got)
	}
}

// TestXMPPArchiveAnswersAsked: an archive's answer reaches a client only
// while it is querying that archive.
func TestXMPPArchiveAnswersAsked(t *testing.T) {
	env := create_xmpp_server_env(t)
	env.apps(t)
	remote := env.remote(t, "remote.test")
	a := env.desk(t)
	x := remote.linked(t)
	result := func(id string) {
		x.write(`<message xmlns="jabber:server" from="carol@remote.test" to="alice@example.com/desk" id="` + id + `"><result xmlns="urn:xmpp:mam:2" queryid="q1" id="` + id + `"><forwarded xmlns="urn:xmpp:forward:0"><message xmlns="jabber:client" from="carol@remote.test" to="alice@example.com"><body>Archived ` + id + `</body></message></forwarded></result></message>`)
	}
	result("r1")
	a.silent(t, "THE POINT: an archive's answer to no query", "Archived r1")
	a.send(`<iq xmlns="jabber:client" type="set" id="q1" to="carol@remote.test"><query xmlns="urn:xmpp:mam:2" queryid="q1"/></iq>`)
	wait(t, "the query at the remote", func() bool { return len(remote.heard(`id="q1"`)) == 1 })
	result("r2")
	a.expect(t, "THE POINT: the answer of the archive queried", "Archived r2")
	x.write(`<iq xmlns="jabber:server" type="result" id="q1" from="carol@remote.test" to="alice@example.com/desk"><fin xmlns="urn:xmpp:mam:2" complete="true"/></iq>`)
	a.expect(t, "the query's end", "<fin")
	result("r3")
	a.silent(t, "THE POINT: an archive's answer after its query ended", "Archived r3")
}
